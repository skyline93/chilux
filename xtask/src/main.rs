//! `cargo xtask` - repository automation entry point.
//!
//! Subcommands:
//! - `ci`         : fmt --check + clippy -D warnings + test (same as GitHub Actions)
//! - `fmt`        : format in place
//! - `bench`      : run the quick criterion profile (1s warm-up / 3s measurement)
//! - `bench-check`: same as `bench`, then compare with
//!   `bench/baseline-<os>-<arch>.tsv`; exit non-zero on a regression above 5%.
//!   `--update` rewrites the baseline (baselines are machine-specific, so changing
//!   hardware requires regenerating it).
//! - `sdk`        : build the server and run the Python SDK checks (ruff, mypy,
//!   pytest) in `sdk/python/.venv`.
//! - `release-check`: verify that the version in `Cargo.toml`, the version of the
//!   Python SDK, the release tag and the changelog agree before a release is
//!   published.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, exit};

const REGRESSION_LIMIT: f64 = 0.05;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let rest = &args[1.min(args.len())..];
    match args.first().map(String::as_str) {
        Some("ci") => ci(),
        Some("fmt") => cargo(&["fmt", "--all"]),
        Some("bench") => bench(),
        Some("bench-check") => bench_check(rest.iter().any(|a| a == "--update")),
        Some("sdk") => sdk(),
        Some("release-check") => release_check(rest),
        Some(other) => {
            eprintln!("xtask: unknown subcommand `{other}`");
            usage();
            exit(2);
        }
        None => {
            usage();
            exit(2);
        }
    }
}

fn usage() {
    eprintln!(
        "usage: cargo xtask <ci|fmt|bench|bench-check [--update]|sdk|release-check [--tag vX.Y.Z]>"
    );
}

/// Build the server and run the checks of the Python SDK.
///
/// The SDK tests drive a real server, so the release binary is built first;
/// without it the suite would skip every integration test.
fn sdk() {
    cargo(&["build", "--release", "-p", "chilux-server"]);
    let dir = Path::new("sdk/python");
    // The commands below run inside `dir`, so the interpreter needs an absolute path.
    let python = std::env::current_dir()
        .expect("no working directory")
        .join(venv_python(dir));
    if !python.exists() {
        run_in(dir, "python3", &["-m", "venv", ".venv"]);
    }
    let python = python.to_string_lossy().into_owned();
    let python = python.as_str();
    run_in(
        dir,
        python,
        &["-m", "pip", "install", "--quiet", "-e", ".[dev]"],
    );
    run_in(dir, python, &["-m", "ruff", "check", "."]);
    run_in(dir, python, &["-m", "ruff", "format", "--check", "."]);
    run_in(dir, python, &["-m", "mypy"]);
    run_in(dir, python, &["-m", "pytest", "-q"]);
}

/// The interpreter of the virtual environment of the SDK.
fn venv_python(dir: &Path) -> PathBuf {
    let python = if cfg!(windows) {
        "python.exe"
    } else {
        "python"
    };
    let scripts = if cfg!(windows) { "Scripts" } else { "bin" };
    dir.join(".venv").join(scripts).join(python)
}

/// Run a command in `dir` and exit with the same status on failure.
fn run_in(dir: &Path, program: &str, args: &[&str]) {
    println!("$ (cd {}) {program} {}", dir.display(), args.join(" "));
    let status = Command::new(program)
        .args(args)
        .current_dir(dir)
        .status()
        .unwrap_or_else(|err| {
            eprintln!("xtask: cannot run {program}: {err}");
            exit(1);
        });
    if !status.success() {
        exit(status.code().unwrap_or(1));
    }
}

/// Verify that the version, the tag and the changelog agree.
///
/// The workspace version in `Cargo.toml` is the single project version. The
/// Python SDK ships with it, so its `pyproject.toml` must carry the same
/// version. A release needs a matching section in `CHANGELOG.md` with at least
/// one entry, and a tag of the same name.
fn release_check(args: &[String]) {
    // The tag may be given with `--tag vX.Y.Z` or in the environment.
    let mut tag = std::env::var("CHILUX_RELEASE_TAG").ok();
    let mut index = 0;
    while index < args.len() {
        if args[index] == "--tag" {
            match args.get(index + 1) {
                Some(value) => tag = Some(value.clone()),
                None => {
                    eprintln!("release-check: --tag needs a value");
                    exit(1);
                }
            }
            index += 2;
        } else {
            index += 1;
        }
    }
    let version = workspace_version();
    let Some(version) = version else {
        eprintln!("release-check: cannot read the workspace version from Cargo.toml");
        exit(1);
    };
    if let Some(tag) = &tag {
        let expected = format!("v{version}");
        if tag != &expected {
            eprintln!(
                "release-check: the tag is `{tag}`, but the workspace version is `{version}`"
            );
            eprintln!("release-check: the tag must be `{expected}`");
            exit(1);
        }
    }

    let pyproject = fs::read_to_string("sdk/python/pyproject.toml").unwrap_or_else(|err| {
        eprintln!("release-check: cannot read sdk/python/pyproject.toml: {err}");
        exit(1);
    });
    match sdk_version_from(&pyproject) {
        Some(sdk) if sdk == version => {}
        Some(sdk) => {
            eprintln!(
                "release-check: the Python SDK is version `{sdk}`, but the workspace version is `{version}`"
            );
            eprintln!("release-check: set the version in sdk/python/pyproject.toml to `{version}`");
            exit(1);
        }
        None => {
            eprintln!("release-check: cannot read the version from sdk/python/pyproject.toml");
            exit(1);
        }
    }

    let changelog = fs::read_to_string("CHANGELOG.md").unwrap_or_else(|err| {
        eprintln!("release-check: cannot read CHANGELOG.md: {err}");
        exit(1);
    });
    let heading = format!("## [{version}]");
    let Some(start) = changelog.find(&heading) else {
        eprintln!("release-check: CHANGELOG.md has no `{heading}` section");
        exit(1);
    };
    let rest = &changelog[start + heading.len()..];
    let end = rest
        .find("\n## ")
        .map(|index| index + 1)
        .unwrap_or(rest.len());
    let section = &rest[..end];
    let entries = section
        .lines()
        .filter(|line| line.trim_start().starts_with("- "))
        .count();
    if entries == 0 {
        eprintln!("release-check: the `{heading}` section of CHANGELOG.md has no entry");
        exit(1);
    }
    println!("release-check: version {version}, {entries} changelog entr(y/ies)");
    if tag.is_none() {
        println!("release-check: no tag given; only the versions and the changelog were checked");
    }
}

/// The workspace version from `Cargo.toml`.
fn workspace_version() -> Option<String> {
    workspace_version_from(&fs::read_to_string("Cargo.toml").ok()?)
}

fn workspace_version_from(text: &str) -> Option<String> {
    table_version(text, "[workspace.package]")
}

/// The version of the Python SDK from `sdk/python/pyproject.toml`.
fn sdk_version_from(text: &str) -> Option<String> {
    table_version(text, "[project]")
}

/// The `version` key of one TOML table, read line by line.
fn table_version(text: &str, table: &str) -> Option<String> {
    let mut in_table = false;
    for line in text.lines() {
        let line = line.trim();
        if line.starts_with('[') {
            in_table = line == table;
            continue;
        }
        if !in_table {
            continue;
        }
        if let Some(rest) = line.strip_prefix("version") {
            if let Some(value) = rest.trim_start().strip_prefix('=') {
                return Some(value.trim().trim_matches('"').to_owned());
            }
        }
    }
    None
}

fn ci() {
    cargo(&["fmt", "--all", "--", "--check"]);
    cargo(&[
        "clippy",
        "--workspace",
        "--all-targets",
        "--",
        "-D",
        "warnings",
    ]);
    cargo(&["test", "--workspace"]);
}

/// Run cargo and exit with the same status on failure.
fn cargo(args: &[&str]) {
    println!("$ cargo {}", args.join(" "));
    let status = Command::new(env!("CARGO"))
        .args(args)
        .status()
        .expect("failed to spawn cargo");
    if !status.success() {
        exit(status.code().unwrap_or(1));
    }
}

const BENCH_ARGS: &[&str] = &[
    "bench",
    "--workspace",
    // Only criterion [[bench]] targets: libtest targets do not accept criterion flags.
    "--benches",
    "--",
    "--warm-up-time",
    "1",
    "--measurement-time",
    "3",
];

fn bench() {
    cargo(BENCH_ARGS);
}

/// Run the benchmarks and compare every measurement with the platform baseline. Baselines
/// are split per OS/architecture because absolute numbers are not comparable across
/// machines.
fn bench_check(update: bool) {
    let path = baseline_path();
    // Only accept estimates.json written by this run, so deleted or renamed benchmarks
    // cannot leak in from an older run.
    let since = std::time::SystemTime::now() - std::time::Duration::from_secs(2);
    cargo(BENCH_ARGS);
    let measured = collect_estimates(&criterion_root(), since);
    if measured.is_empty() {
        eprintln!(
            "xtask: no estimates.json under {}, did the benchmarks run?",
            criterion_root().display()
        );
        exit(1);
    }

    if update || !path.exists() {
        let mut s = format!(
            "# criterion micro-benchmark baseline ({}/{}). Regenerate after changing machines with `cargo xtask bench-check --update`.\n",
            std::env::consts::OS,
            std::env::consts::ARCH,
        );
        for (name, ns) in &measured {
            s.push_str(&format!("{name}\t{ns:.3}\n"));
        }
        fs::write(&path, s).expect("failed to write baseline");
        println!("wrote {} ({} entries)", path.display(), measured.len());
        return;
    }

    let base = read_baseline(&path);
    let mut regressed = Vec::new();
    for (name, ns) in &measured {
        let Some(b) = base.get(name) else {
            println!("{name:<32} {ns:>10.1} ns  (not in baseline, skipped)");
            continue;
        };
        let ratio = ns / b;
        let mark = if ratio > 1.0 + REGRESSION_LIMIT {
            regressed.push(name.clone());
            "REGRESS"
        } else {
            "ok"
        };
        println!(
            "{name:<32} {b:>10.1} -> {ns:>10.1} ns  {:>+6.1}%  {mark}",
            (ratio - 1.0) * 100.0
        );
    }
    for name in base.keys() {
        if !measured.contains_key(name) {
            println!("{name:<32} in baseline but not measured (renamed or removed?)");
        }
    }
    if regressed.is_empty() {
        println!(
            "bench-check: passed (threshold +{:.0}%)",
            REGRESSION_LIMIT * 100.0
        );
    } else {
        eprintln!(
            "bench-check: {} benchmarks above +{:.0}%: {}",
            regressed.len(),
            REGRESSION_LIMIT * 100.0,
            regressed.join(", ")
        );
        exit(1);
    }
}

fn baseline_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../bench")
        .join(format!(
            "baseline-{}-{}.tsv",
            std::env::consts::OS,
            std::env::consts::ARCH
        ))
}

fn criterion_root() -> PathBuf {
    match std::env::var_os("CARGO_TARGET_DIR") {
        Some(dir) => PathBuf::from(dir).join("criterion"),
        None => PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target/criterion"),
    }
}

/// Read the mean from `target/criterion/<group>/<id>/new/estimates.json`.
///
/// The bencher terminal output is not parsed: it only carries integer nanoseconds, so a
/// 17 ns benchmark would swing by 6% with one nanosecond of noise and a 5% threshold would
/// fire every day. The point_estimate in estimates.json is a float.
fn collect_estimates(root: &PathBuf, since: std::time::SystemTime) -> BTreeMap<String, f64> {
    let mut m = BTreeMap::new();
    walk(root, root, since, &mut m);
    m
}

fn walk(
    dir: &PathBuf,
    root: &PathBuf,
    since: std::time::SystemTime,
    out: &mut BTreeMap<String, f64>,
) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_dir() {
            walk(&p, root, since, out);
            continue;
        }
        let fresh = entry
            .metadata()
            .and_then(|md| md.modified())
            .is_ok_and(|t| t >= since);
        let is_new = p.file_name().is_some_and(|n| n == "estimates.json")
            && p.parent()
                .and_then(|d| d.file_name())
                .is_some_and(|n| n == "new");
        let Some(bench_dir) = p.parent().and_then(|d| d.parent()) else {
            continue;
        };
        if !is_new || !fresh {
            continue;
        }
        let Ok(rel) = bench_dir.strip_prefix(root) else {
            continue;
        };
        let Ok(text) = fs::read_to_string(&p) else {
            continue;
        };
        if let Some(ns) = mean_point(&text) {
            out.insert(rel.to_string_lossy().replace('\\', "/"), ns);
        }
    }
}

/// Extract `"mean".point_estimate` (nanoseconds) from estimates.json, without pulling in
/// serde for a single number.
fn mean_point(json: &str) -> Option<f64> {
    let after_mean = &json[json.find("\"mean\"")?..];
    let after_key = &after_mean[after_mean.find("\"point_estimate\"")?..];
    let after_colon = &after_key[after_key.find(':')? + 1..];
    let num: String = after_colon
        .trim_start()
        .chars()
        .take_while(|c| c.is_ascii_digit() || matches!(c, '-' | '+' | '.' | 'e' | 'E'))
        .collect();
    num.parse().ok()
}

fn read_baseline(path: &PathBuf) -> BTreeMap<String, f64> {
    let text = fs::read_to_string(path).expect("failed to read baseline");
    let mut m = BTreeMap::new();
    for line in text.lines() {
        if line.starts_with('#') || line.trim().is_empty() {
            continue;
        }
        let Some((name, ns)) = line.split_once('\t') else {
            continue;
        };
        if let Ok(ns) = ns.trim().parse::<f64>() {
            m.insert(name.to_owned(), ns);
        }
    }
    m
}

#[cfg(test)]
mod tests {
    use super::*;

    const CARGO_TOML: &str = "[workspace]\nmembers = [\"crates/*\", \"xtask\"]\n\n\
        [workspace.package]\nversion = \"0.2.0\"\nedition = \"2024\"\n\n\
        [workspace.dependencies]\nversion = \"1.0\"\n";

    const PYPROJECT: &str = "[build-system]\nrequires = [\"setuptools>=77\"]\n\n\
        [project]\nname = \"chilux\"\nversion = \"0.2.0\"\n\n\
        [project.optional-dependencies]\ndev = [\"pytest>=8\"]\n";

    #[test]
    fn reads_the_workspace_version() {
        assert_eq!(workspace_version_from(CARGO_TOML).as_deref(), Some("0.2.0"));
    }

    #[test]
    fn reads_the_sdk_version() {
        assert_eq!(sdk_version_from(PYPROJECT).as_deref(), Some("0.2.0"));
    }

    #[test]
    fn reads_no_version_outside_its_table() {
        assert_eq!(
            workspace_version_from("[package]\nversion = \"9.9.9\"\n"),
            None
        );
        assert_eq!(sdk_version_from("[tool.ruff]\nversion = \"1\"\n"), None);
        assert_eq!(sdk_version_from("[project]\nname = \"chilux\"\n"), None);
    }
}
