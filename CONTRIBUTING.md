# Contributing

Thanks for taking the time to improve chilux. This document covers the local
workflow and the rules a change has to satisfy.

## Before you start

- Read `CLAUDE.md` and the project rules under `.claude/rules/project/`.
  Documentation, benchmarks, CI and releases have extra rules.
- Use the toolchain pinned in `rust-toolchain.toml`; `rustup show` installs it.
- For a non-trivial change, open an issue or a draft pull request first so the
  approach can be discussed before the code is written.

## Development loop

```bash
cargo xtask ci       # fmt --check, clippy -D warnings, workspace tests
cargo xtask fmt      # format in place
cargo xtask sdk      # build the server, then ruff, mypy and the Python SDK tests
```

`cargo xtask ci` is the same entry point GitHub Actions runs; a change is not
done until it passes locally. A change to `sdk/python` also needs
`cargo xtask sdk`. Add tests for new behavior, including the failure modes you
fixed.

## Style

- Code, comments, commit messages and tracked documents are English.
- Comments explain *why*; the code explains *what*. Do not carry internal
  planning labels (phase or milestone names) into tracked files.
- Keep individual files reasonably sized. When a file approaches roughly 600
  lines, prefer splitting it along a clear module boundary instead of growing it.
- Reuse existing helpers (`Db` methods, `Writer`, `Conn`) rather than adding a
  parallel path.

## Compatibility

The upstream Redis test subset (`tests/tcl/run.sh`) must stay green; see
[docs/compatibility.md](docs/compatibility.md) for the units it runs and the skip
list.

## Benchmarks and performance claims

- Reproduce numbers yourself; never cite published or third-party results.
- State the measurement method for every measured number and mark estimates as
  estimates.
- A run whose client CPU exceeds 80% of one core per client thread is void and
  must be reported as void.
- Read `docs/benchmarking.md` section 4 before changing the release profile.

## Documentation

- User-facing documentation lives in `docs/` and is written in English.
- `docs/decisions/` and `bench/results/` are local artifacts; they are ignored by
  git and must not be linked from tracked files.
- Update `CHANGELOG.md` and the workspace version together for a release.

## Commits and pull requests

- Keep commits focused. The workspace version in `Cargo.toml` is the single
  project version.
- Do not commit build output, benchmark results, editor state or secrets.
- Pull request descriptions should explain the behavior change, the tests run,
  and any benchmark data with its method.

## License

By contributing you agree that your contribution is licensed under the
Apache-2.0 license in `LICENSE`.
