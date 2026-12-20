- Check changes with `cargo xtask ci`: fmt check, clippy with `-D warnings`, and workspace tests.
- Read `docs/benchmarking.md` §4 before changing the release profile.
- Do not cite published benchmark numbers; reproduce them yourself.
- Write benchmark scenarios in `bench/matrix.tsv` as TSV, not YAML.
- Keep criterion's default features off; CI only needs terminal output.
- Install the toolchain with `rustup show`; do not repeat the version in CI.
- Project rules live in `.claude/rules/project/`; read them before changing
  documentation, benchmarks, CI or releases.
