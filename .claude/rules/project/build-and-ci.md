# Build, test, and CI

- Run `cargo xtask ci` before calling a change done. It runs the same format
  check, clippy (`-D warnings`) and workspace tests as GitHub Actions.
- Install the toolchain with `rustup show`; the version comes from
  `rust-toolchain.toml`. Never repeat a toolchain version in CI steps or
  scripts.
- Change the check sequence in `xtask/src/main.rs`, not in the workflow, so
  local runs and CI stay identical.
- Keep criterion's default features off; CI only needs terminal output.
- Write benchmark scenarios in `bench/matrix.tsv` as TSV, not YAML.
- Do not commit build output, benchmark results, editor state, or secrets.
