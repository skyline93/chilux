---
name: chilux-release
description: Cut a chilux release: bump the workspace version, update the changelog, verify the tree and CI, create an annotated tag, push it and check the published artifacts. Use when preparing a versioned release or re-checking one.
---

# Release

## Preconditions

- `main` is clean and the only intended changes are the release changes.
- `docs/decisions/` and `bench/results/` are ignored and stay local.
- The remote exists and SSH works:

  ```bash
  git remote -v
  git ls-remote origin
  ```

## Steps

1. Bump the workspace version in `Cargo.toml` (`[workspace.package] version`);
   crates inherit it. Do not edit crate versions individually.

2. Update `CHANGELOG.md` under a new `## [X.Y.Z] - YYYY-MM-DD` heading, using
   Added/Changed/Fixed sections.

3. Run the full check and fix every failure:

   ```bash
   cargo xtask ci
   ```

4. Commit the release changes, then create an annotated tag:

   ```bash
   git tag -a vX.Y.Z -m "chilux vX.Y.Z"
   git tag -n1
   ```

5. Push the branch and the tag after verifying the remote:

   ```bash
   git push origin main
   git push origin vX.Y.Z
   ```

6. The tag push triggers `.github/workflows/release.yml`: it builds the static
   image, extracts the binary, packages `chilux-vX.Y.Z-x86_64-linux-musl.tar.gz`
   with `SHA256SUMS`, and creates the GitHub Release.

7. Verify the release: asset names, checksum file, and that the binary answers
   `PING` after extraction.

## Rules

- Never move or delete a published tag. If a release is wrong, publish a new
  patch version.
- Do not tag a commit that has not passed `cargo xtask ci`.
- Development notes, benchmark results and local reports never enter the
  release commit.
- Commit messages end with `Co-Authored-By: Claude Code
  <noreply@anthropic.com>`; PR bodies end with the Claude Code attribution line.
