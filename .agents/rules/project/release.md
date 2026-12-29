# Release and version control

- The workspace version in `Cargo.toml` is the single project version; crates
  inherit it. Bump the version and update `CHANGELOG.md` in the same change.
- Releases land on `main` and are marked with an annotated `vX.Y.Z` tag.
- Verify SSH access with `git ls-remote` before pushing branches or tags.
- Never force-push a branch or move a published tag.
- `docs/decisions/` and `bench/results/` are local artifacts and are never
  committed.
- End commit messages with `Co-Authored-By: Claude Code <noreply@anthropic.com>`
  and pull request descriptions with
  `🤖 Generated with [Claude Code](https://claude.com/claude-code)`.
