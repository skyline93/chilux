# Documentation and naming

- `docs/` holds formal, user-facing documentation. Write it in English and keep
  it consistent with the code.
- The default README is English. Localized translations (for example
  `README.zh-CN.md`) are allowed and must be linked from the top of both files.
- `docs/decisions/` holds development notes, measurements and reports. The
  directory is ignored by git and must not be linked from tracked files.
  Development notes go there, not next to the code.
- Code comments, commit messages, scripts and formal documents are English.
- Do not carry internal development labels (phase, milestone or target names)
  into tracked files. They mean nothing outside the planning notes; describe the
  behavior or the reason instead.
- Keep the README in the standard open-source layout: overview, status,
  requirements, features, quick start, configuration, documentation, license.
- The project name is `chilux`; crate, binary, metric and configuration names
  use the `chilux` prefix.
