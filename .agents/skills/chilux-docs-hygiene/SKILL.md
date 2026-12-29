---
name: chilux-docs-hygiene
description: Check tracked files for development-process labels, unintended Chinese text, ignored development directories, broken relative links and README layout before a commit or a public release.
---

# Documentation hygiene

Run from the repository root. These checks complement `cargo xtask ci`; they
cover content that the compiler cannot see.

## 1. Development labels

Tracked files must not contain internal phase, milestone or target labels.

```bash
git ls-files -co --exclude-standard \
  | grep -vE '^docs/decisions/' \
  | xargs grep -nE '\b(M[0-9]+(\.[0-9]+)?|P[0-9]+)\b'
```

Expected output: none. Describe behavior instead of referring to a planning
label.

## 2. Language

Formal files are English. `README.zh-CN.md` is the only allowed Chinese
translation; `docs/decisions/` is ignored and not checked.

```bash
git ls-files -co --exclude-standard \
  | grep -vE '^(docs/decisions/|README\.zh-CN\.md$)' \
  | xargs rg -n '[\p{Han}]'
```

The only expected hit is the language-switcher line in `README.md`, which links
the English README to `README.zh-CN.md`. Any other hit is a finding. Use
ripgrep; BSD `grep -P` is not portable.

## 3. Ignored development directories

```bash
git check-ignore -v docs/decisions/ bench/results/
```

Both must match `.gitignore`. Also confirm neither appears in `git ls-files`.

## 4. README

- `README.md` follows the standard layout: overview, status, requirements,
  features, quick start, configuration, commands, observability, documentation,
  development, license.
- `README.md` and `README.zh-CN.md` link to each other at the top.
- Badge URL, repository links and license match the real repository.

## 5. Relative links

Check every relative Markdown link in tracked files, skipping fenced code
blocks and URL fragments:

```bash
python3 - <<'PY'
import pathlib, re, subprocess

files = subprocess.check_output(
    ["git", "ls-files", "-co", "--exclude-standard"], text=True
).splitlines()
for name in files:
    if not name.endswith(".md") or name.startswith("docs/decisions/"):
        continue
    text = pathlib.Path(name).read_text(errors="ignore")
    text = re.sub(r"```.*?```", "", text, flags=re.S)
    for target in re.findall(r"\]\(([^)\s]+)\)", text):
        if target.startswith(("http://", "https://", "mailto:", "#")):
            continue
        target = target.split("#", 1)[0]
        if target and not (pathlib.Path(name).parent / target).exists():
            print(f"{name}: missing {target}")
PY
```

Expected output: none.

## 6. Finish

Run `cargo xtask ci` after any file that is part of the build changes, and
report the checks that were run and their results.
