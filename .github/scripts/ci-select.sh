#!/usr/bin/env bash
# Выбор затронутых пакетов для PR. На push/тегах всегда full=true (полный гейт).
# Результат пишется в $GITHUB_OUTPUT (или stdout, если GITHUB_OUTPUT не задан):
#   full=true|false, docs-only=true|false, affected=<через пробел имена пакетов>.
# Env: GITHUB_EVENT_NAME, BASE_SHA, HEAD_SHA (для pull_request); CI_CHANGED_FILES — только для теста скрипта.
set -euo pipefail
out="${GITHUB_OUTPUT:-/dev/stdout}"

if [ "${GITHUB_EVENT_NAME:-push}" != "pull_request" ]; then
  printf 'full=true\ndocs-only=false\naffected=\n' >> "$out"
  exit 0
fi

if [ -z "${CI_CHANGED_FILES+x}" ]; then
  base_sha="${BASE_SHA:?BASE_SHA is required on pull_request}"
  head_sha="${HEAD_SHA:?HEAD_SHA is required on pull_request}"
  if ! git cat-file -e "$base_sha^{commit}" 2>/dev/null; then
    git fetch --no-tags --depth=1 origin "$base_sha"
  fi
  CI_CHANGED_FILES="$(git diff --no-renames --name-only --diff-filter=ACMRD "$base_sha" "$head_sha")"
  export CI_CHANGED_FILES
fi

python3 - >> "$out" <<'PY'
import json, os, subprocess

files = [f for f in os.environ["CI_CHANGED_FILES"].splitlines() if f]
meta = json.loads(subprocess.check_output(
    ["cargo", "metadata", "--format-version", "1", "--no-deps", "--locked"], text=True))
root = meta["workspace_root"]
packages = {p["name"]: p for p in meta["packages"]}
dir_to_pkg = {}
for p in meta["packages"]:
    rel_dir = os.path.relpath(os.path.dirname(p["manifest_path"]), root)
    dir_to_pkg[rel_dir] = p["name"]

# Обратный граф внутренних зависимостей (нормальные, build и dev).
rev = {name: set() for name in packages}
for p in meta["packages"]:
    for d in p["dependencies"]:
        dep_name = None
        if d.get("path"):
            rel = os.path.relpath(
                os.path.realpath(d["path"]), os.path.realpath(root))
            dep_name = dir_to_pkg.get(rel)
        if dep_name is None and d["name"] in packages:
            dep_name = d["name"]
        if dep_name and dep_name != p["name"]:
            rev[dep_name].add(p["name"])

full = not files
touched = set()
for f in files:
    is_doc = (f == "README.md" or f.startswith("docs/") or f.endswith(".md")) \
        and not f.startswith(".github/")
    if is_doc:
        continue
    parts = f.split("/")
    if len(parts) < 3 or parts[0] != "crates" or parts[2] in ("Cargo.toml", "build.rs"):
        full = True
        break
    pkg = dir_to_pkg.get(f"{parts[0]}/{parts[1]}")
    if pkg is None:
        full = True
        break
    touched.add(pkg)

if full:
    print("full=true")
    print("docs-only=false")
    print("affected=")
else:
    affected = set(touched)
    queue = list(touched)
    while queue:
        cur = queue.pop()
        for nxt in rev.get(cur, ()):
            if nxt not in affected:
                affected.add(nxt)
                queue.append(nxt)
    print(f"full=false\ndocs-only={'true' if not affected else 'false'}")
    print("affected=" + " ".join(sorted(affected)))
PY
