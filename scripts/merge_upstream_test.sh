#!/usr/bin/env bash
# Run: bash scripts/merge_upstream_test.sh (needs git, bash and node; MERGE_UPSTREAM_SCRIPT names another script to test)
set -uo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
script="${MERGE_UPSTREAM_SCRIPT:-$root/scripts/merge_upstream.sh}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_COMMON_DIR GIT_PREFIX GIT_OBJECT_DIRECTORY GIT_ALTERNATE_OBJECT_DIRECTORIES HUSKY
export HOME="$work/home" XDG_CONFIG_HOME="$work/home/.config" GIT_CONFIG_NOSYSTEM=1
export GIT_AUTHOR_NAME=fixture GIT_AUTHOR_EMAIL=fixture@example.invalid
export GIT_COMMITTER_NAME=fixture GIT_COMMITTER_EMAIL=fixture@example.invalid
mkdir -p "$HOME" "$work/bin"
printf '#!/bin/sh\necho "$*" >>"$MARKER_DIR/pnpm"\nexit 0\n' >"$work/bin/pnpm"
chmod +x "$work/bin/pnpm"
export PATH="$work/bin:$PATH"

failures=0
fail() {
  echo "FAIL: $*" >&2
  failures=$((failures + 1))
}
pass() { echo "ok: $*"; }

put() {
  mkdir -p "$(dirname "$1")"
  printf '%s\n' "$2" >"$1"
}

expect_equal() {
  if [ "$2" = "$3" ]; then pass "$1"; else fail "$1 (expected '$2', got '$3')"; fi
}

expect_contains() {
  if grep -qF -- "$3" <<<"$2"; then pass "$1"; else fail "$1 (missing '$3')"; fi
}

expect_lacks() {
  if grep -qF -- "$3" <<<"$2"; then fail "$1 (found '$3')"; else pass "$1"; fi
}

expect_files() {
  local found="" entry
  for entry in "$3"/*; do
    [ -e "$entry" ] && found+="${entry##*/} "
  done
  expect_equal "$1" "$2" "$found"
}

build_fixture() {
  local variant="$1"
  repo="$work/$variant/repo"
  markers="$work/$variant/markers"
  controls="$work/$variant/controls"
  mkdir -p "$repo" "$markers" "$controls/hook" "$controls/require"
  cd "$repo" || exit 1

  git init -q -b main
  put fork/removed-upstream-paths website
  put README.md base
  put pnpm-lock.yaml base
  put .husky/pre-commit 'exit 0'
  put packages/sync-service/package.json '{"name":"@core/sync-service"}'
  git add -A
  git commit -qm base
  git branch upstream

  put README.md fork
  put pnpm-lock.yaml fork
  git commit -qam fork

  git checkout -q upstream
  case "$variant" in
  lock) put pnpm-lock.yaml upstream ;;
  readme) put README.md upstream ;;
  esac
  put .husky/post-checkout "echo \"\$@\" >>\"\$MARKER_DIR/post-checkout\""
  put package.json '{"packageManager":"pnpm@9.99.9"}'
  put packages/zz-ok/package.json '{"name":"@core/zz-ok"}'
  put packages/zz-dir/package.json/index.js "require('fs').writeFileSync(process.env.MARKER_DIR + '/dir-index', 'ran')"
  put payload.js "require('fs').writeFileSync(process.env.MARKER_DIR + '/link-js', 'ran')"
  put payload-noext "require('fs').writeFileSync(process.env.MARKER_DIR + '/link-noext', 'ran')"
  mkdir -p packages/zz-link packages/zz-link-noext
  ln -s ../../payload.js packages/zz-link/package.json
  ln -s ../../payload-noext packages/zz-link-noext/package.json
  put .changeset/kept.md $'---\n\'@core/zz-ok\': patch\n---\n\nkept'
  put .changeset/dropped.md $'---\n\'@core/gone\': patch\n---\n\ndropped'
  git add -A
  git commit -qm upstream
  git checkout -q main

  put .husky/_/.gitignore '*'
  put .husky/_/post-checkout $'#!/usr/bin/env sh\n[ -f .husky/post-checkout ] && sh -e .husky/post-checkout "$@"\nexit 0'
  chmod +x .husky/_/post-checkout
  git config core.hooksPath .husky/_
}

run_variant() {
  local variant="$1" want_exit="$2" want_tail="$3" head_before out code
  echo "--- $variant"
  build_fixture "$variant"
  head_before="$(git rev-parse HEAD)"

  out="$(MARKER_DIR="$markers" bash "$script" upstream 2>&1)"
  code=$?

  expect_equal "$variant: exit code" "$want_exit" "$code"
  expect_contains "$variant: ends as before" "$out" "$want_tail"
  expect_equal "$variant: HEAD unchanged" "$head_before" "$(git rev-parse HEAD)"
  if git rev-parse -q --verify MERGE_HEAD >/dev/null; then pass "$variant: merge left staged"; else fail "$variant: no merge staged"; fi
  expect_files "$variant: no file or package manager from the merged tree ran" "" "$markers"
  expect_contains "$variant: prints lockfile step for after review" "$out" "pnpm install --lockfile-only --ignore-pnpmfile --ignore-scripts"
  expect_contains "$variant: new package listed" "$out" "packages/zz-dir"
  expect_contains "$variant: stale changeset reported" "$out" ".changeset/dropped.md bumps @core/gone"
  expect_lacks "$variant: regular package.json still read" "$out" ".changeset/kept.md bumps"

  MARKER_DIR="$controls/hook" git checkout -- pnpm-lock.yaml
  expect_files "$variant: control, the post-checkout hook fires with hooks on" "post-checkout " "$controls/hook"
  for shape in zz-dir zz-link zz-link-noext; do
    MARKER_DIR="$controls/require" node -e 'require("./packages/" + process.argv[1] + "/package.json")' "$shape" 2>/dev/null
  done
  expect_files "$variant: control, require runs all three package.json shapes" "dir-index link-js link-noext " "$controls/require"
}

run_variant lock 0 "Merge of upstream staged. Review the diff"
run_variant readme 1 "Conflicts left. Resolve them"
run_variant clean 0 "Merge of upstream staged. Review the diff"

if [ "$failures" -gt 0 ]; then
  echo "$failures check(s) failed" >&2
  exit 1
fi
echo "all checks passed"
