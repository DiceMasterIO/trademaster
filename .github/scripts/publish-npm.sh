#!/usr/bin/env bash
# Usage: publish-npm.sh <stagingDir> [--dry-run]
# Publishes the platform packages, waits until the registry serves them, then
# publishes the root package that depends on them. Safe to re-run.
# With --dry-run, only rehearses the publish of every unpublished package.
set -euo pipefail
case ${2-} in
  '') dry_run=false ;;
  --dry-run) dry_run=true ;;
  *)
    echo "unknown argument: $2" >&2
    exit 2
    ;;
esac
staging=$(cd "$1" && pwd)
cd "$(dirname "$0")/../.."
version=$(node -p 'require("./crates/trademaster-js/package.json").version')
platforms=(
  trademaster-linux-x64-gnu
  trademaster-linux-arm64-gnu
  trademaster-darwin-x64
  trademaster-darwin-arm64
  trademaster-win32-x64-msvc
)

# 0 if published, 1 if not; any registry error other than "not found" aborts.
published() {
  local out
  if out=$(npm view "$1@$version" version 2>&1); then
    [[ $out == "$version" ]]
  elif grep -q E404 <<<"$out"; then
    return 1
  else
    echo "$out" >&2
    exit 1
  fi
}

# The dist-tag is always explicit: npm would otherwise move `latest` to a
# prerelease or to a backport of an older release line.
dist_tag() {
  local out latest=''
  if [[ $version == *-* ]]; then
    echo next
    return
  fi
  if out=$(npm view trademaster dist-tags.latest 2>&1); then
    latest=$out
  elif ! grep -q E404 <<<"$out"; then
    echo "$out" >&2
    exit 1
  fi
  node -e '
    const [version, latest] = process.argv.slice(1);
    const parse = (v) => v.split("+")[0].split("-")[0].split(".").map(Number);
    const ours = parse(version);
    let newest = true;
    if (latest) {
      const theirs = parse(latest);
      const i = ours.findIndex((part, k) => part !== theirs[k]);
      newest = i < 0 || ours[i] > theirs[i];
    }
    console.log(newest ? "latest" : `v${ours[0]}-latest`);
  ' "$version" "$latest"
}
tag=$(dist_tag)
echo "publishing $version under dist-tag $tag"

publish() {
  local name=$1 dir=$2 mode=--provenance
  if $dry_run; then mode=--dry-run; fi
  if published "$name"; then
    echo "$name@$version is already published, skipping"
  else
    npm publish "$dir" --access public --tag "$tag" "$mode"
  fi
}

wait_for() {
  for _ in $(seq 60); do
    if published "$1"; then return 0; fi
    sleep 5
  done
  echo "$1@$version did not appear in the npm registry" >&2
  exit 1
}

for pkg in "${platforms[@]}"; do
  publish "$pkg" "$staging/$pkg"
done
if ! $dry_run; then
  for pkg in "${platforms[@]}"; do
    wait_for "$pkg"
  done
fi
publish trademaster ./crates/trademaster-js
