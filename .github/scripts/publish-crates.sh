#!/usr/bin/env bash
# Publishes the Rust crates in dependency order. Safe to re-run: versions already
# on crates.io are skipped.
set -euo pipefail
cd "$(dirname "$0")/../.."

version=$(cargo metadata --no-deps --format-version 1 |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["packages"][0]["version"])')

# 0 if the sparse index lists the version, 1 if not; any other failure aborts.
in_index() {
  local crate=$1 body status
  body=$(mktemp)
  status=$(curl -sS -A trademaster-release -o "$body" -w '%{http_code}' \
    "https://index.crates.io/${crate:0:2}/${crate:2:2}/$crate")
  case $status in
    200) grep -qF "\"vers\":\"$version\"" "$body" ;;
    404) return 1 ;;
    *)
      echo "crates.io index returned HTTP $status for $crate" >&2
      exit 1
      ;;
  esac
}

wait_for_index() {
  for _ in $(seq 60); do
    if in_index "$1"; then return 0; fi
    sleep 5
  done
  echo "$1 $version did not appear in the crates.io index" >&2
  exit 1
}

for crate in trademaster-domain trademaster-pg trademaster-risk trademaster-cli; do
  if in_index "$crate"; then
    echo "$crate $version is already published, skipping"
  else
    cargo publish --locked -p "$crate"
  fi
  wait_for_index "$crate"
done
