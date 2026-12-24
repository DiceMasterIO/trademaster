#!/usr/bin/env bash
# Every crate tarball ships LICENSE and README, and no crate LICENSE drifts
# from the repository one.
set -euo pipefail
cd "$(dirname "$0")/../.."

for dir in crates/*/; do
  cmp LICENSE "${dir}LICENSE"
done

for crate in trademaster-domain trademaster-pg trademaster-risk trademaster-cli; do
  files=$(cargo package --list --locked --allow-dirty -p "$crate")
  for required in LICENSE README.md; do
    grep -qx "$required" <<<"$files" || {
      echo "$crate package lacks $required" >&2
      exit 1
    }
  done
  echo "$crate ships LICENSE and README.md"
done
