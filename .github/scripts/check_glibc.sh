#!/usr/bin/env bash
# Usage: check_glibc.sh <binary> <floor>
# Fails if the binary links against a glibc symbol newer than <floor>.
set -euo pipefail
binary=$1
floor=$2

symbols=$(objdump -T "$binary")
highest=$(grep -o 'GLIBC_[0-9][0-9.]*' <<<"$symbols" | sed 's/^GLIBC_//' | sort -uV | tail -n 1)
if [[ -z $highest ]]; then
  echo "no glibc symbol versions found in $binary" >&2
  exit 1
fi
if [[ $(printf '%s\n%s\n' "$highest" "$floor" | sort -V | tail -n 1) != "$floor" ]]; then
  echo "$binary needs glibc $highest, above the supported floor $floor" >&2
  exit 1
fi
echo "$binary needs glibc $highest (floor $floor)"
