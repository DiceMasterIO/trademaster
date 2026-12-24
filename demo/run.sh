#!/usr/bin/env bash
# Runs the demo on this machine: a page with a button for every chapter.
# Needs Docker with 5 GB of memory, the image postgres:18, and Rust. See docs/demo.md.
#
#   demo/run.sh                      3,000 simulated players on 4 game servers
#   demo/run.sh --players 500        any option of `trademaster-demo run --help`
set -euo pipefail
cd "$(dirname "$0")/.."
docker info >/dev/null || { echo "Docker is not running." >&2; exit 1; }
cargo build --release --locked -p trademaster-demo
exec "${CARGO_TARGET_DIR:-target}/release/trademaster-demo" run "$@"
