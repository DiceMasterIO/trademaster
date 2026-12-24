#!/usr/bin/env bash
# Records the film: one live run of every chapter, then the pictures from its log, timed by
# the voice. Needs what run.sh needs, and Chromium and ffmpeg. See docs/demo.md.
#
#   demo/record.sh                   run and render, about 45 minutes
#   demo/record.sh run               only the live run; prints the path of its log
#   demo/record.sh render LOG        only the film, from the log of an earlier run
#   demo/record.sh render LOG 08-01:08-10   only these spoken lines
#
# OUT=<dir>        where everything goes (default: demo/recordings)
# PLAYERS=3000     simulated players
# FPS=60           frames per second
# SCALE=2          2 draws 3840x2160 and makes a 1920x1080 version of it; 1 draws only 1920x1080
# DRAFT=1          render although a spoken sentence does not hold in this run
# FORCE=1          record although the machine is busy; stalls will be visible
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=${OUT:-demo/recordings}
SCRIPT=demo/voiceover/script.md
mkdir -p "$OUT"

build() {
  cargo build --release --locked -p trademaster-demo
  # A copy, so that building again does not disturb the recording.
  copy=$(mktemp -d)/trademaster-demo
  cp "${CARGO_TARGET_DIR:-target}/release/trademaster-demo" "$copy"
  trap 'rm -rf "$(dirname "$copy")"' EXIT
}

live() {
  local busy
  busy=$(awk '{ print int($2) }' /proc/loadavg 2>/dev/null || echo 0)
  if ((busy > 12)) && [[ -z ${FORCE:-} ]]; then
    echo "The 5-minute load average is $busy. Wait for a quiet machine, or set FORCE=1." >&2
    exit 1
  fi
  docker info >/dev/null || { echo "Docker is not running." >&2; exit 1; }
  LOG=$OUT/trademaster-run-$(date +%Y-%m-%d-%H%M).jsonl
  # A chapter that fails is reported and stays in the log. Act one of the film needs six
  # minutes of ordinary life behind it.
  "$copy" capture --players "${PLAYERS:-3000}" --living-secs 380 --out "$LOG" || echo "SOME CHAPTERS FAILED, see above" >&2
  echo "log: $LOG"
}

film() {
  local stamp
  stamp=$(basename "$LOG" .jsonl)
  stamp=${stamp#trademaster-run-}
  local scale=${SCALE:-2} name=$OUT/trademaster-film-$stamp${PART:+-${PART/:/-to-}}
  local master=$name.mp4
  ((scale == 1)) || master=$name-2160p.mp4
  "$copy" render --log "$LOG" --script "$SCRIPT" ${DRAFT:+--draft} --fps "${FPS:-60}" \
    --scale "$scale" ${PART:+--part "$PART"} --out "$master"
  if ((scale == 2)); then
    ffmpeg -y -loglevel error -i "$master" -vf scale=1920:1080:flags=lanczos \
      -c:v libx264 -preset medium -crf 16 -x264-params aq-mode=3:deblock=-1,-1 \
      -pix_fmt yuv420p -c:a copy -movflags +faststart "$name-1080p.mp4"
    echo "$name-1080p.mp4"
  fi
  # The log is the evidence behind the pictures.
  gzip -kf "$LOG"
}

case ${1:-all} in
  all) build; live; film ;;
  run) build; live ;;
  render)
    LOG=${2:?which log?}
    PART=${3:-}
    build
    film
    ;;
  *) sed -n '2,18p' "$0"; exit 2 ;;
esac
