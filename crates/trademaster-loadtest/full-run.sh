#!/usr/bin/env bash
# Full measurement: pods 1/2/4/8, 3,000 players, fixed rates, up to 40,000 players,
# hot spots, and a chaos soak.
# Needs Docker, the image postgres:18, and an otherwise idle machine. See docs/load-testing.md.
#
#   full-run.sh             everything, about 100 minutes
#   full-run.sh pods|players|crowd|rates|hot|soak ...    only these parts
#
# OUT=<dir>          where results go (default: target/loadtest-results)
# REPEAT=3           repetitions of the 3,000-player runs
# PLAYERS=3000       players online in the players, rates, and soak parts
# CROWD="6000 10000 15000 20000 40000"   players online in the crowd part, one run each
# SOAK_SECS=2100     length of the soak
# FAULT_SECS=390     pause between two restarts of the database during the soak
# FORCE=1            measure although the machine is busy; the numbers will be wrong
#
# The load tool runs in a container next to the database, because Docker Desktop's port
# forwarding would otherwise dominate every latency.
set -euo pipefail
cd "$(dirname "$0")/../.."

OUT=${OUT:-$PWD/target/loadtest-results}
REPEAT=${REPEAT:-3}
PLAYERS=${PLAYERS:-3000}
CROWD=${CROWD:-6000 10000 15000 20000 40000}
SOAK_SECS=${SOAK_SECS:-2100}
FAULT_SECS=${FAULT_SECS:-390}
ID=tm-loadtest-$$
DB=$ID-db
LOAD=$ID-players
export DATABASE_URL=postgres://trademaster:trademaster_dev_password@$DB:5432/trademaster

busy=$(awk '{ print int($2) }' /proc/loadavg)
if ((busy > 20)) && [[ -z ${FORCE:-} ]]; then
  echo "5-minute load average is $busy. Wait for a quiet machine, or set FORCE=1." >&2
  exit 1
fi

mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
cargo build --release -p trademaster-loadtest --locked
cp "${CARGO_TARGET_DIR:-target}/release/trademaster-loadtest" "$OUT/trademaster-loadtest"

faults=
cleanup() {
  [[ -z $faults ]] || kill "$faults" 2>/dev/null || true
  docker rm -f "$LOAD" >/dev/null 2>&1 || true
  docker rm -fv "$DB" >/dev/null 2>&1 || true
  docker network rm "$ID" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker network create "$ID" >/dev/null
docker run -d --name "$DB" --network "$ID" --shm-size 1g -m 4g \
  -e POSTGRES_USER=trademaster -e POSTGRES_PASSWORD=trademaster_dev_password \
  postgres:18 -c shared_buffers=1GB -c effective_cache_size=3GB -c max_connections=300 \
  -c max_wal_size=4GB -c random_page_cost=1.1 -c fsync=on -c synchronous_commit=on \
  -c shared_preload_libraries=pg_stat_statements -c track_wal_io_timing=on >/dev/null
until docker exec "$DB" pg_isready -h 127.0.0.1 -U trademaster >/dev/null 2>&1; do sleep 1; done

failed=0
# run NAME ARGS...: one run, with its report in $OUT/NAME.txt and .json
run() {
  local name=$1
  shift
  # Work left over from the previous run would compete for the disk.
  docker exec "$DB" psql -qU trademaster -c CHECKPOINT
  sleep 5
  echo "== $name, load average of this machine $(cut -d' ' -f1-3 /proc/loadavg)" | tee "$OUT/$name.txt"
  if ! docker run --rm --init --name "$LOAD" --network "$ID" -e DATABASE_URL -v "$OUT:/out" \
    --entrypoint /out/trademaster-loadtest postgres:18 run --json "/out/$name.json" "$@" \
    >>"$OUT/$name.txt" 2>&1; then
    failed=1
    echo "FAILED"
  fi
  echo "load average afterwards $(cut -d' ' -f1-3 /proc/loadavg)" >>"$OUT/$name.txt"
  grep -E '^(call|all |audit|Error|  [0-9])|log flushes|waiting for the risk' "$OUT/$name.txt" | cut -c1-170 || true
}

pods() {
  for n in 1 2 4 8; do
    run "pods-$n" --players 1000 --pods "$n" --pool 16 --direct --think-ms 0:0 --secs 30 --warmup-secs 5
  done
}

players() {
  local common=(--players "$PLAYERS" --pods 4 --jobs --secs 60 --warmup-secs 45)
  for i in $(seq "$REPEAT"); do
    run "players-pooled-$i" "${common[@]}"
    run "players-direct-$i" "${common[@]}" --direct
    run "players-heavy-$i" "${common[@]}" --direct --think-ms 1000:3000
  done
}

rates() {
  for rate in 800 1200 1600 2000 2400; do
    run "rate-$rate" --players "$PLAYERS" --pods 4 --jobs --direct --rate "$rate" --secs 40 --warmup-secs 15
  done
}

# More players than a single database is meant for, to find out where it ends.
crowd() {
  for n in $CROWD; do
    run "crowd-$n" --players "$n" --pods 8 --jobs --direct --secs 60 --warmup-secs 45
  done
}

hot() {
  local common=(--players 300 --pods 4 --direct --secs 40 --warmup-secs 10)
  run hot-bid-one-listing "${common[@]}" --scenario hot-bid --think-ms 2000:5000
  run hot-pay-one-account "${common[@]}" --scenario pay-one --think-ms 5000:10000
  run hot-pay-one-account-max "${common[@]}" --scenario pay-one --think-ms 0:0
  run pay-anyone-max "${common[@]}" --scenario pay --think-ms 0:0
}

soak() {
  : >"$OUT/soak-database-faults.log"
  rm -f "$OUT/soak.csv"
  (
    # None after the measured time, so that the audit finds a database.
    fault() {
      ((SECONDS < SOAK_SECS)) || exit 0
      echo "$(date +%T) $1" >>"$OUT/soak-database-faults.log"
    }
    SECONDS=0
    while sleep "$FAULT_SECS"; do
      fault restart
      docker restart "$DB" >/dev/null
      sleep "$FAULT_SECS"
      fault SIGKILL
      docker kill "$DB" >/dev/null
      docker start "$DB" >/dev/null
    done
  ) &
  faults=$!
  run soak --players "$PLAYERS" --pods 4 --jobs --direct --secs "$SOAK_SECS" --warmup-secs 45 \
    --samples /out/soak.csv --chaos kill-pod=97 --chaos cut=151 --chaos terminate=211 \
    --chaos silence=307 --chaos rolling=397
  kill "$faults" 2>/dev/null || true
  faults=
}

if (($# == 0)); then
  set -- pods players crowd rates hot soak
fi
for part in "$@"; do
  case $part in
    pods | players | crowd | rates | hot | soak) "$part" ;;
    *)
      echo "unknown part: $part" >&2
      exit 2
      ;;
  esac
done
echo "results in $OUT"
exit "$failed"
