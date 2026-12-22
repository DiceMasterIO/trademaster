#!/usr/bin/env bash
# Starts a transaction-mode PgBouncer on 127.0.0.1:6543 in front of the test
# database on 127.0.0.1:5439. Test credentials only.
set -euo pipefail
dir=$(mktemp -d)

cat >"$dir/userlist.txt" <<'USERS'
"trademaster" "trademaster_dev_password"
USERS

cat >"$dir/pgbouncer.ini" <<INI
[databases]
trademaster = host=127.0.0.1 port=5439 dbname=trademaster

[pgbouncer]
listen_addr = 127.0.0.1
listen_port = 6543
unix_socket_dir =
auth_type = scram-sha-256
auth_file = $dir/userlist.txt
pool_mode = transaction
default_pool_size = 20
max_client_conn = 500
; Session-level prepared statements must not be papered over by the pooler.
max_prepared_statements = 0
logfile = $dir/pgbouncer.log
pidfile = $dir/pgbouncer.pid
INI

pgbouncer -d "$dir/pgbouncer.ini"
for _ in $(seq 30); do
  if PGPASSWORD=trademaster_dev_password psql -h 127.0.0.1 -p 6543 -U trademaster -d trademaster -Atc 'select 1' >/dev/null 2>&1; then
    echo "pgbouncer is ready"
    exit 0
  fi
  sleep 1
done
cat "$dir/pgbouncer.log" >&2
exit 1
