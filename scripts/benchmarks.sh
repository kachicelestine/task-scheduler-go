#!/usr/bin/env bash
# Runs the measurements in docs/benchmarks.md. Needs a PostgreSQL server;
# every run works in a fresh schema and drops it afterwards.
#
#   DATABASE_URL=postgres://user:pass@host:5432/db?sslmode=disable scripts/benchmarks.sh
#
# On the database host, also set PGDATA to the server's data directory to
# measure how many synchronous writes per second its disk makes: the cost of
# a WAL flush, which is what bounds the durable runs.
set -euo pipefail
: "${DATABASE_URL:?set DATABASE_URL to a PostgreSQL server}"
cd "$(dirname "$0")/.."
bin=$(mktemp -d)/loadtest
go build -o "$bin" ./cmd/loadtest
repeat=${REPEAT:-3}

# Durable runs use the server's settings. Non-durable runs turn off
# synchronous_commit for the benchmark's own sessions only: commits stop
# waiting for the WAL flush, which takes the disk out of the measurement.
sep='?'; case "$DATABASE_URL" in *\?*) sep='&' ;; esac
durable=$DATABASE_URL
nondurable="$DATABASE_URL${sep}synchronous_commit=off"

run() { echo "\$ loadtest $*" | sed 's/-dsn [^ ]*//'; "$bin" -repeat "$repeat" "$@"; echo; }

if [ -n "${PGDATA:-}" ]; then
  # Like the WAL: 8 kB writes over a preallocated file, each one synchronous.
  echo "## 0. Synchronous 8 kB writes per second on the database's disk"
  f="$PGDATA/benchmarks-dsync.tmp"
  dd if=/dev/zero of="$f" bs=8k count=2000 status=none && sync
  for _ in 1 2 3; do
    dd if=/dev/zero of="$f" bs=8k count=2000 oflag=dsync conv=notrunc 2>&1 |
      awk -F', ' 'END { split($3, s, " "); printf "2000 writes in %.2f s: %.0f per second\n", s[1], 2000 / s[1] }'
  done
  rm -f "$f"
  echo
fi

echo "## 1. Latency under a steady 100 tasks/s (4 workers x 4 slots, no-op tasks)"
for wake in true false; do
  run -dsn "$durable"    -wake=$wake -payload sleep:0 -tasks 1500 -workers 4 -rate 100
  run -dsn "$nondurable" -wake=$wake -payload sleep:0 -tasks 1500 -workers 4 -rate 100
done

echo "## 2. Throughput ceiling (no-op tasks, submitted as fast as possible)"
run -dsn "$durable"    -payload sleep:0 -tasks 2000 -workers 1,2,4,8
run -dsn "$nondurable" -payload sleep:0 -tasks 2000 -workers 1,2,4,8

echo "## 3. Scaling with real work (50 ms tasks, submitted as fast as possible)"
run -dsn "$durable"    -payload sleep:50 -tasks 2000 -workers 1,2,4,8
run -dsn "$nondurable" -payload sleep:50 -tasks 2000 -workers 1,2,4,8
