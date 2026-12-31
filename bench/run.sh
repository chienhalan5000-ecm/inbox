#!/usr/bin/env bash
# Measures what the cleanup of processed_event costs the events that are handled meanwhile. After test/run.sh up, about 10 minutes:
#   BENCH=<name> bench/run.sh      writes bench/out/<date>-<name>-cleanup.bench and -idle.bench, rounds alternate
# Compare them with compare.sh in labs/ of infra. Format and rules: labs/README.md there. The folder must belong to user 10001.
set -euo pipefail
cd "$(dirname "$0")/.."
now() { TZ=Asia/Ho_Chi_Minh date "$1"; }
name=${BENCH:-$(now +%H%M%S)}
header="# $(now '+%F %T') Vietnam time, load average before the run: $(cut -d' ' -f1-3 /proc/loadavg)
lab: inbox-cleanup
cpu: $(sed -n 's/^model name[^:]*: //p' /proc/cpuinfo | sed -n 1p), $(nproc) threads
postgres: $(docker exec inbox-test-postgres-1 postgres --version | grep -oE '[0-9]+\.[0-9]+' | sed -n 1p), 1 GB memory limit"
docker exec -e BENCH_OUT="bench/out/$(now +%F)-$name" -e BENCH_HEADER="$header" inbox-test-go-1 \
  sh -c "mkdir -p bench/out && exec go test -run '^TestBenchCleanup$' -timeout 60m -v ."
