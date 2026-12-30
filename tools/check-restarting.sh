#!/bin/sh
# Checks what a worker that starts itself again does after a crash, with a
# program of its own (tests/restarting.blood). One activity crashes the worker
# twice while another runs beside it, whose start-to-close timeout is 20
# seconds. Then: how both go on, that a signal stops worker and parent, and
# that no worker is left if the parent is killed.
#
# usage: tools/check-restarting.sh [HOST:PORT]   # of a server; 127.0.0.1:7233 if left out
set -eu
cd "$(dirname -- "$0")/.."
export TEMPORAL_ADDRESS="${1:-127.0.0.1:7233}"
work=$(mktemp -d)
export TMPDIR="$work"
parent=
trap '[ -z "$parent" ] || kill -9 "$parent" 2>/dev/null || true; rm -rf "$work"' EXIT
blood build temporal.tests.restarting.main -o "$work/restarting"
log="$work/log"

# Waits up to $1 seconds for a line with $2 in the log.
hear() {
  for _ in $(seq $(($1 * 10))); do ! grep -q -- "$2" "$log" || return 0; sleep 0.1; done
  echo "check-restarting: no '$2' in:" >&2; cat "$log" >&2; return 1
}
# A process that has ended may stay in the list until somebody asks for it.
running() { kill -0 "$1" 2>/dev/null && ! grep -q '^State:.Z' "/proc/$1/status"; }
worker_of() { sed -n 's/^worker: pid //p' "$log" | tail -1; }

queue="restarting-$$"
"$work/restarting" start "$queue" 2
: > "$log"; "$work/restarting" work "$queue" 2>> "$log" & parent=$!
began=$(date +%s%N)
timeout 60 "$work/restarting" wait "$queue" 2> "$work/ends"
took=$((($(date +%s%N) - began) / 1000000))
grep -v '^  #\|^backtrace' "$log"
cat "$work/ends"
echo "both closed after ${took} ms"
# Every crash used up an attempt of the activity beside it.
grep -q 'steady: "attempt 3"' "$work/ends"
grep -q 'risky: "attempt 3"' "$work/ends"
[ "$took" -lt 15000 ]
[ "$(grep -c '^parent: reported: activity steady' "$log")" = 2 ]

kill -TERM "$parent"
status=0; wait "$parent" || status=$?
parent=
[ "$status" = 0 ] && grep -q "worker: stopped" "$log"
echo "SIGTERM: the worker finished, and the parent gave its exit code, $status"

# What the worker writes after that is lost, as it goes through the parent.
queue="$queue-orphan"
"$work/restarting" start "$queue" 0
: > "$log"; "$work/restarting" work "$queue" 2>> "$log" & parent=$!
hear 10 "worker: steady beside, attempt 1"
worker=$(worker_of)
kill -9 "$parent"; wait "$parent" 2>/dev/null || true
parent=
for _ in $(seq 100); do running "$worker" || break; sleep 0.1; done
if running "$worker"; then echo "check-restarting: worker $worker still runs" >&2; kill -9 "$worker"; exit 1; fi
# The next worker only has the end of the workflow left to do.
"$work/restarting" work "$queue" 2>> "$log" & parent=$!
timeout 30 "$work/restarting" wait "$queue" 2> "$work/ends"
cat "$work/ends"
grep -q 'steady: "attempt 1"' "$work/ends"
kill -TERM "$parent"; wait "$parent" || true
parent=
echo "parent killed: the worker finished its activities and stopped by itself"
