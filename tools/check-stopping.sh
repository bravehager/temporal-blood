#!/bin/sh
# Checks what Ctrl-C and SIGTERM do to a worker with a long activity, with a
# program of its own (tests/stopping.blood). One signal lets the activity
# finish, a second ends the program at once, and a program that starts a task
# before its worker gets an error.
#
# usage: tools/check-stopping.sh [HOST:PORT]   # of a server; 127.0.0.1:7233 if left out
set -eu
cd "$(dirname -- "$0")/.."
export TEMPORAL_ADDRESS="${1:-127.0.0.1:7233}"
work=$(mktemp -d)
worker=
trap '[ -z "$worker" ] || kill -9 "$worker" 2>/dev/null || true; rm -rf "$work"' EXIT
blood build temporal.tests.stopping.main -o "$work/stopping"

# Runs the worker and sends it signals, a second apart, once its activity has
# begun. Leaves its exit status in $status, and how long it took to end after
# the last signal in $took.
stop_with() {
  "$work/stopping" 2> "$work/log" & worker=$!
  for _ in $(seq 100); do grep -q begun "$work/log" && break; sleep 0.1; done
  for signal in "$@"; do sleep 0.5; kill -s "$signal" "$worker"; done
  sent=$(date +%s%N)
  status=0; wait "$worker" || status=$?
  worker=
  took=$((($(date +%s%N) - sent) / 1000000))
  echo "$*: status $status after ${took} ms, having printed: $(tr '\n' ' ' < "$work/log")"
}

for signal in TERM INT; do
  stop_with $signal
  [ "$status" = 0 ] && grep -q "answered 1 activities, 0 errors" "$work/log"
done

stop_with INT TERM
[ "$status" = 143 ] && [ "$took" -lt 1000 ] && ! grep -q finished "$work/log"

# If it isn't refused it runs on, so it has a time limit.
status=0; timeout 60 "$work/stopping" early 2> "$work/log" || status=$?
cat "$work/log"
[ "$status" = 1 ] && grep -q "started tasks before Worker.run" "$work/log"
