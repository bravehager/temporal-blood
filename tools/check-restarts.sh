#!/bin/sh
# Checks what `temporal.with_restarts` does with real processes, with a program
# of its own (tests/restarts.blood), whose activities would only time out after
# a minute:
#
# - An activity crashes the worker twice. It and another beside it go on at once.
# - A workflow crashes the worker twice and is set aside. One beside it goes on.
# - The program starts anew with that workflow's code put right, and it closes.
# - An activity starts a program that uses `with_restarts` too, and its notes
#   aren't mixed up with the worker's. Only their owner can read them.
# - A signal stops worker and parent. If the parent is killed the worker
#   finishes what it has, and stops.
# - Without a place for its notes the program doesn't start, nor does a worker
#   with `run_until`, which makes none.
#
# usage: tools/check-restarts.sh [HOST:PORT]   # of a server; 127.0.0.1:7233 if left out
set -eu
cd "$(dirname -- "$0")/.."
export TEMPORAL_ADDRESS="${1:-127.0.0.1:7233}"
work=$(mktemp -d)
export TMPDIR="$work"
parent=
worker=
trap '[ -z "$parent" ] || kill -9 "$parent" 2>/dev/null || true; [ -z "$worker" ] || kill -9 "$worker" 2>/dev/null || true; rm -rf "$work"' EXIT
blood build temporal.tests.restarts.main -o "$work/restarts"
log="$work/log"

fail() { echo "check-restarts: $1, in:" >&2; cat "$log" >&2; exit 1; }
# Waits up to $1 seconds for $2 lines with $3 in the log.
hear() {
  for _ in $(seq $(($1 * 10))); do [ "$(grep -c -- "$3" "$log" || true)" -lt "$2" ] || return 0; sleep 0.1; done
  fail "no '$3' ($2 times)"
}
has() { grep -q -- "$1" "$log" || fail "no '$1'"; }
# A process that has ended may stay in the list until somebody asks for it.
running() { kill -0 "$1" 2>/dev/null && ! ps -o stat= -p "$1" | grep -q '^Z'; }
# Starts the program as $1, for queue $2.
begin() { : > "$log"; "$work/restarts" "$1" "$2" 2>> "$log" & parent=$!; }
# Tells it to stop, and checks that all went well.
finish() {
  kill -TERM "$parent"
  status=0; wait "$parent" || status=$?
  parent=
  [ "$status" = 0 ] || fail "exit code $status after SIGTERM"
  has "worker: stopped"
}
# Waits for workflow $2 of queue $1, which has to end with $3.
ends() {
  timeout 60 "$work/restarts" wait "$1" "$2" 2> "$work/end" || fail "$2 didn't close"
  grep -q -- "$3" "$work/end" || { cat "$work/end" >&2; fail "$2 didn't end with $3"; }
  cat "$work/end"
}
queue="restarts-$$"

echo "== An activity crashes the worker"
"$work/restarts" start "$queue" steadily
"$work/restarts" start "$queue" riskily 2
began=$(date +%s)
begin work "$queue"
# Every crash uses up an attempt of the activity beside it too.
ends "$queue" steadily '"attempt 3"'
ends "$queue" riskily '"attempt 3"'
[ $(($(date +%s) - began)) -lt 20 ] || fail "they took too long"
[ "$(grep -c 'is reported as failed.*activity_type=steady' "$log")" = 2 ] || fail "the activity beside it wasn't reported twice"

echo "== A workflow crashes the worker, twice"
"$work/restarts" start "$queue" innocent 12
"$work/restarts" start "$queue" doomed 9
hear 40 1 "so it is set aside\|They are set aside"
has "set aside.*workflow_id=$queue-doomed"
has "temporal workflow reset --event-id"
ends "$queue" innocent "ticked 12 times"
# The worker keeps its code from running again.
hear 40 1 "Not running a workflow that is set aside"
[ "$(grep -c "The worker crashed" "$log")" = 4 ] || fail "not four crashes in all"
finish

echo "== The program starts anew, with the workflow put right"
begin mend "$queue"
ends "$queue" doomed 9
echo "== An activity starts a program that has with_restarts too"
notes=$(find "$work" -name '*.notes')
"$work/restarts" start "$queue" nesting
ends "$queue" nesting "temporal-worker-.*notes"
! grep -q "$notes" "$work/end" || fail "it took the notes of the worker, $notes"
[ "$(find "$work" -name '*.notes' -perm 600)" = "$notes" ] || fail "others can read the notes"
finish
[ -z "$(ls "$work" | grep notes || true)" ] || fail "notes were left"

echo "== The parent is killed"
"$work/restarts" start "$queue-orphan" steadily
begin work "$queue-orphan"
hear 10 1 "worker: steady beside, attempt 1"
worker=$(sed -n 's/^worker: pid //p' "$log" | tail -1)
kill -9 "$parent"; wait "$parent" 2>/dev/null || true
parent=
for _ in $(seq 100); do running "$worker" || break; sleep 0.1; done
! running "$worker" || fail "worker $worker still runs"
worker=
# It had answered its activity, so the next has only the workflow to finish.
begin work "$queue-orphan"
ends "$queue-orphan" steadily '"attempt 1"'
finish

echo "== There is no place for the notes"
status=0; TMPDIR="$work/nowhere" timeout 20 "$work/restarts" work "$queue" 2> "$log" || status=$?
[ "$status" = 1 ] || fail "exit code $status"
has "with_restarts keeps notes in a file, and can't write $work/nowhere/"
grep "keeps notes" "$log"

echo "== The worker isn't started with Worker.run"
status=0; timeout 20 "$work/restarts" work run_until 2> "$log" || status=$?
[ "$status" = 1 ] || fail "exit code $status"
grep "must be started with Worker.run" "$log" || fail "it wasn't refused"
