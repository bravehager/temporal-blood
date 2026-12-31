#!/bin/sh
# Checks what `temporal.runners.Forked` does with real processes, with
# a program of its own (tests/runners.blood):
#
# - Workflows, queries, validators and handlers trap, and workflows never end.
#   Only their own tasks fail, and the workflows beside them go on. They do too
#   once the program starts anew with their code put right.
# - A runner is killed or stopped, and so is the keeper that starts them.
# - SIGTERM stops the worker and all of its processes, and Ctrl-C as well.
# - SIGKILL ends the worker alone, and the others follow at once.
# - An activity crashes a worker in `with_restarts`, and the workflows beside it
#   aren't suspected.
# - With a thread before `Worker.run` the program gets an error.
#
# usage: tools/check-runners.sh [HOST:PORT]   # of a server; 127.0.0.1:7233 if left out
set -eu
cd "$(dirname -- "$0")/.."
export TEMPORAL_ADDRESS="${1:-127.0.0.1:7233}"
work=$(mktemp -d)
export TMPDIR="$work"
program="$work/temporal-runners"
log="$work/log"
trap 'pkill -9 -f "^$program" 2>/dev/null || true; rm -rf "$work"' EXIT
if [ -n "${RUNNERS_PROGRAM:-}" ]; then cp "$RUNNERS_PROGRAM" "$program"; else blood build temporal.tests.runners.main -o "$program"; fi

fail() { echo "check-runners: $1, in:" >&2; grep -v '^  #' "$log" >&2; exit 1; }
# Waits up to $1 seconds until the command that follows succeeds.
within() { n=$(($1 * 20)); shift; for _ in $(seq $n); do "$@" && return 0; sleep 0.05; done; return 1; }
has() { grep -q -- "$1" "$log"; }
hear() { within "$1" has "$2" || fail "no '$2'"; }
# The processes of the program that $1, `work` or so, says how to run. One that
# has ended but that nobody asked for counts too.
processes() { pgrep -f "^$program $1" || true; }
none_left() { [ -z "$(processes "$1")" ]; }
are_left() { [ "$(processes "$1" | wc -l)" = "$2" ]; }
# Some that start programs ignore SIGCHLD, and then so does the program.
begin() {
  : > "$log"
  if [ "$1" = work ]; then (trap '' CHLD; exec setsid "$program" "$1" "$2" 2>> "$log") & else setsid "$program" "$1" "$2" 2>> "$log" & fi
  worker=$!; hear 10 "Worker starting"
}
ended() { status=0; wait "$worker" || status=$?; }
# Waits for workflow $2 of queue $1, which has to end with $3.
ends() {
  timeout 30 "$program" wait "$1" "$2" 2> "$work/end" || fail "$2 didn't close"
  grep -q -- "$3" "$work/end" || { cat "$work/end" >&2; fail "$2 didn't end with $3"; }
}
child_of() { pgrep -P "$1" | head -1; }
queue="runners-$$"

echo "== Code traps in every place"
begin work "$queue"
all=$(processes work | wc -l)
# None but the worker has its connection to the server, or its other files.
for p in $(processes work); do
  [ "$p" = "$worker" ] || [ "$(ls -l "/proc/$p/fd" | grep -v ' [012] -> ' | grep -c -- '->' | tr -d ' ')" = "$(ls -l "/proc/$p/fd" | grep -v ' [012] -> ' | grep -c 'pipe:')" ] || fail "process $p has more than its pipes open"
done
timeout 60 "$program" check "$queue" 2>&1 | tee "$work/checks"
! grep -q FAIL "$work/checks" || fail "not all went well"
[ "$(grep -c '^ok' "$work/checks")" = 19 ] || fail "it didn't check everything"
[ "$(grep -c "temporal.workflow: steady is done" "$log")" = 5 ] || fail "a workflow logs once"
# A runner that ended a moment ago may not have its successor yet.
within 10 are_left work "$all" || fail "processes are missing or left over"

echo "== A runner is killed while it has nothing to do, and stopped"
for keeper in $(pgrep -P "$worker"); do kill -9 "$(child_of "$keeper")"; done
"$program" start "$queue" steady 3
ends "$queue" steady "did one, did two"
for keeper in $(pgrep -P "$worker"); do kill -STOP "$(child_of "$keeper")" 2>/dev/null || true; done
"$program" start "$queue-b" steady 1 "$queue"
"$program" start "$queue" risky 0
ends "$queue" risky "attempt 1"

for p in $(processes work); do kill -CONT "$p" 2>/dev/null || true; done

echo "== Keepers are killed, at last all of them"
kill -9 "$(child_of "$worker")"
"$program" start "$queue" Sum 1000
ends "$queue" Sum 1000
for keeper in $(pgrep -P "$worker"); do kill -9 "$keeper"; done
"$program" start "$queue-c" Sum 1000 "$queue"
"$program" start "$queue-d" Sum 1000 "$queue"
"$program" start "$queue-e" Sum 1000 "$queue"
ended
[ "$status" = 1 ] || fail "exit code $status without runners"
hear 1 "worker: all processes that start runners for workflow code are gone"
# One may be at the workflow that never ends, with nobody to end it but itself.
within 4 none_left work || fail "processes are left"

echo "== A new worker has the code put right, and stops at SIGTERM"
begin mend "$queue"
ends "$queue-d" Sum 1000
timeout 60 "$program" mended "$queue" 2>&1 | tee "$work/checks"
[ "$(grep -c '^ok' "$work/checks")" = 3 ] || fail "not all went well"
kill -TERM "$worker"; ended
[ "$status" = 0 ] || fail "exit code $status after SIGTERM"
within 2 none_left mend || fail "processes are left"

echo "== Ctrl-C, which a terminal sends to all of them"
begin work "$queue-int"
"$program" start "$queue-int" steady 2
sleep 0.3; kill -s INT -- "-$worker"; ended
[ "$status" = 0 ] || fail "exit code $status after SIGINT"
within 2 none_left work || fail "processes are left"
! grep -q "blood trap\|is gone\|wasn't run" "$log" || fail "a runner was lost"

echo "== SIGKILL, with a workflow that never ends, and a program that an activity left"
begin work "$queue-kill"
"$program" start "$queue-kill" leaving 20
ends "$queue-kill" leaving left
"$program" start "$queue-kill" spinning 3
sleep 0.5; kill -9 "$worker"; ended
within 1 none_left work || fail "processes are left"

echo "== An activity crashes the worker, twice, beside a workflow"
begin restarts "$queue-restarts"
"$program" start "$queue-restarts" steady 60
"$program" start "$queue-restarts" risky 2
ends "$queue-restarts" risky "attempt 3"
ends "$queue-restarts" steady "did one, did two"
! has "set aside" || fail "a workflow was suspected"
kill -TERM "$worker"; ended
[ "$status" = 0 ] || fail "exit code $status after SIGTERM"
within 2 none_left restarts || fail "processes are left"

echo "== The program has a thread before Worker.run"
status=0; timeout 20 "$program" late "$queue" 2> "$log" || status=$?
[ "$status" = 1 ] || fail "exit code $status"
grep "can't be done once it has threads" "$log" || fail "it wasn't refused"
