#!/bin/sh
# Checks that a project outside this workspace can use these packages: copies
# template/ to a new directory, where it fetches them with Git from a clone of
# HEAD, and checks, tests and builds it. Functions of its own around those of
# the packages show that public names are enough for such wrappers. If a Temporal server is on port 7233,
# it also runs the worker and the starter, which find it by name, and stops
# the worker with SIGTERM.
#
# usage: tools/check-template.sh
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd -P)
work=$(mktemp -d)
worker=
trap '[ -z "$worker" ] || kill "$worker" 2>/dev/null || true; rm -rf "$work"' EXIT

git init -q --bare "$work/temporal-blood.git"
git -C "$work/temporal-blood.git" fetch -q --depth 1 "file://$root" HEAD:refs/heads/main
mkdir "$work/hello"
cp "$root"/template/*.blood "$work/hello"
cd "$work/hello"
sed "s|https://github.com/bravehager/temporal-blood|file://$work/temporal-blood.git|" "$root/template/package.blood" > package.blood

cat > wrappers_tests.blood <<'BLOOD'
/// Functions that a user could write around those of the packages.
namespace hello.wrappers

@derive(temporal.WorkflowFunction)
pub fn twice(name: str) -> str needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled, temporal.ChildWorkflowStartError } {
    let first = as_child(hello.hello_world_workflow, name)?
    let second = hello.Greetings.execute_greet(name, close_timeouts: .StartToClose(std.time.seconds(10)))?
    "$first $second ${roll<u64>() < 6}"
}

fn as_child<I: std.Json, O: std.Json, H, W, R>(w: temporal.WorkflowDef<I, O, H, W, R>, input: I) -> O needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled, temporal.ChildWorkflowStartError } {
    let h: temporal.ChildWorkflowHandle<O, W> = temporal.Workflow.start_child_workflow(w, input)?
    h.result()?
}

fn roll<T: temporal.WorkflowRandomValue>() -> T needs { temporal.Workflow } { temporal.Workflow.random<T>() }

fn run_activity<I: std.Json, O: std.Json>(a: temporal.ActivityDef<I, O>, input: I) -> O needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    temporal.execute_activity(a, input, close_timeouts: .StartToClose(std.time.seconds(10)))?
}

fn start<I: std.Json, O, H: temporal.Opens, W, R>(w: temporal.WorkflowDef<I, O, H, W, R>, input: I) -> H needs { temporal.Client } fails { temporal.Error } {
    temporal.Client.start_workflow(w, input, id: "wrapped", task_queue: "wrapped")?
}

fn start_spread<I: temporal.Spread, O, H: temporal.Opens, W, R>(w: temporal.WorkflowDef<I, O, H, W, R>, inputs: I) -> H needs { temporal.Client } fails { temporal.Error } {
    temporal.Client.start_workflow_spread(w, inputs, id: "wrapped", task_queue: "wrapped")?
}

fn attribute<T: temporal.SearchAttributeValue>(w: temporal.WorkflowExecution, key: temporal.SearchAttributeKey<T>) -> Option<T> fails { temporal.Failure } { w.search_attributes().get(key)? }

fn worker() -> temporal.Worker<temporal.Registered<temporal.Registered<temporal.NoWorkflows, temporal.WorkflowDef<str, str, temporal.WorkflowHandle<str, hello.hello_world.Workflow>, hello.hello_world.Workflow, hello.hello_world.Workflow>>, temporal.WorkflowDef<str, str, temporal.WorkflowHandle<str, twice.Workflow>, twice.Workflow, twice.Workflow>>> {
    also(temporal.Worker.new("wrapped").register_workflow(hello.hello_world_workflow), twice_workflow).register_activities(hello.Greetings.activities())
}

fn also<W: temporal.WorkflowSet + temporal.Registrable, D: temporal.WorkflowSet + temporal.Registrable + Clone>(move w: temporal.Worker<W>, d: D) -> temporal.Worker<temporal.Registered<W, D>> { w.register_workflow(d) }

fn with_hello<I, O, H, W, R: temporal.WorkflowSet>(move d: temporal.WorkflowDef<I, O, H, W, R>) -> temporal.WorkflowDef<I, O, H, W, temporal.WithChild<R, temporal.WorkflowDef<str, str, temporal.WorkflowHandle<str, hello.hello_world.Workflow>, hello.hello_world.Workflow, hello.hello_world.Workflow>>> { d.with_child(hello.hello_world_workflow) }

/// A test helper for any workflow.
fn survives<I: std.Json, O: std.Json, H, W, R: temporal.WorkflowSet>(mut tape: std.Tape, d: temporal.WorkflowDef<I, O, H, W, R>, input: I) -> O
    needs { temporal.Activities, temporal.Activity, std.sys.Clock, std.sys.Clock.TestControl, std.sys.Random, std.sys.Stdio } fails { temporal.Failure } {
    temporal.testing.simulate(mut tape, d, input)?
}

fn survives_upgrade<I: std.Json, O: std.Json, H, W, R: temporal.WorkflowSet, J, X, V: temporal.WorkflowSet + Clone>(mut tape: std.Tape, old: temporal.WorkflowDef<I, O, H, W, R>, new: temporal.WorkflowDef<I, O, J, X, V>, input: I) -> O
    needs { temporal.Activities, temporal.Activity, std.sys.Clock, std.sys.Clock.TestControl, std.sys.Random, std.sys.Stdio } fails { temporal.Failure } {
    temporal.testing.simulate_upgrade(mut tape, old, new, input)?
}

fn survives_each_fault<I: std.Json, O: std.Json, H, W, R: temporal.WorkflowSet>(d: temporal.WorkflowDef<I, O, H, W, R>, input: I) -> O
    needs { temporal.Activities, temporal.Activity, std.sys.Clock, std.sys.Clock.TestControl, std.sys.Random, std.sys.Stdio } fails { temporal.Failure } {
    let faults = temporal.testing.each_fault()
    let last: Option<O> = .None
    while faults.next()? { last = .Some(faults.simulate(d, input)?) }
    last ?? { fail temporal.Failure.application("no run") }
}

fn with_client<I: std.Json, O, H: temporal.Opens, W, R: temporal.WorkflowSet>(mut tape: std.Tape, d: temporal.WorkflowDef<I, O, H, W, R>, input: I) -> H
    needs { temporal.Activities, temporal.Activity, temporal.testing.Recorder, std.sys.Clock, std.sys.Clock.TestControl, std.sys.Random, std.sys.Stdio } fails { temporal.Failure } {
    temporal.testing.simulate_with_client(mut tape, d, input, { _ => () })?
}

test "wrapped functions work" (seed: u64, mut tape: std.Tape) {
    provide { temporal.testing.Simulated, hello.Greetings.Live, hello.Greetings.Worker } {
        assert survives(mut tape, with_hello(twice_workflow.clone()), "Ann")? == said()
        assert survives_upgrade(mut tape, hello.hello_world_workflow, hello.hello_world_workflow, "Ann")? == "Hello Ann!"
        assert survives_each_fault(with_hello(twice_workflow.clone()), "Ann")? == said()
        let _ = with_client(mut tape, hello.hello_world_workflow, "Ann")?
    }
    let orders = temporal.testing.each_order()
    while orders.next() {
        provide { temporal.testing.AnyOrder, hello.Greetings.Live, hello.Greetings.Worker } {
            let h = start(twice_workflow, "Ann")?
            orders.finish(worker(), "wrapped")?
            assert h.result()? == said()
        }
    }
}

fn said() -> str { "Hello Ann! Hello Ann! false" }
BLOOD

export BLOOD_PKG_ALLOW_LOCAL=1 BLOOD_PKG_CACHE="${BLOOD_PKG_CACHE:-$work/cache}"
blood pkg lock
blood check
blood lint
blood test
blood build hello.worker.main -o worker
blood build hello.starter.main -o starter

if ! nc -z 127.0.0.1 7233; then
  echo "check-template: no Temporal server on 127.0.0.1:7233, so the worker and the starter were not run" >&2
  exit 0
fi
export TEMPORAL_ADDRESS=localhost:7233
./worker &
worker=$!
said=$(timeout 60 ./starter 2>&1)
echo "$said"
[ "$said" = "Hello Temporal!" ]
kill "$worker"
status=0; wait "$worker" || status=$?
worker=
echo "the worker ended with status $status"
[ "$status" = 0 ]
