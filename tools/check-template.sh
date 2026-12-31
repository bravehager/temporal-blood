#!/bin/sh
# Checks that a project outside this workspace can use these packages: copies
# template/ to a new directory, where it fetches them with Git from a clone of
# HEAD, and checks, tests and builds it. Functions of its own around those of
# the packages show that public names are enough for such wrappers. If a Temporal server is on port 7233,
# it also runs the worker and the starter, which find it by name, and stops
# the worker with SIGTERM. That worker runs its workflows with `temporal.runners`,
# which only a project that adds the package has to allow anything for.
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

fn start_any<I, O, H: temporal.Opens, W, R, N: temporal.Arguments<I>>(w: temporal.WorkflowDef<I, O, H, W, R, N>, input: I) -> H needs { temporal.Client } fails { temporal.Error } {
    temporal.Client.start_workflow(w, input, id: "wrapped", task_queue: "wrapped")?
}

@derive(temporal.SearchAttributes)
pub struct Guest {
    guest: Option<str> = .None
    @temporal.SearchAttributes(name: "Visits") visits: Option<i64> = .None
}

@derive(temporal.WorkflowFunction)
pub fn visit(name: str) -> i64 needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    change<Guest> { before => Guest { guest: .Some(name.clone()), visits: .Some((before.visits ?? 0) + 1) } }?
    temporal.Workflow.sleep(std.time.seconds(1))?
    temporal.Workflow.search_attributes<Guest>()?.visits ?? 0
}

fn change<A: temporal.SearchAttributes>(f: A -> A) needs { temporal.Workflow } fails { temporal.Failure } { temporal.Workflow.upsert_search_attributes(f(temporal.Workflow.search_attributes<A>()?)) }

fn attributes<A: temporal.SearchAttributes>(w: temporal.WorkflowExecution) -> A fails { temporal.Failure } { w.search_attributes<A>()? }

fn start_with<I: std.Json, O, H: temporal.Opens, W, R, A: temporal.SearchAttributes>(w: temporal.WorkflowDef<I, O, H, W, R>, input: I, move fields: A) -> H needs { temporal.Client, temporal.Operator } fails { temporal.Error } {
    temporal.Client.add_search_attributes<A>()?
    temporal.Client.start_workflow(w, input, id: "wrapped", task_queue: "wrapped", search_attributes: fields)?
}

fn defining<A: temporal.SearchAttributes, I, O, H, W, R: temporal.WorkflowSet>(move d: temporal.WorkflowDef<I, O, H, W, R>, example: A) -> temporal.WorkflowDef<I, O, H, W, temporal.WithSearchAttributes<R>> { d.with_search_attributes(A.definitions()) }

fn worker() -> temporal.Worker<temporal.Registered<temporal.Registered<temporal.NoWorkflows, temporal.WorkflowDef<str, str, temporal.WorkflowHandle<str, hello.hello_world.Workflow>, hello.hello_world.Workflow, hello.hello_world.Workflow>>, temporal.WorkflowDef<str, str, temporal.WorkflowHandle<str, twice.Workflow>, twice.Workflow, twice.Workflow>>> {
    also(temporal.Worker.new("wrapped").register_workflow(hello.hello_world_workflow), twice_workflow).register_activities(hello.Greetings.activities())
}

fn also<W: temporal.WorkflowSet + temporal.Registrable, D: temporal.WorkflowSet + temporal.Registrable + Clone>(move w: temporal.Worker<W>, d: D) -> temporal.Worker<temporal.Registered<W, D>> { w.register_workflow(d) }

fn with_hello<I, O, H, W, R: temporal.WorkflowSet>(move d: temporal.WorkflowDef<I, O, H, W, R>) -> temporal.WorkflowDef<I, O, H, W, temporal.WithChild<R, temporal.WorkflowDef<str, str, temporal.WorkflowHandle<str, hello.hello_world.Workflow>, hello.hello_world.Workflow, hello.hello_world.Workflow>>> { d.with_child(hello.hello_world_workflow) }

fn rolled_out<I, O, H, W, R: temporal.WorkflowSet, J, X, V: temporal.WorkflowSet + Clone>(move old: temporal.WorkflowDef<I, O, H, W, R>, new: temporal.WorkflowDef<I, O, J, X, V>) -> temporal.WorkflowDef<I, O, H, W, temporal.Upgraded<R, V>> { old.upgraded_to(new, deploy: .Rolling) }

/// A test helper for any workflow.
fn survives<I: std.Json, O: std.Json, H, W, R: temporal.WorkflowSet>(mut tape: std.Tape, d: temporal.WorkflowDef<I, O, H, W, R>, input: I) -> O
    needs { temporal.Activities, temporal.Activity, std.sys.Clock, std.sys.Clock.TestControl, std.sys.Random, std.sys.Stdio } fails { temporal.Failure } {
    temporal.testing.simulate(mut tape, d, input)?
}

fn survives_each_fault<I: std.Json, O: std.Json, H, W, R: temporal.WorkflowSet>(d: temporal.WorkflowDef<I, O, H, W, R>, input: I) -> O
    needs { temporal.Activities, temporal.Activity, std.sys.Clock, std.sys.Clock.TestControl, std.sys.Random, std.sys.Stdio } fails { temporal.Failure } {
    let faults = temporal.testing.each_fault()
    let last: Option<O> = .None
    while faults.next()? { last = .Some(faults.simulate(d, input)?) }
    last ?? { fail temporal.Failure.application("no run") }
}

/// For any workflow, with a client that comes for the result at some time.
fn with_client<I: std.Json, O: std.Json, W, R: temporal.WorkflowSet + std.Portable>(mut tape: std.Tape, d: temporal.WorkflowDef<I, O, temporal.WorkflowHandle<O, W>, W, R>, input: I) -> O
    needs { temporal.testing.Simulation, temporal.Frontend, temporal.Activities, temporal.Activity, std.tasks.Tasks, std.sys.Clock, std.sys.Clock.TestControl, std.sys.Random, std.sys.Stdio } fails { temporal.Failure, temporal.Error, temporal.Canceled } {
    temporal.testing.simulate_with_client(mut tape, d, input, { h =>
        temporal.testing.sleep_up_to(std.time.seconds(5))?
        h.result()?
    })?
}

test "wrapped functions work" (seed: u64, mut tape: std.Tape) {
    provide { temporal.testing.Simulated, hello.Greetings.Live, hello.Greetings.Worker } {
        assert survives(mut tape, with_hello(twice_workflow.clone()), "Ann")? == said()
        assert survives_each_fault(with_hello(twice_workflow.clone()), "Ann")? == said()
        assert survives(mut tape, rolled_out(with_hello(twice_workflow.clone()), twice_workflow), "Ann")? == said()
        assert with_client(mut tape, hello.hello_world_workflow, "Ann")? == "Hello Ann!"
        assert survives(mut tape, defining(visit_workflow.clone(), Guest {}), "Ann")? == 1
    }
    let orders = temporal.testing.each_order()
    while orders.next() {
        provide { temporal.testing.AnyOrder, hello.Greetings.Live, hello.Greetings.Worker } {
            let h = start(twice_workflow, "Ann")?
            orders.finish(worker(), "wrapped")?
            assert h.result()? == said()
        }
    }
    let visits = temporal.testing.each_order()
    while visits.next() {
        provide { temporal.testing.AnyOrder } {
            let h = start_with(visit_workflow, "Ann", Guest { visits: .Some(4) })?
            visits.finish(temporal.Worker.new("wrapped").register_workflow(visit_workflow), "wrapped")?
            assert h.result()? == 5
            assert h.describe()?.search_attributes<Guest>()?.guest == .Some("Ann")
        }
    }
}

fn said() -> str { "Hello Ann! Hello Ann! false" }
BLOOD

# The two forms of a random test, just as docs/TESTING.md shows them.
{
  cat <<'BLOOD'
namespace hello.random_tests

@derive(temporal.ActivityDefinitions)
pub service Payments { fn charge(order: str, cents: u64) -> str; }

@derive(temporal.WorkflowFunction)
pub fn checkout(order: str) -> str needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    temporal.Workflow.sleep(std.time.seconds(3600))?
    Payments.execute_charge(order, 500, close_timeouts: .StartToClose(std.time.seconds(10)))?
}

pub service Ledger { fn add(order: str); fn charges(order: str) -> u64; }

pub layer Ledger.Memory: Ledger {
    let made: std.sync.Mutex<Vec<str>> = no_charges()
    fn add(order: str) { made.with { mut m => m.push(order.clone()) } }
    fn charges(order: str) -> u64 { made.with { m => m.count { o => o == order } } }
}

fn no_charges() -> std.sync.Mutex<Vec<str>> { std.sync.Mutex.new([]) }

pub layer Payments.Live: Payments needs { Ledger } {
    fn charge(order: str, cents: u64) -> str {
        if Ledger.charges(order) == 0 { Ledger.add(order) }
        "charged $order"
    }
}

BLOOD
  awk '/^### /{ on = /^### (The same test in both ways|More about `check`)$/ } on && /^```/{ code = $0 == "```blood"; next } on && code' "$root/docs/TESTING.md"
} > random_tests.blood
[ "$(grep -c '^test ' random_tests.blood)" = 3 ]

export BLOOD_PKG_ALLOW_LOCAL=1 BLOOD_PKG_CACHE="${BLOOD_PKG_CACHE:-$work/cache}"
blood pkg lock
blood check
blood lint
blood test
blood build hello.worker.main -o worker
blood build hello.starter.main -o starter

# The tests of the benchmark, which run each week in projects like this one.
mkdir "$work/bench"
sed '/^ *entry: /d' package.blood > "$work/bench.package"
for app in "$root"/benchmarks/testing/blood/*; do
  rm -f "$work"/bench/*.blood
  cp "$app"/*.blood "$work/bench"
  cp "$work/bench.package" "$work/bench/package.blood"
  (cd "$work/bench" && blood pkg lock && blood check)
done

# The worker again, with runners. They are in a package that calls C functions,
# and nobody has to allow that who doesn't use it.
cp package.blood without-runners
runners="Dep { name: \"temporal.runners\", source: .Git { url: \"file://$work/temporal-blood.git\", branch: \"main\", path: \"pkg/temporal/runners\" }, caps: [.Clock, .Env, .Fs, .Net, .Process, .Random, .Scheduler, .Stdio]"
add_runners() { awk -v dep="        $runners$1 }" '{ print } /^    deps: \[/ { print dep }' without-runners > package.blood; }
sed -i.bak 's/provide { temporal.Host,/provide { temporal.Host, temporal.runners.Forked,/' worker.blood
rm worker.blood.bak
add_runners ""
if said=$(blood pkg lock 2>&1) || ! echo "$said" | grep -q "'temporal.runners' requires allow_ffi: true"; then
  echo "check-template: it doesn't say that the runners need allow_ffi, but: $said" >&2
  exit 1
fi
add_runners ", allow_ffi: true"
blood pkg lock
blood check
blood build hello.worker.main -o worker

if ! nc -z 127.0.0.1 7233; then
  echo "check-template: no Temporal server on 127.0.0.1:7233, so the worker and the starter were not run" >&2
  exit 0
fi
export TEMPORAL_ADDRESS=localhost:7233
./worker &
worker=$!
# A keeper and its runner for each processor.
for _ in $(seq 100); do [ "$(pgrep -P "$worker" | wc -l)" -gt 0 ] && break; sleep 0.1; done
[ "$(pgrep -P "$worker" | wc -l)" -gt 0 ]
said=$(timeout 60 ./starter 2>&1)
echo "$said"
[ "$said" = "Hello Temporal!" ]
kill "$worker"
status=0; wait "$worker" || status=$?
worker=
echo "the worker ended with status $status"
[ "$status" = 0 ]
