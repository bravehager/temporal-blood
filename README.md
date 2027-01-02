# temporal-blood

A [Temporal](https://temporal.io) server and SDK written in [Blood](https://github.com/anomalyco/blood), built for deterministic simulation testing.

The server runs inside your test. That puts everything around a workflow under the test's control: the clock, the network, the database, the workers and the order tasks arrive in. A test can crash a worker between charging a card and reporting it, and a seed repeats that exact run.

> [!WARNING]
> This is early, and the API will change. The server is for testing. Don't run production workflows on it.

- **Simulation.** Run your workflow through crashes, lost replies, late timers, and a time when the server or all workers are down, in virtual time.
- **A Temporal server.** It implements the workflow, activity, timer, signal and query parts of Temporal's API, in memory or on SQLite, called directly or over gRPC.
- **An SDK.** Workflows and activities are plain Blood functions. Workers and clients also run against a real Temporal server.
- **Checked against Temporal.** The server's histories are compared, event by event, with histories recorded from Temporal v1.33.0.

## Find a double charge

This workflow waits an hour, then charges an order:

```blood
@derive(temporal.ActivityDefinitions)
pub service Payments {
    fn charge(order: str, cents: u64) -> str;
}

@derive(temporal.WorkflowFunction)
pub fn checkout(order: str) -> str needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    temporal.Workflow.sleep(std.time.seconds(3600))?
    Payments.execute_charge(order, 500, close_timeouts: .StartToClose(std.time.seconds(10)))?
}
```

A property says what must hold whatever goes wrong. The test tries it on 1,000 cases, each with different faults:

```blood
/// Virtual time, a payment provider in memory, and the activity under test.
layer Shop = { temporal.testing.Simulated, Ledger.Memory, Payments.Live, Payments.Worker }

@derive(temporal.testing.Property)
fn charged_once(mut tape: std.Tape) needs { temporal.testing.PropertyCase } fails { temporal.Failure } {
    provide { Shop } {
        let _ = temporal.testing.simulate(mut tape, checkout_workflow, "order-1")?
        assert Ledger.charges("order-1") == 1
    }
}

test "an order is charged once" {
    provide { std.sys.Host, std.tasks.PoolTasks } { temporal.testing.check(charged_once_property) }
}
```

If `Payments.Live` charges every time it is called, `blood test` fails. It looks for the smallest case that goes wrong, and prints that one, abridged:

```text
3600.000s the worker ran charge, attempt 1, then crashed before reporting it
3611.000s the worker ran charge, attempt 2
assert failed: 2 != 1
Case 2 of 1000 fails, with seed 1. Above is the smallest found that fails too, in 599 tries. To run it alone:

    temporal.testing.check(charged_once_property, replay: "bt1_8_property_0_1_z2_1_z23_8000_z21")
```

Temporal runs an activity at least once, so the activity has to be idempotent. With that fixed, the test passes.

For a few runs, [a test with a seed](docs/TESTING.md#the-same-test-in-both-ways) is shorter:

```blood
test "an order is charged once" (seed: u64, mut tape: std.Tape) {
    provide { Shop } {
        let _ = temporal.testing.simulate(mut tape, checkout_workflow, "order-1")?
        assert Ledger.charges("order-1") == 1
    }
}
```

`blood test` runs that with 8 seeds, and with `--release --seeds 0:500` with 500.

Random faults can miss a rare case. [`each_fault`](docs/TESTING.md#try-every-single-fault) tries every single fault in every place instead, which takes a few dozen runs for a workflow like this. The full example is in [`simulate_tests.blood`](pkg/temporal/testing/simulate_tests.blood).

Temporal's own SDKs can mock an activity, skip time and replay a history. None of them injects faults or explores orderings for you:

| | Temporal's SDKs | temporal-blood |
|---|---|---|
| Skip timers | Yes, except Rust | Yes |
| Replay a recorded history | Yes | Yes |
| New code takes over an open run | Replay its history so far | Simulated, to its end |
| Worker crashes after an activity's side effect | Script it by hand | Simulated |
| Activity fails after its side effect | Script it by hand | Simulated |
| Worker answers after its task timed out | Script it by hand, where possible | Simulated |
| RPC and database failures | No | Simulated |
| Timers that fire late | No | Simulated |
| Temporal is down for a while, then recovers | No | Simulated |
| Many orderings, repeatable by seed | No | Yes |

The [survey](docs/survey/testing.md) has the details and sources. [`docs/TESTING.md`](docs/TESTING.md) covers the testing library and what it can't simulate yet.

## Run the server

```sh
blood build temporal.server.cmd.main -o build/temporal-blood-server
build/temporal-blood-server 7243                             # in memory
build/temporal-blood-server 7243 --db-filename temporal.db   # in an SQLite file
build/temporal-blood-server 7243 --namespace billing         # with another namespace
```

It speaks Temporal's gRPC API, so the `temporal` CLI can use it:

```sh
temporal workflow start --address 127.0.0.1:7243 --task-queue q --type hello -i '"x"'
```

So can Temporal's web UI, which is then at http://127.0.0.1:8080:

```sh
docker run --rm --network host -e TEMPORAL_ADDRESS=127.0.0.1:7243 temporalio/ui:2.61.0
```

[`docs/SUPPORT.md`](docs/SUPPORT.md) lists what works, and [`docs/COMPATIBILITY.md`](docs/COMPATIBILITY.md) which of Temporal's own samples and tests can be written with it.

## Use the SDK

An activity is a service, and a layer implements it. A test can provide a different layer.

```blood
@derive(temporal.ActivityDefinitions)
pub service Greetings {
    fn greet(name: str) -> str;
}

pub layer Greetings.Live: Greetings {
    fn greet(name: str) -> str { "Hello $name!" }
}

@derive(temporal.WorkflowFunction)
pub fn hello_world(name: str) -> str needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    Greetings.execute_greet(name, close_timeouts: .StartToClose(std.time.seconds(10)))?
}
```

The worker says what it runs, and a client starts it:

```blood
provide { temporal.Host, temporal.Client.Live(temporal.ClientOptions.load()?), Greetings.Live, Greetings.Worker } {
    temporal.Worker.new("hello-world")
        .register_workflow(hello_world_workflow)
        .register_activities(Greetings.activities())
        .run()?
}

provide { temporal.Host, temporal.Client.Live(temporal.ClientOptions.load()?) } {
    let said = temporal.Client.execute_workflow(hello_world_workflow, "Temporal", id: "hello-1", task_queue: "hello-world")?
}
```

A workflow can't read the clock or the network by accident: a Blood function lists the services it needs, and `hello_world` needs only `temporal.Workflow`.

Activities can declare typed failures and send heartbeats, and a workflow can have typed signal and query handlers that share its state. [`docs/DEFINITIONS.md`](docs/DEFINITIONS.md) shows each one.

The [samples](samples/README.md) are Temporal's own, ported with their tests and kept beside the originals.

### Run a worker

`hello_world` above is one of them. With a server on port 7233, such as `temporal server start-dev`, run its [worker](samples/hello_world/worker.blood) and then its [starter](samples/hello_world/starter.blood) from this repository:

```sh
blood run temporal.samples.hello_world.worker.main
blood run temporal.samples.hello_world.starter.main   # in another terminal
```

The starter prints `Hello Temporal!`. The worker logs that it started, and later whatever fails, with the run it happened in. [Logs](docs/DEFINITIONS.md#logs) shows how to log from your own code. Ctrl-C stops the worker once the tasks it has are done, and a second Ctrl-C at once.

Both connect to the server that `TEMPORAL_ADDRESS` and `TEMPORAL_NAMESPACE` name, as the other SDKs' samples do. [Clients](docs/DEFINITIONS.md#clients) has the details.

### Use it in your own project

[`template`](template) is a small project with a workflow, its test, a worker and a starter. Copy it, or copy the `deps`, `test_deps` and `grants` of its [`package.blood`](template/package.blood) into yours. Then fetch everything:

```sh
blood pkg lock
```

`package.lock` keeps the commit you got. `blood pkg update` moves to a newer one.

The `grants` are long because Blood asks you to approve what each package below ours may use, and ignores what we approve. In a workspace they go in `workspace.blood`. If you only need the SDK, leave out `temporal.testing` and the three grants that start with it.

## Development

You need Blood 0.0.30, which `workspace.blood` pins.

```sh
blood check
blood test --skip-tag live --skip-tag slow
```

Some tests need a Temporal server. This downloads the pinned one and starts it on port 7233:

```sh
tools/dev-server.sh &
blood test --tag live --skip-tag record
```

| Path | |
|---|---|
| [`template`](template) | A project that uses the SDK, to copy |
| [`pkg/temporal`](pkg/temporal) | The SDK |
| [`pkg/temporal/runners`](pkg/temporal/runners) | Runs workflow code in processes of its own, so that a trap doesn't end the worker. [Optional](docs/DEFINITIONS.md#when-a-worker-crashes) |
| [`pkg/temporal/server`](pkg/temporal/server) | The server, with its stores in memory in `persistence` and Temporal's records in `api` |
| [`pkg/temporal/server/sqlite`](pkg/temporal/server/sqlite) | The server's stores in an SQLite file |
| [`pkg/temporal/testing`](pkg/temporal/testing) | The testing library: run and simulate your workflows without a server |
| [`pkg/temporal/api`](pkg/temporal/api) | Types and client generated from Temporal's protos by `tools/gen-protos.sh` |
| [`pkg/google/protobuf`](pkg/google/protobuf) | Protobuf's own types, such as `google.protobuf.Timestamp`, generated the same way |
| [`cmd/server`](cmd/server) | The server as a program |
| [`harness/rust`](harness/rust) | Temporal's Rust SDK, run against the server in Docker to check it |
| [`samples`](samples) | Temporal's samples, ported |
| [`tests`](tests) | Our own tests of the server and SDK together: the simulator, and comparisons with Temporal's server and Rust SDK |
| [`benchmarks/testing`](benchmarks/testing) | How many random tests of a workflow finish in a minute, here and with Temporal's Python, Go and Rust SDKs |

- [Design](docs/DESIGN.md): how the server and the replay engine work
- [Services](docs/SERVICES.md): how the server is divided, as Temporal's is
- [Testing](docs/TESTING.md): simulating your workflows, and how we test ourselves
- [The programming model](docs/DEFINITIONS.md): how workflows and activities are written, registered and called
- [Support](docs/SUPPORT.md): what the server models, feature by feature
- [Bugs found in Temporal](docs/TEMPORAL_BUGS.md): what our simulator found in the real server
- [Bugs found in Blood](docs/BLOOD_BUGS.md): reports to file, and how we work around them

## License

[MIT](LICENSE). The vendored protos in `proto/` keep their own licenses ([API](proto/LICENSE-temporalio-api), [server](proto/LICENSE-temporalio-temporal)), and so do the histories in [`tests/fixtures/rust_core`](tests/fixtures/rust_core/LICENSE).
