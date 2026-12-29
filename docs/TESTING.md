# Testing

`temporal.testing` runs workflows on our own server, inside the test. This page covers testing your workflows, then how we test the server and SDK.

## Run a workflow

`execute_locally` runs a workflow to completion on an in-memory server and returns its result. Timers cost no real time. The activities are whatever the test provides:

```blood
test "the workflow returns its activity's result" {
    provide { Greetings.Fake, Greetings.Worker, temporal.Activity.Live } {
        assert temporal.testing.execute_locally(hello_world_workflow, "Temporal")? == "Hello Temporal!"
    }
}
```

`Greetings.Worker` comes from `@derive(temporal.ActivityDefinitions)`. It hands activity tasks to whichever `Greetings` layer is provided. `temporal.Activity.Live` is what an activity asks for its attempt number and sends heartbeats through.

Two functions run a workflow while things go wrong. Start with `each_fault`, which is quick and always runs the same way. Then add `simulate`, for what takes several faults or a particular situation.

## Try every single fault

Most bugs in a workflow need only one thing to go wrong, at the wrong moment. `each_fault` runs the workflow once without a fault, then once for each fault in each place it could strike:

```blood
test "an order is charged once, whichever fault strikes" {
    let faults = temporal.testing.each_fault()
    while faults.next()? {
        provide { temporal.testing.Simulated, Ledger.Memory, Payments.Live, Payments.Worker } {
            let _ = faults.simulate(checkout_workflow, "order-1")?
            assert Ledger.charges("order-1") == 1
        }
    }
    assert faults.report().repeated("charge") > 0
}
```

If it passes, no single fault from the [list below](#the-faults) breaks the workflow. It leaves out database faults, which a workflow sees as failed calls, and it keeps tasks in order. If it fails, it prints the run without faults and the fault that broke it.

The last line checks the test itself: `charge` really did run twice in some run. `report()` counts that for each activity type.

Provide what the workflow uses inside the loop, so every run starts afresh. A workflow of five activities takes 83 runs, well under a second. A workflow twice as long takes about twice as many runs, each about twice as long.

## Simulate faults at random

`simulate` finds what takes several faults, or an unusual order of tasks:

```blood
test "an order is charged once" (seed: u64, mut tape: std.Tape) {
    provide { temporal.testing.Simulated, Ledger.Memory, Payments.Live, Payments.Worker } {
        let _ = temporal.testing.simulate(mut tape, checkout_workflow, "order-1")?
        assert Ledger.charges("order-1") == 1
    }
}
```

`blood test` runs the test for eight seeds, always the same ones, which is too few to rely on. Ask for more with `--seeds 0:500`. Faults stop after a while, so a correct workflow always finishes.

By default anything can go wrong: each seed picks a few of the faults and how often they strike. To test one situation in particular, list what goes wrong in it. The rest works as it should, though tasks still arrive in any order:

```blood
simulate(mut tape, checkout_workflow, "order-1", during: temporal.testing.Conditions {
    workers_fail: .Often,
    outage: std.time.seconds(600),
})?
```

| Setting | What happens | What it finds |
|---|---|---|
| `calls_fail` | Calls to the server fail, or succeed and lose their reply | Deadlines that are too tight |
| `workers_fail` | Workers crash, or answer after a timeout | Activities that aren't idempotent |
| `timers_late` | Timers and timeouts fire late | Deadlines that are too tight |
| `outage` | The server goes down once, for that long. No timer fires until it is back | Overdue timers, and finished work that couldn't be reported and runs again |

The first three are `.Never`, `.Sometimes` or `.Often`. How often exactly differs from seed to seed. Some situations to start from:

| Situation | `Conditions` |
|---|---|
| Nothing fails, for mistakes about order alone | `{}` |
| Temporal is struggling | `{ calls_fail: .Often, timers_late: .Often }` |
| Workers keep crashing | `{ workers_fail: .Often }` |
| Temporal is down for ten minutes | `{ outage: std.time.seconds(600) }` |

An outage starts at a different moment for each seed, and in some runs the workflow finishes before it would. Use a few hundred seeds.

`Simulated` provides the virtual clock, which your activities share, and `temporal.Activity.Live`. It also prints what happened when a run fails. To avoid repeating the list, name it: `layer Shop = { temporal.testing.Simulated, Ledger.Memory, ... }`.

### The faults

| Fault | What your code sees |
|---|---|
| A worker crashes before or after running an activity | The activity runs again, perhaps for a second time |
| A worker reports an activity after its timeout | The activity runs again, and the late result is dropped |
| A worker crashes or is slow during a workflow task | The workflow replays from its history |
| An RPC fails, or succeeds and loses the reply | Retries, some of them of calls that worked |
| A database call fails, or succeeds and reports failure | The same, inside the server |
| Timers fire late | More time has passed than the workflow asked for |
| Tasks wait in different partitions | Work starts in any order |

A run fails with `temporal.Failure` if the workflow fails, never finishes, or doesn't replay to the same history. Everything else is yours to assert.

Not simulated yet: signals and queries from a client, heartbeats sent while an activity runs (the next attempt gets them only if this one fails), several workflows in one run, terminating the workflow, and faults outside Temporal, such as your payment provider timing out. Put that last one in the layer the test provides.

## Which test to write

| To check | Use |
|---|---|
| An activity on its own | Provide its layer and call it |
| What a workflow does with a given activity result | `execute_locally` with a fake layer |
| What must hold when any one thing fails | `each_fault` |
| What must hold when several do, in any order | `simulate` |
| What must hold when Temporal is slow or down | `simulate` with `during` |
| That a code change still replays an old history | `temporal.replay(workflow, history)` |

## How we test the server and SDK

### Simulation

`sim.blood` runs 12 workflows at once on three workers, with a client that starts, signals and queries them and an operator that terminates them. It draws every choice from one tape, so `pkg/verify` can repeat a run and shrink a failure to the faults that matter.

The faults are layers that wrap the real ones, so the server knows nothing about them:

```blood
provide { Store.Memory, Store.Faulty, Chaos.Swarm, Dispatch.Chaos, Frontend.InProcess, Frontend.Faulty } { sim.run(..) }
```

We only inject what a real Temporal deployment can do. Otherwise the simulator would report bugs that can't happen.

Every run is checked for these:

- Every workflow finishes once the faults stop, with the result it would have had without them.
- Client calls succeed if retried, and never fail in a way a caller can't handle.
- History event IDs have no gaps, and there is exactly one close event.
- Timers never fire early, and activity retries wait out their backoff.
- An activity's result is recorded once, for the attempt that produced it.
- A signal the server acknowledged is applied exactly once.
- An attempt gets the last heartbeat details the server took, and can't report after missing a heartbeat.
- A query changes nothing, and its answer reflects every signal acknowledged before it.
- Replaying the history gives the same history.

Two tests check the checks. One requires a campaign to reach each rare situation at least once, such as a signal landing during a workflow task. The other plants bugs in the server (`pkg/server/bugs.blood`) and requires the simulation to catch every one.

```sh
blood test pkg/testing -k 'seeded runs' --seeds 0:250   # 2000 runs
```

### Storage

`Store.Memory` and `Store.Sqlite` run the same simulation from the same tape and must end byte for byte alike. A separate test runs `Store.Sqlite` on a simulated disk that loses power: acknowledged writes must survive, and a failed write must land whole or not at all.

### Conformance

The conformance tests check that our server writes the same histories as Temporal v1.33.0. Each scenario runs a workflow on both servers, one task at a time, and compares every field of every event. IDs, times and sizes are normalized first.

Temporal's histories are recorded in `pkg/testing/fixtures/conformance`, so the everyday test run needs no server. The `.pb` file is the recording and the `.txt` file shows it as text. A `.queries.txt` file has the answers to the scenario's queries. The scenarios are ordinary workflows (timers, parallel activities, signals, retries, races) and the ways they go wrong: retries running out, a failing worker, an invalid command, a termination while a worker holds the task, and a history longer than one page.

Temporal hands out tasks in no fixed order, so the replay follows the order in the recording. The question is whether our server can produce exactly the history Temporal did.

To record again after changing the pinned server or a scenario, start the server and review the `.txt` changes:

```sh
tools/dev-server.sh &
blood test pkg/testing --tag record --skip-tag docker
```

When a run against a real server differs, the test also saves the RPCs of both runs as text in `build/transcripts` and prints the paths.

### The Rust SDK

Our own SDK drives both servers in the tests above, so they can't show a mistake it makes with either one. `harness/rust` runs the same scenarios with Temporal's Rust SDK, whose core the Python, TypeScript, .NET and Ruby SDKs share. That gives two more comparisons:

- **The Rust SDK on both servers.** The histories must match in every field.
- **Our SDK and the Rust SDK, both on a real server.** Fields that only say which SDK wrote an event are left out: `sdk_fields` in `pkg/testing/rust_sdk.blood` lists them, with reasons. So is the failure of a failed workflow task, which our test driver writes.

The Rust SDK's histories are recorded in `pkg/testing/fixtures/rust_sdk`. The everyday test run compares them with our SDK's recordings, and replays them with our workflows.

The harness builds and runs in Docker, so you don't need Rust. It uses the `docker` on your `PATH`, or the program that `DOCKER` names. The first build downloads the image and crates, and later runs reuse them.

```sh
tools/dev-server.sh &
blood test pkg/testing --tag docker --skip-tag record   # compare the servers
tools/rust-harness.sh 7233 "$(date +%s)" build/rust     # just run it, against any server on this machine
```

To make a run repeatable, the harness turns off sticky queues, eager activities and heartbeats, and holds each poll back until our own test driver would have made it. On Linux its container uses the host's network, because our servers listen only on 127.0.0.1. Docker Desktop for Linux needs host networking turned on in its settings.

To record both sets of histories again, do ours first: the Rust SDK's follow the order ours ran activities in.

```sh
blood test pkg/testing --tag record --skip-tag docker
blood test pkg/testing --tag docker -k 'record the Rust SDK'
```

### Tags

| Tag | Needs |
|---|---|
| none | Nothing. Time is simulated |
| `live` | A Temporal server on port 7233; skipped without one |
| `docker` | Docker, and a Temporal server; skipped without them |
| `slow` | Nothing, but waits on the real clock |
| `record` | A Temporal server; rewrites the fixtures |
