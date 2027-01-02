# Testing

`temporal.testing` runs workflows on our own server, inside the test. That has two benefits:

- **A test can decide what goes wrong, and when.** It can lose a reply, stop a worker at any moment or change the order of tasks, and then repeat a failure exactly.
- **It is fast.** Nothing goes over a network and no time is spent waiting, so [thousands of random tests](#performance) take a second or so.

This page covers testing your workflows, then how we test the server and SDK.

## Run a workflow

`execute_locally` runs a workflow to completion on an in-memory server and returns its result. Timers cost no real time. The activities are whatever the test provides:

```blood
test "the workflow returns its activity's result" {
    provide { temporal.Worker.Live, Greetings.Fake, Greetings.Worker } {
        assert temporal.testing.execute_locally(hello_world_workflow, "Temporal")? == "Hello Temporal!"
    }
}
```

`Greetings.Worker` comes from `@derive(temporal.ActivityDefinitions)`. It hands activity tasks to whichever `Greetings` layer is provided. `temporal.Worker.Live` is what activities need beside them: it tells them their attempt number and takes their heartbeats. If a workflow calls an activity that nothing provides, the test fails at once.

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

To have all your workers go down for ten minutes in every place too, write `each_fault(workers_down: std.time.seconds(600))`. A workflow with a timeout or a deadline can then rightly end another way, so assert [what must hold however it ends](#when-the-workers-are-gone).

Provide what the workflow uses inside the loop, so every run starts afresh. A workflow of five activities in turn takes 142 runs, well under a second. A workflow twice as long takes about twice as many runs, each about twice as long.

## Simulate faults at random

`simulate` finds what takes several faults, or an unusual order of tasks. Faults stop after a while, so a correct workflow always finishes. There are two ways to run it many times.

### The same test in both ways

With `check`, the test is a function that takes a tape, a property:

```blood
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

```sh
blood test -k "an order is charged once"
```

With a seed, the test itself takes the tape:

```blood
test "an order is charged once, for each seed" (seed: u64, mut tape: std.Tape) {
    provide { Shop } {
        let _ = temporal.testing.simulate(mut tape, checkout_workflow, "order-1")?
        assert Ledger.charges("order-1") == 1
    }
}
```

```sh
blood test --release -k "for each seed" --seeds 0:500
```

| | `check` | With a seed |
|---|---|---|
| Best for | What must always hold | A quick random test, or a look at one seed |
| Cases | 1,000, or `cases: 10_000` | 8, or `--seeds 0:500` |
| Cases per second, `--release` | 15,000 | 480 |
| Cases per second, not optimized | 3,000 | 250 |
| Cores | All | One |
| A failure shows | The smallest case it finds, and what was wrong | The case as it was |
| To repeat it | `replay: "bt1_.."`, which it prints | `--seeds 57:1`, which it prints |
| To try new cases | `TEMPORAL_PROPERTY_SEED=5000` | `--seeds 5000:500` |

The speed is for this test, on a virtual machine with 4 cores at 2.1 GHz.

Take `check`, unless you want one quick random test or one exact seed.

### More about `check`

One property can have a quick test and a long one:

```blood
@tag("slow")
test "an order is charged once, in many cases" {
    provide { std.sys.Host, std.tasks.PoolTasks } { temporal.testing.check(charged_once_property, cases: 10_000) }
}
```

- **Input.** The tape gives a case its input too: `tape.pick(100)` is a number below 100, and `tape.vec(20) { mut t => .. }` a list of up to 20. Such a list gets shorter more easily than one from a loop up to `tape.pick(20)`.
- **What fails a case.** An `assert`, a failure that it raises, a trap, or taking more than 10 seconds. What a case uses goes in a `provide` of its own, so each starts afresh.
- **The smallest case.** `check` looks up to 10 seconds for a smaller case that fails too: with less input, fewer faults and round times. What it finds can still have a fault that isn't needed.
- **The same cases each time**, so a test doesn't fail one day and pass the next. `TEMPORAL_PROPERTY_SEED` sets the first seed. A job in CI can try new ones each time with `TEMPORAL_PROPERTY_SEED=$((GITHUB_RUN_NUMBER * 100000))`.
- **Time.** `blood test` stops a test after 30 seconds. For more cases than fit in that, add `--timeout 300`.
- **Other processes.** An `assert` that fails ends its process. So `check` runs the cases in a second one, which runs the same test from its start. Do nothing before `check` that mustn't happen twice.

### What goes wrong

By default anything can go wrong with Temporal and the workers. In half of the runs, each seed picks a few of the faults and how often they strike. In the other half only workers fail, but often, because many mistakes show only after several lost attempts in a row. To test one situation in particular, list what goes wrong in it. The rest works as it should, though tasks still arrive in any order:

```blood
simulate(mut tape, checkout_workflow, "order-1", during: temporal.testing.Conditions {
    workers_fail: .Often,
    server_down: std.time.seconds(600),
})?
```

| Setting | What happens | What it finds |
|---|---|---|
| `calls_fail` | Calls to the server fail, or succeed and lose their reply | Deadlines that are too tight |
| `workers_fail` | Workers crash, hang, shut down, or answer after a timeout | Activities that aren't idempotent, and ones that do harm when they run late |
| `activities_fail` | Activities fail, before they do anything or after their work ([below](#activities-that-fail)). Not by default | Missing or careless compensation, and activities that aren't idempotent |
| `timers_late` | Timers and timeouts fire late | Deadlines that are too tight |
| `server_down` | Temporal's server goes down once, for that long. No timer fires until it is back | Overdue timers, and finished work that couldn't be reported and runs again |
| `workers_down` | All your workers go down once, for that long. The server goes on: timers and timeouts fire, signals and updates arrive, and tasks wait | Timeouts that nobody handles, deadlines that pass while an activity waits, and signals that pile up |

The first four are `.Never`, `.Sometimes` or `.Often`. How often exactly differs from seed to seed. Some situations to start from:

| Situation | `Conditions` |
|---|---|
| Nothing fails, for mistakes about order alone | `{}` |
| Temporal is struggling | `{ calls_fail: .Often, timers_late: .Often }` |
| Workers keep crashing | `{ workers_fail: .Often }` |
| What the activities call is down, or loses its replies | `{ activities_fail: .Often }` |
| Temporal is down for ten minutes | `{ server_down: std.time.seconds(600) }` |
| A bad deploy, and nobody polls for ten minutes | `{ workers_down: std.time.seconds(600) }` |

Both start at a different moment for each seed, and in some runs the workflow finishes before they would. Use a few hundred seeds. Neither is part of "anything can go wrong", since how long they last decides what a workflow should do about it.

`Simulated` provides the virtual clock, which your activities share, and `temporal.Worker.Live`. It also prints what happened when a run fails, with what the workflow [logged](DEFINITIONS.md#logs). If your code traps, such as with an index out of bounds, the story ends with the line where it did. To avoid repeating the list, name it: `layer Shop = { temporal.testing.Simulated, Ledger.Memory, ... }`.

### Workers that keep histories

A worker [keeps the histories](DESIGN.md#kept-histories) of its runs between their tasks. In half of the runs of `simulate` the workers do too, each with a task queue of its own. They lose them when they crash, and the tape has them drop some. A task that waits in the queue of a worker that is gone goes to another after ten seconds, as on a real server, so a workflow with a short deadline can miss it.

In the other half they keep none, because kept histories make some mistakes rarer: a run's tasks then stay with one worker, also while a new version is rolled out. Pass `max_cached_workflows: 0` if your workers have that.

Each time a worker uses what it kept, `simulate` compares that with the server's history. If they differ, the run fails with `KeptHistoryDiffers`, which is a bug in this SDK or its test server. It also compares what the engine had read of the history with reading all of it again. `KeptReadingDiffers` is a bug in this SDK.

### Code that crashes its worker

A trap in your code ends the [worker's program](DEFINITIONS.md#when-a-worker-crashes), and it would end a test too. So raise `temporal.testing.crash()` where the trap would be, in a fake activity or in a workflow:

```blood
fn charge(order: str) -> str fails { temporal.Failure } {
    Ledger.charge(order)
    if temporal.Activity.info().attempt == 1 { fail temporal.testing.crash() }
    order
}
```

The worker crashes there, in `simulate` and in `each_fault`. If your worker runs in `temporal.with_restarts`, say so:

```blood
simulate(mut tape, checkout_workflow, "order-1", with_restarts: true)?
```

Then every task that a crash ends is reported as failed, those of the simulation's own crashes too. The next attempt starts after the backoff, and an activity without attempts left fails with `WorkerCrashed`. Without it, both happen only at the timeout.

A workflow that crashes the worker twice itself, or by a local activity, is set aside. A new version runs it again, so `broken_workflow.upgraded_to(checkout_workflow)` tests how it gets over a bad deploy. If no newer version comes, the simulation fails with `WorkflowSetAside`. The simulation's own crashes don't count. On a real worker they do, so a workflow can be set aside by chance there, which isn't simulated. Nor is the wait before the next worker, or that other activities on the same worker lose an attempt.

### Activities without a workflow

An activity that a client [starts by itself](DEFINITIONS.md#without-a-workflow) is tested in the same ways, with the same faults:

```blood
test "a card is charged once" (seed: u64, mut tape: std.Tape) {
    provide { Shop } {
        let _ = temporal.testing.simulate_activity(mut tape, Payments.activity_charge(), ("order-1", 500),
            close_timeouts: .StartToClose(std.time.seconds(10)), starts_again: true)?
        assert Ledger.charges("order-1") == 1
    }
}
```

| Function | What happens |
|---|---|
| `execute_activity_locally` | It runs to its end, with its retries. Nothing else goes wrong |
| `simulate_activity` | Anything goes wrong, or what `during` says |
| `each_fault().simulate_activity` | One fault at a time, in every place |
| `each_cancellation().simulate_activity` | It is canceled between two attempts, or as it asks for the first to the fourth time whether to stop. Like on a real worker, it hears of it only if it sends heartbeats |
| `each_termination().simulate_activity` | It is terminated between two attempts, or while a worker has it |

- With `starts_again`, the client starts it a second time with the same ID, as when it gets a message twice. While the activity is open, that does nothing. Once it is over, it runs again. This finds an activity that goes by its run and not by its ID.
- A client that gives up on an activity doesn't know whether it did its work. With a schedule-to-close timeout or a limited number of attempts, some runs fail although the card was charged, or is charged after that: an attempt that hung [goes on](#attempts-that-hang) at the end. Catch the failure and assert what must hold then.

[standalone_activities_tests.blood](../pkg/temporal/testing/standalone_activities_tests.blood) has an activity for each of these mistakes.

### When the workers are gone

Choose a time that is longer than the timeouts and deadlines you want to test. Then the workflow may rightly end in another way, or fail. Assert what must hold in each case:

```blood
let end = try simulate(mut tape, ship_or_cancel_workflow, "order-1", during: temporal.testing.Conditions {
    workers_down: std.time.seconds(600),
})
assert Shop.paid("order-1") == Shop.shipped("order-1")   // however it ended
if end is .Ok(how) { assert Shop.shipped("order-1") == (how == "shipped") }
```

What the workers held is lost, as in a crash, with every attempt that [hangs](#attempts-that-hang) there. An activity that had run but wasn't reported runs again, or hits its schedule-to-start timeout although it did its work. [workers_down_tests.blood](../pkg/temporal/testing/workers_down_tests.blood) has a workflow for each of these mistakes, and one that gets it right.

Two things aren't covered. Workers are all gone or all there, so you can't test what happens when only some are, such as those for activities. And they always go down as in a crash, while workers that are shut down cleanly first report the work they have finished. A single worker can shut down cleanly: see [the faults](#the-faults).

### The faults

| Fault | What your code sees |
|---|---|
| A worker crashes before or after running an activity | The activity runs again, perhaps for a second time |
| A worker reports an activity after its timeout | The activity runs again, and the late result is dropped |
| A worker begins an activity and [hangs](#attempts-that-hang) | The activity runs again, and later the first attempt does its work too, perhaps after the workflow has closed |
| A worker shuts down while an activity runs | `Activity.is_worker_shutdown()` and `is_canceled()` become true, at one of the first four times that it asks. If it stops, it runs again, with the heartbeat details that it left. A local activity that stops starts over, and those that wait to run beside it do so on the next worker. An activity that never asks notices nothing |
| An activity fails before it does anything, or after its work. `simulate` does this only if asked | The activity runs again after a backoff, or fails for good if it has no attempt left |
| A worker crashes or is slow during a workflow task | The workflow replays from its history. Local activities that have ended in that task run again |
| An RPC fails, or succeeds and loses the reply | Retries, some of them of calls that worked |
| The server restarts, and loses the updates no worker has accepted | The client sends the update again, with the same ID. One that was to start its workflow finds it started |
| A database call fails, or succeeds and reports failure | The same, inside the server |
| History can't reach matching, or the other way around, or the answer is lost | A task comes late, or times out although no worker had it |
| Timers fire late | More time has passed than the workflow asked for |
| Tasks wait in different partitions, or get there late | Work starts in any order |

[Nexus operations](#with-nexus-operations) get the same as activities, except that a worker that shuts down tells them nothing. Local activities ([DEFINITIONS.md](DEFINITIONS.md#local-activities)) get the first five faults too. When a worker is lost, all that it did in the workflow task it held is done again, not only the attempt that ran. So a local activity that isn't idempotent fails more of these tests than an ordinary one.

A run fails with `temporal.Failure` if the workflow fails, never finishes, or doesn't replay to the same history. Everything else is yours to assert.

A workflow that continues as new goes on in the simulation, in all the tests on this page. You get its last run's result. A signal or update that a client has to send again may have reached the run before, so expect it twice: Temporal knows a repeated one only within a run.

Not simulated yet: queries from a client, heartbeats sent while an activity runs (the next attempt gets them only if this one fails), and several workflows that a client starts.

### Activities that fail

An activity often fails because of what it calls. The payment provider is down, or it charges the card and its reply is lost. `each_fault` makes each attempt fail once in either way. `simulate` does so if the test asks:

```blood
test "an order that can't be shipped is refunded" (seed: u64, mut tape: std.Tape) {
    provide { temporal.testing.Simulated, Records.Memory, Store.Live, Store.Worker } {
        let _ = temporal.testing.simulate(mut tape, order_workflow, "tea", during: temporal.testing.Conditions { activities_fail: .Often })?
        assert Records.count("ship", "tea") + Records.count("refund", "tea") == 1
    }
}
```

This workflow gives shipping three attempts, and refunds the order if they all fail. One seed in five catches it, with this story:

```text
0.000s the worker ran charge, attempt 1
0.000s ship, attempt 1, failed before it did anything
1.000s ship, attempt 2, failed before it did anything
3.000s ship, attempt 3, did its work, then failed
3.000s ship isn't tried again
3.000s the worker ran refund, attempt 1
```

The order was shipped and refunded. A failed activity may have done its work, so the workflow has to recall the parcel before it refunds. The recall must also stop a parcel that hasn't left: with `workers_fail`, an attempt that [hung](#attempts-that-hang) can still ship it.

The failure is a retryable `temporal.Failure` whose `kind` is `temporal.testing.SIMULATED_FAILURE`. The simulation never raises the failures that an activity [declares](DEFINITIONS.md#failures), such as `CardDeclined`, since only the test knows when they make sense. Raise those in the layer the test provides. An activity that fails by itself keeps its own failure.

An activity with unlimited attempts, which is the default, always succeeds in the end. One with `maximum_attempts` or a schedule-to-close timeout can fail for good, and then the workflow may rightly fail too. Allow for that, but not for other failures, such as a workflow that is stuck:

```blood
let result = temporal.testing.simulate(mut tape, order_workflow, "tea", during: during) catch {
    temporal.Failure { activity: .Some(_), .. } => "failed",
    _ => ?,
}
```

Then assert what must hold either way. A crash can use up an activity's last attempt as well, so by default such a workflow needs this too. The workflow sees a timeout then. Only `activities_fail` finds one that undoes its work after a timeout and trusts every other failure.

Give a compensation unlimited attempts, or it can fail for good like the rest. And don't compensate in local activities: if the worker is lost before it answers the workflow task, all of them run again, and the one that failed may work this time. To find that, add `workers_fail: .Often`.

[failing_activities_tests.blood](../pkg/temporal/testing/failing_activities_tests.blood) has right and wrong workflows, and how many of 500 seeds catch each mistake.

### Attempts that hang

A worker can begin an attempt and stand still, because its machine is paused, say. The attempt times out, the next one runs, and the workflow goes on. Then the first attempt wakes up and does its work. Suppose an activity looks whether the order is charged, and charges it if not:

```text
0.000s the worker began take, attempt 1, and hung
11.000s the worker ran take, attempt 2, but is slow to report it
12.935s the worker ran give_back, attempt 1
18.388s take, attempt 1, went on and finished after the workflow closed
```

The order was refunded, so attempt 1 finds no charge and makes one. An idempotency key that the payment provider remembers prevents that. This is seed 263 of [hung_tests.blood](../pkg/temporal/testing/hung_tests.blood). About one seed in twenty finds the mistake there, so use a few hundred. `each_fault` always finds it.

In `simulate`, half of the attempts that hang outlast the workflow. The others go on within twice their timeout, or between any two steps after it. `each_fault` has each attempt hang until the workflow has closed. If the workflow leaves children behind, that is once they have closed too. Both return only when every attempt has gone on, so your asserts see what it did.

A crash of the worker ends the attempts of local activities that hang on it. Other attempts hang on machines of their own, and only go when [all your workers do](#when-the-workers-are-gone). They are lost then, and don't do their work later.

With `activities_fail`, an attempt can also fail once it goes on, before or after its work.

An attempt that hangs has its own number and start time in `Activity.info()`. If the workflow cancels it meanwhile, or closes before it times out, it isn't told: `Activity.is_canceled()` stays false, as on [a server without commands for workers](DEFINITIONS.md#without-heartbeats), which is Temporal's default. If yours has them, say so:

```blood
simulate(mut tape, checkout_workflow, "order-1", worker_commands: true)?
```

Half of the time, `Activity.is_canceled()` is then true from the start. The other half it stays false, since a command can be lost, and an attempt can hang after it last asked. So what your workflow does must be right either way.

An attempt hangs before its code begins, and then runs in one go. So two attempts never run at the same time, and these tests don't find an activity that looks, waits, and then acts on what it saw.

## Stop it at every moment

A terminated workflow does nothing more: no `catch`, no `defer`, no cleanup. So some things have to hold at every moment, not only at the end. `each_termination` runs the workflow once to its end, then once for each moment at which it could be terminated: between any two steps, and while a worker holds a task.

```blood
test "nothing ships unpaid, wherever it is terminated" {
    let terminations = temporal.testing.each_termination()
    while terminations.next()? {
        provide { temporal.testing.Simulated, Ledger.Memory, Shop.Live, Shop.Worker } {
            terminations.simulate(checkout_workflow, "order-1")?
            assert Ledger.shipped("order-1") <= Ledger.charged("order-1")
        }
    }
}
```

An activity that a worker holds at that moment still runs, as it would on a real worker.

Someone will often start the same workflow again afterwards. Add that inside the loop, with the same `Ledger`, to find a second charge:

```blood
let _ = temporal.testing.execute_locally(checkout_workflow, "order-1")?
assert Ledger.charged("order-1") == 1
```

In these tests an activity from the first run has finished before the second starts, which on a real worker it may not have.

`each_cancellation` asks the workflow to cancel instead, so it can clean up:

```blood
test "a canceled order is refunded, wherever the cancel comes" {
    let cancellations = temporal.testing.each_cancellation()
    while cancellations.next()? {
        provide { temporal.testing.Simulated, Ledger.Memory, Shop.Live, Shop.Worker } {
            let result = cancellations.simulate(checkout_workflow, "order-1") catch { temporal.Canceled { .. } => "canceled", _ => ? }
            if result == "canceled" { assert Ledger.charged("order-1") == Ledger.refunded("order-1") }
        }
    }
}
```

Nothing else goes wrong in either. A failing test prints the run that nothing stopped, then where each run was stopped. [stops_tests.blood](../pkg/temporal/testing/stops_tests.blood) has workflows that pass and ones that are caught.

## Reset it to every point

An operator can reset a workflow: it runs again from a point in its history, and what it did after that point it does twice. `each_reset` runs the workflow once to its end, then once for each workflow task: to its end, reset to where that task ended, and to its end again.

```blood
test "an order is charged once, wherever it is reset to" {
    let resets = temporal.testing.each_reset()
    while resets.next()? {
        provide { temporal.testing.Simulated, Ledger.Memory, Shop.Live, Shop.Worker } {
            assert resets.simulate(checkout_workflow, "order-1")? == "shipped"
            assert Ledger.charged("order-1") == 1
        }
    }
}
```

To check that a workflow can be terminated and then reset, write the same test with `each_termination_and_reset`. It terminates the workflow at each moment, as `each_termination` does, and resets it to its last workflow task. An activity that was running then runs again.

If the workflow continues as new, the points are those of all its runs. The runs after the one it is reset to are done again.

A reset takes back the results of local activities that came after the point, so those run again as well. If a test fails, it names them.

Signals that came after the point are sent to the new run again, as Temporal does by default. A request to cancel isn't. [resets_tests.blood](../pkg/temporal/testing/resets_tests.blood) has a shop that passes and one that charges twice.

## Change the code of open runs

Runs that are open when you deploy a change to a workflow go on with the new code ([DEFINITIONS.md](DEFINITIONS.md#changing-a-workflow)). `upgraded_to` says so in a test. Pass its result wherever a workflow goes:

```blood
test "an order is charged once, whatever goes wrong while the code changes" (seed: u64, mut tape: std.Tape) {
    provide { temporal.testing.Simulated, Ledger.Memory, Shop.Live, Shop.Worker } {
        let _ = temporal.testing.simulate(mut tape, checkout_v1_workflow.upgraded_to(checkout_workflow), "order-1")?
        assert Ledger.charged("order-1") == 1
    }
}
```

`simulate` rolls the new code out, as a Kubernetes `Deployment` does: for a while, old and new workers do tasks of the same run. [Another way to deploy it](#how-it-is-deployed) has to be said.

Keep a copy of the old function under another name for this, such as `checkout_v1`. The run always has the old one's workflow type. The simulation fails if the new code disagrees with the history, never finishes, or can't replay the whole run afterward.

### At every moment

`simulate` picks when the deploy begins at random. `each_upgrade` changes over at one moment, and tries them all: it runs the old code to its end, then runs it once for each moment at which all workers could get the new code, and always goes on to the end. Nothing else goes wrong:

```blood
test "an order is charged once, whenever the new code is deployed" {
    let upgrades = temporal.testing.each_upgrade()
    while upgrades.next()? {
        provide { temporal.testing.Simulated, Ledger.Memory, Shop.Live, Shop.Worker } {
            let _ = upgrades.simulate(checkout_v1_workflow.upgraded_to(checkout_workflow), "order-1")?
            assert Ledger.charged("order-1") == 1
        }
    }
}
```

The assert matters as much as the replay. This change moves the charge to the end, with a patch for each half:

```blood
if !temporal.Workflow.patched("no-early-charge") { let _ = Shop.execute_charge(order, quick())? }
temporal.Workflow.sleep(std.time.seconds(60))?
let shipped = Shop.execute_ship(order, quick())?
if temporal.Workflow.patched("late-charge") { let _ = Shop.execute_charge(order, quick())? }
```

A new run charges once, and every old history replays. But a run that was open has already charged. It gets false for the first patch, then comes to the second one live, gets true, and charges again. With the same ID in both places it gets false twice, and charges once.

### How it is deployed

| `deploy` | What happens to open runs | Choose it when |
|---|---|---|
| `.Rolling`, the default in `simulate` | For a while, each workflow task goes to an old worker or a new one. | You replace workers one after another, as a Kubernetes `Deployment` does, or you don't know. |
| `.AllAtOnce` | From one moment on, all of them go on with the new code. | You stop the old workers before you start the new ones, or your workers have versions and the workflow is `.AutoUpgrade`. |
| `.Rainbow` | They stay with the version they began on, and only new runs get the new one. | You keep old workers beside the new ones, and your workflows are `.Pinned`. |

```blood
checkout_v1_workflow.upgraded_to(checkout_workflow, deploy: .AllAtOnce)
```

In a rolling deploy, an old worker can get a run that a new one has worked on. If its code can't go on with that history, it fails the task, and the server gives it out again. After that, a worker only leaves the task to time out, as the Rust SDK does. Each time costs ten seconds unless you set another timeout, and more after the third attempt:

```text
0.000s version 2 is being deployed
0.000s the worker ran pay, attempt 1
60.000s the worker ran check, attempt 1
60.000s an old worker couldn't go on with the new code's history, so the task is tried again
60.000s an old worker couldn't go on with the new code's history, and leaves the task to time out
70.000s an old worker couldn't go on with the new code's history, and leaves the task to time out
80.000s the worker ran ship, attempt 1
```

This is normal, and doesn't fail the test. A workflow with a short deadline may miss it, though.

A change that is right all at once can be wrong here. Say the old code takes the full price first. The new code takes a deposit, and the rest once the order has shipped. It has no patch, as it fits every old history. But an old worker can take over a run that has paid only the deposit, and end it. With a patch around the change, the old worker can't.

### Rainbow deploys

In a [rainbow deployment](https://docs.temporal.io/production-deployment/worker-deployments/worker-versioning#deployment-systems), workers of several versions run side by side, and the server sends each run to its own version. That takes [worker versioning](DEFINITIONS.md#versions) with pinned workflows. On Kubernetes, Temporal's [Worker Controller](https://docs.temporal.io/production-deployment/worker-deployments/kubernetes-controller) does it for you.

A pinned run never meets other code, so a change needs no patch. In return, old workers have to stay until their version has [drained](https://docs.temporal.io/production-deployment/worker-deployments/worker-versioning/sunset-and-gc): no open run is pinned to it. The server looks every three minutes, and the simulation lets the workers go after that.

A run that never ends would keep its version for good. It can move when it [continues as new](https://docs.temporal.io/production-deployment/worker-deployments/worker-versioning/upgrade-on-continue-as-new), with `initial_versioning_behavior: .Some(.AutoUpgrade)`. Then old and new code only have to agree on the input that one run hands to the next.

`drains_within` says how long you keep old workers. The test fails if a run still needs them after that, and names it:

```blood
queue_v1_workflow.upgraded_to(queue_workflow, deploy: .Rainbow, drains_within: .Some(std.time.seconds(86_400)))
```

If that fails, have the workflow continue as new on the new version, or keep the old workers longer.

### Moving open runs

You may still have to move open runs by hand, for example off a version with a bug, with `temporal workflow update-options` or `WorkflowHandle.update_workflow_execution_options` ([DEFINITIONS.md](DEFINITIONS.md#versions)). Then a pinned run does meet other code. With `moves_open_runs`, somebody pins the open runs to the new version some time after it came:

```blood
checkout_v1_workflow.upgraded_to(checkout_workflow, deploy: .Rainbow, moves_open_runs: true)
```

This can happen between any two steps, while a worker holds a workflow task or runs an activity, and just before a worker closes the run. Children are moved each by itself. A change that `.Rainbow` lets pass without a patch fails here if a run has gone past it, and the story says when the run was moved:

```text
60.000s the worker ran ship, attempt 1
60.000s somebody moved the workflow from version 1 to version 2 just before the worker closed the run, after the worker ran ship, attempt 1
60.000s the simulation stopped with WorkflowTaskFailed: workflow issued ScheduleActivityTask(2, check) in workflow task 3, but history has ActivityTaskScheduled(2, ship)
```

A run that was moved stays on that version, and so do the runs that it continues as, even with `.AutoUpgrade`. So in a test with several deploys, set it for the later ones too.

### Mixing ways to deploy

If one deploy of a test is `.Rainbow`, all of them have to be. A workflow that is `.AutoUpgrade` moves with its next task, so test it with `.AllAtOnce`.

### Several versions

Deploys can follow one another, to go back or to go on to a third version:

```blood
checkout_v1_workflow.upgraded_to(checkout_workflow).upgraded_to(checkout_v1_workflow)
```

This one fails if a run has come to a patch before you go back, unless the deploys are `.Rainbow`. Take the code from before a patch only if no open run has its marker. Otherwise, keep the patch and add another that skips the step.

A change behind a patch takes three deploys:

| Deploy | Old code in the test | New code | Deploy when |
|---|---|---|---|
| Change | the code before | `if patched("id") { new } else { old }` | the test passes, and recorded histories replay |
| Deprecate | with `patched` | `deprecate_patch("id")`, then the new code | no open run began on the old code |
| Remove | with `deprecate_patch` | only the new code | no open run has the marker `patched` wrote |

A query replays a closed run, so if you query those, wait until they are gone too. A test of all the versions in a row shows what a run that outlives two of the deploys does.

`each_upgrade` takes one new version, for all workers at one moment. It refuses `.Rolling`, `.Rainbow` and several versions: for those, use `simulate`. If a mistake needs nothing but the deploys, turn the rest off with `during: temporal.testing.Conditions {}`, and it shows in more of the runs.

### What isn't covered

- Inputs and signals that you don't give it. Replay recorded histories of real runs as well, with `temporal.replay`.
- Changes to activities. All versions use the ones the test provides.
- Queries to a pinned run whose workers are gone, and moving one back or letting it upgrade by hand.
- A worker deployment with both pinned workflows and ones that upgrade.

`each_fault`, `each_termination`, `each_cancellation`, `each_reset` and `execute_locally` run one version, and refuse several. [upgrades_tests.blood](../pkg/temporal/testing/upgrades_tests.blood) has a test for each kind of change, and [deploys_tests.blood](../pkg/temporal/testing/deploys_tests.blood) one for each way to deploy it.

## With a client

A workflow with handlers needs a client. `simulate`, `each_fault`, `each_termination`, `each_cancellation`, `each_reset`, `each_upgrade` and `execute_locally` each have a form that takes one:

```blood
test "a plan can be changed after the third charge" {
    provide { temporal.testing.Simulated, Ledger.Memory, Bank.Live, Bank.Worker } {
        let end = temporal.testing.execute_locally_with_client(subscription_workflow, 4, { h =>
            temporal.testing.sleep(std.time.seconds(70 * 86_400))?
            assert h.charges()? == 3
            h.change("gold")?
            h.result()?
        })?
        assert end == "4 charges, ends on gold"
    }
}
```

This is client code as you'd write it anywhere. It runs beside the workflow, and what it returns is what the function returns. With the handle, it can signal the workflow, update it, query it, cancel it and wait for its result. `temporal.testing.sleep` lets time pass, which takes no real time. If the client returns first, the simulation goes on until the workflow has closed.

`execute_locally_with_client` makes a call once nothing else is ready. So after a `sleep`, the client sees all that was due by then. The `each_*` functions do the same, except for the one thing that goes wrong.

### When things are late

In `simulate_with_client` they often are. A client there looks until it sees what it waits for, as a real one would:

```blood
test "a plan can be changed after the third charge, whatever goes wrong" (seed: u64, mut tape: std.Tape) {
    provide { temporal.testing.Simulated, Ledger.Memory, Bank.Live, Bank.Worker } {
        let end = temporal.testing.simulate_with_client(mut tape, subscription_workflow, 4, { h =>
            while h.charges()? < 3 { temporal.testing.sleep(std.time.seconds(86_400))? }
            h.change("gold")?
            h.result()?
        })?
        assert end == "4 charges, ends on gold"
    }
}
```

The seed decides which of the things that are ready come before a call, such as the workflow's first task or the end of an activity. It doesn't decide when the client calls: that is at once. For a call that may come at any time, say so with `temporal.testing.sleep_up_to`. It waits up to so long, and the seed says how long:

```blood
temporal.testing.sleep_up_to(std.time.seconds(30 * 86_400))?
h.change("gold")?
```

Each look is a query, and each step takes time to simulate. In the `each_*` functions, every call is also one more place for something to go wrong. There, one `sleep` for long enough is better than a loop.

### What a call does

- One that fails on the way is made again, as a real client does. A real one gives up after ten tries or ten seconds, and this one doesn't.
- A query is answered as by Temporal's server: with the state after all that the workflow has been told, and also once it has closed. While the workflow's tasks keep failing, or no worker is there, Temporal refuses a query, and it drops an update if the task fails that has it. The simulated client then asks again.
- A signal that comes after the workflow has closed fails with `NotFound`. A test in which that can happen has to expect it. If `each_termination` or `each_cancellation` stopped the workflow, a late signal does nothing instead, since your client can't know of that. An update or `result()` still says what happened.
- `h.handle.send_update(..)` doesn't wait, so several updates can be open at once. Ask its handle for the `result()` later. If the server loses the update, it is sent again.
- A client can follow the workflow's history, with `temporal.Frontend.get_workflow_execution_history` and `wait_new_event`. It gets the events that there are at once, and each call with the token of the last answer waits for more, as on Temporal's server. That ends a wait after 20 seconds without events, and the client asks again. Here the wait goes on.
- `temporal.Client.execute_update_with_start_workflow` can start the workflow that you test, if it is the client's first call and has the same workflow ID. See [below](#when-an-update-starts-the-workflow).
- The client can't start a workflow in another way, and can't terminate, reset, describe or list workflows.

### When an update starts the workflow

If the client's first call is an update-with-start, that call starts the workflow. The workflow's input is the one in the call:

```blood
test "a client's update starts the workflow" {
    provide { Shop } {
        let end = temporal.testing.execute_locally_with_client(tab_workflow, temporal.NoValue {}, { h =>
            temporal.Client.execute_update_with_start_workflow(tab_workflow, temporal.NoValue {}, TabWorkflow.updates().buy, "tea", id: h.handle.workflow_id.clone(), task_queue: "shop", id_conflict_policy: .UseExisting)?
            h.close()?
            h.result()?
        })?
        assert end == "tea"
    }
}
```

The faults are those of the other calls. The answer can be lost, and the call is made again. The server can lose the update, and the workflow is there without it until the client asks again. In `simulate_with_client`, somebody else has started the workflow first in half of the runs. So `.Fail` can fail with `AlreadyExists`, as it can for a real client.

Once the workflow has closed, the same call starts it again. If the client returns without having started it, the test fails with a `temporal.Failure` of the kind `WorkflowNotStarted`.

[update_with_start_tests.blood](../pkg/temporal/testing/update_with_start_tests.blood) has more.

### What a client can't do here

The client is one sequence of calls. It works only inside the closure, and an activity can't use it. A function of your own that calls `temporal.testing.sleep` needs `temporal.testing.Simulation`. One that takes the client itself as a closure and passes it on doesn't compile, as Blood lets no closure that can fail through a second function here. Write such a client as a function, and call it in the closure: `{ h => follow(h)? }`.

[acting_client_tests.blood](../pkg/temporal/testing/acting_client_tests.blood) and [client_tests.blood](../pkg/temporal/testing/client_tests.blood) have more.

## With child workflows

Tell the test which code a child has, wherever you give it the workflow:

```blood
let checkout = checkout_workflow.with_child(charge_workflow).with_child(ship_workflow)
assert temporal.testing.execute_locally(checkout, "order-1")? == "shipped"
```

This works in every function on this page, and in the forms with a client: `simulate_with_client(mut tape, party_workflow.with_child(letter_workflow), ..)`. Add each kind of child once, however many of them run. A child with children of its own is `buy_workflow.with_child(pay_workflow)`. If you forget one, the test fails and says what to add. `each_order` takes a worker, so register the child, or its fake, there.

If the child's own work isn't what the test is about, give it a fake:

| Fake | The child |
|---|---|
| `charge_workflow.returning("paid")` | returns that |
| `charge_workflow.failing(ChargeError.CardDeclined { code: "expired" })` | fails with that, or with any `temporal.Failure` |
| `charge_workflow.hanging()` | never ends, unless it is canceled or terminated, or times out |

The first two take `after: std.time.seconds(60)`. For a child whose code is in another program: `ApprovalWorkflow.definition().returning(true)`. If the result depends on the input, write a small workflow for the test and give it the child's name: `lenient_charge_workflow.named("charge")`.

Everything that can go wrong for the workflow can go wrong for its children: their workers crash and go down too, and `each_fault` tries each fault in them as well. Starting a child, and hearing how it ended, can be late. `each_termination`, `each_cancellation` and `each_reset` do that to the workflow under test, at every moment of its children too. What happens to these then is what Temporal does: see `parent_close_policy` and `cancellation` in [DEFINITIONS.md](DEFINITIONS.md#child-workflows). A deploy can bring new code for the children too: name them on both workflows, or say `.with_child(charge_v1_workflow.upgraded_to(charge_workflow))`. A child that the new workflow doesn't name keeps its code.

A child that the workflow abandons goes on after it, and the simulation goes on until that has closed too, or only waits for something that never comes. So check what it did in the `Ledger`. One that goes on forever needs a fake: `hanging()`.

A child that is terminated along with its workflow stays terminated when the workflow is reset, and the workflow then sees it fail. So a workflow only passes `each_termination_and_reset` if it handles that, or if its children have `parent_close_policy: .Abandon`.

Three things aren't simulated. Nothing terminates or cancels a child alone: use `failing()` for how the workflow takes that. A crash only loses the task of one workflow, never those of a workflow and its child together, unless all workers go down (`workers_down`). And the test's worker polls every task queue that a child is started on, so a child with the wrong `task_queue` still runs.

The story of a failed run names the child in each line that is about one:

```
0.000s child deliver-tea (deliver) started
0.000s the workflow closed, and leaves deliver-tea (deliver)
60.000s the worker crashed before running ship, attempt 1 of workflow deliver-tea
```

[children_tests.blood](../pkg/temporal/testing/children_tests.blood) catches three mistakes: a retried parent that finds its child's ID taken, a parent that closes too early and takes a child with it, and a child's failure that skips a refund.

## With Nexus operations

Provide the layers that do the operations, as for activities. Whatever endpoint the workflow names leads to them, so a test makes no endpoint and registers nothing:

```blood
test "money is reserved once, whichever fault strikes" {
    let faults = temporal.testing.each_fault()
    while faults.next()? {
        provide { temporal.testing.Simulated, Book.Memory, Bank.Live, Bank.Worker } {
            assert faults.simulate(purchase_workflow.with_child(delivery_workflow), "tea")? == "delivered"
            assert Book.count("reserve tea") == 1
        }
    }
}
```

`temporal.testing.execute_locally` runs them too. There, provide `std.tasks.PoolTasks` beside `temporal.Worker.Live`, as each call is a task of its own. `Simulated` has it already.

A workflow that does an operation is added with `with_child`, like a child. To leave it out, write a second layer for the service whose operations just return something: `layer Bank.Fake: Bank { .. }`. An operation that fails raises its declared failure there, or `temporal.HandlerError`.

Handlers get the faults that activities get. A worker crashes before or after the handler has done its work, hangs, or answers when the server no longer waits. The handler fails before or after its work, if the test asks for that with `activities_fail`. The call to start the workflow fails or loses its reply, which the handler sees as a `temporal.Error`. The answer gets lost too. The server then makes the call again, with the same `Nexus.info().request_id`. So a handler has to do its work once however often it is called, as an activity does. `faults.report().repeated("Bank.reserve")` says in how many runs it was called more than once.

`each_termination`, `each_cancellation` and `each_reset` stop the workflow at each moment of its operations too. What becomes of an operation then is what Temporal does: see [DEFINITIONS.md](DEFINITIONS.md#nexus-operations). One that a workflow does goes on when its caller is terminated.

The story names each operation by its service:

```
0.000s the worker did Bank.reserve
0.000s the worker did Bank.deliver, then crashed before reporting it
0.000s workflow deliver-tea (delivery) started
10.000s the worker did Bank.deliver
3600.000s workflow deliver-tea completed
```

For `each_order`, register the service on the worker: `.register_nexus_service(Bank.nexus_service())`. Its calls then fall in every order with the rest. A client that starts an operation itself in a `WorkflowEnvironment` needs an endpoint: `temporal.testing.make_endpoint("bank", "q")?`.

The test's worker takes the calls of every endpoint, so an endpoint that leads nowhere isn't found. Make sure of that on a real server.

[nexus_tests.blood](../pkg/temporal/testing/nexus_tests.blood) catches a handler that reserves twice, a cancel after which nobody gives the money back, and a handler or workflow that the test forgot.

## With search attributes

A test's namespace defines no search attributes of its own. If the workflow sets some, say which there are, with the struct that the program uses:

```blood
temporal.testing.simulate(mut tape, order_workflow.with_search_attributes(OrderFields.definitions()), "tea")?
```

Without it, the test fails with a message that names the attribute. It works in every function on this page that takes a workflow, and in `temporal.testing.execute_locally`. Call it once for each struct. A workflow's children are in the same namespace.

A test with [`each_order`](#try-every-order-of-signals-and-updates) has a client of its own, and defines them as a program does:

```blood
provide { temporal.testing.WorkflowEnvironment, Desk.Live, Desk.Worker } {
    temporal.Client.add_search_attributes<OrderFields>()?
    ..
}
```

## Try every order of signals and updates

A workflow with handlers can fail because of when a signal arrives. `each_order` runs a test once for every order in which the client's calls, workflow tasks, activities and Nexus operations can fall:

```blood
test "no guest is lost" {
    let orders = temporal.testing.each_order()
    while orders.next() {
        provide { temporal.testing.WorkflowEnvironment, Desk.Live, Desk.Worker } {
            let w = temporal.Worker.new("q").register_workflow(party_workflow).register_activities(Desk.activities())
            let h = temporal.Client.start_workflow(party_workflow, true, id: "p", task_queue: "q")?
            orders.meanwhile(w)?      // the worker may do any number of tasks here
            h.invite("Cy")?
            orders.meanwhile(w)?
            h.close()?
            orders.finish(w, "p")?    // does the rest, then checks that it replays
            assert h.result()? == "<Cy>"
        }
    }
}
```

`WorkflowEnvironment` is a Temporal server in the test's process, a worker, and a clock that the test moves. The server has the namespace `default`, and never deletes a closed workflow for its age, however far the clock moves.

Send an update with `h.handle.send_update(..)`, which doesn't wait, and ask for its `outcome()` after `finish`. [update_orders_tests.blood](../tests/update_orders_tests.blood) crosses updates with signals, a cancel and a termination.

Local activities that run at once also end in every order, and calls come between them. With two invitations there are 56 orders. The number grows fast with each call and activity. Nothing fails here, and time moves only in `finish`, so timers don't fire between the calls. [handler_orders_tests.blood](../tests/handler_orders_tests.blood) has a workflow that forgets to wait for its handlers, and gives three different results.

## Performance

### Random tests

How many random tests of one workflow finish in a minute, on a machine with 4 cores?

| | Server | Tests a minute |
|---|---|---|
| Python | Temporal's dev server | 2,100 |
| Go | Temporal's dev server | 2,900 |
| Rust | Temporal's dev server | 3,100 |
| temporal-blood | Ours, inside the test | 220,000 |

Most of the difference is the server, not the language. The dev server is Temporal's real one. For each test it answers some 28 requests and makes some 56 calls to its database, which takes some 60 ms of processor time. Ours does the same steps as function calls on data in memory, which takes about 1 ms with the test itself.

We measured on three of GitHub's machines, and these are the numbers of the one in the middle. On the other two, temporal-blood ran 160,000 and 350,000 tests, 94 and 165 times as many as Python there. It ran with `--release`. Without, `check` is about a quarter as fast. [The benchmark](../benchmarks/testing/README.md) says how it is measured, and what it doesn't show. GitHub runs it every week.

### What each SDK has for tests

| | Tests that skip time | Where that runs | Dev server | Replays histories |
|---|---|---|---|---|
| Go | Simulated, without a server | Inside the test | Yes, also with time skipping (experimental) | Yes |
| Java | Test server | Inside the test | Yes | Yes |
| Python | Test server | A separate program | Yes, also with time skipping (experimental) | Yes |
| TypeScript, .NET, Ruby, PHP | Test server | A separate program | Yes | Yes |
| Rust | No | | Yes | Yes |
| temporal-blood | Our server | Inside the test | [`cmd/server`](../cmd/server) | Yes |

Temporal has two servers for tests:

- **The test server** is part of the Java SDK, and other SDKs download it as a program. It is a simpler server than the real one, keeps everything in memory, and has one clock for all workflows. The Python SDK calls it legacy: it gets no new features.
- **The dev server** is the real server, written in Go, in a version for your computer. It waits in real time, unless the test asks it to skip. The Python and Go SDKs can ask for that, and call it experimental.

Our server isn't Temporal's either. We [compare it](#conformance) with the real one.

### Make your tests faster

Four things make a difference on your side:

- **Run `blood check` once in each project.** Activities and workflows with handlers are in a `layer`. After a change there, Blood 0.0.30 checks all that the test uses again, unless `blood check` has run before, at any time. In a project of 11 activities a test then takes 5 seconds instead of 14. With another `blood check` right after the change, both together take 4. The same goes for CI: with a restored compiler cache, all tests after such a change take about 5 seconds instead of 14 if the job that saved the cache also ran `blood check`. Blood goes by the project's path, so a cache copied to another path doesn't count as checked. It is [a bug in Blood](BLOOD_BUGS.md#11-an-edit-in-a-layer-has-everything-checked-again).
- **Keep long activities and handlers in functions.** If the operation in the `layer` only calls a plain function, a test after a change in that function takes 1.6 seconds there, not 5. The price is that the signature is written once more, so it isn't worth it for a few lines. This tip can go once Blood has fixed that bug.
- **Install lld on Linux.** Blood links each test program, and does it with lld if that is there for the same version as clang (`apt install lld`). Without it, GNU ld takes about 0.2 seconds longer each time you run a test. There is nothing to set. But a script in `BLOOD_CC` that calls clang makes Blood use the default linker.
- **Use `--release` for hundreds of seeds, or many thousand cases of a property.** `blood test` doesn't optimize unless you ask for it. With `--release`, 500 seeds of a workflow with ten activities take half as long. Compiling after a change takes a second or so longer, so it isn't worth it for a few seeds.

## Which test to write

| To check | Use |
|---|---|
| An activity on its own | Provide its layer and call it |
| What a workflow does with a given activity result | `execute_locally` with a fake layer |
| What a workflow with handlers does in every order of signals and updates | `each_order` |
| What must hold when any one thing fails | `each_fault` |
| What must hold when several do, in any order | `simulate` in a [property](#the-same-test-in-both-ways) |
| What must hold when Temporal is slow or down, or all your workers are | `simulate` with `during` |
| What must hold when activities fail for good | `simulate` with `activities_fail` |
| What must hold wherever the workflow is terminated | `each_termination` |
| That a canceled workflow cleans up | `each_cancellation` |
| What must not happen twice when a workflow is reset | `each_reset` |
| That a terminated workflow can be reset | `each_termination_and_reset` |
| What a workflow does when a child fails or hangs | any of these with a fake child |
| Any of these for a workflow with handlers | the same with `_with_client` |
| That a code change is right for runs that are open | `each_upgrade` with `upgraded_to` |
| The same while old and new workers run side by side | `simulate` with `upgraded_to` |
| That you can go back, or on to a third version | `simulate` with several `upgraded_to` |
| That a code change still replays an old history | `temporal.replay(workflow, history)` |

## How we test the server and SDK

### Simulation

`tests/sim.blood` runs 16 workflows at once on three workers, with a client that starts, signals, updates, queries and cancels them, sometimes with an update that starts its workflow, and an operator that terminates and resets them. One of them has signal handlers that wait, branches, and a scope that cancels its own activities. Another gets new code, behind a patch, while it runs: the workers change over one after another, so for a while a run meets both versions. Another has local activities that fail, take too long, or outlast their workflow task. Another continues as new after every signal and update it gets. It draws every choice from one tape, so `pkg/verify` can repeat a run and shrink a failure to the faults that matter.

A restart is of the whole server, or of its history or matching service alone. History has one to three shards.

In half of the runs, history also has two or three hosts, and shards move between them, sometimes while a request is being written. Each host hears of that at its own time (`tests/shard_moves.blood`). A client that waits to try again gives them time to.

The faults are layers that wrap the real ones: the two stores, and `temporal.Frontend` for the calls of clients and workers. Calls between history and matching have no layer of their own. They ask `temporal.server.Dispatch` whether they get through. `tests/sim.blood` provides them all.

We only inject what a real Temporal deployment can do. Otherwise the simulator would report bugs that can't happen.

Every run is checked for these:

- Every workflow finishes once the faults stop, with the result it would have had without them.
- A workflow closes as Canceled only if a client asked, and only once it has cleaned up.
- Client calls succeed if retried, and never fail in a way a caller can't handle.
- History event IDs have no gaps, and there is exactly one close event.
- Timers never fire early, and activity retries wait out their backoff.
- A workflow task or an activity's attempt isn't timed out before its time is up, whatever is left in the timer queue from an earlier one.
- A workflow task, or an activity's attempt, goes to one worker.
- An activity's result is recorded once, for the attempt that produced it.
- A signal the server acknowledged is applied exactly once.
- An attempt gets the last heartbeat details the server took, and can't report after missing a heartbeat.
- An attempt isn't handed out after its schedule-to-start timeout, and none starts or completes after the schedule-to-close timeout.
- The result of a local activity comes from an attempt that a worker made in time. A worker makes each attempt once, waits before a retry, and starts none after the schedule-to-close timeout.
- An update runs once for its ID, however often it is sent. An accepted one completes once, or the run closes. A rejected one leaves nothing in history.
- An update that is sent with a start finds a run or starts one, as the ID policies say. However often it is sent, it starts no second run, and a completed one starts none.
- Runs that follow one another say so, and name the first of them. A run that continues as new waits as long as it was asked to, and no signal or update is lost between two runs.
- A run that a signal started has it before its first workflow task, and the run before it doesn't have that signal.
- A query changes nothing, and its answer reflects every signal acknowledged before it.
- The server has commands for workers here. One to cancel an attempt goes to the worker that has it, and only if the workflow has asked for that or has closed. The workers ask for commands late or not at all, and calls, restarts and failed writes lose more of them. Every workflow ends as it would without.
- Replaying the history gives the same history.
- A worker can go on with every history, unless its code is older than the history.
- A workflow whose code changed ran either the old steps or the new ones, never some of each.

Two tests check the checks. One requires a campaign to reach each rare situation at least once, such as a signal landing during a workflow task, or a restart that makes the server do finished tasks again. The other plants bugs in the server (`pkg/temporal/server/bugs.blood`) and requires the simulation to catch every one. A third changes the workflow carelessly, without a patch or with one for each place, and a fourth has the workers lose a timeout or a wait of a local activity, or start it over with each workflow task. Those have to be caught too.

```sh
blood test tests -k 'seeded runs' --seeds 0:250   # 2000 runs
```

### Parents and children

`tests/family_sim.blood` runs two workflows that start children, some of which have children of their own. The children complete, fail and are retried, continue as new, follow a cron schedule, time out, or wait to be stopped, and two may want the same workflow ID. Some parents close or continue as new before their children end, and some signal or cancel a child, or the other parent. Its faults are those above, and a client signals, cancels, terminates and resets any of them. A parent and its child are often in different shards, on different hosts, and a shard may move while one calls the other. Its workflows are functions from a history to commands, so it needs no SDK. Every run is checked for these:

- Every workflow closes once the faults stop, so no parent waits for an end it never hears of, and no child that its parent's close should stop goes on. The few that Temporal's server also leaves waiting are excepted (`is_stranded` and `waits_in_vain`).
- A run is told once that a child started or couldn't, and once how it ended.
- What it is told is how the child's last run closed.
- Asking for a child starts one, and none if the parent is told that it couldn't start.
- No child starts after its parent has closed.
- A child's first workflow task waits until its parent knows of it.
- Every run of a child names its parent and the root of the family.
- A run hears once how each of its requests to other workflows went, a signal arrives once if it is told so, and one for its own child reaches no other workflow.
- A child is stopped for its parent only after that has closed, and as its parent close policy says.
- A run with a cron schedule that ends by itself is followed by another, at a time of the schedule.
- When no visibility task waits, visibility has every run as its history says. A record is never replaced by an earlier one, and none is of a run that isn't there.

The tasks for visibility are done late and in any order here, and its store fails (`tests/visibility_sim.blood`). `simulate` only does them for a [rainbow deploy](#rainbow-deploys), where the server counts workflows. A test can't list them there.

It has the same two tests of the checks, with the planted bugs in `child_bugs`, `visibility_bugs` and `cron_bugs`.

### Deleting workflows

`tests/deletion_sim.blood` runs a few workflows that take a while, continue as new or have a child, and a client that starts, signals, resets, terminates and deletes them, open or closed, by the workflow ID or a run. The faults, shards and hosts are those of parents and children, so a deletion stops between any two of its writes. Every run is checked for these:

- A run that the server took a request to delete goes, and no other run does.
- A run that is there has all its events, though the one it shares them with is deleted.
- The current run of a workflow ID is there. It is the last one, unless that is deleted.
- A parent hears of the end of a child that is deleted, and every workflow that is left closes.
- When no visibility task waits, visibility has the runs that are there and no others.
- Once every run is deleted and time has passed, no store has anything left.

```sh
blood test tests -k 'deleting workflows under faults' --seeds 0:250   # 2000 runs
```

It has the same two tests of the checks, with the planted bugs in `deletion_bugs`.

Another test has every run go by itself ten seconds after it closed, under the same faults: while its parent waits to hear of its end, after a reset made another from it, or as the server restarts. `tests/namespace_life_tests.blood` has what else may refer to such a run: a query, a reset, a schedule and a batch operation.

### Activities that clients start

`tests/standalone_sim.blood` has clients that start activities without a workflow under three IDs, again and again, with every ID policy, and then cancel, terminate, finish and delete them. Their workers fail, hang and die. The faults, shards and hosts are those of parents and children. Every run is checked for these:

- A start has one run, however often it is sent, and an ID one open run at most. It is used again only as the policy allows.
- A worker gets each attempt once, not before its delay or backoff is over, and no more of them than the retry policy has. The next one gets the last heartbeat's details.
- An attempt lasts as long as its timeouts allow, and not much longer. Only the one that runs can end it.
- A canceled activity ends at once if no worker has it, and else its worker hears of it.
- An activity ends as whoever ended it was told, and that never changes.
- One that the server took a request to delete goes, and no other does.
- When no visibility task waits, visibility has every activity as it is.

```sh
blood test tests -k 'activities without a workflow under faults' --seeds 0:250   # 2000 runs
```

It has the same two tests of the checks, with the planted bugs in `standalone_bugs`.

### Nexus operations

`tests/nexus_sim.blood` has workflows in two namespaces that call operations of both. Their handlers do them, refuse them, start something, hang and die, or answer after the server has given up. Some have a workflow do it, which may continue as new and may be done before the handler has answered. The callers cancel operations, and clients reset the callers. The faults, shards and hosts are those of parents and children, and history can restart while matching goes on. Every run is checked for these:

- Every operation ends once, and the workflow doesn't wait for it after that. Then the workflow can end too.
- It ends with what a handler or its workflow said, or because one of its timeouts was over, and not before.
- What a handler says of a call that the server has given up no longer counts.
- All calls for an operation have the same request ID, and after one that failed the next waits.

Clients start operations of their own there too, wait for them, and cancel, terminate and delete them (`tests/nexus_sim_alone.blood`). Those are checked for the same, and for two things more: a start that is sent again finds the operation that it started, and how one ended never changes.

```sh
blood test tests -k 'Nexus operations under faults' --seeds 0:250   # 2000 runs
```

It has the same two tests of the checks, with the planted bugs in `nexus_bugs`.

### Schedules

`tests/machine_sim.blood` runs one schedule, which is a workflow of the server's own. It starts a workflow every few seconds, sometimes with jitter, an end or a limited number of actions, under each overlap policy. What it starts completes, fails, continues as new or waits to be stopped. A client triggers, backfills, pauses, resumes and changes the schedule, and cancels, terminates and resets what it started. The faults, shards and hosts are those of parents and children. Every run is checked for these:

- A scheduled time starts one workflow at most.
- Each time is accounted for: it started a workflow, or the schedule counts it as skipped, missed or dropped. This holds exactly unless the schedule was paused, has a limit, may give up a start after 10 seconds, or stops the workflow before.
- It counts as many starts as there were.
- Unless the policy allows it, no workflow starts while another is open, and only the policies for that stop one.
- Nothing starts for a time at which the schedule was paused, or beyond its limit.
- What it says of a workflow's end is how that closed, and the next workflow gets the last result.
- Once the faults stop, it keeps up with the clock, hears of every end, and closes when it has nothing left to do.
- What is stored of it stays small.
- A list of schedules shows it as it is.

It has the same two tests of the checks, with the planted bugs in `machine_bugs`.

### Batch operations

`tests/batch_sim.blood` has a client start jobs that terminate, cancel, signal, delete or reset workflows or change their options, by a query or a list, some of them slowly and with small pages. Meanwhile workers complete some of the workflows, and the client terminates, deletes and starts others, stops a job, or tries a second one beside it. The faults, shards and hosts are those of parents and children. Every run is checked for these:

- Every job ends, and one that completes has done its operation to each workflow that was still there for it.
- It does so once. Only a reset can be made again after a crash, if the run it made is no longer the current one, as on Temporal's server.
- It touches no workflow that it isn't for, and nothing after it was stopped.
- Its counts add up, and a workflow that something could be done to doesn't count as failed.
- It does no more than its limit allows, over any time.
- Only one job is open at a time.
- A list of the jobs shows how each ended.

```sh
blood test tests -k 'batch operations under faults' --seeds 0:250   # 2000 runs
```

It has the same two tests of the checks, with the planted bugs in `batch_bugs`. `tests/batch_server_tests.blood` makes the same requests to our server and a real one.

### Worker deployments

`tests/deployment_sim.blood` runs one worker deployment. Workers of three versions come to poll three task queues, workflows start on these, and a client makes versions the current or the ramping one, sometimes from an older state of the deployment. The workers complete and fail workflow tasks and activities, and pin some of the workflows. Some starts have an override, and some workflows continue as new or have a child on any of the queues. In half of the runs a client also changes the override of open workflows, some of them on their way to another version, and resets some. The faults are those of schedules, and in some runs the partitions of the queues are slow to hear of a new routing. Every run is checked for these:

- Once the deployment says that all queues have heard, each queue knows whether a version that polls it is the current or the ramping one.
- In the end each queue knows all versions that poll it.
- What a queue knows never gets older.
- A choice made from an older state doesn't count.
- At most one version is current, and at most one other is ramping.
- A pinned workflow stays with its version. Other tasks go where the deployment says, once all have heard.
- A workflow doesn't go back to where an older routing had sent it.
- A workflow whose start has an override only runs on that version, or until a worker of it has completed one task if the override is for one.
- The run after a pinned one, and its child, begin on its version. A child on a queue without workers of that version doesn't.
- An activity on its workflow's queue goes to a worker of the version that last completed one of the workflow's tasks.
- In the end every workflow has completed.

```sh
blood test tests -k 'worker deployment under faults' --seeds 0:250   # 2000 runs
```

It has the same two tests of the checks, with the planted bugs in `deployment_bugs`. One bug needs a partition that is behind at just the right moment, and `tests/version_routing_tests.blood` brings that about. Its other tests, and those in `tests/version_override_tests.blood`, run the same stories on our server and on a real one.

### Waiting calls

`tests/waiting_calls_tests.blood` has clients wait over gRPC for a run that ends in each possible way: also by a reset, by its deletion, and with its namespace, whose name somebody takes again at once. Each has to hear of it in time. Another test counts how often the server reads the runs that are waited for while it does other work, rather than how long that takes. With the planted bug `ChangeUnnoticed` a client hears nothing until its time is up, and that has to be caught. All of this is done by clients that wait for the close event, and by clients that follow every event.

`tests/follow_scenarios.blood` has what such a client sees, call by call: with each token before and after something happens, in small pages, as the run ends in each way, and as an SDK and as Temporal's CLI, which isn't shown events that aren't in history yet. It also reads histories from their end. A real server's answers are in `tests/fixtures/follow`, and ours has to give the same in memory and from a file. To record only these again, run `blood test tests --tag record -k "clients that follow"`.

### Task queues

`tests/queue_scenarios.blood` asks about task queues while workers poll them, tasks wait, and versions take over from each other, and lists the deployments. A real server's answers are in `tests/fixtures/queues`, and ours has to give the same in memory, from a file and over gRPC. To record only these again, run `blood test tests --tag record -k "about task queues"`.

`tests/queue_tests.blood` also compares what the two servers say that they can do. It fails when the real one is another version than ours claims to answer for.

### Namespaces

`tests/namespaces_sim.blood` has clients and workers of three namespaces on one server. They use the same three workflow IDs, two task queues, schedule, deployment, batch jobs and search attribute on purpose. Each has to see what it would see alone: the run is played again for each of them, on a server where the other two do nothing, and every answer is compared, with the random IDs numbered as they come. One order is fixed: of workflows that started at the same time, a list goes by the workflow ID, where the store goes by the run ID, which is random. Batch jobs take their targets in that order, and Temporal promises none. In between time passes and the server restarts, and now and then somebody answers with a token from another namespace. It also runs in SQLite, over three servers that share a file.

Another test plants twelve mistakes, each a namespace left out of one key: of the current runs, the history, each queue, matching's tasks and so on. All are found within a few runs. `tests/namespace_scenarios.blood` has the calls that manage namespaces, and what each other call says of an unknown one. A real server's answers are recorded in `tests/fixtures/namespaces`.

### Endpoints

`tests/endpoint_scenarios.blood` has the calls that manage Nexus endpoints, and a real server's answers are in `tests/fixtures/endpoints`. `tests/endpoint_store_tests.blood` does the same to the store in memory and to the one in a file.

### Operations

`tests/nexus_scenarios.blood` plays both workers of Nexus operations by hand: the caller's answers workflow tasks, and the handler's answers Nexus tasks. What a real server sent and answered, and the histories, are in `tests/fixtures/nexus`. Our server has to do the same in memory, from a file and over gRPC. `tests/nexus_async_scenarios.blood` adds the handler's workflow as a third side, with its callbacks, cancellations and resets (`tests/fixtures/nexus_async`). In `tests/standalone_operation_scenarios.blood` a client starts the operations, and what is compared is every answer that it gets (`tests/fixtures/standalone_operations`).

### The worker's loops

The simulations above call the server for their workers, one step at a time. So they never enter the loops a real worker runs (`pkg/temporal/run.blood`): polling, retrying, reading long histories in pages, running workflow tasks and activities at once, and stopping. `tests/worker_sim.blood` does. It runs two real workers as Blood tasks, against the same in-memory server and faults, and replaces each with a new one now and then. In most runs the server also can't be reached for a while.

Blood's deterministic scheduler runs the tasks in virtual time. The tape seeds it, along with every other choice, so one tape always gives the same run, down to the order in which tasks take turns.

Every run is checked for these:

- Every workflow finishes once the faults stop, and its history passes the checks above.
- A worker answers every task it takes. It may drop an answer only if the server no longer wants it, or after trying for half a minute, and a workflow task that waits for another of its run only if a newer one comes.
- A worker never runs more activities, whether they come from a poll or with the answer to a workflow task, local activities or workflow tasks than its limits, never polls for one without a free slot, and never has more polls for workflow tasks waiting than it may.
- The tasks and polls of a worker with a tuner never need more threads than there are. This is only in some of the runs, on a machine that is full now and then.
- A worker whose number of polls changes never has more at a queue than the answers to its polls say. This is only in some of the runs.
- A worker never does two tasks of one run at once.
- A worker answers a workflow task before it times out, though local activities still run. One that has run out of time is told to stop, and each result in history comes from an attempt that succeeded.
- Faults and outages don't stop a worker, and its report counts every task it took.
- An activity finds out that it should stop once a heartbeat's reply or a command from the server has said so, and not otherwise. One of the activities sends no heartbeats, so it depends on the command. If it then stops, it is reported as canceled, and no other is.
- A worker that knows that the server has commands says with each poll where it takes them, and asks for them there and nowhere else.
- One heartbeat speaks for all workers of a client, only for those that run, and only to a server that takes them. The slots that it reports fit what the worker does, and one that fails changes nothing for the tasks.
- A worker that is told to stop starts no more polls. When it returns, nothing it started is running.
- Once its grace period is over, a worker starts no local activity. It records nothing of one that stopped for that.

As above, one test requires the rare situations to come up, and another makes mistakes on a worker's behalf and requires each to be caught.

It is a separate simulation because the scheduler runs only in Blood's interpreter, where one run takes about a fifth of a second. The larger simulation would be far too slow there. The interpreter's memory also holds only a few runs per case, so each seed is one run:

```sh
blood test tests -k 'worker loops keep' --seeds 0:250   # 250 runs
```

Workflow code takes no time there and never runs in parallel, so tasks overlap only while they read history and send answers. `tests/concurrent_workflow_tasks_tests.blood` runs workflow code on real threads, and checks that it comes out as it does alone.

The simulation doesn't cover a worker that dies in the middle of a task, which the larger simulation does. Its faults strike above the network, so it doesn't cover how `Client.Live` opens a lost connection again either. `tests/grpc_server_tests.blood` does that over a real socket.

### Storage

The stores in memory and those in SQLite run the same simulation from the same tape and must end byte for byte alike. A separate test runs both SQLite stores, in one file, on a simulated disk that loses power: acknowledged writes must survive, and a failed write must land whole or not at all.

### Conformance

The conformance tests check that our server writes the same histories as Temporal v1.33.0. Each scenario runs a workflow on both servers, one task at a time, and compares every field of every event. IDs, times and sizes are normalized first.

Temporal's histories are recorded in `tests/fixtures/conformance`, so the everyday test run needs no server. The `.pb` file is the recording and the `.txt` file shows it as text. A `.replies.txt` file has the server's answers to queries and to other calls that matter. The scenarios are ordinary workflows (timers, parallel activities, signals, retries, races) and the ways they go wrong: retries running out, a failing worker, an invalid command, a termination while a worker holds the task, and a history longer than one page. The scenarios for cancellation and activity timeouts have no workflow code: the test sends the commands itself (`tests/cancellation_scenarios.blood`, `tests/timeout_scenarios.blood`), and so do those for markers and search attributes (`tests/marker_scenarios.blood`), for changing the options of an open workflow (`tests/option_scenarios.blood`) and for deleting workflows (`tests/deletion_scenarios.blood`). So do most of those for updates, which also send the server wrong requests and answers (`tests/update_scenarios.blood`), all of those for updates that start their workflow (`tests/update_with_start_scenarios.blood`), and one of the two in `tests/local_activity_scenarios.blood`. The other one runs local activities with our SDK.

Temporal hands out tasks in no fixed order, so the replay follows the order in the recording. The question is whether our server can produce exactly the history Temporal did.

To record again after changing the pinned server or a scenario, start the server and review the `.txt` changes:

```sh
tools/dev-server.sh &
blood test tests --tag record --skip-tag docker
```

When a run against a real server differs, the test also saves the RPCs of both runs as text in `build/transcripts` and prints the paths.

### The Rust SDK

Our own SDK drives both servers in the tests above, so they can't show a mistake it makes with either one. `harness/rust` runs the same scenarios with Temporal's Rust SDK, whose core the Python, TypeScript, .NET and Ruby SDKs share. That gives two more comparisons:

- **The Rust SDK on both servers.** The histories must match in every field.
- **Our SDK and the Rust SDK, both on a real server.** Fields that only say which SDK wrote an event are left out: `sdk_fields` in `tests/rust_sdk.blood` lists them, with reasons. So is the failure of a failed workflow task, which our test driver writes.

The Rust SDK's histories are recorded in `tests/fixtures/rust_sdk`. The everyday test run compares them with our SDK's recordings, and replays them with our workflows. A `docker` test does the reverse: the Rust SDK replays the histories our SDK made.

`tests/fixtures/rust_core` has histories from the tests of the Rust SDK's core, unmodified, with their [license](../tests/fixtures/rust_core/LICENSE) (MIT). They come from real workers, some of older versions, whose local activities ran while workers were lost or updates came. [rust_core_histories_tests.blood](../tests/rust_core_histories_tests.blood) replays them.

`tests/fixtures/rust_nexus` has 16 histories of a workflow in Rust that calls Nexus operations: done at once or by a workflow, failed, refused, timed out, and canceled in each way and at each moment (`harness/rust/src/nexus.rs`). [rust_nexus_histories_tests.blood](../tests/rust_nexus_histories_tests.blood) has the same workflow in Blood, which has to replay them and come to the same results. To record them again:

```sh
tools/rust-harness.sh nexus 7233 "$(date +%s)" tests/fixtures/rust_nexus
```

`tests/nexus_calls_tests.blood` runs such workflows on our own server, with the tests as the handler.

The harness builds and runs in Docker, so you don't need Rust. It uses the `docker` on your `PATH`, or the program that `DOCKER` names. The first build downloads the image and crates, and later runs reuse them.

```sh
tools/dev-server.sh &
blood test tests --tag docker --skip-tag record   # compare the servers
tools/rust-harness.sh 7233 "$(date +%s)" build/rust     # just run it, against any server on this machine
```

To make a run repeatable, the harness turns off sticky queues, eager activities and heartbeats, and holds each poll back until our own test driver would have made it. On Linux its container uses the host's network, because our servers listen only on 127.0.0.1. Docker Desktop for Linux needs host networking turned on in its settings.

To record both sets of histories again, do ours first: the Rust SDK's follow the order ours ran activities in.

```sh
blood test tests --tag record --skip-tag docker
blood test tests --tag docker -k 'record the Rust SDK'
```

### CI

GitHub runs every test on each push to main and on pull requests ([ci.yml](../.github/workflows/ci.yml)), except the `record` tests. It also runs `blood lint`, builds and starts the server, stops a worker with signals (`tools/check-stopping.sh`), crashes workers (`tools/check-restarts.sh`) and the runners of workflow code (`tools/check-runners.sh`), looks at containers with limits as a tuner does (`tools/check-tuner.sh`, which needs Docker), checks the generated code, the counts in COMPATIBILITY.md and the list of public names (`tools/public-names.py`), checks that the compiler refuses workflows that read the real clock and calls with the wrong arguments (`tools/check-refusals.sh`), uses the packages from a project outside this repository (`tools/check-template.sh`), and simulates 100 seeds and 2,000 cases of properties that are always the same, and as many that are new each time. Main can be red for a while. To repeat a simulation failure, run the `rerun:` line it prints.

The tests that need nothing run in four parts (`tools/test-part.sh`), since compiling and running all of them at once takes about 14 GB of memory.

### Tags

| Tag | Needs |
|---|---|
| none | Nothing. Time is simulated |
| `live` | A Temporal server on port 7233, as `tools/dev-server.sh` starts it, and for two tests another on port 7234 that has [other settings](#the-second-server); skipped without them |
| `docker` | Docker, and a Temporal server; skipped without them |
| `slow` | Nothing, but uses the real clock: it waits, or measures how much longer something takes (`tests/speed_tests.blood`) |
| `record` | A Temporal server; rewrites the fixtures |

### The second server

Two live tests need a server with other settings. One is about [commands for workers](DEFINITIONS.md#without-heartbeats), which Temporal has off by default. The other lists workflows until the server turns it away, which would happen to other tests too:

```sh
tools/dev-server.sh --port 7234 \
  --dynamic-config-value frontend.WorkerCommandsEnabled=true \
  --dynamic-config-value system.enableCancelActivityWorkerCommand=true \
  --dynamic-config-value frontend.namespaceRPS.visibility=100
```
