# Design

How the server and the SDK work, and why. For using them, see the [README](../README.md) and [TESTING.md](TESTING.md). For what is and isn't implemented, see [SUPPORT.md](SUPPORT.md).

## The parts

```
        workflows                          activities
            │                                  │
      ┌─────▼──────────────────────────────────▼─────┐
      │ SDK: replay engine and task handlers         │   pkg/temporal
      └──────────────────────┬───────────────────────┘
                             │ Frontend
          ┌──────────────────┴──────────────────┐
          ▼                                     ▼
  Frontend.InProcess                     Client.Live
          │                                     │
  ┌───────▼────────┐                    any Temporal server,
  │ our server     │ ◄── serve_grpc ─── including ours
  └───────┬────────┘   pkg/temporal/server
          │ Executions, Tasks
          ▼
    memory or SQLite
```

`Frontend` and the two stores, `Executions` and `Tasks`, are Blood services. Callers name the service, and `provide` picks the implementation. That is how a test puts a fault-injecting layer around any of them without the server or the SDK knowing.

Dependencies run one way: `tests` uses `pkg/temporal/testing`, which uses `pkg/temporal/server`, which uses `pkg/temporal`. The SDK doesn't depend on the server, nor the server on `pkg/temporal/server/sqlite`, its stores in a file. `pkg/temporal/runners` uses the SDK alone, and only `tests` uses it. `pkg/temporal/testing` holds what people use to test their workflows; our own tests are in `tests`.

Each folder follows its namespace: `temporal.server.sqlite` is in `pkg/temporal/server/sqlite`.

A package that another project fetches may only declare names under its own. So a layer of `temporal.Frontend` is `temporal.server.Frontend.InProcess` in `pkg/temporal/server`, and those of `pkg/temporal/testing` begin with `temporal.testing`. Blood doesn't check this in a workspace. `tools/check-template.sh` does, by using the packages from a project of its own.

The `temporal` and `temporal.testing` namespaces hold only what a user of the packages needs. That includes what stands in the bounds and types of public functions, so that a user can wrap any of them in a function of their own. Blood has no visibility for a workspace, so what another package of this repository needs, or code that a derive writes in the user's package, is in `temporal.internal` and `temporal.testing.internal`. So are types that several files of a package share, as a private method is only for its own file. They are declared with their whole name, so they stay in the file that they belong to. Everything else is `priv`. `tools/public-names.py --check` fails when a name is public and isn't in [`public-names.txt`](../tools/public-names.txt).

Neither side reads a clock or opens a socket itself. The SDK's task handlers turn a task into a reply, and the server's handlers are functions of a request, a time and the stores. Whoever calls them decides when time passes.

The wire types in `pkg/temporal/api` are generated from Temporal's protos, and the server's own records in `pkg/temporal/server/api` too, so both sides speak the exact format of the pinned server. A new event or RPC is a regeneration, not a port.

## Why Blood

Temporal workflow code must be deterministic: replayed against the same history, it has to make the same choices. Most SDKs rely on rules in their documentation and on checks at run time. In Blood the compiler does most of it. A function that reads the clock, the network or a random number says so in its signature, and a workflow can only use `temporal.Workflow`.

There is one gap: `std.perf.now_ns()` and `dbg` need no service, so the compiler doesn't stop a workflow from calling them.

## How a workflow runs

Most SDKs keep a workflow suspended in memory between tasks. Blood has no async functions, so the SDK runs the workflow function **from the start on every task**. Calls that history has already answered return at once, and the run stops at the first one it hasn't.

```blood
fn greet(name: str) -> str needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    temporal.Workflow.sleep(std.time.seconds(60))?
    Greetings.execute_greet(name, close_timeouts: .StartToClose(std.time.seconds(10)))?
}
```

Stopping is an ordinary failure, `temporal.Suspend`, which `?` passes up. Code can also catch it, and a `defer` runs on the way out. So from the wait that stopped it until the workflow's code leaves, nothing it does counts: every call that starts something or waits raises `Suspend` again, no command is recorded, and the state it changes is a copy. However the code then leaves, the task ends as "still waiting". This is safe because workflow code is pure. [DEFINITIONS.md](DEFINITIONS.md#what-a-wait-does-to-your-code) shows what it means for a workflow.

A loop that catches every `Suspend` never leaves. After 100,000 such calls the engine gives up on it. Blood can't stop a thread from outside, so the engine tells the worker and puts the thread to sleep. When the worker stops, it wakes the thread, in case the loop is only very long, and stops the program with a trap if the code is still going a second later. A worker runs each workflow task on a thread of its own, so it can go on. It doesn't run that workflow again, since each try would cost another thread. After ten such workflows it stops running their types. Those already running by then can each still take a thread.

A worker reports only the first failure of a workflow task. The server sends a failed task again at once, so later attempts are left to time out, as in the Rust SDK.

The hard part is timing. When the workflow first ran, a wait may have blocked for several tasks before its answer came. The rerun has every answer already, but must behave as if it didn't. So the engine tracks which workflow task the original run had reached:

- Each timer, activity and signal in history is tagged with the first workflow task that could have seen it (`pkg/temporal/read_history.blood`).
- Waiting for something tagged later than the current task moves the current task forward to it.
- `wait_any` moves to the earliest task at which any of its handles was ready, then picks the first ready one in argument order.
- `Workflow.now()` is the start time of the current task.

Every command the workflow issues before the end of history must match the recorded one: same kind, ID and activity type. A mismatch fails the workflow task with `NonDeterministicError` and leaves the run open, as in other SDKs.

This has a cost. Each task takes time proportional to the history so far, so a long run is quadratic overall. In return every task is also a replay test. A worker keeps the history between tasks ([Kept histories](#kept-histories)), but not the code.

### Handlers

A workflow with handlers ([DEFINITIONS.md](DEFINITIONS.md#with-handlers)) has more than one function in progress. The main function runs once per task, as above. Each time it waits, and before it starts, the engine runs the handlers of the signals that have come by the current workflow task, in the order they came, until none can go on. Then the main function continues.

A handler that has to wait stops with `temporal.Suspend` and later runs again from its start, within the same task if history already has what it waits for. For that to come out the same, the engine keeps a list of what the handler has done: the timers and activities it started, the times it read, the signals it received, and which version of the state each use of it saw. The next run gets those back, and its changes to the state don't count again. A `wait_until` it got past isn't checked again.

So a handler with many waits runs once for each, and the engine keeps a copy of the state for each change. The main function has such a list too. It is only used if there are [branches](#branches): outside of them, the main function goes on in history where it waits.

Updates come after the signals of the same workflow task. A new one reaches the worker as a message beside the history. The engine asks its validator, which can only read the state, then accepts or rejects it and makes a handler for it, which runs like a signal's. An accepted update is an event, so a replay finds it in history, in the task that accepted it, and skips the validator. Accepting and completing each have a command that names a message, and are checked against history like other commands. A rejection has only the message, and changes nothing the workflow can see.

Queries run last, on the state as the main function and handlers left it.

### Logs

The layer of `temporal.Workflow` that the engine provides is one of `std.Log` too. The engine keeps a line if the code is in the task in flight and hasn't stopped to wait, and the worker writes what was kept once the code has run. For code that may run again, the engine counts the lines since the last thing on the list of what it has done, and skips as many the next time. With no logger, nothing is kept.

It is a layer of `temporal.Metrics` in the same way, and the count covers metrics along with lines. What a workflow measures is kept even if nothing takes metrics, and then dropped by the worker.

### Cancellation

Every timer and activity belongs to a scope, and the workflow itself is the outermost one. The engine notes the workflow task in which a scope is canceled. For the workflow's own scope, that is the first task that sees the client's request in history. Each wait compares two tasks: the one in which what it waits for ends, and the one in which its scope is canceled. The earlier wins, and in the same task the result does.

When the rerun reaches the task in which a scope is canceled, the engine cancels what is still running in it. That happens before any code runs there, so it doesn't depend on what the code waits for.

A command isn't final until the code has left the workflow task. If a timer or activity is canceled in the task that started it, its command is taken back and the server never hears of it. That is why commands are compared with history when the code leaves a task, not one by one.

A handler's list also has each `temporal.Canceled` it was given, so it gets the same one when it runs again.

### Branches

The branches of `temporal.all` take turns in the order of time, and nothing runs ahead ([`routines.blood`](../pkg/temporal/routines.blood)). In each step of history the handlers run first, in the order they began. Then the branches run that can go on, in item order. If one of them changed something that others may wait for, all of that happens once more. When nothing moves any more, the engine goes to the next step in which a branch may be able to go on. So a branch sees what was changed before in time, takes the signals that are left by then, and starts its activities in the order in which history has them.

The Rust SDK has the same order: in each activation it polls the handlers, then the main function, where `join_all` polls each branch in item order, and starts over if any of them changed the state. `FuturesUnordered` there polls only the branches that were woken, in the order in which that happened. That is another order if several wake at once, and nothing here does the same.

A branch that has to wait stops, and runs again from its start with a list of its own, like a handler. How it goes on takes a detour. A Blood function can't catch the failures of a closure it was given, but a `defer` runs whatever happens. So `temporal.all` runs each branch in the `defer` of the one before it, whether that is the next item, or the first one again in the next step. All of these stay on the stack, and in the end the first `Suspend` goes up through them. The code around the group then leaves as well, and runs again from its start. This time each branch has all it needs on its list, so none stops, and the group gives their results, or raises the first failure in item order. After 1,000 runs of branches the main function starts over also without that, to get the stack back.

In a handler, or in another branch, a group doesn't go through history. It runs each branch that can go on, once, and stops the code around it if one is left. What runs again then is the code around it.

This has a cost. A branch with many waits runs once for each. The main function runs once more for each group that had to wait, with all groups before it. So a workflow with hundreds of groups one after the other should [continue as new](DEFINITIONS.md#continuing-as-new) now and then. The time to run the code on a whole history, which is what the last workflow task takes:

| Workflow | Events | Time |
|---|---|---|
| 300 activities one after the other, without branches | 1,805 | 2.6 ms |
| 10 branches, each with an activity, a sleep and an activity | 166 | 0.4 ms |
| 100 such branches | 1,426 | 7 ms |
| 20 groups of 10 such branches, one after the other | 3,225 | 24 ms |
| 10 branches with 29 activities each | 1,786 | 15 ms |
| 100 branches, each with a local activity, a sleep and a local activity | 426 | 12 ms |

### Patches

`patched(id)` ([DEFINITIONS.md](DEFINITIONS.md#changing-a-workflow)) is true if history has the marker by the current workflow task, or if the task is the one in flight. Then the first call issues a `RecordMarker` command, and an upsert of the search attribute follows it. Otherwise it is false. The engine keeps each answer until the end of the pass, and finds it again in the next one.

A marker is compared with history like any other command, by its ID. A deprecated one that nobody issues is skipped, with its search attribute. The attribute's value isn't compared.

### Search attributes

An upsert is a command only if it changes something, so `Workflow.upsert_search_attributes` also reads. What a run has at a point of the code is what it started with, and the changes made before that point in time.

For the steps that history has, the engine takes the changes from history, which also has those of patches that the code no longer asks for.

A handler runs again from its start when it waits. What it read and changed is kept with its other steps, so it gets the same answers.

In a replay, an upsert is compared with history only by its kind, as in Temporal's Core. The values aren't compared.

### Local activities

A local activity ([DEFINITIONS.md](DEFINITIONS.md#local-activities)) leaves one thing in history: a `RecordMarker` command with its result, in the workflow task in which it ended. The marker is the Rust SDK's, so each SDK can replay the other's histories.

A result comes in the middle of a workflow task, and what the code does next depends on it. So the engine divides a task into steps. The first is where the task starts, and each later one is where results came in: it begins at a marker whose data names a later activation than the one before. Markers of older versions of the Rust SDK don't name one. Those that follow each other then came at once, unless one of them belongs to a local activity that another one's result started. "The first task that could have seen it", as above, is then really the first step, and `wait_any`, scopes and branches work the same way for both.

The code runs again from its start for each step, also while the worker holds the task. It gives a list of the local activities it waits for, and the caller runs them and calls the engine again with the results. The engine itself runs nothing.

Local and other activities share one sequence of numbers, in the order in which the code starts them, and a marker names its activity by number alone. If a marker of an older version turns out to belong to an activity that starts only in its own step, it begins a step after all, and the engine starts the pass again with that.

If the wait before a retry is longer than `local_retry_threshold`, the marker says so. The engine then starts a timer for the wait, and starts the activity again when it fires.

### Random numbers

Each draw ([DEFINITIONS.md](DEFINITIONS.md#random-numbers-and-ids)) is a hash of four things: the run's seed, the place that draws, the name of the stream, and how many times that place has drawn from it. The place is a handler or the main function, and a branch in it. With a single sequence for the whole workflow, as in the Rust SDK, one more draw in a handler or a branch would change the numbers of all the others. So the numbers aren't those that Rust would draw.

The seed is the ID of the run that history began with. A reset puts its new run ID in the `WorkflowTaskFailed` event, which is the seed from the next workflow task on. The IDs that children get don't count as draws.

### Child workflows

A child is one command with two answers: that it started or couldn't, and how it closed. So the engine keeps two entries for it, one after the other. History names both answers by the ID of the event that the command became, so a child has no number of its own, unlike a timer or an activity. That event is compared by the child's workflow ID and type.

If the code gives no workflow ID, the engine makes a UUID from the run ID the workflow began with and the child's place among all children in history. The Rust SDK draws it from random numbers in the order the code runs. The ID is filled in when the command is compared with history or sent, as a child that is canceled before that never gets one. After a reset, the new run's ID is used, so that a child gets no ID that the old run gave out.

A request to cancel a child is a command of its own, with an answer of its own. With `WaitCancellationRequested`, that answer ends the wait too. Signals and cancels to other workflows are the same kind of entry. One that is canceled in the workflow task that made it is never sent, and later nothing can take it back, so a wait for it isn't canceled with the workflow.

### Nexus operations in workflows

An operation has two entries as well ([`nexus_operations.blood`](../pkg/temporal/nexus_operations.blood)), and both are named by the `NexusOperationScheduled` event. One that is done at once has no event for its start, so its end counts for both. The event is compared by service and operation, and not by endpoint, as in Rust's core. The answer to the task that first schedules one has Core's flag 4, without which a Rust worker that takes the run over wouldn't compare them.

A request to cancel is a command like that for a child. Its answer comes from the handler, and ends the wait with `WaitCancellationRequested`, also if it is a refusal. That is the one difference from a child, for which a request that fails changes nothing.

### Arguments

Each argument is its own payload, in the encoding for its type, as in other SDKs: `binary/null` for JSON `null`, `binary/plain` for bytes, the two protobuf encodings for messages in `temporal.Protobuf` and `temporal.ProtobufJson`, and `json/plain` for the rest. A payload is read by the encoding it names. [`encodings.blood`](../pkg/temporal/encodings.blood) has the table. There are no codecs or custom converters; [payload-conversion.md](survey/payload-conversion.md) compares how other SDKs do them.

A definition has one input type, and a last type parameter that says how many arguments that is: `temporal.OneArg`, the default, or `temporal.Args2` to `temporal.Args6`, whose input is a tuple. Each implements `temporal.Arguments<T>`, which writes and reads the payloads ([`arguments.blood`](../pkg/temporal/arguments.blood)). So one `start_workflow` does for any number, and so does each other call. The tuples can't implement a trait of their own beside every other type: Blood refuses overlapping implementations. The derives write the parameter, so only definitions written by hand name it.

## The worker

`Worker.run` keeps five polls for workflow tasks and five for activities, or only one kind if only workflows or only activities are registered. They all use the client that is provided.

Workflow tasks and activities run at once, up to these limits:

```blood
worker.run(max_outstanding_workflow_tasks: 20, workflow_task_poller_behavior: .SimpleMaximum(2), max_concurrent_activities: 10)?
```

| Option | Default | Name from |
|---|---|---|
| `max_outstanding_workflow_tasks` | 100 | Rust's core |
| `workflow_task_poller_behavior` | `.SimpleMaximum(5)` | Rust |
| `activity_task_poller_behavior` | `.SimpleMaximum(5)` | Rust |
| `max_concurrent_activities` | 100 | Python and .NET |
| `max_outstanding_local_activities` | 100 | Rust's core |
| `max_eager_activity_reservations_per_workflow_task` | 3 | Rust's core |
| `max_cached_workflows` | 1,000 | Rust's core |
| `max_cached_bytes` | 64 MiB | ours |

The defaults are Rust's. The worker takes a slot before it polls, because a task's timeout runs from the moment the server hands it out.

### Slots by the machine's load

With `tuner` ([DEFINITIONS.md](DEFINITIONS.md#how-many-tasks-at-once)) the three limits on tasks depend on the machine. [`worker_tuner.blood`](../pkg/temporal/worker_tuner.blood) decides, by the rules of the Rust SDK. It is a value without a clock or readings, so tests make up both.

- A slot is given out at once below the minimum. Above it, `ramp_throttle` must have passed since the last one, and two controllers, for memory and for processors, must both see room. Each takes 5 times the distance to its target, less what the use has grown since the last look. Memory also has to be at or below its target.
- The machine is read every 100 ms ([`machine.blood`](../pkg/temporal/machine.blood)), by one more thread. If that fails while the worker runs, only the minimums are given out.
- A poll takes its slot first, as with fixed limits. If there is none, it asks again after 10 ms, and then less and less often, up to every 100 ms. The Rust SDK stays at 10 ms.
- Until `minimum` workflow tasks run, a queue without a poll always gets one. Otherwise the polls at one of a worker's two queues could take every slot, and nobody would ask the other. The Rust SDK does the same by whose tasks have slots, not by polls.
- **No slot without a thread.** The threads of the tasks and polls stay below what the process has, less what the worker needs for itself (`standing_threads` counts that) and 8 for the program. The minimums that aren't in use yet keep theirs. The Rust SDK's tasks need no threads, so it goes on to 2,000 activities.
- **A container's memory** is what its programs have allocated, not the files that Linux keeps in memory. Linux says so in `memory.stat`, but there it can be two seconds late. In some runs a tuner that should have stopped at 27 activities took all 45 that there were in that time. So it adds what the sum of all memory, which is always right, has beyond that file. By its code, the Rust SDK reads only the file, so it may take too many tasks in the same way. We haven't tried that.
- **A container's processor time** is given out in periods of 100 ms, and many threads use up theirs within a few of them. So one reading can see two bursts and the next none, though the container is as busy as can be. The tuner takes the higher of the last 100 ms and the last second. The Rust SDK takes only the last reading.
- The Rust SDK also has metrics for what the controllers say. Ours are whole numbers, which can't show those.
- Without a tuner each kind of task has a semaphore, as before, and nothing is read.

### Workflow tasks at once

Each workflow task runs on a thread of its own, so the code of different runs runs in parallel. That is safe because a workflow can only use `temporal.Workflow`, and the engine behind it belongs to one task. The code that a worker runs for a workflow has no `needs`, so nothing the worker's activities use can reach a workflow. Only a set of workflows written by hand, without a derive, can hold something its runs share, and Blood refuses it unless that is safe to share between threads. It would still make workflows depend on each other, so don't.

What activities use is shared by all that run, on every thread. Blood refuses a layer there that isn't safe to share.

A worker never does two tasks of one run at once. A second one can come if the first has timed out, or if one is a query. It keeps its slot and waits for the first, as in the Rust SDK: queries go before a workflow task, and a newer workflow task replaces one that waits, along with the queries that came after that one.

### Kept histories

A worker keeps the histories of up to `max_cached_workflows` runs between their tasks, decoded (`pkg/temporal/kept_histories.blood`). It asks for each run's next task on a [sticky queue](#matching) of its own, and gets only the new events. The code still runs from its start, on the same history as without the cache, so the cache can't change what a workflow does as long as the events are the right ones.

- A task takes the history out, and puts it back once the server has the answer. So a failed or lost answer leaves nothing behind.
- If the new events don't follow what the worker has, it reads the whole history. What it has from the first new event on is dropped: it can be of a task that never got into history.
- A task that brings an update is only in the server's memory, so a restart loses it. A history read after that doesn't end where the task starts, and later events can have the IDs that it names. Nor does it if the task's time was up before the worker read the history. The worker then drops the task, and the server gives out another. The Rust SDK gives such a task up too, if the history is too short.
- A query uses what is there, and changes nothing.
- The worker also keeps what the engine has read of the history, `internal.Past` ([`read_history.blood`](../pkg/temporal/read_history.blood)), and reads only the new events into it. The code changes nothing there: what it does is in the rest of `internal.Context`, which begins anew each time that it runs. If the task that was in flight never got its answer, or a reset is among the new events, all is read again.
- `simulate` compares both with the server's history for each task: the events, and what the engine has read with reading all of them.
- The history that has waited longest leaves first. That happens at 1,000 runs, or once they take more than `max_cached_bytes`. An event takes about 1.2 KB once decoded, whatever it says, and up to 1.5 KB more for what the engine reads of it. So 64 MiB are some 24,000 events. The worker reckons with that and the size that the server gives. It is the same on every machine: set it lower for a worker with very little memory. A run that doesn't fit by itself has only its history kept, or nothing. Then it stays on the normal queue.
- One in five polls asks the normal queue, at least one, as in the Rust SDK. The others wait at the worker's own.
- As it stops, the worker says so with `ShutdownWorker`, and the server gives the tasks to others at once.

`max_cached_workflows: 0` turns it off.

### Polls that come and go

With `.Autoscaling`, the server says how many polls a worker has. [`poll_scaling.blood`](../pkg/temporal/poll_scaling.blood) has the rules, which are those of the Rust SDK's core, and [`scaled_polls.blood`](../pkg/temporal/scaled_polls.blood) the polls. The rules have no clock and no threads, so tests drive them alone.

- The answer to a poll can come with advice (`poller_scaling_decision`). Advice for fewer always counts. Advice for more only counts if at least about as many tasks came in the last 100 ms as in the 100 ms before. If not, the worker's own work is the limit, and more polls wouldn't help.
- A poll that finds nothing means one less, if the namespace has the capability `poller_autoscaling` or advice has come before. Otherwise nothing would bring the polls back. A worker asks for the capability once, before it polls, in the same call as for [commands](#commands-from-the-server).
- `ResourceExhausted` halves the number. The poll that got it keeps its place for a second, and longer each time.
- The normal queue and the worker's own each have a number. With few slots, one queue doesn't take the last slot while the other has no poll. If more tasks wait at the worker's own queue than it polls for there, that queue goes first.
- While tasks come fast, a poll waits for 10 seconds instead of 60, so that few are left waiting after a burst. `Client.Live` tells the server by the call's deadline.

One task starts all polls. It waits until there is room for one, then for a slot, and looks again. A poll that brings a task runs it on the same thread. Nothing ends a poll early to have fewer, since a task may be on its way with it: when one comes back, none takes its place. When the worker stops, its polls end as they do with a fixed number.

A fixed number of polls for workflow tasks has a loop for each poll, which begins the next one while another thread runs the task. A single poll for activities does the same.

This differs from Rust:

- A namespace can't turn it on for workers that don't ask for it (`poller_autoscaling_auto_enroll`, off by default at the server). The defaults here are the numbers that the options say.
- A poll that can never succeed, as in a namespace that doesn't exist, stops the worker, as with fixed polls. Rust's goes on and logs a warning.
- A poll that finds the server unavailable is sent again after 100 ms, and then up to 5 s, as with fixed polls. In Rust it is 200 ms to 10 s. No wait here has a random part.
- If both queues could get the next poll, the one with fewer polls does. In Rust it is left to chance.

### Tasks without a poll

The answer to a workflow task can carry activities that the task scheduled, and the answer to a start the workflow's first task ([`eager.blood`](../pkg/temporal/eager.blood)). Either way, whoever asks for a task takes a free slot first, so the limits hold. A poll that waits has a slot too, as in Rust. So a worker with `max_concurrent_activities`, or its tuner's `maximum`, no higher than its polls gets no activities this way while all of those wait.

- A worker asks for the activities on its own task queue, up to `max_eager_activity_reservations_per_workflow_task` for each workflow task. It doesn't if it has no activities, or is stopping.
- A worker leaves a way in for first tasks with its client while it polls. A start with `enable_eager_workflow_start` finds a worker of the same client on the workflow's queue that has a slot. Its two kinds of tasks come through channels, each read by one more task beside the pollers.
- If the server gives none, the slot is free again.

### Local activities on the worker

The thread that has a workflow task holds it while the code waits for local activities, and gives each attempt a thread of its own. [`local_jobs.blood`](../pkg/temporal/local_jobs.blood) decides what happens next: which attempts to make, when one has timed out or is to be tried again, and when to answer. It has no clock and no threads, and the test tools use it too.

- When 80% of the workflow task's timeout has passed, the worker answers with what it has and asks for a new task in the reply. It goes on with the same attempts in that one. If the reply has none, the task was lost, or a reset came between. Then the worker tells the attempts to stop, and the next worker to get the workflow starts them over.
- An attempt that has timed out keeps its slot until it returns, as Blood can't stop a thread. A retry can start meanwhile if there is another slot.
- The slots are shared by all workflows of a worker. The run that has waited longest gets the next one.
- A worker that is stopping goes on with its local activities, with new tasks for them if need be, as Rust's core does. Once its grace period is over, it tells them to stop and starts no more attempts. One that stops for that has no end, so the workflow still waits for it. When nothing runs any more, the worker answers with what has ended. It has the server make a new task but doesn't ask for it in the reply, so another worker gets it.
- That is Temporal's [specification](https://github.com/temporalio/features/tree/57e79c636e13a487ffec8adf9207e4e51f5594b0/features/local_activity/shutdown_sends_cancellation), which Rust's core doesn't follow: at a shutdown it waits for local activities and doesn't tell them. Go's worker tells them after its stop timeout, but drops what they give and lets the task time out.

### Threads

`standing_threads` in [`worker_tuner.blood`](../pkg/temporal/worker_tuner.blood) counts what a worker takes beside its tasks, and `tests/worker_tuner_tests.blood` compares that with a real one. The rest is explained here.

A process has 254 threads for Blood's tasks on a machine with up to 16 cores, and 16 for each core on a larger one. As many run code at once as there are cores. A task that waits keeps its thread, so the threads limit how many tasks there can be:

- A workflow task takes one, from when it is taken until it is answered.
- An activity takes two, one of them for its heartbeats. A local activity takes one.
- Each poll takes one. With `.Autoscaling`, what starts them takes one too, for each kind of task. The worker takes a few more, among them one for [commands](#commands-from-the-server) if the server has any, one for [its heartbeats](#worker-heartbeats) if the server takes them, one to read the machine if it has a tuner, one to answer for workflows that never end, two for [stopping](#overseeing-activities) and two for tasks that come without a poll.

Beyond that, a task that was taken waits for a thread while its timeout runs. Nothing fails or gets stuck, as long as the tasks that have threads end. Workflow tasks are short, but many long activities can use up the threads and hold up workflow tasks. So keep twice the activities plus the workflow tasks of all workers in a process below about 240. The two defaults together are above that: lower one if a worker really runs 100 long activities, or use a [tuner](#slots-by-the-machines-load), which knows this limit.

A failed poll is retried after a delay that grows from 100 ms to 5 s. An answer is sent again while the server is unavailable or answers `Internal`, for about a minute. `NotFound` for an answer means the task timed out or was already answered, and the worker drops it. If the namespace doesn't exist, or the server refuses the poll, the worker stops with the error.

A connection of `Client.Live` carries one call at a time, because a call has it to itself in Blood's gRPC library. So calls made at once each have their own, which is kept for later calls. A call that the server may hold, such as a poll, a query or the wait for a result, gets one whenever it needs it. The others share ten, and wait if all are busy.

A connection that is lost, as when the server restarts, is closed with those that are idle, and the next call opens another. For the call that lost it, that is `Unavailable`. A call that only runs out of time leaves the connection in use. The client sends most calls again itself ([DEFINITIONS.md](DEFINITIONS.md#clients)). While one waits for that, it has neither a connection nor one of the ten places. The calls of a worker, `result()` and updates are sent once, because the code above the client tries them again, with any `temporal.Frontend`. Otherwise each of its tries would be ten. Sending the same request again is safe: the server recognizes an answer by its task token, and a start, signal or request to cancel by its request ID. Calling `Client.start_workflow` or `signal` a second time is a new request, with a new ID.

`Worker.run` is `Worker.run_until` with a token that it cancels at the first Ctrl-C or SIGTERM. It gives the signals back at once, so the second ends the program. Linux delivers a signal to any thread that doesn't block it, and only threads started later inherit the block, so `run` reads `/proc/self/task` and fails if a thread doesn't block both.

When its token is canceled, the worker stops polling. It then waits for the tasks it has taken, sends their answers and returns. Nothing can stop an activity from outside, so one that never ends keeps the worker from stopping.

### Overseeing activities

The worker oversees its activities while the pollers run beside it ([`attempts.blood`](../pkg/temporal/attempts.blood)). It sleeps until a deadline or until there is news, and:

- **It tells an activity that its time is up.** The server's timeouts are counted from when the task came, plus five seconds, as in Rust. The heartbeat timeout starts again whenever the server has taken a heartbeat. Rust leaves out schedule-to-close, since the clocks of worker and server may differ. Ours compares no clocks: how much of that timeout was gone when the attempt started is the difference between two times in the task, both the server's.
- **It tells the server that the worker stops,** with `ShutdownWorker`. Every poll has the worker's key (`worker_instance_key`), so the server ends those that wait. The order matters: first the token is canceled, after which no poller starts another poll, and then the call is made. A poll that was just about to start comes back empty at once. The same call names the worker's sticky queue, if it has one. Answers that it sends after that no longer ask for that queue.
- **It tells activities to stop** once the worker's grace period is over, and logs which ones it still waits for. This is all that it does for local activities, as the thread that holds their workflow task watches their timeouts.
- **It passes on what the server says without being asked** ([`worker_commands.blood`](../pkg/temporal/worker_commands.blood)). See below.

An activity that was told that its time is up, or that the server no longer knows, sends no answer. The server would refuse it.

### Commands from the server

An activity without heartbeats hears of a cancellation by a [worker command](DEFINITIONS.md#without-heartbeats). Temporal sends these to a task queue that belongs to one worker, its control queue, as Nexus tasks.

- A worker calls `DescribeNamespace` once, before it polls, to hear of this and of [heartbeats](#worker-heartbeats). One without activities takes no commands, and only asks if its client sends heartbeats. If the namespace has the capability `worker_commands`, the worker polls its control queue, and names it in each poll and in each answer to a workflow task, for the activities that come with those. Otherwise it does nothing for commands. The capability is off by default, in Temporal's server v1.33.0 and in ours.
- The call comes first because a poll can wait for a minute. An activity that comes with a poll that didn't name the queue can't be canceled this way. If the server can't be reached then, the worker starts all the same and asks again.
- The queue is `temporal-sys/worker-commands/<namespace>/<key>`, as in the Rust SDK. There the workers of a process share one, and here each has its own, named by its `worker_instance_key`.
- The poll is one more thread and connection, and costs nothing else while there are no commands. It goes on while a worker that stops waits for its last activities, and is cut off when they have ended. So it doesn't have the worker's key: the server would end it too soon.
- A command names an attempt by its task token. If that runs here, it is told to stop with the reason `Requested`, just as a heartbeat's reply would. The Rust SDK does the same. Any other token is ignored.
- The Rust SDK only polls for commands if the namespace also has `worker_heartbeats` and the program hasn't turned off its own. The server doesn't need them for this, so ours polls without them too.

### Nexus tasks

[`nexus_worker.blood`](../pkg/temporal/nexus_worker.blood) polls for them, with the same desk as [polls that come and go](#polls-that-come-and-go), and [`nexus_handlers.blood`](../pkg/temporal/nexus_handlers.blood) does one without waiting or polling. The handlers are behind `temporal.Activities`, which has an operation for them with a default. So programs and tests without Nexus provide nothing new.

- A call takes two threads, one of which only waits. Nobody oversees it: the server gives up after ten seconds at most, and an answer that comes later is refused, which the worker only logs at debug level.
- The worker's tuner leaves their number alone.
- A handler needs only `temporal.Nexus` to start a workflow, and no client. Its layer was made before the worker ran, so it can't hold the worker's `Frontend`. Instead each call runs in a task of its own, and the worker waits beside it and starts what the handler asks for (`internal.handle_apart`). The test functions do the same with the server that they simulate. So the workflow starts where the code says, the handler hears how that went, and `simulate` can lose the start alone. This is why `Payments.Worker` needs `std.tasks.Tasks`, which a worker has anyway.
- An operation that a workflow does has a token with the namespace and the workflow's ID, as the other SDKs write it. A call to cancel has only that token, so any worker of the queue can cancel the workflow.
- The workflow is started with the call's request ID, so that a second call finds it, and with the callback that the call has. The server uses that to report the end to the caller.

### Worker heartbeats

A worker [tells the server about itself](DEFINITIONS.md#seeing-the-workers) ([`worker_heartbeats.blood`](../pkg/temporal/worker_heartbeats.blood)), as the Rust SDK does.

- **The client has the list of its workers,** and one call says it for all. Each worker has a thread that sleeps until the next call is due, and whichever wakes first sends it. So no thread belongs to the client, which a layer couldn't end, and it goes on when any of the workers stops.
- **The loops count** in that list what they do: slots, polls, tasks and kept histories. A `Frontend` that keeps no list ignores it. Those of the tests don't, so workers there send no heartbeats unless a test provides `temporal.internal.Frontend.WithHeartbeats`.
- What a heartbeat says of the time since the last one is counted from the last that the server took. The Rust SDK counts from the last that it tried to send, so the tasks of a lost one are missing there.
- If the namespace can't be asked at the start, the worker asks again later. The Rust SDK then sends none.
- If the server answers `Unimplemented`, the client sends no more. After any other error it goes on at the next interval.
- A stopping worker's last heartbeat goes with `ShutdownWorker`.
- **What is known of the computer** comes from [`machine.blood`](../pkg/temporal/machine.blood), a service with one job. `Machine.Live` reads `/proc` and the limits of a container under `/sys/fs/cgroup`. `Worker.run` gets it through `temporal.Activity`, so programs needn't provide one more service. Without `temporal.Host` it reads nothing, and so do the tests.

### Restarting a worker

`temporal.with_restarts` ([`restarts.blood`](../pkg/temporal/restarts.blood)) starts its own program again, with an environment variable that says it is the worker and where its notes go. The parent runs none of the caller's block, has no threads, and opens a client only to report.

**The notes** ([`crash_notes.blood`](../pkg/temporal/crash_notes.blood)) are a file with a line for each task, written before any code runs for it, and one once the worker is done with it. It has to be there first, as a trap leaves no time. A file needs nobody to read it while all is well. Once it is long, the worker writes it anew with only what is still open. The first line says that a worker has taken the file. A program that an activity starts gets the same environment, finds the line, and leaves the file alone.

The worker writes its server's address, namespace and identity into the notes, for the parent's client. Whatever `ClientOptions` may have beside those, such as a key, has to stay out of the file: the parent would have to get it from the environment, as the worker does. The file has the mode 600 from the start, as the worker's runs and activities are named in it. The parent removes it when it ends.

A layer around `temporal.Frontend` notes the tasks as they come. That a worker is done with one it can't see in the answers, as some tasks get none: a workflow task that fails again is left to time out. So the worker's loops say it, with `Frontend.task_ended`. A workflow that never ends still counts as in progress. A layer around `temporal.Activities` drops the note of an activity as soon as it raises `WillCompleteAsync`. Its token stays good, so the server would accept a report and fail an activity that is going well.

**A report** is an ordinary failed task. The server refuses it if the task is over, so one report too many does no harm. Only a workflow task's first attempt is reported, as a worker does: the server gives a failed one out again at once, and the next would crash without a pause. The parent also sends `ShutdownWorker` for the worker that is gone, so that no task waits on its sticky queue.

**A run is suspect** if its workflow task was in progress in an earlier crash. Crashes count together as long as no worker has run for a minute in between, and the last one always counts. So workflows that take turns in crashing the worker are found too. With [runners](#workflow-code-in-runners) a workflow task only counts once a local activity has begun for it, as nothing else of a workflow runs in the worker.

**The worker notices that its parent is gone** because its stdin, a pipe, has hung up. `std.sys.Poll` says so without reading. `Worker.run` knows of the parent from `temporal.Activity`, a service that it has in any case, so it needs no access to the environment.

`tests/restarts_tests.blood` crashes workers at random moments on our server in memory, and plants mistakes that its rules have to find. `tools/check-restarts.sh` does it with real processes.

### Workflow code in runners

With `temporal.runners.Forked` ([`pkg/temporal/runners`](../pkg/temporal/runners/forked.blood)) the code of workflows runs in other processes. A trap can't be contained inside a Blood program, but it only ends its own process.

**The processes.** `Worker.run` forks before it opens anything and before it has threads. Each copy is a *keeper*, one for each processor. It forks a *runner*, waits for its end, tells the worker how that was, and forks the next. A keeper runs no code of the user, so it stays what it was at the start. That is why it forks the runners: the worker can't, as it has threads by then. `main` runs once, as a fork copies the program with its registered workflows. A fork without `exec` in a program with threads isn't safe, because a lock that another thread holds stays locked in the copy. So `run` counts the threads first, and fails if there is more than one.

**What a copy has of the worker's.** It closes all it got but the standard streams and its own pipes: connections, files, ports, and the pipes of other keepers. Closing a copy writes nothing and says nothing to the other side. Without that a port or a locked file would stay taken after the worker gives it up. A runner ends with `_exit`, so no `defer` of the layers around the worker runs there.

**Pipes.** A keeper and its runner have four to the worker: requests, answers, news of a runner's end, and orders to the keeper. The end of the orders tells a keeper that the worker is gone, also after SIGKILL. It then ends its runner and itself. The worker's ends are closed in programs that activities start, or one that outlives the worker would hold them open. The worker waits for an answer in a C function for two milliseconds, and after that in a way that lends its processor to other tasks. Blood counts a task in a C function as one that computes, so a few workflows without an end would hold up heartbeats and activities.

**Whose fault it was.** The worker does one request at a time with a runner, and an answer has the number of its request. If a runner ends without having read the request to its end, that says nothing about the request, and the next runner gets it. If it has read it all, the code trapped, or somebody killed the runner. The keeper knows: it has the exit status, and has read what the runner wrote to stderr, which says where a trap was. After a trap the worker doesn't run the code again unless there is something to find out. If somebody killed the runner, another gets the request once.

**What fails** ([`lost_runners.blood`](../pkg/temporal/lost_runners.blood)). A task can come with queries and new updates. If its code traps, the worker has it run again without the queries. If that goes well it asks each query alone, and those that trap fail. If it traps again and there are updates, the worker takes them one after the other, with the later ones rejected for the time being. An update that can only be rejected or accepted unasked has a validator that traps, so it is rejected. If the code also traps with the update accepted, at the same place, that is its handler, and the task fails. Nothing of these tries reaches the server but the last.

**Limits.** A runner has the system end it after two seconds of processor time for one request (`setitimer`). A workflow only computes, so more than that is a loop without an end, however busy the machine is. A loop that catches every wait traps before. If a runner says nothing because the machine doesn't let it run, the worker gives up on it when the task has to be answered, after 80 % of the workflow task timeout.

**Histories.** A runner keeps them as the worker does ([Kept histories](#kept-histories)), with what the engine has read of them. A run's next task goes to the same runner with only the new events, and names the request since which that runner has the others. The worker notes that only once the server has taken the answer. If that runner is busy for more than a millisecond, or no longer has the events, the task goes to any runner with the whole history. So does all that comes after a trap.

**In the worker** little changes. It asks for runners in `temporal.Activity`, a service that it has in any case, so nobody who calls `Worker.run` has to name another. Without the layer it runs the code itself as before. What a runner does with a request is in [`code_runners.blood`](../pkg/temporal/code_runners.blood). The processes are in a package by themselves because it calls C functions: a project that fetches a package which declares any has to allow that, whether it uses them or not.

**Cost.** On a machine with four processors that also ran the server and the client, with activities that do nothing. Each number is the middle one of three runs:

| Load | In the worker | In runners |
|---|---|---|
| One workflow, 100 activities one after the other | 0.5 ms a workflow task | 0.7 ms |
| 50 workflows at once, 10 activities each | 5,600 workflow tasks a second, 0.8 ms | 4,200, 2.2 ms |
| 20 workflows at once, 100 activities each | 5,000 workflow tasks a second, 1.1 ms | 3,600, 2.5 ms |
| 4 workflows at once, 500 activities each (3,000 events) | 1,600 workflow tasks a second, 1.3 ms | 1,600, 1.5 ms |
| Memory at the start | 6 MB | 7 MB |
| Memory after all of these | 117 MB | 150 MB |

The times are medians, from the start of the workflow task to its answer. So runners cost most, up to a third of the throughput, where all processors are busy with tasks that do almost nothing.

`tests/worker_sim.blood` runs the worker's loops with runners that are lost before, during and after their answer, or say nothing. `pkg/temporal/runners/forked_tests.blood` does that to the pipes. `tests/crossing_tests.blood` has runners answer every recorded history, and finds out which of several updates and queries traps. `tools/check-runners.sh` has real workers, with traps in each place, endless loops, signals and SIGKILL.

`Greetings.Worker` knows each activity by two names: its name on the wire, and its operation's whole path. A worker looks up a task's name among its registered activities and asks for the path, so an activity can be registered under any name, and one that isn't registered is refused even if its layer is provided. A set of workflows written by hand can be registered too, if it says its `names`. The tests do that.

## The server

[SERVICES.md](SERVICES.md) defines the server's parts and what each owns. This section describes how they work today.

Each RPC is one transaction: load the run's state, append events, and write both back if nothing else changed the run in between.

- **Workflow tasks.** A run has at most one. Events that arrive while a worker holds it are buffered and written when it completes, with the ends of activities last. If a completion would close the workflow with events still buffered, it fails with `UnhandledCommand` and the workflow runs again.
- **Failed workflow tasks.** The first failure is recorded. Retries aren't written to history until one completes, so a broken worker doesn't grow the history. From the fourth attempt, the task's timeout grows.
- **Invalid commands.** They fail the workflow task with Temporal's cause and message, and nothing else from that completion is applied.
- **Cancellation.** The first request to cancel a workflow is recorded, and the workflow decides what to do. A canceled activity that no worker has ends at once. One that is running finds out from its next heartbeat or by a command, and isn't retried if it fails.
- **Commands to workers.** They are off by default, as on Temporal's server, and `--worker-commands` turns them on. The namespace then says that it has them. History notes with each attempt that starts on which queue its worker takes them. If the workflow cancels the activity, or closes in any way, the write is followed by a command with the attempt's token (`pkg/temporal/server/worker_commands.blood`). A worker gets one request for all of its activities in a write. An attempt that times out sends none, and no worker has one that waits for a retry. These are Temporal's cases ([workflow_task_completed_handler.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go#L828), [mutable_state_impl.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/workflow/mutable_state_impl.go#L4893)). A command that no worker takes within five seconds is dropped, as there. Temporal stores a command until it has tried to deliver it. Ours are only in memory, since nothing may depend on them.
- **The list of workers.** It is only in memory too, as in Temporal ([`registry_impl.go`](https://github.com/temporalio/temporal/blob/v1.33.0/service/matching/workers/registry_impl.go)): [`workers.blood`](../pkg/temporal/server/workers.blood) keeps each worker's last heartbeat for five minutes, and looks for old ones every minute. It holds a million, and then forgets the oldest that are over a minute old. `ShutdownWorker` can bring a last heartbeat, and so can a poll. [`worker_query.blood`](../pkg/temporal/server/worker_query.blood) reads the filter with the parser of workflow lists. `tests/workers_tests.blood` compares its answers with those that a real server gave to 107 queries. Ours always sorts by the worker's key.
- **Reset.** The new run starts with a copy of the old one's history up to the point, which has to be in a workflow task. That task fails, which marks the reset, and a new one runs the workflow from there. An activity that was pending starts over, and a timer keeps its deadline. The run that was open, if any, is terminated in the same write that creates the new one. Updates that the old run took after the point are in the new history as admitted, with their input, so its first task gets them again. Copying the history is a step before that: if the write then fails, the copy belongs to no run and nothing sees it.
- **Deleting.** A client only asks for it, and a task of the transfer queue does it (`pkg/temporal/server/deletion.blood`). An open run is terminated first, and the task that tells others of its end then deletes it. The task for a closed run waits until others know. Then visibility gets a task to delete the record, the workflow ID loses its current run if this is the one, and the run goes with the events that no other run has. These are three writes. After a crash between them the run is still there, and the task starts over. A client that waits for the end of the run gets its last event, one that waits for an update or a query hears that it can't have it. Tasks that are left find no run and are dropped, those of the timer queue when they are due. If a request names a run that isn't there, our message names it by its run ID alone. An activity without a workflow is deleted in the same way. A client that waits for it gets it as it was last.
- **Continue-as-new.** The run closes and the next one starts in the same write, so the workflow ID always has a current run. The next run waits for the interval the workflow asked for, and starts at least a second after the last one did. An update that no worker has accepted is sent to the next run.
- **Signal-with-start.** The signal goes to the open run. Without one, the server creates a run that has the signal before its first workflow task, in one write. The request ID is the signal's, so a request sent again finds the current run by it, open or closed, before the ID policies are looked at. A run that waits to retry gets its first task at once, as in Temporal. A signal by itself doesn't end that wait.
- **Activity retries.** They happen inside the server. History shows one started event, for the last attempt.
- **Activity timeouts.** Schedule-to-close covers all attempts. It limits the other timeouts, and fills in for schedule-to-start and start-to-close if they are unset. Once a retry would start after it, there are no more. An attempt that timed out then ends the activity as a schedule-to-close timeout, whichever timeout it hit. Schedule-to-start is how long an attempt may wait for a worker, not counting its backoff, and it isn't retried. If several are due together, the order is by time, then by activity, then start-to-close, schedule-to-start, schedule-to-close, heartbeat.
- **Heartbeats.** A heartbeat puts off the activity's heartbeat timeout, and its details go to the next attempt.
- **Queries.** They are held in memory and never written. While a workflow task is waiting or running, a query goes out with the next one, so its answer reflects every earlier event. Otherwise the next poll gets it with the whole history.
- **Updates.** An update goes to a worker as a message with the next workflow task. If none is waiting, the server makes a speculative one, whose events aren't in history. They are written if the worker accepts the update or issues a command, or if another event comes first. If all the worker did was reject updates, they are dropped. A speculative task that no worker takes within 5 seconds times out, and an ordinary one follows. A client's call waits up to 20 seconds for the stage it asked for, and then gets the stage reached.
- **Update-with-start.** The server checks the start and the update before it does either (`pkg/temporal/server/update_with_start.blood`). If the last run has completed an update with this ID, the client gets its outcome, whatever the ID policies say. An open run gets the update if the start would use it, if it was started by this same request, or if it has this update already. Otherwise the server starts a run. The update is in the new run's memory from the moment the run is written, so its first workflow task has it, and nobody sees the run without it. As in Temporal, the update isn't stored until a worker accepts it. After a crash the run can be there without it, and the client sends both again: the request ID finds the run, and it gets the update. If an open run closes before it takes the update, the server tries once more from the beginning, which may start a new run. If the call started that run itself, it says so, and that the update was aborted.
- **What is lost in a restart.** An update no worker has accepted yet, and a speculative task, are only in the server's memory (`RunMemory` in `pkg/temporal/server/run_memory.blood`). A restart loses them, and so does a request that fails while it changes the run, or an hour without the run being read again. The waiting client gets `Unavailable`, and the SDK sends the update again with the same ID. An accepted update is stored.
- **Time.** `next_wakeup()` says when the next timer or timeout is due, and `tick(now)` fires what is. Both read the timer queue.
- **Activities without a workflow.** One that a client starts is a run too, without events and without workflow tasks (`pkg/temporal/server/standalone_activities.blood`). Its `PendingActivity` is in the list where a workflow's activities are, so attempts, timeouts, heartbeats, tokens, queues and shards are the same code. Two things differ: when the activity ends, the run closes with an outcome instead of an event, and a few rules are Temporal's for this kind (a retry has to start before the deadline, and `next_retry_delay` of 0 leaves the wait to the policy). What the client asked for, its cancellation and the outcome are in `MutableState.standalone`. They are stored in `chasm_node_maps`, and the current run of an ID in `current_chasm_executions`, so an activity and a workflow can have the same ID. In visibility it is a record in a division of its own. `tests/standalone_sim.blood` simulates them.
- **The server's own workflows.** A schedule is a run with a state machine instead of workflow tasks (`pkg/temporal/server/machines.blood`). `Machine.step` is a function from the machine's state and what has happened to its next state, what it wants done, and when it goes on. History does the rest with its queues. What a schedule decides is in `pkg/temporal/server/scheduler`, and `pkg/temporal/server/schedules.blood` joins the two. While a schedule still has something to do it decides on nothing new, as Temporal's workflow waits for each call it makes. Its state is Temporal's `StartScheduleArgs`, in the table for its newer state machines (`chasm_node_maps`), and is as bounded as Temporal's: 1000 starts and 1000 backfills waiting, and the last 10 actions. It also knows its last 100 requests by their IDs.
- **Batch operations.** A job is a state machine as well (`pkg/temporal/server/batches.blood`), where Temporal has a workflow with one long activity. Its limits are that activity's: pages of 1000 workflows, five at once, 50 a second or fewer if the client says so, and up to 50 retries for each, with a short wait if a part of the server can't be reached. What is left of the page is stored after each step, so after a crash it goes on with the next workflow, where Temporal starts the page again. The counts change when a page is done, as there, but are told at once: Temporal's worker tells them every few seconds. One that is stopped while it waits for its limit does nothing more.
- **Worker deployments.** A deployment is a state machine too (`pkg/temporal/server/deployments.blood`), with all its versions in one record, where Temporal has a workflow for each. It decides which version is the current and which the ramping one, and tells each task queue that this concerns. Until all have heard, `DescribeWorkerDeployment` says that the routing is `InProgress`. A new version can't take over from the current one if it would leave behind a queue that has tasks or got one in the last 30 seconds, unless the client insists. Every three minutes it has visibility count the open workflows that are pinned to a version which gets no new ones. At zero the version has drained.
- **Nexus operations.** The command writes `NexusOperationScheduled` and a `PendingOperation`, with a task in the transfer queue (`pkg/temporal/server/operations.blood`). That task makes the call: the request goes to the matching of the namespace that the endpoint leads to, where it waits for a poll like a command to a worker (`pkg/temporal/server/nexus_tasks.blood`). This is the only way from one namespace to another. The calls that are made and the answers go through `Server`, as a namespace only knows itself. A request is only in memory, as on Temporal's server. There the task that makes the call lasts until the answer comes, so a restart makes it again at once. Here the run also has a timer task for whatever is next due of its operations, and when a call's time is up without a trace of it, that makes it again. All calls for an operation have the same request ID. Operations are stored as Temporal's state machines (`sub_state_machines_by_type`). `tests/nexus_sim.blood` simulates them.
- **Nexus operations without a workflow.** As for activities, one that a client starts is a run without events (`pkg/temporal/server/standalone_operations.blood`), whose `PendingOperation` is where a workflow's operations are. So calls, retries, timeouts, cancellations and callbacks are the same code, and only what an operation's start and end write differs. When it ends, the run closes with an outcome. What the client asked for, what its handler linked to and the outcome are in `MutableState.standalone_operation`, stored in `chasm_node_maps` with the archetype that Temporal has for them. One that runs out of time while it waits for its next call is ended by that call, as on Temporal's server, which shows in its last failure.
- **Callbacks.** A workflow that does an operation has a callback with a token, which says which operation of which run it is for (`pkg/temporal/server/callbacks.blood`). The write that closes its last run makes that due, with a task in the transfer queue. The task makes up the result from the closing event, and `Server` gives it to the workflow that called. If that was reset since, its current run gets it. Then the closed run notes how it went. As long as it can go better later, the run's timer task tries again. That is the only thing that a closed run still has to do, apart from being deleted.
- **Transfer queue.** The write that schedules a workflow task or an activity also stores a task to give it to matching. Every poll and `tick` first gives matching what waits there. A task that fails is done again the next time, and finished ones are deleted as in the timer queue. So a crash can give matching a task twice, and history starts it once. A speculative workflow task goes to matching without being stored. See `pkg/temporal/server/transfer_queue.blood`.
- **Visibility queue.** The write that starts a run, changes its memo or search attributes, or closes it also stores a task to record that in visibility. Each `tick` does what waits. A task reads the run as it is then, and its number says which of two records is newer, so late and repeated tasks do no harm. Nobody waits for one: if it fails, `tick` says nothing and tries again the next time, and `next_wakeup()` doesn't count it. See `pkg/temporal/server/visibility_queue.blood`.
- **Lists and counts.** The store gives records in the order of a list, and the server picks those that the query matches (`pkg/temporal/server/visibility.blood`, `pkg/temporal/server/visibility_query.blood`). A page token has the place of the page's last run, so a run that changes meanwhile may be seen twice or not at all, as in Temporal.
- **Timer queue.** A timer, a timeout, a retry's backoff and a run's delayed start are tasks in the store, written together with the run's state. As in Temporal, only the next of a run's timers has a task, and only the next of its activities' timeouts. A task says where to look, and the run's state decides what is due. Finished tasks are deleted about every 30 seconds, so a restart does some of them again, which changes nothing. A speculative workflow task's timeout is only in memory, like the task. See `pkg/temporal/server/timer_queue.blood`.
- **Task tokens.** They hold the namespace's ID, the run, the event and the attempt. An answer for an attempt that is over gets `NotFound`, and one that names another namespace than the token's is refused.

Each shard has one queue of each kind ([SERVICES.md](SERVICES.md#shards)). A namespace has one shard unless the program that runs the server asks for more.

### Namespaces

A namespace shares nothing with the others. [`namespaces.blood`](../pkg/temporal/server/namespaces.blood) has a `Queries` for each, with its shards, task queues, workers, timers and batch jobs. All that is stored has the namespace's ID first in its key. So a call reads and writes one namespace, and so does whatever `tick` does for it.

- **Its ID** is a UUID, and its name is only in its record. `default` has the same ID on every test's server, as a schedule's jitter depends on it. The server program draws one for a new database.
- **Shards.** Each namespace has its own, where Temporal's are for all of them together. A shard's row, which every write of history reads and a new owner changes, would otherwise join them.
- **Which there are.** A new store gets `default` and `temporal-system`, which clients of Temporal can see too. Nothing of ours is in the second.
- **Commands for another namespace.** A child, a signal or a request to cancel for one fails the workflow task, as on Temporal's server unless `system.enableCrossNamespaceCommands` is on. If nobody has the name, the call fails and the task stays.
- **Retention.** The write that closes a run also stores a timer task to delete it, after the time that its namespace says then. A change of that time is for runs that close later. Temporal adds up to half an hour at random, and ours doesn't. A test's own server keeps everything, so that a test that moves its clock by months still finds its workflows: `temporal.server.set_deletes_old_runs` changes that.
- **Deletion.** One write renames the record, marks it as deleted and says when it goes. From then on clients get `NamespaceNotFound`, and the name is free. After four seconds, about as long as Temporal takes, `tick` deletes its runs, 100 at a time, then what matching and visibility have of it, and the record at last. After a crash it goes on. A client that already waits for an open run hears that it was terminated, one that waits for an update that it was aborted, and a query finds no run. All of that is as on Temporal's server, and at about the same time. A poll gets an empty answer, here at once and there after about six seconds. Who waits for an activity hears of its end too, where Temporal lets the call time out. On Temporal's server two workflows in `temporal-system` do this, which would have one namespace write about another.
- **Quiet ones.** With more than one in use, `tick` passes over those that have nothing to do until a call comes or a timer is due. So 1,000 that do nothing cost the server program 0.5% of a core, 4 MB of memory and 1.5 MB in the file. They write nothing at rest. After a start each raises its shard's range ID once, and then saves no positions until something happens.

### Storage

A write names the version of the run it expects, and fails if the stored one differs. That check is the same in memory and in SQLite, so both refuse the same writes.

There are three stores: `Executions` for history (`pkg/temporal/server/persistence/executions`), `Tasks` for matching (`pkg/temporal/server/persistence/tasks`), with its tasks and what it knows of each task queue, and `Visibility` for lists (`pkg/temporal/server/persistence/visibility`). Each can be in memory or in SQLite. No write covers two of them, and none uses another. The services and the stores in memory are part of the server's package, because a project that uses ours has to approve each package below it by name. Those in SQLite are in one of their own, `temporal.server.sqlite` (`pkg/temporal/server/sqlite`), so that a project with tests doesn't fetch and read SQLite, which it never uses. They share one file and its connection, `temporal.server.sqlite.Connection`, as Temporal's stores do. The file has a write-ahead log, and only one server can have it open.

**When a write is safe.** `serve_grpc` works in passes. Each takes what has come in on every connection, does it, commits all of it at once, and only then answers. `pass` in `pkg/temporal/server/commits.blood` is the one place that lets answers out. With 20 clients at a time, a workflow with one activity so takes 0.6 waits for the disk, where a commit for each write took 11.

Temporal commits each write by itself: every request has a goroutine and a transaction of its own ([execution.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/sql/execution.go#L351)). Ours is as safe, for these reasons:

- Nobody is told of anything that isn't on the disk, as with Temporal. A crash undoes the last pass, which nobody was told of.
- A store refuses a write for itself alone. It is undone, and the rest of the pass stays.
- After a commit that fails, such as on a full disk, what is in memory is ahead of the file. So `serve_grpc` drops all of it, closes its connections without an answer and ends with `Unsaved`. The server program then starts again from the file, as after a crash. Clients see a lost connection and ask again.

`Frontend.InProcess` has no passes. There each write is safe once it returns.

`Executions` also has the namespaces' records, with the search attributes that each defines. As on Temporal's SQL stores, each is a name for one of a fixed number of columns, such as `Int01` (`pkg/temporal/server/custom_attributes.blood`). Everything stored has the column's name, and requests and answers are translated where they enter and leave. So a removed attribute disappears from every answer at once, and a new one that gets its column shows the values that are still there.

The tables are those of Temporal's SQL persistence, with Temporal's own records in them (`proto/temporal/server/api/persistence/v1`). Six differ in their keys, `shards`, `timer_tasks`, `transfer_tasks`, `visibility_tasks`, `history_node` and `history_tree`: each has the namespace's ID, `namespace_id`, as its first column. Temporal keeps these by shard, and all namespaces share its shards. With a column of its own, a namespace can have its own shards, and no write touches what another one reads. `record.blood` beside each service turns what we keep into those records and back. It only writes the rows that changed. The store in SQLite keeps up to 1000 open runs in memory as they are in the file, so that a run isn't read again for every step.

History is stored in batches, each a node of a branch. A reset forks a branch: the new run reads the events before that point from the old run's branch, and writes its own after them. A workflow can only be reset to the end of a batch. SQLite here is written in Blood, so tests can run it on a simulated disk.

### Matching

Matching stores the tasks that no worker has taken, and decides which one a poll gets. Temporal makes that choice in ways a client can't predict, so ours follows its rules and leaves the choices to a service, `Dispatch`. The rules are in `pkg/temporal/server/matching.blood`, taken from Temporal v1.33.0's source (`service/matching/matcher_data.go`, `service/matching/pri_matcher.go` and `client/matching/loadbalancer.go`).

- A task queue has four partitions by default. Partition 0 is the root. Each task is written to a random one, and each poll reads a random one.
- Tasks in a partition wait in the order of their priority, and with the same one in the order they arrived. History gives matching the tasks it has at that moment in any order.
- Each other partition forwards its first task to the root, one at a time. If no poll takes it within 60 seconds, it goes back.
- A poll on a partition with nothing to offer goes to the root. At the root, forwarded tasks come before the root's own of the same priority, in no fixed order.
- A partition stops forwarding while its oldest task is over 5 seconds old, unless it hasn't seen a poll for 200 ms. The root refuses forwarded tasks while its own oldest is that old.

So a poll can find nothing while a task waits in another partition.

A task only names a run, an event and an attempt, and which version of a worker it is for. When a poll gets one, matching asks history to record the start. If history says that the task no longer waits, matching drops it and offers the poll the next one. Each start has its own request ID. If the call fails, matching repeats it once with the same ID, and history gives the same answer again if it had recorded the start. If that fails too, the poll fails and the task stays. Finished tasks are deleted about every 15 seconds, so matching offers some of them again after a restart. What is at the root is only in memory.

`Dispatch.Fifo`, the default, has one partition and is first in, first out. The simulator uses four partitions with random choices, and sometimes has history put its tasks off. The conformance tests follow the order in a recording.

Our polls never wait inside the server. This leaves out one path Temporal has, where a waiting poll takes a task the moment it arrives. Fairness and rate limits aren't modeled either.

**Advice on polls.** With each task, matching tells the worker whether one poll more or fewer would be better (`pkg/temporal/server/poller_scaling.blood`, after `MakePollerScalingDecision` in Temporal's `physical_task_queue_manager.go`): fewer if the poll waited for 5 seconds, more if the task waited for over 200 ms or if more tasks come than find a poll that waits. Over gRPC a poll that waits is asked for again and again, and says since when. A task that is newer than the poll that gets it counts as one that found a poll. Temporal decides that when the task arrives, which comes to the same. A query counts as a task when a worker gets it, though, and in Temporal when it arrives. The counts are only in memory, as there.

**Sticky queues.** A worker that keeps a run in memory can ask, with each answer, for the run's next workflow task on a queue of its own (`pkg/temporal/server/sticky.blood`). The task then has only the events since the last one, and a query has none. A query goes to the sticky queue first too. The run goes back to its normal queue, with the whole history, when an answer doesn't ask again, when a task fails or times out, when it moves to another version, and after `ResetStickyTaskQueue`. A task that nobody takes in time is timed out and scheduled again on the normal queue. If nobody has polled the sticky queue for 10 seconds, or its worker said that it stops, matching gives the task to the normal queue at once. It does so too for a run that isn't pinned, if its queue now sends it to another version than the one it was on.

**Versions.** A worker with versioning only gets tasks for its version. `pkg/temporal/server/user_data.blood` holds what each partition knows of the deployments whose workers poll the queue. One partition owns that data and the others copy it, so they can be behind. A copy catches up when a worker polls its partition, and when a deployment tells the queue something, which it repeats until every copy has it. `pkg/temporal/server/routing.blood` decides from that data which version a task goes to, each time that a worker polls. So a task that waits when the current version changes goes to the new one.

A partition that is behind may still send a workflow's first task to the version that was current before, as Temporal's can. It can't send a run back that has moved on: a task says by which revision of the routing its run got to its version, and an older routing doesn't count for it. A pinned workflow's task names its version, and no routing counts.

History decides whether a task starts (`pkg/temporal/server/worker_versioning.blood`). A workflow that isn't pinned moves when a worker of another version gets its next workflow task. It is then in transition until a worker of that version completes one. If such a worker would get one of its activities first, that starts the move, and the activity waits: a workflow never has activities on a version that hasn't seen it, unless they are on a queue that its own version doesn't poll. During a move no activity starts, and afterwards history gives matching those that wait once more.

**Moving a run by hand.** `UpdateWorkflowExecutionOptions` and a reset change the versioning override and the priority of an open run (`pkg/temporal/server/workflow_options.blood`). The change is an event, `WorkflowExecutionOptionsUpdated`, with all options as they are then, so a reset and a replay do the same again. If the run then goes to another version, it leaves its worker's own queue, and history gives matching the workflow task that waits once more, and the activities. Each task has a number, its `stamp`, and the older ones no longer start. A workflow task that a worker has goes on, and one that is only in memory isn't given again: it times out after five seconds, and the next goes to the right version. An override that comes while the run moves by itself only counts [after that move](TEMPORAL_BUGS.md#an-override-that-comes-during-a-move-has-to-wait).

`pkg/temporal/server/overrides.blood` decides what a run starts with: an override from whoever starts it, or the version of its parent or of the run before it. The start event says so, and a reset reads it from there. For a child or a run on another task queue, history first asks matching whether the version has workers there. An override counts before what the workers say, so a pinned run doesn't move while it has one. One for a single task goes when a worker of its version completes a task.

### gRPC

`serve_grpc` puts the server on a socket. One task owns every connection, because request handlers in Blood's gRPC library can't share state between connections. It takes up to 64 frames from each in a pass, so that a busy connection doesn't hold up the others' answers. A poll that finds nothing is parked and answered when there is a task, or after 60 seconds. A wait for a run's events ends after 20 seconds, as on Temporal's server.

**Waiting for a run.** A client that waits for a workflow's end or its next events, or for an activity without a workflow, keeps a call open, and there can be thousands. Every write to a run goes through `Queries.prepare` or `drop_run`, which note the run if `Settings.notes_changes` is on. In each pass, after `tick`, `Serving` marks the calls that wait for a run that was noted, by the place of its namespace and its ID. Only those are looked at again, and those whose time is up. A look that fails is made again in a later pass, as nobody writes while the store is down. Before, the server looked at each run in every pass. With 500 workflows of 10 activities started a second for 15 seconds, and a client waiting for each, 1,402 of the 7,500 were done four minutes later, and 118 with SQLite. Now all are 43 seconds after the last start, and 99 with SQLite. Polls, queries and updates are still looked at whenever the server has done something.

It serves plaintext connections on one core.

## Pinned versions

| | Version |
|---|---|
| Blood | 0.0.30 |
| Temporal server | v1.33.0 |
| Temporal CLI, which contains that server | v1.11.0 |
| Temporal API protos | v1.64.3 |
| Rust SDK, the model for ours | 1.4.0 |

`tools/dev-server.sh` downloads the CLI and checks it against a pinned checksum. The Temporal server and its protos must be updated together, and the [conformance fixtures](TESTING.md#conformance) recorded again.
