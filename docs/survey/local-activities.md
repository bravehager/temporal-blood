# Survey: local activities

A local activity runs inside the worker that holds the workflow task. The server
doesn't schedule it, and learns of it only from a marker with the result. This is
what Temporal's server and SDKs do with one, and what that means for the design
in [DESIGN.md](../DESIGN.md) and [DEFINITIONS.md](../DEFINITIONS.md). Local
activities aren't built here.

Checked against source at the releases below on 2026-12-29. "Seen" marks what
was also tried on a real 1.33.0 server, by answering workflow tasks by hand. No
other SDK was run. What is only reasoned, not read or tried, says so.

| Source | Release | Links below are relative to |
|---|---|---|
| Rust SDK | v1.4.0 | `https://github.com/temporalio/sdk-rust/blob/v1.4.0/crates/` |
| Go SDK | v1.53.0 | `https://github.com/temporalio/sdk-go/blob/v1.53.0/` |
| Java SDK | v1.42.0 | `https://github.com/temporalio/sdk-java/blob/v1.42.0/temporal-sdk/src/main/java/io/temporal/` |
| TypeScript SDK | v1.28.0 | `https://github.com/temporalio/sdk-typescript/blob/v1.28.0/packages/` |
| Python SDK | 1.38.0 | `https://github.com/temporalio/sdk-python/blob/1.38.0/temporalio/` |
| .NET SDK | 1.23.0 | `https://github.com/temporalio/sdk-dotnet/blob/1.23.0/src/Temporalio/` |
| Ruby SDK | v1.9.0 | `https://github.com/temporalio/sdk-ruby/blob/v1.9.0/temporalio/lib/temporalio/` |
| Temporal server | v1.33.0 | `https://github.com/temporalio/temporal/blob/v1.33.0/service/history/` |
| API | v1.64.3 | `https://github.com/temporalio/api/blob/v1.64.3/` |
| Features | 57e79c6 | `https://github.com/temporalio/features/tree/57e79c636e13a487ffec8adf9207e4e51f5594b0/features/` |
| Documentation | c620183 | `https://github.com/temporalio/documentation/blob/c620183f3354f93e0d6d8746b61fcd0cdbf69a94/docs/` |

TypeScript, Python, .NET and Ruby are built on the same core as Rust
(`sdk-core`), so what is said of the core holds for all five.

## The protocol

### The marker

A worker records a result with a `RecordMarker` command. The server writes it
down as `MarkerRecorded` and never reads it: it checks only that the marker has a
name, that the name isn't too long, and the size of the details
(`api/command_attr_validator.go#L199-L215`,
`api/respondworkflowtaskcompleted/workflow_task_completed_handler.go#L1131-L1154`).
A marker without a name fails the task with `BadRecordMarkerAttributes` (seen).
Details over the size limit terminate the workflow.

The contents are each SDK's own. The core's marker is named `core_local_activity`
(`protos/src/protos/constants.rs#L7`):

| Where | What |
|---|---|
| `details["data"]` | One JSON payload, below (`protos/src/protos/mod.rs#L972-L988`) |
| `details["result"]` | The result's payload. Missing if it failed |
| `details["input"]` | The arguments, only if asked for |
| `failure` | The failure, the timeout or the cancellation, without the `ActivityFailure` that the workflow gets around the last two |
| `header` | Always empty |
| The command's `user_metadata` | The summary |

`data` is a `LocalActivityMarkerData`
(`protos/protos/local/temporal/sdk/core/external_data/external_data.proto#L14-L41`):

| Field | Meaning |
|---|---|
| `seq` | The number the workflow's code gave it. Replay finds the activity by this |
| `activity_id`, `activity_type` | Checked on replay, not used to find it |
| `attempt` | The attempt that ended it, counted from 1 across all retries |
| `complete_time` | When it ended, in workflow time: the time at which the code started it, plus how long the last attempt ran |
| `activation_index` | Which turn of the code within the workflow task got the result. Missing in older markers |
| `backoff` | Set if it will be tried again after a timer |
| `original_schedule_time` | When the first attempt was scheduled, by the wall clock. The schedule-to-close timeout counts from here |
| `local_activity_origin` | The number and ID of the first attempt, only with `backoff` |

Go and Java call their marker `LocalActivity` and share nothing else. Go has
`data` (ID, type, time, attempt, backoff) and `result`
(`internal/internal_event_handlers.go#L207-L213`, `#L1872-L1904`). Java has
`activityId`, `type`, `time`, `meta`, `result` and by default `input`
(`internal/history/LocalActivityMarkerUtils.java#L10-L18`). No SDK can replay
another's, except those that share the core.

### When it is written

The command is made when the result arrives, before the code sees it. So whatever
the code does because of the result comes after the marker
(`sdk-core/src/worker/workflow/machines/local_activity_state_machine.rs#L741-L780`).
Nothing is sent yet. The worker keeps the workflow task open while any local
activity runs, and answers it once, with all commands
(`sdk-core/src/worker/workflow/managed_run.rs#L838-L905`). Two activities one
after the other and then a timer give:

```text
WorkflowTaskScheduled, WorkflowTaskStarted, WorkflowTaskCompleted,
MarkerRecorded, MarkerRecorded, TimerStarted
```

The commands from before the first result are held back too. A timer started next
to a slow local activity starts on the server only when the task is answered.

### Heartbeats

A workflow task times out, after 10 seconds by default. At 80% of that the worker
answers the task with the commands it has so far and sets
`force_create_new_workflow_task`
(`sdk-core/src/worker/workflow/mod.rs#L119`, `sdk-core/src/worker/workflow/managed_run.rs#L943-L960`,
`#L1539-L1560`). The server then schedules another task at once, though nothing
happened. The activity keeps running, and its result goes into a later task. Go
and Java use 80% too (`internal/internal_task_pollers.go#L46`,
`internal/Config.java#L7`).

The worker also sets `return_new_workflow_task`, and the reply then holds the next
task, already started. It never goes to the queue, so no other worker can take it
(`api/respondworkflowtaskcompleted/api.go#L595-L665`). Two heartbeats and a close
look like this (seen):

```text
 1 WorkflowExecutionStarted
 2 WorkflowTaskScheduled   3 WorkflowTaskStarted   4 WorkflowTaskCompleted
 5 WorkflowTaskScheduled   6 WorkflowTaskStarted   7 WorkflowTaskCompleted
 8 WorkflowTaskScheduled   9 WorkflowTaskStarted  10 WorkflowTaskCompleted
11 MarkerRecorded         12 WorkflowExecutionCompleted
```

Three details matter:

- **The returned task has only the new events**, here 4 to 6 and then 7 to 9 (seen). The server takes for granted that the worker still has the rest. For that reason the core doesn't ask for it when its cache is off (`sdk-core/src/worker/workflow/mod.rs#L426-L431`).
- **Signals and requests to cancel that came meanwhile** are written after the task's commands and before the next `WorkflowTaskScheduled` (seen). The workflow sees them at the next heartbeat. The documentation says it must wait until the local activities finish (`encyclopedia/activities/local-activity.mdx`), which is too strong.
- **Heartbeats that do nothing end after 30 minutes.** The server times such a task out and answers `NotFound` (`api/respondworkflowtaskcompleted/api.go#L326-L356`, `#L801-L805`; the limit is `history.workflowTaskHeartbeatTimeout`). A heartbeat with any command or message starts the count again (`#L633-L643`). Not tried.

### What is lost

A result is safe once the server has accepted the answer that holds its marker.
Until then it exists in one process. These lose every result since the last
accepted answer, and the activities run again, from attempt 1:

| What happens | What the server says |
|---|---|
| The worker dies | Nothing. The task times out |
| The answer comes too late | `NotFound`, after `WorkflowTaskTimedOut` (seen) |
| The workflow was terminated meanwhile | `NotFound` (seen) |
| The code closes the workflow, and a signal came during the task | `UnhandledCommand`. The markers are refused with the close (seen) |
| The code fails the task, or isn't deterministic | The worker sends no markers, and cancels what runs |

So a local activity runs **at least once**, even with `maximum_attempts: 1`. The
documentation says so and asks for activities that can safely run twice. The
fourth row needs no fault at all, only a signal at the wrong moment. The core
could keep the results there, since the worker is alive, but it drops the
workflow and starts over (`sdk-core/src/worker/workflow/mod.rs#L789-L815`).

## Behavior

This is the core's behavior. File names without a crate are relative to
`sdk-core/src/worker/`, and state machines are in `workflow/machines/`.

### Retries

The worker applies the retry policy itself. A backoff up to a threshold, 1 minute
by default, is waited out in the worker: the task stays open, with heartbeats, and
history shows nothing (`activities/local_activities.rs#L784-L845`).

A longer backoff becomes a timer. The worker writes a marker with the failure and
`backoff`, the SDK's code starts a timer, and when that fires it starts a new
local activity with the next attempt number, the original schedule time and a new
`seq` (crate file `workflow/src/workflow_context.rs#L3224-L3309`). The workflow's code sees
one call. History has a marker, a timer and a workflow task per retry.

A failure's own `next_retry_delay` counts, and so do non-retryable failures and
types.

### Timeouts

| Timeout | Counts from | Retried |
|---|---|---|
| Schedule-to-start | This try's scheduling, not the original one. Checked when a slot is free (`activities/local_activities.rs#L571-L600`) | No |
| Start-to-close | The attempt's start (`#L1116-L1132`) | Yes |
| Schedule-to-close | The original scheduling, including retries after a timer (`#L1066-L1113`) | No |
| Heartbeat | There is none (`#L642`) | |

One of the close timeouts must be set. Start-to-close and schedule-to-start are
cut down to schedule-to-close (`sdk-core/src/protosext/mod.rs#L389-L420`). An
attempt that times out is also told to stop, and its slot is free at once, even if
its code runs on.

Heartbeats from the activity's own code do nothing (Rust `sdk/src/activities.rs#L315-L327`;
Go `internal/internal_activity.go#L413-L417`; Java
`internal/activity/LocalActivityExecutionContextImpl.java#L35-L37`).

### Cancellation

Nothing goes to the server except the marker.

| Type | The workflow gets `Canceled` | The activity |
|---|---|---|
| Try cancel | At once | Is told to stop. Its result is dropped |
| Wait for cancellation | When the activity ends. If it completes or fails instead, that is the result | Is told to stop |
| Abandon | At once | Runs on and isn't told |

- Every cancellation writes a marker, even if the activity never started (`workflow/machines/local_activity_state_machine.rs#L334-L343`).
- One that waits for a slot or a local backoff is canceled at once, whatever its type (`activities/local_activities.rs#L920-L985`).
- Canceling stops retries. A failure that comes after it is final, and stays a failure (`#L707-L735`).
- During a backoff timer, the timer is canceled and the call is canceled.

A timeout or a cancellation reaches the code inside an `ActivityFailure`, with the
message "Local Activity timed out" or "Local Activity cancelled", event IDs of 0
and the retry state `CancelRequested` for both. A failure of the activity itself
has no `ActivityFailure` around it
(`workflow/machines/local_activity_state_machine.rs#L662-L718`).

### Time and order

**Time moves within a task.** After a result, workflow time is the marker's
`complete_time`, unless it was later already
(`workflow/machines/workflow_machines.rs#L1254-L1260`). This is the one case where
two reads of the clock in one task differ. A try-cancel or abandon has no
`complete_time` and leaves the clock alone.

**Results come one by one.** Each is given to the code as it arrives, while others
still run. The code can start more work, in the same task. Several that arrive
while the code runs are given together. What was given together matters, because
code can branch on which of two is ready. That is why the marker has
`activation_index`. Markers without it are delivered as early as possible, all
together, as they were then.

**Replay looks ahead.** The marker is written by the answer to a task, but the
code saw the result within that task. So replay reads the markers of the next
answer before it runs the code (`workflow/machines/workflow_machines.rs#L922-L1000`,
`#L1884-L1935`). Markers are matched by `seq` and not by their place among the
other commands.

**A missing marker isn't an error.** If the code starts a local activity and
history has no marker for it, replay goes on. Once it reaches the task in
progress, the worker runs the activity
(`workflow/machines/local_activity_state_machine.rs#L560-L570`). That is needed after a heartbeat.
It also means that a new local activity in old code isn't noticed, where a new
regular activity would be. A marker nobody asked for is an error, and so is one
with another ID or type (`#L800-L855`).

**Queries and rejected updates start none.** A query task may reach code that
starts a local activity, but leaves no task to record it in. The same goes for a
task in which every update is rejected. If a task brings queries while a local
activity runs, the worker answers at once and forces a new task
(`workflow/managed_run.rs#L866-L890`).

### The end

- **The workflow closes.** Activities still running are canceled and their results dropped. No marker is written for them, since no command may follow the close (seen: the server refuses such a list whole, and the task stays open).
- **The worker stops.** Local activities that are queued or running are waited for, and their task is answered as usual. Without an end to the grace period that wait has no limit (`activities/local_activities.rs#L870-L917`). After the grace period they are told to stop (`encyclopedia/workers/worker-shutdown.mdx`).
- **How many run at once** is a limit of its own, apart from regular activities. A slot is held per attempt and not during a backoff.

## The SDKs

### At a glance

| | Rust | Go | Java | TypeScript | Python | .NET | Ruby |
|---|---|---|---|---|---|---|---|
| Call | `ctx.execute_local_activity` | `workflow.ExecuteLocalActivity` | `Workflow.newLocalActivityStub` | `proxyLocalActivities` | `workflow.execute_local_activity` | `Workflow.ExecuteLocalActivityAsync` | `Workflow.execute_local_activity` |
| Same definition as a regular one | yes | yes | yes | yes | yes | yes | yes |
| Must be registered | yes | only if called by name | yes | yes | yes | yes | yes |
| Cancellation types | all three | one, see below | none, see below | all three | all three | all three | all three |
| Default type | try cancel | | | try cancel | try cancel | try cancel | try cancel |
| Backoff becomes a timer above | 1 min | the task timeout | 3 × the task timeout | 1 min | 1 min | 1 min | 1 min |
| Can be changed | yes | no | yes | yes | yes | yes | yes |
| Close timeouts, if neither is set | 100 s | refused | refused | refused | refused | refused | refused |
| Schedule-to-start | yes | no | yes | yes | yes | yes | yes |
| Arguments in the marker | on request | no | unless turned off | on request | no option | on request | no option |
| At once per worker | 100 | 1000 | 200 | 100 | 100 | 100 | 100 |

Sources: Rust `workflow/src/workflow_context/options.rs#L377-L482`,
`sdk/src/runtime/worker_tuner.rs#L13-L43`; Go `internal/activity.go#L203-L231`,
`internal/internal_worker.go#L59`, `internal/internal_task_handlers.go#L1424-L1452`;
Java `activity/LocalActivityOptions.java`, `worker/WorkerOptions.java#L46`,
`internal/sync/SyncWorkflowContext.java#L755-L758`; TypeScript
`common/src/activity-options.ts#L203-L288`; Python `workflow/_activities.py#L1188-L1203`,
`worker/_tuning.py#L354-L362`; .NET `Workflows/LocalActivityOptions.cs`; Ruby
`workflow.rb#L228-L287`, `worker/tuner.rb#L264-L274`.

### Side by side

```rust
let rate = ctx.execute_local_activity(Rates::lookup, code,
    LocalActivityOptions::builder().start_to_close_timeout(Duration::from_secs(2)).build()).await?;
```
```go
ctx = workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{StartToCloseTimeout: 2 * time.Second})
err := workflow.ExecuteLocalActivity(ctx, Lookup, code).Get(ctx, &rate)
```
```java
Rates rates = Workflow.newLocalActivityStub(Rates.class,
    LocalActivityOptions.newBuilder().setStartToCloseTimeout(Duration.ofSeconds(2)).build());
long rate = rates.lookup(code);
```
```typescript
const { lookup } = proxyLocalActivities<typeof activities>({ startToCloseTimeout: '2s' });
const rate = await lookup(code);
```
```python
rate = await workflow.execute_local_activity(lookup, code, start_to_close_timeout=timedelta(seconds=2))
```
```csharp
var rate = await Workflow.ExecuteLocalActivityAsync(() => Rates.Lookup(code),
    new() { StartToCloseTimeout = TimeSpan.FromSeconds(2) });
```
```ruby
rate = Temporalio::Workflow.execute_local_activity(Lookup, code, start_to_close_timeout: 2)
```

### Where they disagree

- **Rust's 100 seconds.** If schedule-to-close isn't set, Rust's workflow library sets it to 100 seconds, even when start-to-close is given (`workflow/src/workflow_context/options.rs#L438-L448`). The option's own comment says the default is the workflow's timeout. The code says it keeps an old behavior. The core and the other SDKs require one of the two and leave the other open.
- **Go has one way to cancel.** The activity's context is canceled, and the result is `Canceled` without waiting for the code to return (`internal/internal_task_pollers.go#L1484-L1498`). There is no option.
- **Java can't cancel one.** `cancel` is an empty function with a TODO (`internal/statemachines/LocalActivityStateMachine.java#L216-L221`). A local activity in a canceled scope runs to its end.
- **Go and Java don't record which results came together.** Their markers have no counterpart to `activation_index`.
- **A panic or an unknown type.** With the core, an activity the worker doesn't have fails as `NotFoundError` and is retried (`sdk/src/lib.rs#L1664-L1680`). Python, .NET and Ruby check before they start it, in the workflow. In Go, a call by an unknown name fails without a try (`internal/workflow.go#L1284-L1291`).
- **What shutdown does** differs from its specification. The features repository wants a stopping worker to cancel local activities at once and write no marker for those that stop (`local_activity/shutdown_sends_cancellation`). The core waits instead.

All 15 `local_activity` features are only specifications. None has code for any
SDK, so there is nothing to run against.

### When to use one

For most production work the documentation recommends regular activities, and local
ones only as an optimization (`encyclopedia/activities/local-activity.mdx`):

| Use a local activity if all hold | Use a regular one for |
|---|---|
| It takes a few seconds at most, retries included | Network requests, databases, other services |
| It can safely run twice | Anything that must be recorded before it goes on |
| The worker can do it itself | Another queue, or a rate limit across workers |
| Latency or the size of history matters | Heartbeats, or retries over minutes |

A regular activity costs three events and a new workflow task. A local one costs
one event.

## What this means here

### The engine: how one can run at all

Each workflow task reruns the code from the start. A wait without a result stops
the code with `temporal.Suspend`, and what it does until it has left is void.
Nothing survives between two runs except history. These are the ways to fit a
local activity in:

| | A: rerun after each result | B: run it inside the wait | C: keep the code waiting |
|---|---|---|---|
| How | The run ends. The worker runs what it started, and runs the code again with the results so far | `Workflow.wait` runs the activity and returns | The code sits on a thread in its wait until the worker wakes it |
| Branches | See more results on the next run, as after a new task | One at a time: `temporal.all` runs its branches in turn, so the first blocks the second from starting | Need a thread each |
| Handlers | Run again with the list of what they did, as today | Block the main function, and each other | Need a thread each |
| State | Rebuilt by each run | As today | Kept, so its copies must be exact |
| Canceling one | Another branch or handler does it in the same or a later run | Impossible: nothing else runs meanwhile | Works |
| Workflow code | Stays free of effects | Needs `temporal.Activities` and a clock | Stays free of effects |
| Heartbeats | Between two runs, at any time | From another thread, of commands the code hasn't finished | From another thread |
| Replay | The same path | Another path than live | Another path than live |
| Simulation | Every moment between two runs is a place to crash | Needs a hook in the wait | Needs the engine's threads under control |
| Cost | *n* results in turn take *n* + 1 runs of the whole history | None | None |

**A fits, and B doesn't.** B loses the concurrency that `temporal.all` promises,
and it changes meaning: a workflow that starts a local activity and a timer would
wait for the first before it starts the second. C is what other SDKs do. It
belongs with keeping workflows in memory between tasks, and would remove A's
cost along with that of long histories.

A's cost is real only for many local activities in a row. Several at once, such as
a batch, are often ready together and share a run.

### Steps

Today the engine's position in history is a workflow task. With local activities
the code can see something new within a task, so the position becomes a **step**: a
task has one step, plus one for each time it got results. This is the core's
activation, and the step's place in its task is `activation_index`.

A marker is itself the border in history, because it comes before what its result
caused:

```text
step 0 of the task   TimerStarted
                     MarkerRecorded   (activation_index 1)
                     MarkerRecorded   (activation_index 1)
step 1               ActivityTaskScheduled
                     MarkerRecorded   (activation_index 2)
step 2               TimerStarted
```

If steps take the place of tasks in the engine, most rules in
[DESIGN.md](../DESIGN.md#how-a-workflow-runs) hold as they are written:

- A result is visible from a step on. For a local activity that is the step its marker names, and for all else the first step of a task. `wait_any` picks the earliest step, then argument order.
- `now()` is the step's time: when the task started, or the latest `complete_time` so far.
- Commands are compared when the code leaves a step.
- A group of branches ends in the latest step any of them reached. Commands still take the numbers that history gave them.
- A canceled scope takes effect at the start of a step, and a result in the same step wins.
- A result that came between two tasks has index 0 and is visible together with the new signals.

What is new:

- **Looking ahead.** Other results come before the task that sees them. A marker comes after it, among the events that the answer wrote. These are collected already, but `MarkerRecorded` isn't known as such an event yet.
- **Results from the worker.** A run takes, besides history, the results since the last answer, each with its step. It returns the commands, the local activities to run, and those to stop. It can stay a pure function, with no clock and no threads: the caller measures times and picks what arrives together.
- **A better check.** The commands of the earlier steps of a task in progress come out again in each run. If they differ, the code isn't deterministic, and the worker can say so before anything is recorded. Other SDKs find this only on a later replay.
- **Two things that aren't errors**: a local activity with no marker, in a completed task, and one still running at the close.
- **Canceling before it starts.** For a regular activity, the engine takes the command back and the server never hears of it. For a local one the core writes a marker, so this case has to differ.
- **Numbers.** Rust counts local and regular activities together, and timers apart (`workflow/src/workflow_context.rs#L938-L944`). We count timers and activities the same way. Local activities have to join the activities, or histories from Rust won't replay.
- **Long backoffs** are the library's timer and not the workflow's. It takes a number as any timer does, as in Rust, so it is visible to `each_order` and to the history of the run. A handle has to stay the same across attempts, although each has its own `seq`.

Reasoned from the code and not tried. In particular, whether waiting for anything
at all (`Workflow.step`, under `State.wait_until`) should wake for a step without
results needs a test. The core has one:
`local_activity_with_heartbeat_only_causes_one_wakeup`.

### The worker

**It must not block.** The worker does one workflow task at a time. With a local
activity of 30 seconds, all its other workflows would stop for that long. Two ways
out:

- *Several workflow tasks at once*, each on its own thread, with a limit as for activities. This is what other SDKs offer (100 by default in Rust). The poll loop for activities already has this shape.
- *One thread that holds many tasks*, fed by a channel with new tasks, results and deadlines. This is how the core does it. It uses fewer threads. But code that never ends would hold up everything, which today's worker takes care to survive.

The first is closer to what exists, and it is useful without local activities.

**Threads are scarce.** A process has about 254, and a regular activity uses two. A
local one needs one, since it sends no heartbeats. A held task needs one or two.
The defaults of Rust, 100 for each kind, don't all fit in one process.

**A thread can't be stopped from outside.** When an attempt times out, the workflow
goes on, but the activity's code may still run. Rust frees the slot then. Here the
slot should stay taken until the thread is free, or threads run out.

**Between heartbeats the worker keeps the workflow.** The next task comes with the
reply and has only the new events. The worker has the rest from the task it just
answered, so it can put them together. This needs no sticky queue: it holds one
run while one of its local activities runs, and forgets it after. If the reply has
no task, the server has handed it to the queue or timed it out. Then the worker
stops its local activities and drops their results, because another worker may
run them.

This is where a run without a cache could go wrong. The core with its cache off
gives the task back, cancels the activity and runs it again on the next task, so
one that is longer than 80% of the task timeout may never end (inferred from
`workflow/managed_run.rs#L1023-L1032` and `workflow/workflow_stream.rs#L351-L363`).

**The same loop everywhere.** The production worker, `execute_locally` and the
simulator all call `handle_workflow_task` once per task today. What they need
instead is a held task that says what to do next: run this activity, stop that
one, wait until a time, send this answer. Each of them then drives it with its own
clock and its own way to run an activity.

### The server

- **`RecordMarker`**: write the event, and check the name and the size. This is shared with patching, whose marker is `core_patch`. That one is compared in order, like a timer, while ours is matched by number.
- **`force_create_new_workflow_task`**: schedule a task after the commands and the buffered events, unless the workflow closed. With a close it is ignored (seen).
- **`return_new_workflow_task`**: start that task and put it in the reply, with the events since the last one started.
- **Empty heartbeats** for more than 30 minutes: `WorkflowTaskTimedOut`, a new task on the queue, and `NotFound` for the worker. This needs one time kept with the task.

The first two are enough while local activities are shorter than a heartbeat. For
longer ones the third matters: without it the next task goes to the queue, where
another worker can take it and run the activity again.

### What touches other designs

| Design | Where they meet |
|---|---|
| Updates | An update that arrives while a local activity runs comes with the next task, so the task in the reply must carry it. A task with only rejected updates must not start a local activity |
| Child workflows and continue-as-new | Continuing as new is a close: running local activities are canceled, and an unseen signal refuses the markers with it |
| Patching and versioning | `RecordMarker` on both sides. A patch marker needs looking ahead too. With versioning, heartbeats must report the workflow's behavior as other answers do |
| Keeping workflows in memory | It would make A's reruns unnecessary. Holding a run between heartbeats is a small piece of it, and the same reply is used |

## A Blood API

### The calls

The derive writes two more functions for each operation, so one definition can be
called both ways:

```blood
@derive(temporal.ActivityDefinitions)
pub service Rates {
    fn lookup(code: str) -> u64 fails { LookupError };
}

const quick: temporal.LocalActivityOptions = temporal.LocalActivityOptions { close_timeouts: .StartToClose(std.time.seconds(2)) }

Rates.execute_lookup(code, options)?        // regular, as today
Rates.execute_local_lookup(code, quick)?    // local
```

Nothing changes in how it is implemented or registered:
`register_activities(Rates.activities())` serves both. Temporal's activity
information says which one it is (`is_local`), and ours should too.

A local activity the worker hasn't registered can never run there. Python, .NET
and Ruby check this before they start it.

### Options

```blood
pub struct LocalActivityOptions {
    pub close_timeouts: ActivityCloseTimeouts
    pub schedule_to_start_timeout: Option<std.time.Duration> = .None
    pub retry: RetryPolicy = RetryPolicy {}
    /// A longer backoff is a timer in history, and a shorter one a wait in the worker.
    pub local_retry_threshold: std.time.Duration = std.time.seconds(60)
    pub cancellation: ActivityCancellationType = .TryCancel
    pub include_arguments_in_marker: bool = false
}
```

This is Rust's list with the names most SDKs use. It leaves out the two options
Rust has only for tests, the activity's ID and summary, and the cancellation
token, whose place scopes take. `close_timeouts` is required, as for regular activities, so Rust's hidden 100
seconds has no place. The alternative is to copy it: `StartToClose(2 s)` would then
also stop retrying after 100 seconds. There is no heartbeat timeout to set by
mistake.

### Examples

A declared failure comes back as itself:

```blood
let rate = Rates.execute_local_lookup(code, quick) catch {
    LookupError.Unknown { .. } => 100,
    LookupError.Busy => 101,
    _ => ?,
}
```

Several at once:

```blood
let rates = temporal.all(codes.view_of(), { code => Rates.execute_local_lookup(code, quick)? })?
```

Starting returns the same `ActivityHandle` as a regular activity, so `wait_lookup`,
`cancel` and `wait_any` work on both, even in one race:

```blood
let near = Rates.start_local_lookup(code, quick)?
let far = Rates.start_lookup(code, options)?
if temporal.Workflow.wait_any([near.handle, far.handle])? == 0 { far.cancel() } else { near.cancel() }
```

In a signal handler:

```blood
fn add(state: temporal.State<Basket>, code: str) fails { temporal.Suspend } {
    let rate = Rates.execute_local_lookup(code, quick) catch {
        temporal.Suspend { reason } => fail temporal.Suspend { reason: reason.clone() },
        _ => 0,
    }
    state.update { mut s => s.sum += rate }
}
```

`Workflow.In(scope)` and `Workflow.Detached` cover it as they do regular
activities. Detached work after a cancellation is where a local activity suits
well: a short cleanup, without another trip to the server.

### What was tried

Compiled with Blood 0.0.26 on a copy of the packages. The copy had the options, an
operation `Workflow.start_local_activity`, and the two functions in the derive. The
operation only started a regular activity, so this tests the shape and nothing of
local activities themselves.

| Probe | Result |
|---|---|
| One call, with a declared failure caught | compiles, and ran |
| The same operation both ways, raced on one handle type, the loser canceled | compiles, and ran |
| `temporal.all` over local calls | compiles, and ran |
| Started in a scope, the scope canceled, then a detached local call | compiles, and ran |
| A signal handler that waits for one | compiles |
| Registered with `register_activities`, beside a workflow with handlers | compiles |
| Options without `close_timeouts` | refused: `missing_struct_field` |
| Options with `heartbeat_timeout` | refused: `extra_struct_field` |
| `ActivityOptions` passed to a local call | refused: `type_mismatch` |
| A declared failure neither listed nor caught | refused: `unhandled_failure` |

An operation that returns nothing doesn't compile in this derive today, local or
not.

## Testing

### What users get wrong

| Mistake | What finds it |
|---|---|
| The activity isn't safe to run twice | A crash after it ran and before its marker, or a signal just before the close |
| It takes longer than the task, and signals wait | A slow one, with a signal in the meantime |
| The code depends on which of several finishes first | Every order of finishing |
| It ignores being told to stop | Canceling the workflow while it runs |
| Work after a wait assumes nothing ran twice | The report of activities that ran more than once, which exists for regular ones |

### What the test tools must add

- **`simulate`**: a worker can now die at more moments than before and after its one run of the code. After any local activity ran is the most important one. New faults: a local activity that takes long, past the heartbeat or past the task's timeout. The existing ones reach new places: a lost reply to a heartbeat leaves a task that nobody works on, and a late answer loses markers.
- **`each_fault`**: one strike at each of these places. A run with one local activity should show it running twice after the crash, and wherever the answer is lost.
- **`each_order`**: a new choice, "local activity *n* finishes". With it come the orders among several, before or after a heartbeat, and with a signal on either side. Results that arrive together are one more choice.
- **`each_termination` and `each_cancellation`**: a moment while each local activity runs. A termination is noticed only when the answer is refused. A request to cancel is seen at the next heartbeat, so the moment has to last until then.
- **`execute_locally`** runs local activities as it does others, in simulated time.

With A, all of these are places between two runs of the code, in the simulator's
own loop. None needs a hook inside the engine.

### What our simulation should check

- Once a marker is recorded, that local activity never runs again.
- Every recorded result came from a run, of that activity with those arguments.
- No more attempts are made than the policy allows, per time the workflow task is tried.
- Without faults and slow answers, no workflow task times out, however long a local activity takes.
- A worker sends nothing for a run after the server refused an answer for it, or took the task away.
- No event follows the close, and no local activity starts after it.
- The history replays at every length, with the same commands. This is checked today, and now covers steps.
- Time in the workflow never goes back, within a task either.
- After the faults stop, every workflow ends, also with a local activity longer than the task timeout.

Known bugs to plant, to see that the checks catch them: a marker recorded without
its step, all results of a task delivered together on replay, a heartbeat that
forgets the commands before it, and a slot that isn't given back.

### Conformance with real Temporal

Worth recording with Rust's SDK on a real server, and replaying here:

1. One local activity, and three in a row in one task.
2. A timer beside a slow one, over a heartbeat.
3. Two at once that finish in the opposite order, with a command after each.
4. A failure that is retried in the worker, then succeeds. One whose retries run out.
5. A backoff above the threshold: marker, timer, marker.
6. Each timeout, for the failure's exact form.
7. Each way to cancel, while it waits, runs, backs off, and in the step that started it.
8. A signal during the task that closes the workflow.
9. A signal and a request to cancel between two heartbeats.
10. A close while one still runs.

For the server alone, the histories marked "seen" above can be compared by
sending the same answers to both.

### Rust's tests to port first

All are in `sdk-core/tests/integ_tests/workflow_tests/local_activities.rs`. First
those that fix the format and the steps:

| Test | What it fixes |
|---|---|
| `one_local_activity`, `two_sequential_las`, `las_separated_by_timer` | The plain cases |
| `local_act_command_immediately_follows_la_marker` | The order of marker and command |
| `local_act_concurrent_with_timer`, `local_act_then_timer_then_wait_result` | Other work beside it |
| `local_activity_resolutions_are_delivered_incrementally` | One result at a time |
| `replay_out_of_order_local_activity_markers_is_deterministic` | Markers out of the order of starting |
| `local_act_two_wfts_before_marker`, `two_las_with_heartbeat`, `one_la_heartbeating_wft_failure_still_executes` | Looking ahead past a heartbeat, and running it after one |
| `local_act_fail_and_retry`, `local_act_retry_long_backoff_uses_timer` | Retries in the worker, and with a timer |

Then `x_to_close_timeout`, `cancel_immediate`, `cancel_after_act_starts`,
`local_activity_after_wf_complete_is_discarded`, `wft_failure_cancels_running_las`,
`resolved_las_not_recorded_if_wft_fails_many_times`,
`la_resolve_same_time_as_other_cancel` and
`local_activity_with_heartbeat_only_causes_one_wakeup`.

Those about queries, updates, caches and eviction depend on parts that aren't here
or don't apply to an engine without a cache.
