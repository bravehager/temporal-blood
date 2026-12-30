# Survey: stopping activities, and surviving a crash

How a worker could tell its activities to stop, and what could be done when code in it crashes. This is an exploration: nothing described here is built.

**Status, 2026-12-30: the half that needs running code is missing.** Blood 0.0.26 couldn't be installed where this was written, so no Blood program was compiled or run. There are no prototypes, tests or measurements yet. What is said about Temporal was read in the sources below. The API examples haven't been compiled. [What is still open](#still-open) lists what to run.

## Summary

- **Telling activities to stop is ordinary work, and worth doing first.** It needs a reason beside `Activity.is_canceled()`, a clock for each attempt, a grace period and one more RPC. The Rust SDK's behavior carries over, with one gap that we can close: it doesn't watch schedule-to-close.
- **Whether a trap can be caught, and whether a program can start itself again, is not settled.** This repository says that an activity that trapped ended the test run ([COMPATIBILITY.md](../COMPATIBILITY.md)). That agrees with "a trap ends the program", but isn't a test of it.
- **Reporting a lost attempt as failed is sound in Temporal**, and the SDKs already do the like for a panic and for a shutdown. The server drops a report for an attempt that is over. There are two traps for us: activities that something else finishes later, and retry policies that don't retry timeouts.
- **Recommendation, provisional:** build A. For crashes, document a supervisor (Kubernetes, systemd) together with `heartbeat_timeout`. Build a parent process only if the measurements are good and somebody has long activities that can't send heartbeats, because that is where it gains most.

## Sources

| Source | Release |
|---|---|
| Temporal server | v1.33.0 |
| Rust SDK, and its core | 1.4.0, core 0.13.0 |
| Go SDK | v1.53.0 |
| Python SDK | 1.38.0 |

## A. Telling activities to stop

### What the others do

| | Rust | Go | Python |
|---|---|---|---|
| Grace period | `graceful_shutdown_period`, unset | `WorkerStopTimeout`, 0 | `graceful_shutdown_timeout`, 0 |
| After it | cancels what runs, and waits for it | stops waiting | cancels what runs |
| The activity hears of the shutdown before that | not found | `GetWorkerStopChannel` | `is_worker_shutdown()` |
| Reason for a cancel | in core: not found, canceled, timed out, shutdown, paused, reset | the context's error | `ActivityCancellationDetails`, the same six |
| Own clock | start-to-close and heartbeat, each 5 s late | the context's deadline: the earlier of start-to-close and schedule-to-close | Rust's core |

- If no grace period is set, Rust never cancels at shutdown. It waits for as long as the activities take.
- Rust's 5 seconds (`local_timeout_buffer_for_activities`) let the server's timeout come first.
- Rust leaves out schedule-to-close for remote activities on purpose: the clocks of server and worker may differ.
- An activity that stops because of the shutdown is reported as **failed**, with type `WorkerShutdown`, and can be retried. Core's comment gives the reason: otherwise the whole timeout would have to pass (`sdk-core/src/worker/activities.rs`).
- An answer after a local timeout isn't sent, as the server no longer wants it.

### Proposal

```blood
worker.run(WorkerOptions {
    graceful_shutdown_period: .Some(std.time.seconds(20)),
    workflow_failure_errors: [.Nondeterminism],
})?
```

```blood
fn import(rows: u64) -> u64 fails { ImportError, temporal.Canceled } {
    for i in 0..rows {
        if temporal.Activity.cancel_reason() is .Some(why) {
            if why == .WorkerShutdown { Db.commit() } else { Db.roll_back() }
            fail temporal.Canceled {}
        }
        Db.copy(i)
        temporal.heartbeat(i + 1)
    }
    rows
}
```

- `cancel_reason() -> Option<ActivityCancelReason>`, with `.Requested`, `.NotFound`, `.TimedOut`, `.WorkerShutdown`, `.Paused` and `.Reset`. The first reason stays, as in Rust and Python. `is_canceled()` is true for all of them, so code written today keeps working and starts to hear of timeouts.
- `is_worker_shutdown()`, true from the start of the grace period, for an activity that wants to finish early on its own.
- **The clock.** Start-to-close and heartbeat run from when the task arrived, plus 5 seconds. The heartbeat's starts again when the server has taken one.
- **Schedule-to-close can be watched without comparing clocks.** The task has `scheduled_time` and `started_time`, both from the server. What is left is the timeout less the difference between them, counted from when the task arrived.
- **Local activities** are already told to stop at start-to-close (`local_jobs.blood`). They only lack the reason. Rust finishes them at shutdown, and so do we.
- **`temporal.Canceled` at a shutdown** has to become a failure of type `WorkerShutdown`. Today it would be `UnrequestedCancellation`. It carries the heartbeat details that weren't sent.
- **An activity that ignores all this** still keeps the worker from stopping, since a thread can't be stopped. The worker should then log which activities it waits for.

The grace period has to be shorter than what the supervisor allows before it kills the program.

### `ShutdownWorker`

The server answers the worker's open polls with nothing, which is on by default in v1.33.0 (`frontend.enableCancelWorkerPollsOnShutdown`). It finds them by `worker_instance_key`, which our polls don't send yet. So each worker needs a key in all its polls. Our own server already understands both.

The order matters, as Go's source explains: first no poller may start another poll, then the call. Otherwise a poll that ends by itself in between is followed by a new one. Rust doesn't repeat the call, ignores `Unimplemented` and `Unavailable`, and logs other errors. Ours should too.

This also fixes a limit that DESIGN.md names: with a token from a `CancelSource`, a poll runs to its end, up to a minute.

### A hook for the stop

Rust has `on_shutdown`, once polling has ended and before the last tasks are done. Go and Python have a callback for a fatal error. In Blood, `run` returns when the worker has stopped, so code after it is that hook. Only the moment in between needs something new. I suggest leaving that out until somebody needs it.

### Nondeterminism

Rust has `workflow_failure_errors` for the worker and `workflow_types_to_failure_errors` for single types. A mismatch then answers the task with a `FailWorkflow` command. It does so only for the task's first attempt. A later one is left to time out, as other failures are.

## B. Surviving a crash

### What Temporal makes of a report

An attempt that is reported as failed and one that times out go through the same function, `RetryActivity`. In this order:

| Situation | Report as failed | Timeout |
|---|---|---|
| No retry policy | ends the activity | the same |
| The workflow asked to cancel it | ends it at once | ends it, but only at the timeout |
| Non-retryable | if the failure says so, or its type is listed | if `TemporalTimeout:StartToClose` or `TemporalTimeout:Heartbeat` is listed |
| Attempts used up | ends it, `MAXIMUM_ATTEMPTS_REACHED` | the same |
| Next attempt would be after schedule-to-close | ends it as failed | ends it as a schedule-to-close timeout |
| Otherwise | attempt + 1, after the backoff | the same |

- **Each lost attempt counts either way.** A crash uses up one attempt of every activity that ran, not only of the one that crashed.
- **The report must be an application failure.** The server refuses any other kind from a worker, so a crash can't be reported as a timeout.
- **Heartbeat details are kept** if the report has none. What the activity recorded but the worker hadn't sent is lost.
- **A report for an attempt that is over is refused** with `NotFound`: the token names the attempt.
- **Workflow tasks have no backoff.** A failed one is given out again at once. Only its timeout grows, from the fourth attempt. So a parent may report a first attempt and must leave later ones to time out, as both SDKs do. Otherwise a workflow that crashes its worker does so again without a pause, and takes the activities beside it along each time.
- **Local activities can't be reported.** They belong to the workflow task, and those that had ended in it run again.

### The danger in a report

An attempt may have done its work and crashed before saying so. That is as true for a timeout, and activities have to be safe to run twice in any case. Three things do change:

1. **The workflow sees a failure, not a timeout**, when no attempt is left. Code that takes a timeout as "it may have happened" and a failure as "it did not" is then wrong. The failure needs a type of its own, `WorkerCrashed`, and a sentence in the documentation.
2. **Some policies don't retry timeouts**, by listing `TemporalTimeout:StartToClose`, because a second run would do harm. A plain report would be retried all the same. The poll's answer has the retry policy, so the parent can see this and mark the report non-retryable.
3. **An activity that raised `WillCompleteAsync` must not be reported.** Its token is still good, so the server would accept the failure and end or repeat something that is going well. This is the one mistake that the server doesn't stop.

One thing gets better. After a timeout the first attempt may still be running. After a crash that the parent has seen, it isn't, though a request that it sent may still arrive somewhere.

### The options

| | 1. A parent process | 2. A process for each activity | 3. The supervisor people have |
|---|---|---|---|
| Other tasks that ran | lost, each uses an attempt | unharmed | lost, each uses an attempt |
| The lost work goes on after | the backoff | the backoff | its heartbeat or start-to-close timeout, and the backoff |
| Which code crashed | one of those that ran | known | not known, unless the logs say |
| A workflow that crashes | covered | not covered | covered |
| What it costs | a process, and a note for each task | a start for each attempt, its memory, values passed as bytes | nothing |
| New code | much | much | none, only documentation |

**1. A parent process.** The worker has to tell the parent of a task before it runs any code for it, and again once the server has taken the answer.
- A pipe suits that best. What was written stays readable after the writer dies. If the parent dies, the worker sees the pipe close and stops, so there is no orphan. A file would outlast both, but somebody has to clean it up. Shared memory would need FFI.
- A note needs the token, the kind of task, its attempt, its type, the workflow's ID and whether timeouts are retried. It doesn't need the arguments, which may be private.
- The parent forwards SIGTERM and Ctrl-C, passes on output and the exit code, and does so as process 1 of a container too.
- It should send `ShutdownWorker` for the dead worker. With sticky task queues this matters more: otherwise tasks wait for a worker that is gone.
- If two crashes in a row had the same run in progress, that run is the likely cause. The next worker could leave its tasks to time out without running it.

**2. A process for each activity.** Only this one protects the others. But the activity can't share what the program provides, such as a pool of connections: each process has to set up its own. So it suits single, risky activities, not all.

**3. The supervisor.** It restarts the worker and waits longer each time. What is lost against 1 is time, and which tasks ran:

| Activity | Goes on after, with 3 | With 1 |
|---|---|---|
| Start-to-close 10 s | up to 10 s | at once |
| Start-to-close 1 h, heartbeat timeout 30 s | up to 30 s | at once |
| Start-to-close 1 h, no heartbeats | up to 1 h | at once |
| A workflow task, default timeout | up to 10 s | at once |

These are the timeouts, not measurements, and leave out the backoff and the restart. Only the third row makes a strong case for 1, and a heartbeat timeout turns it into the second.

**4. In the language, as a note.** The least that would help is a task whose trap ends only that task and is seen by `join`. Blood has reasons not to want it. A trap skips `defer`, so locks may stay held and values that must be consumed never are. What the task shared with others may be half changed. It would be safe only for a task that shares nothing, and that is close to a process.

### If 1 is built

`worker.run(WorkerOptions { on_crash: .Restart })?` reads well, but hides that the program runs from its start again in a second process. Whatever `main` did before `run` happens twice. The default has to stay `.Exit`, and the documentation has to say this first.

### Testing it in the simulator

`simulate` already crashes workers before and after an activity's work, and drops the task. A restart adds one step: the parent's report. What to report should be a pure function, from the notes that came through the pipe to the requests to send, so that the simulator and a real parent use the same one.

What must hold: every report is for a task that was noted and not answered, there is one for each, and none for `WillCompleteAsync`. **This has to be checked on the calls, not on how the workflow ends.** The server refuses a second report and one for a completed task, so those mistakes don't show in any history. Mistakes to plant:

| Mistake | Shows in |
|---|---|
| Reports a task twice | the calls only |
| Reports one that had completed | the calls only |
| Reports one that something else finishes | the calls, and the workflow |
| Notes a task after its code has begun | a lost task that nobody reports |
| Reports every attempt of a workflow task | crashes without a pause |

## Still open

To be run once Blood can be installed. The first two decide whether 1 is possible at all.

1. Each trap (index, overflow, division by zero, failed assert), in the main thread and in a forked task: does anything catch it, does `defer` run, what are the exit code and the text on stderr? Does the text name the function?
2. Can a program start itself with `std.sys.spawn_io`, and which pipes can it give the child besides standard input and output?
3. Signals, process 1, a parent that is killed, and a worker that crashes while it writes a note.
4. What a start costs in time and memory, and what a note costs for each task.
5. Whether v1.33.0 takes `ShutdownWorker` without a sticky task queue: it asks matching to unload that queue, and passes on an error.
6. The prototypes, the simulator's restart, and the planted mistakes.
