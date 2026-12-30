# Survey: stopping activities, and surviving a crash

How a worker could tell its activities to stop, and what could be done when code in it crashes. The first part is built since, as [DEFINITIONS.md](../DEFINITIONS.md#stopping-when-asked) and [DESIGN.md](../DESIGN.md#overseeing-activities) describe. The second is an exploration.

**Status, 2026-12-30.** The parts about crashes have a prototype that runs, with tests: [`crash_notes.blood`](../../tests/crash_notes.blood) and [`restarting.blood`](../../tests/restarting.blood). It isn't part of the SDK. Everything was run with Blood 0.0.26 on Linux x86_64, and against Temporal's server v1.33.0 where that is said.

## Summary

- **A trap can't be caught in a Blood program.** It ends the whole program at once, with exit code 101, whichever thread it is in. `defer` doesn't run. The one exception is a trap inside a shared library written in Blood.
- **A Blood program can start itself again**, without FFI, in 1 to 2 ms. The parent sees how the worker ended, and the worker sees at once if the parent is gone.
- **A parent process works.** After a crash with two activities in progress, both workflows closed after 5 seconds. With a plain restart loop it took 24, because the lost attempts had to time out after 20.
- **The worst case is a workflow whose own code traps.** It crashes every worker that takes it. In one run, the other workflows on the queue had not closed after 48 seconds, although the parent restarted the worker each time. Once the parent set the culprit aside after two crashes, they closed after 13. Kubernetes or systemd can't do that, as they don't know what ran.
- **Telling activities to stop is ordinary work.** The Rust SDK's behavior carries over, and we can close one gap in it.

**Recommendation:** with A built, build the parent process, off unless asked for, with the rule that sets a workflow aside. The reason is less the time it saves, which a heartbeat timeout mostly saves too, than that one wrong index in one workflow can otherwise stop a whole task queue. Until then, document a supervisor together with `heartbeat_timeout`. I wouldn't build a process for each activity, or ask for a change to the language.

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
| After it | cancels what runs, and waits for it | cancels what runs, and stops waiting | cancels what runs |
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
- **Schedule-to-close can be watched without comparing clocks.** The task has `scheduled_time` and `started_time`, both from the server. What is left is the timeout less the difference between them, counted from when the task arrived. The worker does this now.
- **Local activities** are already told to stop at start-to-close (`local_jobs.blood`). They only lack the reason. Rust finishes them at shutdown, and so do we.
- **`temporal.Canceled` at a shutdown** has to become a failure of type `WorkerShutdown`. Today it would be `UnrequestedCancellation`. It carries the heartbeat details that weren't sent.
- **An activity that ignores all this** still keeps the worker from stopping, since a thread can't be stopped. The worker should then log which activities it waits for.

The grace period has to be shorter than what the supervisor allows before it kills the program.

### `ShutdownWorker`

The server answers the worker's open polls with nothing, which is on by default in v1.33.0 (`frontend.enableCancelWorkerPollsOnShutdown`). It finds them by `worker_instance_key`, which our polls don't send yet. So each worker needs a key in all its polls. Our own server already understands both. Tried on v1.33.0, without a sticky task queue: the poll with the key ended at once and empty, one with another key went on waiting, and a new poll with the first key came back empty at once.

The order matters, as Go's source explains: first no poller may start another poll, then the call. Otherwise a poll that ends by itself in between is followed by a new one. Rust doesn't repeat the call, ignores `Unimplemented` and `Unavailable`, and logs other errors. Ours should too.

This also fixes a limit that DESIGN.md names: with a token from a `CancelSource`, a poll runs to its end, up to a minute.

### A hook for the stop

Rust has `on_shutdown`, once polling has ended and before the last tasks are done. Go and Python have a callback for a fatal error. In Blood, `run` returns when the worker has stopped, so code after it is that hook. Only the moment in between needs something new. I suggest leaving that out until somebody needs it.

### Nondeterminism

Rust has `workflow_failure_errors` for the worker and `workflow_types_to_failure_errors` for single types. A mismatch then answers the task with a `FailWorkflow` command. It does so only for the task's first attempt. A later one is left to time out, as other failures are.

## B. Surviving a crash

### What a trap does

A small program trapped in four ways: an index out of bounds, an overflow, a division by zero and a failed assert. Each was tried in the main thread, in a forked task, and in a forked task that held a `Mutex`.

- All twelve ended the program at once with exit code 101. Other tasks didn't finish, `join` never returned, and no `defer` ran.
- stderr says where: `blood trap: bounds_check in probe:probe.boom at main.blood:5: index 10 out of bounds for len 3`. That names the function, but not which task ran it.
- **In a shared library, a trap ends only the call.** An exported function returns 0, and `blood_last_trap_code()` says that it trapped. A Blood program that called one went on afterwards. `defer` didn't run there either. Such a function can't fail or use most services, and needs FFI, so it doesn't suit activities in general.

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
- **Workflow tasks have no backoff.** A failed one is given out again at once. Only its timeout grows, from the fourth attempt. So a parent may report a first attempt and must leave later ones to time out, as the Rust SDK and ours do for other failures.
- **Local activities can't be reported.** They belong to the workflow task, and those that had ended in it run again.

Rust and Go catch a panic in an activity and report it as a failure that can be retried. So a report is what users of other SDKs know.

### The danger in a report

An attempt may have done its work and crashed before saying so. That is as true for a timeout, and activities have to be safe to run twice in any case. Three things do change:

1. **The workflow sees a failure, not a timeout**, when no attempt is left. Code that takes a timeout as "it may have happened" and a failure as "it did not" is then wrong. So the failure has a type of its own, `WorkerCrashed`, and its message says that the work may be done.
2. **Some policies don't retry timeouts**, by listing `TemporalTimeout:StartToClose`, because a second run would do harm. A plain report would be retried all the same. The task has the retry policy, so the parent marks such a report non-retryable.
3. **An activity that raised `WillCompleteAsync` must not be reported.** Its token is still good, so the server would accept the failure and end or repeat something that is going well. This is the one mistake that the server doesn't stop.

One thing gets better. After a timeout the first attempt may still be running. After a crash that the parent has seen, it isn't, though a request that it sent may still arrive somewhere.

### The options

| | 1. A parent process | 2. A process for each activity | 3. The supervisor people have |
|---|---|---|---|
| Other tasks that ran | lost, each uses an attempt | unharmed | lost, each uses an attempt |
| The lost work goes on after | the backoff | the backoff | its heartbeat or start-to-close timeout, and the backoff |
| Which code crashed | the function, from stderr, and which tasks ran | known | the function, if the logs are kept |
| A workflow whose code traps | set aside after two crashes | not covered | crashes the worker again and again |
| Cost | 6 MB for the parent, about 2.5 µs for each task | 1.5 ms to start and end, its memory, values passed as bytes | nothing |
| New code | about 350 lines in the prototype | not tried | none, only documentation |

**1. A parent process.** What the prototype does:

- The worker is the same program, started with `spawn_io` and told by an environment variable that it is the worker.
- **It keeps notes in a file**: one line before it runs any code for a task, one once the server has the answer. `spawn_io` only connects the three standard streams, and a file needs no reader while the worker lives. The arguments, which may be private, aren't in it. The parent removes it when it ends, but not if it is killed.
- The notes are a layer of `temporal.Frontend` and one of `temporal.Activities`. No file of the SDK had to change.
- After exit code 101 or a signal that nobody asked for, the parent reports what is open and waits 1, 2, 4 seconds and so on, up to 5 minutes. Any other exit code is the program's own, and the parent ends with it.
- **A run whose workflow task was open in two crashes in a row is set aside.** The next worker takes its tasks and runs nothing, so they time out. That can hit an innocent run by chance. The prototype never tries it again, which a real one has to.

Checked with real processes against v1.33.0 (`tools/check-restarting.sh`, and by hand):

| Case | What happens |
|---|---|
| Two crashes, another activity beside them | both finish on their third attempt |
| SIGTERM to the parent | the worker finishes its tasks, and the parent gives its exit code |
| Ctrl-C to the whole group | the same. The worker needs a group of its own, or it gets two signals and ends at once |
| The parent is killed | the worker finishes its tasks and stops. No orphan |
| The worker is killed with SIGKILL, as when memory runs out | reported and restarted, like a trap |
| The parent is process 1 | the same as elsewhere |

Two things to know. The worker writes to stderr through the parent, so it has to ignore SIGPIPE. Without that, its first line after the parent is gone ends it in the middle of its work. And a task that the server had given out, but that hadn't reached the worker when it crashed, is in no note. It has to time out.

**2. A process for each activity.** Only this one protects the others. But the activity can't share what the program provides, such as a pool of connections: each process has to set up its own. So it suits single, risky activities, and people can start such a process in an activity themselves.

**3. The supervisor.** What is lost against 1 is time, and knowing what ran. Time is only a strong case for long activities that send no heartbeats:

| Activity | Goes on after, at the latest, with 3 | With 1 |
|---|---|---|
| Start-to-close 1 h, heartbeat timeout 30 s | 30 s | at once |
| Start-to-close 1 h, no heartbeats | 1 h | at once |
| A workflow task, default timeout | 10 s | at once |

These are the timeouts, without the backoff and the restart.

**4. In the language, as a note.** The least that would help is a task whose trap ends only that task and is seen by `join`. Blood can already contain a trap in a call to a shared library. It has reasons not to want it for tasks. A trap skips `defer`, so locks may stay held, and values that must be consumed never are. What the task shared with others may be half changed. It would be safe for a task that shares nothing. **Workflow code is just that:** a history goes in and commands come out. A second process that only runs workflow code would do the same without a change to Blood. That wasn't tried.

### If 1 is built

`worker.run(WorkerOptions { on_crash: .Restart })?` reads well, but hides that the program runs from its start again in a second process. Whatever `main` did before `run` happens twice. The default has to stay `.Exit`, and the documentation has to say this first.

Workflow threads that sleep between tasks change little here. They are lost in a crash, and the next worker replays. With sticky task queues the parent should send `ShutdownWorker` for the dead worker, or tasks wait for one that is gone.

### Releasing a run that was set aside

The list is only in the parent's memory. Both ways out were tried against v1.33.0, with a workflow that traps in its first task, and one that traps after an activity:

| Way | What happens |
|---|---|
| Restarting the program with fixed code | both closed within 4 seconds |
| `temporal workflow reset`, with the code still wrong | the new run has another ID, so it is tried again. The first workflow's was set aside after two crashes more |
| Reset with `--type LastWorkflowTask` | goes back to the last workflow task that was **completed**. The activity after it runs again |
| Reset with `--event-id` of the last `WorkflowTaskFailed` | keeps what the activity did |

- A reset works even if no workflow task was ever completed.
- So whoever releases a single run should use the event ID. The log can't name it, as the worker doesn't know it, but `temporal workflow show` does.
- A run that is reset too early costs more than two crashes: the parent's wait before the next worker goes on doubling, and all other work waits with it. In the trial it had reached 64 seconds.

### Testing it

[`crash_notes_tests.blood`](../../tests/crash_notes_tests.blood) runs workers on our server in memory and crashes them at random moments: between tasks, before or after an activity's work, and between the server's reply and the note of it. It uses the prototype's own notes and reports. Sixty seeds break no rule, and each planted mistake is found:

| Mistake | Seen in |
|---|---|
| Reports a task twice | the calls only |
| Reports one that had completed | the calls only |
| Reports one that something else finishes | the calls, and the work that is thrown away |
| Notes a task too late | a lost task that nobody reports |
| Reports every attempt of a workflow task | the calls |
| Retries what isn't to be retried after a timeout | the calls |

**The first two show in no history**, because the server refuses such a report. So the rules look at the calls. This is a simulation of its own. `simulate`, which users have, already crashes workers and drops their tasks. A restart there would add the report as one more step.

It also found that our server didn't send an activity's retry policy with its task, as Temporal's does. That is fixed on this branch.

## Still open

1. How an innocent run that was set aside is told from a culprit, other than by a person.
2. macOS. The worker sees that its parent is gone with `std.sys.Poll`, which says when its stdin has hung up. Blood has that for Linux and macOS alike, but it was only tried on Linux.
3. Where the notes go if a container's files can't be written.
4. The restart in `simulate`.
