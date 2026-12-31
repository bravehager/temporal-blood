# Survey: code that traps fails only its own task

In the other SDKs a panic in a workflow or an activity fails that one task. In Blood a trap ends the program. What could close that gap?

**Status, 2026-12-31.** An exploration with a prototype, [`runners.blood`](runners/runners.blood). Nothing of it is part of the SDK. Traps were tried with Blood 0.0.28, the prototype was measured with 0.0.26, both on Linux x86_64 with 4 CPUs. Nothing was tried on macOS.

## Summary

- **Workflow code can be contained completely,** in processes that run nothing else. A trap, a full stack, a loop without end or too much memory then fails that one workflow task, and nothing else in the worker is lost. It costs about 50 µs for a short task. The user adds one word to `package.blood` and one name to `provide`.
- **Activities can't be, in the same process.** They use what the program provides, such as a database, so a trap has to be caught where that is. Blood does that in shared libraries, but not in programs. For activities, `with_restarts` is as good as it gets today: the worker is started again, and every activity in it loses an attempt.
- **One small addition to Blood would do it for both,** in one process and at almost no cost. The runtime already has what it takes.

**Recommendation:** build the processes for workflow code. Keep `with_restarts` for activities. Show the language's authors the note at the end.

## What a trap does in Blood 0.0.28

Four traps were tried: an index out of bounds, an overflow, a division by zero and a failed assert.

| Where | What happens |
|---|---|
| Main thread, `fork`, `std.sys.Thread`, in a program | The program ends at once with exit code 101. All twelve cases |
| An `@export` function of a program, called through its C name | The same, also with `--export-rt` |
| An `@export` function of a `cdylib` | It returns 0, and `blood_last_trap_code` says why. The rest goes on. Documented |
| The same, called by the library itself through its C name, on a forked thread | The same: contained |
| A thread in a `cdylib` that traps | Only that thread ends. Whoever joins it gets the trap. Documented for `std.sys.Thread.join` |
| An `@export` function that calls back into Blood code, which traps | Not contained: the program ends |
| `std.hot` | It has boxes for values that outlive a call. It loads nothing and contains nothing by itself |

So inside a library a trap can be caught. Why that doesn't help the SDK much:

- **The whole program would have to be a library,** with another program that loads it. `blood run` and `blood build` wouldn't be enough any more.
- **User code can't get into the export.** An export isn't generic, and takes no closure. A box can't hold a function. A callback isn't contained.
- **A thread of its own can't use services.** `std.sys.Thread.spawn` refuses a closure that captures anything. That would do for workflow code, but not for activities.
- **A scoped thread can,** but its scope must join it, and gets the trap then.

## Workflow code in processes of its own

A workflow's code is pure: a history goes in, and commands come out. The SDK runs it from its start on every task, so nothing has to stay in memory between tasks. That makes it easy to move elsewhere.

**How it works.** `Worker.run` already checks that the program has no threads yet. At that moment it forks once. The copy, the nursery, has the registered workflows and nothing to do but to fork runners and wait for them. A runner reads a task, runs the code and writes the answer. If it dies, the nursery forks the next.

- **`main` runs once.** No code of the user runs twice, unlike with `with_restarts`.
- **The culprit is known,** since a runner does one task at a time.
- **Nothing else is lost:** not the other workflow tasks, not the activities, not the connection, nor the histories that the worker keeps.

Measured with the SDK's own handling of a task, 3,000 rounds each, 300 for the longest:

| History | In place | In a runner |
|---|---|---|
| 13 events, 0.7 KB | 7 µs | 53 µs |
| 98 events, 3 KB | 30 µs | 134 µs |
| 993 events, 31 KB | 0.38 ms | 1.17 ms |

- **The rest of a task takes far longer.** A worker spends milliseconds on the calls to the server.
- **Most of the difference is reading the history again** in the runner. A runner that keeps the histories it has seen would only get the new events, as the worker does from the server.
- **A trap and the next task together took 0.6 to 0.7 ms.**
- **Memory:** the nursery 0.2 MB and a runner 2 MB, of which 0.05 and 0.25 MB aren't shared with the worker.
- **A runner that ran out of stack** was replaced like one that trapped.

**What it also solves.** A workflow that never ends costs the worker a thread today, and a loop that calls nothing of the SDK isn't noticed at all. A runner can be ended.

### What to take care of

| | |
|---|---|
| Permission | `fork` is FFI, in the SDK's package. A user who asks for runners writes `allow_ffi: true` in the dependency on it. Others notice nothing: that was tried |
| Pipes | Each copy has to close the ends that it doesn't use, or it never hears that the worker is gone. The prototype got this wrong at first |
| What is open already | The copies have the worker's sockets, files and ports too, and have to close them: see below |
| Threads | `run` lets a thread pass that holds back Ctrl-C and SIGTERM. For `fork` there must be none at all: a lock that another thread holds, such as the allocator's, would stay locked in the copy for good. With threads the worker has to refuse, or run the code in place |
| Ctrl-C | It goes to the whole group, so the copies have to ignore it. They end when their pipe does |
| Local activities | The code goes on after each. That is a new step for any runner, with what has ended so far. The attempts themselves stay in the worker |
| Logs and metrics | The engine collects them, and the answer carries them. What the code writes to stderr itself comes from the runner |
| Debugging | `workflow_runners: 0` runs the code in place, as today |
| Where the code trapped | The runner's stderr goes to the worker, which looks for Blood's line as `with_restarts` does |
| macOS | Not tried. `fork` without `exec` needs a program without threads, and system libraries may have started some, for a name lookup for example |
| How many | One for each CPU is enough, as the code only computes |

### Layers that are open before the worker starts

A program often opens its database or its log before it calls `run`. This was tried with [`open_layers.blood`](runners/open_layers.blood): a client's connection to a server, a SQLite database, a port that it listens on, a file with a lock, and a log. Then 20 runners trapped, one after the other, while the worker went on using all of them.

| | The copies close what they got | They keep it |
|---|---|---|
| The connection, the database and the log go on | yes | yes |
| No line of the log is lost or there twice | yes | yes |
| Nobody else gets the lock while the worker has it | yes | yes |
| The lock is free once the worker closes the file | yes | **no** |
| The port is free once the worker closes it | yes | **no** |
| The database can be opened again and written | yes | yes |

- **So the copies close everything** but their pipes and the standard streams, right after the fork. That takes nothing from the worker: a connection only ends when the last copy is closed, and nothing is sent on it.
- **No layer is taken down in a copy.** It ends with `_exit`, or by its trap, and neither runs a `defer`. So nothing says goodbye to the database twice.
- **Workflow code can't reach a layer anyway,** as it has no services.
- **What a layer holds in memory is copied too,** such as a password. It stays on the same computer, with the same user.
- **A listener for metrics that has a thread of its own** is the case that doesn't work, if it starts before `run`.

This was tried on Linux, where `/proc/self/fd` lists what is open. On macOS that is `/dev/fd`.

## Activities

Three ways, none as good as in other SDKs:

| | `with_restarts`, as today | Several worker processes | One process for each activity |
|---|---|---|---|
| Lost with one trap | every activity of the worker | those in that process | nothing else |
| How the program's services get there | the block runs in the worker | the block runs in each, so each has its own connections | the same |
| Cost | nothing | 4.5 MB for each, and its connections | 4.5 MB and its connections for each that may run at once, 100 by default |
| Heartbeats, cancellation, logs | as they are | as they are, each has its own client | the same |
| Work | done | small: the parent starts and watches several | the same, with one slot each |

- **An activity that is lost uses up an attempt.** The server counts it when it hands the task out. The worker could run the same attempt again, since its token stays good. But a policy with one attempt promises that nothing runs twice, and `Activity.info().attempt` would be wrong. I wouldn't.
- **Several processes** are what people get from Kubernetes with more replicas. `with_restarts(processes: 4)` would be a convenience, and could be added later.
- **With runners, `with_restarts` gets better by itself:** only activities crash the worker then. No workflow has to be set aside unless one of its local activities traps.

## What the task says

As in Rust. The runner says what it is about to run before it does, so the worker knows where it was.

| What trapped | What happens |
|---|---|
| Workflow code, or a handler | The workflow task fails with the cause `WorkflowWorkerUnhandledFailure` and the place of the trap. Only its first attempt is reported, as for other failures. The workflow goes on once the code is mended |
| A validator | The update is rejected. The task runs again in another runner, with that update rejected |
| A query | The query fails. If it came with a task, that runs again without it |
| An activity | With `with_restarts`: the attempt fails with `WorkerCrashed`, and is tried again |

The message has the kind and the place of the trap, but not the numbers that can follow, as in the reports of `with_restarts`.

## Simulations and tests

A trap in a test is handled well today. Only that test fails. `blood test` prints the line, the backtrace, the seed and a command to run it again, and goes on with the others.

- **`simulate` shouldn't hide it as a failed task.** A trap is a bug, and the line that it names is what a test is for. `simulate` already fails at once if a workflow task fails for another reason.
- **Two things are lost:** the story of the run, which is printed at its end, and smaller cases, as Blood doesn't shrink after a trap. Printing each line as it happens would keep the story. That is a small change, worth making in any case.
- **`temporal.testing.crash()`** stays the way to test what a crash does to a workflow.

## A user's code

As built it differs from the proposal. A project outside our workspace has to allow C functions for every package that declares some, used or not. So they are in a package of their own, and `temporal` declares none. Blood fetches only packages with lower-case names, and those may declare only names under their own. So the layer is `temporal.runners.Forked`, not `temporal.WorkflowRunners.Forked`:

```blood
// package.blood
Dep { name: "temporal", source: .., caps: [..] }
Dep { name: "temporal.runners", source: .., caps: [..], allow_ffi: true }

// worker.blood
provide { temporal.Host, temporal.runners.Forked, Greetings.Live, Greetings.Worker } {
```

## A note for Blood

What is missing is small, because the runtime has the rest. In a C library, a thread that traps already ends alone: its scopes are canceled and joined, its locks are marked, its trap is kept, and `join` raises it again. `defer` doesn't run, and linear values are left behind. All of that is documented for libraries.

The smallest addition is a join that gives the trap instead of raising it, in programs too:

```blood
/// Like `join`, but gives a trap of the task instead of raising it.
pub fn Task.try_join<T: ?Discard, E>(move t: Task<T, E>) -> Result<Result<T, E>, Trap> needs { Tasks }
```

- **Why at a join:** it is the one place where another thread already waits for the outcome, whatever it is. No code goes on in the thread that trapped.
- **Why it isn't an exception:** nobody can catch a trap where it happens, or go on after it.
- **What it risks:** what the task shared with others may be half changed. A `Mutex` that it held is poisoned, as in Rust. A linear value that it had, such as a socket, is lost.
- **Who needs it:** servers that run code of others side by side, such as this worker, or an HTTP server with a handler for each request.
- **How a program could ask for it:** only tasks that are joined this way would be contained. Everything else stays as it is, and a trap ends the program.

With this, workflow code and activities could both run as they do today, and a trap would fail only its own task.

A second way would be to let an `@export` contain a trap in a callback, or in a program. That needs FFI at each user, and is harder to explain.
