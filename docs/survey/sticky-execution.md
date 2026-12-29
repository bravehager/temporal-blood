# Can temporal-blood keep a workflow's state between workflow tasks?

## Answer

**Keep the history between tasks, and keep rerunning the code.** Don't suspend workflow code in Blood 0.0.26.

Rerunning the user's code is the cheap part: about 0.4 us for each wait already answered. The time goes to fetching, decoding and copying the history. In my measurements of a workflow that wakes on a repeating timer 1,000 times (5,000 events):

| Version | Whole run |
|---|---|
| Today | 5.1 to 5.3 s |
| Without the avoidable copies and searches | 1.9 to 2.1 s |
| Also with a worker that keeps the decoded history and is sent only new events | 0.32 to 0.34 s |

The last version still runs the workflow from its first line for every task. It keeps today's semantics, and every task is still a replay test.

Suspending code mid-function is possible natively, but only by giving each workflow its own OS thread:

- About 250 workflows can wait at once. Beyond that the program hangs.
- Waking a thread costs about 5 us, as much as rerunning 12 to 16 waits.
- Native tests can't do it with the deterministic scheduler, so tests would depend on OS threads or move to the interpreter.
- Workflows with parallel branches still couldn't be suspended by the existing engine.

The user-code reruns it would save are about 0.7 ms out of 6.6 ms per task at 10,000 events. It would also skip building the context, but we can save most of that without suspending anything (step 5 of the plan).

## How to read this report

- **Ran** means that I ran it. **Read** means that I read it in source. **Inferred** means my conclusion from those.
- Line numbers for temporal-blood are for commit 8b99cc6. The measurements used a private copy of an earlier commit, a2ba52a. The repo has uncommitted server changes from another session, so line numbers in `pkg/server` will move.
- Probes are in `(scratch) `. `repo/cmd/bench` holds the benchmark, `repo/cmd/live` the probe against a real server and `fib/` the suspension probe.
- Timings are from release builds on a 12-core Apple arm64 machine, with a load average of 3 to 6 from other work. Expect 10 to 20% noise, and more at small sizes.
- The prototype is a measuring device. It has no sticky queue, no cache limit and no check for a stale cache.

## 1. What sticky execution consists of

### Server (read, Temporal 1.33.0)

| Part | What happens | Source under `service/history/` unless noted |
|---|---|---|
| Turning it on | The worker puts `sticky_attributes` (its private queue and a schedule-to-start timeout) in `RespondWorkflowTaskCompletedRequest`. A completion without them turns stickiness off. | `api/respondworkflowtaskcompleted/api.go:367-383` |
| Choosing a queue | The next workflow task goes to the sticky queue with that timeout. | `workflow/mutable_state_impl.go:1486-1524` |
| Partial history | The task's history starts at `previous_started_event_id + 1`. | `api/recordworkflowtaskstarted/api.go:285-289` |
| Timeout | The server writes `WorkflowTaskTimedOut`, clears stickiness and schedules the task on the normal queue. The attempt doesn't go up. | `timer_queue_active_task_executor.go:458-476`, `workflow/workflow_task_state_machine.go:261` |
| Dead worker | If nobody has polled the sticky queue for 10 s, matching refuses the task and it goes to the normal queue at once. | `service/matching/matching_engine.go:78, 1395`; `transfer_queue_active_task_executor.go:349-370` |
| Failure | A failed or timed-out workflow task clears stickiness. | `workflow/workflow_task_state_machine.go:1050-1055` |
| Queries | The query goes to the sticky queue with an empty history. If that fails, the server resets stickiness and asks the normal queue. | `api/queryworkflow/api.go:371-440` |
| Eviction | A worker that drops a run may call `ResetStickyTaskQueue`, which only clears stickiness. | `api/resetstickytaskqueue/api.go` |

### Checked against a real server (ran)

I used the server on port 7233 (1.33.0) with my own workflow IDs, and terminated each one afterward.

- With a poll waiting on the sticky queue, a workflow with 8,003 events got a task holding only events 8004 to 8007. `previous_started_event_id` was 8003.
- With nobody polling, a 3 s sticky timeout moved the task to the normal queue after 3.0 to 3.1 s. That task carried the history from event 1, a `WorkflowTaskTimedOut` event and attempt 1.
- **A poll on the sticky queue can also return a full history.** This happened when the task had already timed out and moved before my poll was answered. The worker must look at the first event ID, not at which queue it polled.

### Worker (read)

| SDK | What it keeps | Default cache | How it evicts |
|---|---|---|---|
| Rust 1.4.0 | The run's state machines and its future | 1,000 runs, 10 s sticky timeout (`crates/sdk/src/lib.rs:248-254, 285-288`) | Least recently used |
| Go 1.53.0 | A goroutine per workflow coroutine | 10,000 (`internal_task_handlers.go:42`), 5 s timeout (`internal_task_pollers.go:44`) | `runtime.Goexit`, and waits for the goroutine to end (`internal_workflow.go:1212-1237`) |
| Java 1.42.0 | Threads that take turns | 600 runs and 600 threads (`WorkerFactoryOptions.java:25-26`) | Throws `DestroyWorkflowThreadError` |
| Python 1.38.0 | An asyncio event loop | 1,000 | Raises an error in the workflow, retries every 2 s, and counts runs that won't leave (`_workflow.py:645-682`) |
| TypeScript 1.28.0 | A V8 context | Set by `maxCachedWorkflows` | Disposes of the context |

**Cache miss.** In Rust, a partial history for a run that isn't cached triggers a fetch of the whole history before the task is handled (`crates/sdk-core/src/worker/workflow/workflow_stream.rs:277-288`). A cache size of 0 is supported.

## 2. Can Blood code stay suspended?

The probe is a workflow written as pure code. It keeps a local variable across waits, has a `defer`, and blocks on `std.sync.Channel.recv` inside its `wait`. A driver wakes it, and evicts it by closing the channel.

| Candidate | Native | Interpreter |
|---|---|---|
| OS threads (`PoolTasks`) | **Works, up to about 250** | Refused: "host effects require native execution" |
| `Tasks.Deterministic` | Doesn't work: a fork runs inline, so a waiting workflow never returns | **Works** |
| Generators, coroutines, effect handlers | Not in the language | Not in the language |
| State machine from a derive | Not possible: a derive can't see the function's body | Same |

### OS threads (ran)

- **Capacity:** 1, 10, 100 and 250 waiting workflows all worked. 300 hung until I stopped it. About 253 tasks can wait at once ([blood#1881](https://github.com/anomalyco/blood/issues/1881), open). Activities share that limit.
- **Memory:** about 52 KB each (15.3 MB in total with 250).
- **Speed:** 4.8 to 6.3 us per wake with many waiting.
- **Eviction:** closing the channel makes the wait fail, and the `defer` ran every time. Code that caught 50 evictions in a row still ended. Code that catches every one forever keeps its thread, as happens today with endless loops.
- **Purity:** the workflow needs no new `needs`, because the worker forks the thread. `docs/survey/concurrency.md` says threads are out of reach. That holds for branches started by workflow code, but not for whole runs started by the worker.
- **Determinism:** the order in which threads run isn't deterministic. Results stay deterministic if the driver waits for one run at a time.

### Interpreter fibers (ran)

- 10 and 1,000 waiting workflows worked. 1,000 took about 1 s.
- Peak memory was 379 MB with 10 and 976 MB with 1,000, so roughly 0.6 MB each. This includes garbage and is an upper estimate. A run with 4,000 was refused after 14 s and 3.4 GB. The reason was the interpreter's memory cap for one test: "VM byte cap spent (67108864)".
- Seeding and shrinking work: a failure I planted shrank to a short token in 111 of 192 allowed attempts.
- `blood test --engine native` refuses these tests and says to use the interpreter.

### What Blood's rules refused (ran)

- **Sharing the handles:** "cannot borrow `seats` ... in a concurrent task: the type must be `Shareable`". A linear type can't be shared even when all its fields can. A plain struct of channel views works.
- **Dropping a handle:** `linear_not_consumed`, when a channel's sending end was left over. This is useful, because it forces every path to evict.
- **Branches:** rerunning one parallel branch while the main function stays suspended repeats the branch's changes to outside variables. My probe added 90 instead of 30 after two reruns.

### Why the other candidates fail (read)

- **Coroutines:** Blood had begun to build stackless continuations and removed them, unused, in [PR #8419](https://github.com/anomalyco/blood/pull/8419), just before 0.0.26. [Issue #5827](https://github.com/anomalyco/blood/issues/5827) asks for coroutines and is open.
- **Derives:** a derive receives a function's signature and doc comment, never its body (`std/meta.blood`, around lines 267-275). Users would have to write state machines by hand, which gives up ordinary workflow code. I didn't build a probe for this.

### What Blood would need

1. Native fibers, or stackless continuations, that park without holding an OS thread, in the tens of thousands.
2. The same behavior under `Tasks.Deterministic` in native tests.
3. A way for pure code to park several branches of one function.

## 3. What rerunning costs

### One task, today's engine (ran)

Microseconds for a history of repeating timers, 5 events per workflow task:

| Events | Decode protobuf | Build the context | Run the workflow code | Whole task, without decoding |
|---|---|---|---|---|
| 13 | 39-63 | 0.4-0.6 | 1.2-2.4 | 3.5-4.9 |
| 103 | 342-417 | 4.3-4.9 | 12-15 | 25-28 |
| 1,003 | 3,290-3,370 | 70-77 | 120-127 | 270 |
| 10,003 | 35,400-35,900 | 3,520 | 1,940-1,980 | 6,580-6,610 |

"Run the workflow code" includes the engine's checks and their copies. Without those copies it is about 0.7 to 0.8 ms at 10,003 events.

### Fetching from a real server (ran)

These include the network, the server's work and decoding. The histories were mostly signals.

| Events | First page | Other pages | Total |
|---|---|---|---|
| 103 | 2.0-2.3 ms | none | 2 ms |
| 2,003 | 2.6-2.8 ms | 14.8-15.3 ms | 17-18 ms |
| 8,003 | 2.6-2.7 ms | 78-82 ms | 80-85 ms |

Over gRPC, **fetching and decoding cost more than ten times as much as everything the engine does.** A sticky task gets four events instead.

### Whole runs (ran)

Total ms with `execute_locally`, which uses our own server in memory:

| Timer rounds (events) | Today | Faster engine | And paged store | And kept history |
|---|---|---|---|---|
| 200 (1,004) | 65-98 | 87-112 | 62-65 | 13-14 |
| 1,000 (5,004) | 5,100-5,350 | 4,870-5,870 | 1,870-2,130 | 324-343 |
| 2,000 (10,004) | not measured | 32,100 | 8,490-9,140 | 1,360-1,700 |
| 4,000 (20,004) | not measured | not measured | not measured | 10,100 |

The faster engine alone doesn't show on whole runs, because the store's copies hide it.

### What grows, and why

A full rerun is linear per task, so quadratic per run. **That part is inherent. The rest is avoidable:**

| Avoidable cost | Where | Growth it adds |
|---|---|---|
| Each page of 256 events copies the whole history first | `history_page`, `pkg/server/handlers.blood:480-481` | Quadratic per task |
| Each event searches all earlier tasks | `visibility`, `pkg/temporal/core.blood:507`, called at 440 | Quadratic per task |
| Each check copies a whole task or event | `check_consumed` and `check_issued`, `core.blood:784, 800-802` | Constant factor |
| The worker copies every event again, twice | `pkg/temporal/worker.blood:29, 85` | Constant factor |
| One `HistoryEvent` takes 3,416 bytes in memory | Generated code, `HistoryEvent_Attributes` stored inline | Constant factor on every copy and decode |

- In a profile of the engine at 10,003 events, `visibility` took 39% and moving memory 29%.
- With the faster engine, a task at 10,003 events fell from 6.6 ms to 3.2-3.6 ms.
- In a profile of decoding, 78% was clearing memory for those large events.

**The known slow example.** 20,000 simulator steps is roughly 10,000 timer rounds, or 50,000 events. Growth like the above explains more than 30 s. I didn't rerun that exact test. A shorter simulated run of 320 rounds fell from 525-575 ms to 352-385 ms in a development build with the first two fixes.

**Even with kept history, long runs stay quadratic:** 4,000 rounds took 10 s. Real workflows avoid this with continue-as-new.

## 4. Options short of suspension

| Option | What it saves | Verdict |
|---|---|---|
| Remove the avoidable copies and searches | 2.5 to 2.7 times on a 5,000-event run in tests | **Do first** |
| Partial histories to a worker that keeps decoded events | Another 5 to 6.5 times in tests. Over gRPC, nearly all of the 80 ms per task at 8,000 events. | **Do second** |
| Also keep the tables built from the history | Up to about 0.9-1.0 ms of a 3.2-3.6 ms task at 10,000 events (inferred) | Later, if profiles still show it |
| Make `HistoryEvent` smaller | Copies, decoding and cache memory (34 MB per 10,000 events today) | Worth trying. I found no option for it in Blood's protobuf generator. |
| Cache decoded results of activities | Little: user payloads are small beside the events | Skip |
| Check the replay in fewer places in tests | One pass per test, about as much as a single late task | **Skip** |

On the last row: `simulate` replays the final history once (`pkg/testing/simulate.blood:227`), and `execute_locally` doesn't replay at all. The cost in tests is the reruns during the run.

One correction to the brief: `simulate` and `execute_locally` tests already run natively. Only the worker simulation in `tests/worker_sim.blood` runs in the interpreter.

## 5. What would change for users and tests

### With kept history (recommended)

Handlers, branches, cancellation and "everything is void until the code leaves the task" stay exactly as they are, because the code still starts at its first line. The result is still a function of the history alone.

**A cached run can differ from a replay only if the kept history is wrong.** So:

- Use the kept events only if the last one is `previous_started_event_id` and the new ones start right after it. Otherwise, fetch from event 1.
- Drop the run after a failed task, a rejected or lost completion, an error while fetching, or the end of the run.
- Key the cache by run ID, so that reset and continue-as-new start clean.

### With suspended code (not recommended now)

| Behavior | What would change |
|---|---|
| Handlers | They rerun from their start with a log and state copies today. They would need their own suspension, or a mixed model. |
| Branches | They run one after another, each stopped by `Suspend`. A run inside `temporal.all` couldn't be kept, because of the repeated changes shown above. |
| Cancellation | It would arrive at a live wait instead of in a fresh run. The order relative to other events would need its own tests. |
| Void after the end | Eviction could raise the same `Suspend`, so the rule could stay. |
| Results | **They could differ.** Code that reads something not in the history gives one answer live and another on replay. Today the next task catches that. With suspension it stays hidden until an eviction. |

### Tests

- **User tests:** `execute_locally` and `simulate` can keep the history by default, because the code still reruns.
- **Simulator:** add faults that drop the cache, send a full history to a sticky worker, time out the sticky queue and lose a completion. Draw them from the same seed so that failures still shrink.
- **Invariant:** in our own tests, run each task from the kept history and from a full fetch, and require equal commands.
- **Off switch:** a cache size of 0 must behave as today. Name it `max_cached_workflows`, as Rust does. Keep the conformance harness, which turns sticky queues off (`docs/TESTING.md:303`), that way.

## 6. Plan

| Step | Work | Size (rough guess) | Risk |
|---|---|---|---|
| 1 | Search `visibility` by halves. Stop the copies in the checks and the worker. Add a store call that reads a range of events, in memory and SQLite. | Small | Low: no behavior changes |
| 2 | Server: sticky queue, its timeout, the 10 s rule, partial histories, sticky queries, `ResetStickyTaskQueue` | Medium | Medium: new states around timeouts and failures. The store and handlers are being edited now, so agree on order with that session. |
| 3 | Worker: a cache of decoded histories, a second poller for the sticky queue, the join check, refetching and eviction | Medium | Medium: a stale cache is the one way to get a wrong answer |
| 4 | Simulator faults and the "cached equals full" invariant. Write these together with 2 and 3. | Small to medium | Low |
| 5 | Keep the built tables between tasks, and shrink `HistoryEvent`, if profiles still justify it | Medium | Low to medium |

Steps 2 and 3 meet the worker that handles one workflow task at a time (`pkg/temporal/run.blood:203`). Two tasks of one run must never use its cache entry together.

**Limit the cache by memory as well as by count.** 1,000 cached runs of 10,000 events would take 34 GB at today's event size.

### How to know that it worked

| Measure | Today | Target |
|---|---|---|
| 1,000 timer rounds with `execute_locally` | 5.1-5.3 s | About 2 s after step 1, under 0.4 s after step 3 |
| Growth from 1,000 to 2,000 rounds | About 6 times (faster engine, old store) | About 4 times |
| Events sent per task to a sticky worker | All of them | Only those since the last task |
| Time per task at 8,000 events over gRPC | 80-85 ms to fetch | A few ms |
| Tasks where cached and full runs differ, across the simulator's seeds | Not applicable | 0 |
| `timer_workflow_timeout_on_sticky` (`docs/COMPATIBILITY.md:354`) | Blocked | Passes |

## 7. What I didn't verify

- Today's engine at 2,000 rounds or more.
- Kept history over gRPC from end to end. I measured fetching and the sticky task's size separately.
- The SQLite store. All whole-run timings used the memory store.
- How a real user's test suite would speed up. Short workflows gain little: at 20 rounds every version took 2 ms or less in total.
