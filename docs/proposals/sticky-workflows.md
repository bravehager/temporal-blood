# Sticky workflows

Can a worker keep a workflow in memory between its tasks, and get only the new history from the server? Yes, in Blood as it is. This branch does it, against our server and against Temporal's.

A worker with the cache uses a quarter to a twentieth of the processor time of one without, for workflows of 100 steps and more, and about half that of the Rust SDK with its cache. Nothing changes for users but a worker option, `max_cached_workflows`. On this branch it is 0, which turns the cache off.

Two limits remain. About 100 runs can keep their code in memory, because a Blood process has 254 threads. And a run that waits inside `temporal.all` keeps only its history. [stacks-for-tasks.md](stacks-for-tasks.md) says what Blood would need to lift them.

Since this was written:

- The server's sticky queues are on main, with `ResetStickyTaskQueue`.
- Keeping the history (A) has been written again for main, off by default, and `simulate` can have workers that do. A single function now reads history into the engine's state, and its time no longer grows with the square of the history: 41 ms after 10,000 steps, where the table below has 129.
- Keeping the code (B) is only in this branch's past, at commit 6f986a1. The files and commands that this document names for it are there.

## What a task costs today

The worker reads the whole history for each task, decodes it, builds the engine's state from it, and runs the code from its start. These are the times for one task of a workflow that runs activities one after another, each with 100 bytes in and out, in microseconds:

| Steps done | Decode the history | Build the state | Run the code | Together |
|---|---|---|---|---|
| 10 | 268 | 8 | 21 | 300 |
| 100 | 2,650 | 93 | 130 | 2,900 |
| 1,000 | 27,300 | 2,200 | 1,900 | 31,000 |
| 10,000 | 274,000 | 129,000 | 42,000 | 445,000 |

Decoding is most of it. The time to fetch the history comes on top.

Nearly all of the decoding is waste. By instruction count, 96% of it is `memset`: for each event, one function clears 62 places of 2,936 bytes. That fits `HistoryEvent.merge_reader`, which is generated and has a place for each kind of event, of which it uses one. If that is fixed, all of the times without a cache fall by a lot, and what keeping the history saves is less. `harness/sticky/decode.blood` shows it.

## What can be kept

**The history (A).** The worker keeps the decoded events, and adds the new ones. That leaves the last two columns: 4 ms for a task after 1,000 steps, and 170 ms after 10,000. It takes no threads, and works for every workflow. Keeping the engine's state too would leave the third column, 2 ms and 42 ms. That was not built, only measured as the difference.

**The code (B).** The workflow's code stays where it is, on a thread that sleeps inside the call that waits. The next task brings its new events, the call returns, and the code goes on. The time no longer depends on the history:

| Steps done | Without a cache | History kept (A) | Code kept (B) | B, when both threads had slept |
|---|---|---|---|---|
| 10 | 300 | 30 | 40 | 150 |
| 100 | 2,900 | 220 | 37 | 130 |
| 1,000 | 31,000 | 4,100 | 38 | 150 |
| 10,000 | 445,000 | 171,000 | 47 | not measured |

The last two columns include handing the task to the thread and the answer back. Waking a thread that has slept takes most of the last one. So for a workflow with a very short history A is as fast.

**What was looked at and isn't possible:**

- **Fibers (C).** `Tasks.Deterministic` has them on `--engine vm` only. In a native program `std.tasks.fiber_spawn` runs its job to the end at once. The language has no way to switch stacks.
- **A state machine from the derive (D).** A derive gets a function's signature and its doc comment (`std.meta.DefShape.Fn { sig, doc }`). It can't see the body, so it can't rewrite it.
- **Stacks through C (E).** A package can bring C code, so it can switch stacks by itself. A test with 10,000 of them ran: 6 KiB each, 1.5 µs to go in and out. But Blood's runtime doesn't know of them, each program that uses the SDK would have to allow foreign code, and what the compiler checks would no longer hold. It shows that compiled Blood code can run on such a stack, no more.

## On a real server

The whole program, client and activities included, against Temporal's dev server v1.33.0 on the same machine with 4 cores. Processor time in seconds:

| | No cache | Cache | Rust SDK 1.4.0, no cache | Rust SDK, cache |
|---|---|---|---|---|
| 1 workflow of 100 steps | 0.42 | 0.12 | 0.88 | 0.31 |
| 1 workflow of 1,000 steps | 29.1 | 1.3 to 1.4 | not measured | 3.1 |
| 40 workflows of 100 steps at once | 14.2 | 3.5 to 3.9 | 29.4 | 6.9 to 7.4 |
| 300 workflows of 10 steps at once | 3.5 to 3.8 | 3.6 | not measured | 6.2 |

A single number is a single run. The two SDKs ran with their own defaults for metrics and pollers, so read the difference between them as rough. The elapsed time was about the same for all that had a cache: 10 to 13 seconds for 40 workflows of 100 steps. The server sets the pace there.

Workflows as short as the last row gain nothing. Nor do they lose.

## Memory

| | |
|---|---|
| A thread that sleeps, by itself | 18 KiB |
| A run whose code is kept, at its start | 160 KiB |
| Per step after that | 1 to 2 KiB |
| After 10,000 steps | 19 MB |

This is resident memory, with what the allocator hasn't given back. For a run that begins in the middle of a history it is more: 2 MB after 100 steps. The engine keeps an entry for each timer and activity it has ever started, and most could go once their results have been used.

## How it works

The rules are Temporal's, from the server's source at v1.33.0 and the Rust SDK's core.

**The server** (`pkg/server/sticky.blood`):

- The answer to a workflow task names the worker's own queue, or clears it.
- While one is set, workflow tasks go there, with the events since the last one.
- If nobody takes such a task in time, 10 seconds for our worker, it times out. The next is on the normal queue, still as a first attempt.
- If nobody has polled the worker's queue for 10 seconds, the task goes to the normal queue at once. The worker that takes it there gets the whole history.
- A failed or timed out task clears the queue. So does a move to another worker version.
- A worker that stops says so (`ShutdownWorker`), and its queue gets nothing more.

**The worker** (`pkg/temporal/run_cache.blood`):

- It polls both queues. With 5 polls, one is for the normal queue, as in the Rust SDK.
- It goes on with a run only if the new events begin right after those it has. Otherwise it drops the run and reads the whole history.
- Up to 100 runs have a thread. For the others it keeps the history. A thread changes hands only once its run has waited for a whole round of the cache. Without that rule, 300 runs took threads from each other and the cache cost more than it saved.
- An answer that the server doesn't take drops the run.

**The engine** (`pkg/temporal/kept_runs.blood`):

- When the main function has nothing more in history, the wait hands the commands to the worker, with a handle for the next task. The handle is linear: it is used once, or let go.
- `Context.extend` adds the new events to the engine's state. Then the wait looks again.
- To evict a run is to let go of the handle. The wait then raises `temporal.Suspend`, as every wait does today. So `defer`s and code that catches it see nothing new.
- The commands of the last task are still compared with history once that has them.
- Handlers need no thread. They run again from their start when they can go on, as today, within the state that is kept.
- A workflow that catches every `Suspend` in a loop does well while it is kept, since it is only told of waits that are over. Once it is evicted it fails its tasks, as today. So the mistake shows later than it does now.
- What a kept run can't do sends it back to a run from the start: waits inside `temporal.all`, local activities in progress, a reset, and queries that come with a task.

## Correct before fast

What is kept must be what a replay would give. This is checked in four ways. Each compares what a kept run sends with what a run from the start does:

- **Recorded histories.** Each of the demo workflows' histories from a real server, task by task, with evictions at different points.
- **The big simulation.** The histories it makes with every fault: 8 seeds, 32 simulations.
- **Handlers.** Random signals, activities and timers for a workflow with handlers, 40 histories.
- **The worker's simulation.** Two real workers with caches of 1 to 6 runs, replaced while the workflows run, with lost answers, outages and sticky timeouts. Beside each answer the test runs the code from its start, and compares. 20 seeds. A planted mistake, an event that the worker misses, is found.

The repository's live tests also pass against Temporal's server with the cache turned on for all of them. They only see results, not each answer.

So the property holds that every run is tested by a replay, in the tests. In production a kept run is not replayed for each task, as in the other SDKs. The commands are still checked against history.

## Not done

- **Queries.** One for a kept run is answered by a run from the start, and the whole history is fetched for it. A kept run could answer from its state.
- **`temporal.testing.simulate`** doesn't keep runs yet. A user's test still replays each task.
- **Metrics** for the cache.
- **A run that loses its thread** loses all, and its next task reads the whole history again. Keeping the history beside the thread would avoid that, for the memory of both.
- **The simulation of every test workflow.** The comparison covers the demo workflows and one with handlers. The other workflows in the tests, which go through `simulate`, aren't compared.
- **Threads.** The limit of 100 is fixed, whatever the worker's other limits are. A worker with 100 long activities, which take two threads each, and 100 kept runs would run out.
- **Conformance.** The server's rules have tests here, but no recording from a real server.

## Steps, smallest first

1. **The server's sticky queues.** They are done here, and change nothing for a worker that doesn't ask.
2. **Keep the history.** It needs no threads and no change in the engine, and takes away about nine tenths of the time for up to 1,000 steps. Turn it on by default, with room for 1,000 runs as in the Rust SDK, and a limit by size.
3. **One way to build the engine's state.** `Context.extend` and `context_of` do the same work in two ways. Building a state should be extending an empty one. That is best done with the work on the engine's speed.
4. **Keep the code**, for up to 100 runs, once that limit follows from the worker's other limits.
5. **Queries from kept runs**, then metrics.
6. **`simulate` with kept runs**, so that users' tests go through them.
7. **Local activities and `temporal.all`** in kept runs. The first can be done as things are. The second needs a change in Blood.

## To repeat the numbers

```sh
blood build temporal.sticky.main -o build/sticky && build/sticky
tools/dev-server.sh &
blood build temporal.sticky.live.main -o build/sticky-live
build/sticky-live 127.0.0.1:7233 100 40 1000     # steps, workflows, cache
cargo run --release --manifest-path harness/sticky/rust/Cargo.toml -- 100 40 1000
```
