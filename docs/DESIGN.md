# temporal-blood: design

A Temporal SDK written in pure Blood, plus an in-memory Temporal server for
deterministic simulation testing (DST). Modeled on Temporal's Rust SDK.

Status: draft, 2026-12-28.

## 1. Why Blood is a good fit for Temporal

Temporal workflow code must be deterministic. Every other SDK enforces that by
convention (docs saying "don't call `time.Now()`") plus runtime detection
(sandboxes in Python/TS, a non-SDK-wake detector in Rust). Blood can enforce it
**statically**:

- **Traits are strictly pure.** A trait method cannot declare `needs`, and a
  function without `needs { std.sys.Clock }` cannot read the clock
  (`service_wiring` is a compile error). Workflows are trait impls, so the
  compiler proves they do no I/O, read no clock, draw no randomness and touch
  no network. The only side channel is the explicit `mut ctx: temporal.Ctx` value
  the SDK hands in. (Verified with a probe: a workflow impl that calls a
  `needs { std.sys.Clock }` helper is refused at `blood check`.)
- **Failures are typed rows.** Suspension is a normal failure
  (`fails { temporal.Suspend }`) rather than a hidden coroutine yield. User code
  cannot catch it by accident: a `catch` must name what it handles.
- **No globals, no hidden sharing.** There is no ambient mutable state for a
  workflow to read across runs.
- **Services and layers are dependency injection the compiler checks.** The
  SDK talks to the server through a `temporal.Frontend` interface. `provide` picks
  the real gRPC implementation or the in-memory server without changing any
  SDK code.
- **DST is built into the toolchain.** `blood test` has seeded tests
  (`(seed: u64)`), tape-driven tests with `--replay` tokens and shrinking, a
  deterministic fiber VM with virtual time (`std.tasks.SimClock`), and
  `pkg/verify` for model checking and linearizability.

Known leak: `std.perf.now_ns()` needs no capability, and `dbg` needs no
service. A `temporal lint` pass (plan: `blood show --callers` over `WorkflowSet`
impls) bans `std.perf.*` reachable from workflow code.

## 2. Pinned versions

| Thing | Pin | Why |
|---|---|---|
| Temporal server | `temporalio/temporal` **v1.33.0** (2026-12-17) | latest release |
| Dev server binary | `temporalio/cli` **v1.11.0**, `temporal server start-dev` | embeds server v1.33.0 (`go.mod`) |
| API protos | `temporalio/api` **v1.64.3** | what server v1.33.0 builds against (`go.mod`) |
| Rust SDK (reference client) | `temporalio-sdk` **1.4.0** / `temporalio/sdk-rust` **v1.4.0** (2026-12-07) | latest stable; GA since Sept 2026 |
| Blood | **0.0.25** | `toolchain:` pin in `package.blood` |

The reference server runs in Docker (OrbStack) as `temporalio/temporal:1.11.0`
(the CLI image). The Rust harness builds in a pinned `rust` image. Bumping any
pin re-records the golden transcripts (§7).

## 3. Architecture

```
            user workflows (impl temporal.WorkflowSet, pure)    user activities (layer, any needs)
                          │                                        │
                    ┌─────▼────────────────────────────────────────▼─────┐
     temporal.sdk         │ Worker: replay engine (temporal.Ctx), activity runner,    │
                    │ client API (start, signal, result)                  │
                    └─────────────────────────┬──────────────────────────┘
                                              │  temporal.Frontend (service)
                 ┌────────────────────────────┼─────────────────────────────┐
                 ▼                            ▼                             ▼
   Frontend.Grpc (pkg/grpc)       Frontend.Mem (in-process)      Frontend.Record (wrapper)
   → real Temporal server         → temporal server+Store               → transcript file
                                              ▲
                                  temporal.server.grpc (pkg/grpc server)
                                  ← Rust SDK 1.4.0 / Temporal CLI
```

Layout (one Blood workspace, `workspace.blood`):

| Path | Package | Role |
|---|---|---|
| `proto/` | — | Vendored `temporalio/api` v1.64.3 protos (`proto/VERSION` pins the commit) plus `google/protobuf`. |
| `tools/` | — | `gen-protos.sh [check]`: strips proto2 annotations (`strip_proto_options.py`) into `build/proto`, then runs `bproto --grpc`. |
| `api/` | `temporal.api` | **Generated**, never hand-edited: all of `temporal.api.*` and `google.protobuf.*` as Blood types with wire codecs, plus a typed `WorkflowServiceClient`. `tools/gen-protos.sh check` fails CI if `api/gen` is stale. |
| `temporal/` | `temporal` | SDK and server: `types` (user-facing `Payload`, `Failure`, `RetryPolicy`, wire conversions), `core` (replay engine), `worker` (sans-IO task handlers), `store` (`Store` service, `Store.Memory`), `store_sqlite` (`Store.Sqlite`), `server` (frontend RPC handlers over `Store`), `sim` (DST), `demo` (scenario workflows). |

We generate rather than hand-write the API so the server and SDK speak the
exact wire format of the pinned server, and so new RPCs and event types cost
a regeneration, not a port. Generated messages model oneofs as enums
(`HistoryEvent_Attributes`, `Command_Attributes`), keep unknown enum values
(`Unknown(i32)`), and use `Option` for message fields.

### 3.1 Mapping to the Rust SDK

| Rust (`sdk-rust` v1.4.0) | temporal-blood |
|---|---|
| `temporalio-sdk-core`: workflow state machines, activations, polling | `temporal.core` (replay engine) + `temporal.sdk` worker loop |
| `temporalio-sdk`: `#[workflow]`, `WorkflowContext`, `ctx.timer`, `ctx.execute_activity` | `impl temporal.WorkflowSet`, `mut ctx: temporal.Ctx`, `ctx.timer(d)?`, `ctx.activity(..)?` |
| `temporalio-client` | `temporal.Frontend` + `Frontend.Grpc` |
| `temporalio-common` / protos | `temporal.api` |
| `WorkflowReplayer` | `temporal.core.replay(history, workflows)`: every workflow task is already a replay (§4) |
| ephemeral dev server / `WorkflowEnvironment::start_local` | the in-process server (`temporal/server.blood`) and the pinned CLI dev server (dual verification) |

We reuse Core's vocabulary so the two codebases read side by side: activation
jobs (`InitializeWorkflow`, `FireTimer`, `ResolveActivity`, `SignalWorkflow`,
`CancelWorkflow`, ...) and workflow commands (`StartTimer`, `ScheduleActivity`,
`CompleteWorkflowExecution`, `FailWorkflowExecution`, `CancelTimer`, ...),
following `workflow_activation.proto` and `workflow_commands.proto`.

## 4. Workflow execution model: re-execution with a visibility horizon

Rust Core keeps a live future per workflow and feeds it activations. Blood has
no async/await, and stored closures can't capture or carry effects, so
temporal-blood **re-executes** the workflow function from the start on every
workflow task. That's deterministic by construction (§1):

```blood
impl temporal.WorkflowSet for App {
    fn run(w: App, mut ctx: temporal.Ctx, name: str, input: temporal.Payload) -> temporal.Payload fails { temporal.Suspend, temporal.WorkflowFailure } {
        match name {
            "greet" => greet(mut ctx, input)?,
            _ => fail temporal.WorkflowFailure.unknown_type(name),
        }
    }
}

fn greet(mut ctx: temporal.Ctx, input: temporal.Payload) -> temporal.Payload fails { temporal.Suspend, temporal.WorkflowFailure } {
    let name = input.to_str()?
    ctx.sleep(60 * temporal.SECOND)?
    let a = ctx.start_activity("compose", temporal.Payload.str(name), temporal.ActivityOptions.default())
    let b = ctx.start_activity("lookup",  temporal.Payload.str(name), temporal.ActivityOptions.default())
    let msg = ctx.wait(a)?          // suspends if not resolved yet
    ctx.wait(b)?
    msg
}
```

Before each run, the engine builds a **resolution table** from history:

- `seq → Resolution` for every timer and activity (`TimerFired`,
  `ActivityTaskCompleted`/`Failed`/`TimedOut`/`Canceled`) and signals in
  arrival order.
- Each resolution is tagged with its **visibility task**: the index of the
  first workflow task that could have seen it (the first `WorkflowTaskStarted`
  after the event).
- `history_commands[k]`: the command events produced by the completion of
  workflow task `k`, in order.

`temporal.Ctx` tracks a **horizon** `h`, the workflow task the original execution
was in at this point of the code. It starts at 1.

- `ctx.start_*` emits command `#seq` at horizon `h` and never blocks.
- `ctx.wait(x)` checks whether `x` resolved with visibility `≤ h`. If so, it
  returns the result. If `x` resolved later, the original run must have
  blocked here, so it sets `h` to that visibility task and returns. If `x`
  never resolved, the workflow is at the frontier and `wait` fails
  `temporal.Suspend`.
- `ctx.wait_any([..])` advances `h` to the minimum visibility task among the
  awaited items, then picks the first one in argument order among those
  visible. That's what a live coroutine would have seen.
- `ctx.now()` returns the `WorkflowTaskStarted` time of task `h`.
  `ctx.random()` uses a PRNG seeded from the first execution's run ID.
- Signals are channels (Go SDK style): `ctx.recv_signal("name")?` follows the
  same rule.

**Nondeterminism detection** is exact: a command emitted at horizon `k < N`
must equal the next unconsumed entry of `history_commands[k]` (same type, same
seq/ID, same activity type and timer duration). Commands emitted at the
frontier horizon `N` that have no history counterpart become the workflow task
completion. A mismatch fails the workflow task with
`WORKFLOW_TASK_FAILED_CAUSE_NON_DETERMINISTIC_ERROR`, as Core does.

A workflow can also swallow suspension (a catch-all in user code). If the
function returns normally after a `Suspend` was raised, the engine treats it
as a nondeterminism bug and reports it.

**Cost:** re-execution makes every task O(history), so a whole run is O(n²).
That's acceptable for v0: Blood is native, and every task doubles as a replay
test. A later sticky-cache optimization can snapshot `temporal.Ctx` plus user state
at the horizon when Blood gains a way to resume, or the engine can skip
already-verified prefixes.

Not in v0: queries, updates, child workflows, local activities, patching
(`ctx.patched`), continue-as-new, Nexus, search attributes. Each one is an
activation job and command pair in this model, and none needs new machinery.

## 5. In-process server (`temporal/server.blood`)

It's a set of RPC handlers, each a pure function of (request, now, `Store`).
Nothing in it reads a real clock: time is an argument the driver advances.

- **Persistence** is the `Store` service (§5.1). Every RPC is one
  transaction: load mutable state, append events, write back with a
  conditional update.
- **Workflow task state machine:** none → scheduled → started → completed,
  failed or timed out. Events that arrive while a task is started are
  **buffered** and flushed after `WorkflowTaskCompleted`, as the real history
  service does. If anything was flushed, a new task is scheduled.
- **Matching:** each task queue holds FIFO workflow tasks and activity tasks.
  A poll returns `Option` and never blocks. The driver decides when pollers
  run, which is how the sim controls interleaving.
- **Timer queue:** `(fire_at, run, timer_id)`, fired when the driver advances
  time.
- **Activity retries** happen server-side and are invisible in history:
  `ActivityTaskStarted` is written with the final attempt, as on the real
  server, and `RetryPolicy` backoff runs on the timer queue.
- **Timeouts:** workflow task start-to-close (10s default), activity
  start-to-close, schedule-to-close and heartbeat.
- **Task tokens** are `(run, scheduled_event_id, attempt)`. Stale tokens get
  `NotFound`, as on the real server.

Frontend RPCs implemented in v0: `StartWorkflowExecution`,
`SignalWorkflowExecution`, `PollWorkflowTaskQueue`,
`RespondWorkflowTaskCompleted`, `RespondWorkflowTaskFailed`,
`PollActivityTaskQueue`, `RespondActivityTaskCompleted`,
`RespondActivityTaskFailed`, `RecordActivityTaskHeartbeat`,
`GetWorkflowExecutionHistory`, `TerminateWorkflowExecution`,
`RequestCancelWorkflowExecution`, `DescribeWorkflowExecution`.

### 5.1 Pluggable persistence (`Store`)

Shaped like Temporal's `ExecutionManager`:

```
service Store {
    create(ms, events)    // fails AlreadyExists if a running run holds the workflow ID
    update(ms, events)    // conditional: stored db_version == ms.db_version - 1
                          // and events start at the stored next_event_id
    load(run_id) -> MutableState
    history(run_id) -> Vec<HistoryEvent>
    current_run(workflow_id) -> Option<run_id>
    runs() -> Vec<run_id>  // in creation order
    next_seq() -> u64
}
```

The shared `check_update` holds the conditional-write rules, so both
backends refuse the same writes.

- **`Store.Memory`**: maps behind a `std.sync.Mutex`. The default for DST.
- **`Store.Sqlite(path)`**: pure-Blood `bsqlite`, laid out like Temporal's
  SQL schema: `executions` (mutable state as JSON, plus `db_version`,
  `next_event_id`, `running`), `current_executions`, and `history` rows of
  encoded `HistoryEvent` protos. Each update runs in one transaction guarded
  by `UPDATE … WHERE db_version = ?`. `bsqlite` runs over `std.sys.Fs`, so
  under `provide { std.sys.MemFs }` it is deterministic and runs inside
  the sim.

**Differential test** (`temporal/store_tests.blood`): the same seeded,
fault-injected sim run executes once on each backend. Both runs must pass
every invariant, take the same number of steps and end at the same virtual
time, and produce a byte-identical digest of every mutable state and every
encoded history event. Planting a bug (an update that drops its events, or
`runs()` ordered by ID instead of creation) fails it. Eight seeds take about
7s.

Persistence faults to add next: `Store.Faulty` wraps any backend and
injects `Unavailable` before the write (the write is lost), after the write
(it landed and the caller can't tell), and `ConditionFailed` races. These
model Temporal's "shard ownership lost" and timeout-after-commit cases.

## 6. Fault injection

Rule one: **only inject behavior a real Temporal server can exhibit.**
Otherwise the sim reports bugs that can't happen, and nobody will trust it.
Each fault below names the real-world cause it models and the guarantee that
still holds, which is what the invariant checkers assert. Dual verification
(§7) checks that the mem server's fault-free behavior matches the real one.

### 6.1 Fault catalogue

**RPC and transport** (frontend overloaded, shard moving, network partition)

| Fault | Real cause | What must still hold |
|---|---|---|
| `Unavailable` / `ResourceExhausted` before the call applies | overload, rate limits, shard movement | SDK retries with backoff; no duplicate side effects |
| **Applied, then the response is lost** (ambiguous success) | timeout after commit; the connection dropped after the write | Retrying `RespondWorkflowTaskCompleted` gets `NotFound`, which the SDK must tolerate; a retried `StartWorkflowExecution` is deduped by request ID / `WorkflowExecutionAlreadyStarted` |
| Added latency, `DeadlineExceeded` | slow persistence | Same as above; workflow task timeout may fire meanwhile |
| Long poll returns empty | poll timeout (~60s), matching partition moved | Worker re-polls; no task lost |

**Workflow tasks** (worker crashes, sticky cache loss, slow workers)

| Fault | Real cause | Must hold |
|---|---|---|
| Task delivered, response never arrives, then `WorkflowTaskTimedOut` and redelivery | worker crash or GC pause | Replay from full history gives the same commands; no command applied twice |
| Task delivered twice (stale duplicate) | matching backlog plus sync match race | Second completion gets `NotFound`; history unchanged |
| Sticky queue lost, full-history replay on another worker | worker restart, `sticky_schedule_to_start` timeout | Identical commands (re-execution makes this the default path) |
| Worker slower than the task timeout | CPU starvation | Late completion is rejected; the retried task completes |
| Workflow task failure, then retry with backoff | panic, nondeterminism | `WorkflowTaskFailed` in history; transient attempts are not recorded |

**Activities** (at-least-once delivery)

| Fault | Real cause | Must hold |
|---|---|---|
| Worker dies mid-activity, then start-to-close timeout and retry (attempt+1) | crash | Activity runs ≥1 time per success; the result recorded once |
| Completion after timeout | slow worker | `NotFound`; the retry's result wins |
| Heartbeat timeout | worker hang | Retry is scheduled; heartbeat details carry over |
| Heartbeat response says `cancel_requested` | workflow cancelled the activity | Activity sees cancellation |
| Schedule-to-start delay (backlog) | queue backlog, few pollers | Only latency; schedule-to-close still enforced |
| Retries exhausted, then `ActivityTaskFailed` / `TimedOut` | persistent failure | Workflow sees a typed failure, not a hang |

**Timers and time**

| Fault | Real cause | Must hold |
|---|---|---|
| **Late firing**, bounded or unbounded under load | timer queue backlog, shard failover | **Never early**: `TimerFired` time ≥ start + duration. Late is legal. |
| Coalescing: timer and activity completion land in one workflow task, in either order | events racing while a task is in flight | Workflow behaves per the visibility rule (§4); `wait_any` stays deterministic in replay |
| Worker clock skew vs server | NTP drift | Workflow time comes only from history; activity timeouts are server-judged |

**Workflow lifecycle** (operator actions, limits)

| Fault | Real cause | Must hold |
|---|---|---|
| **Unexpected termination** | operator `temporal workflow terminate`, a bad deploy | No further commands accepted; in-flight activity completions get `NotFound`; client `result()` sees `Terminated` |
| Cancellation request at any point | user or parent action | `CancelWorkflow` activation is delivered once; cleanup code can still schedule activities |
| Run or execution timeout | configured limits | `WorkflowExecutionTimedOut`; no task after close |
| Reset to an earlier workflow task | operator reset after a bug | New run replays the prefix; activities after the reset point re-execute (at-least-once) |
| History size or count limit exceeded | runaway loops | Server terminates the run; SDK surfaces it |
| Signals during an in-flight task, buffered and then a new task | normal concurrency, more of it under load | Every signal is delivered exactly once, in order |

**Worker-side (sim only)**

| Fault | Must hold |
|---|---|
| Worker process killed at any point between operations (cache gone) | Equivalent to sticky loss plus delivered-but-lost tasks |
| Deploy changed workflow code: replay old histories against new code | Nondeterminism detected and reported, never silently diverging |

### 6.2 How faults are chosen

- **Swarm testing:** each seed picks a random subset of fault kinds, each with
  a random probability. A run that enables everything at 1% finds less than
  many runs that each enable a few faults at high rates.
- **Buggify points:** every fault site in `temporal.server` and `temporal.sim` calls
  `plan.roll(.LateTimer)` with the sim's seeded PRNG. Nothing else draws
  randomness.
- **Healing:** faults run during a chaos phase, then stop, after which every
  workflow must complete within a bounded number of steps (liveness).
- **Repro:** a failure prints `seed + fault mask`. `blood test --seed S`
  replays it exactly. Tape-based tests (`(seed, mut t: std.Tape)`) get
  `pkg/verify` shrinking for free.

### 6.3 Invariants (oracles)

1. **Result equivalence:** every workflow that completes under faults returns
   the same value as in the fault-free run of the same scenario.
2. **History well-formedness:** event IDs are contiguous; each
   `*Scheduled`/`*Started` has at most one terminal event; nothing comes after
   a close event; workflow tasks alternate correctly.
3. **Timers are never early.**
4. **Activities run at least once** per recorded success; the effect count is
   ≥ 1 and is exactly 1 when no activity fault fired.
5. **Signals are delivered exactly once, in order.**
6. **No nondeterminism errors** for unchanged code, and nondeterminism is
   always detected for changed code (mutation test).
7. **Replay agreement:** replaying the final history from scratch yields
   exactly the recorded commands.
8. **Liveness after healing.**

### 6.4 Do the oracles have teeth? (mutation testing)

We planted 14 bugs in the server and the replay engine, one at a time, and
ran the unit tests plus 500 DST seeds against each. All 14 are caught:

| Planted bug | Caught by |
|---|---|
| Timers fire 1s early | DST: timers never early |
| No buffering while a workflow task is in flight | DST: liveness |
| Signal `request_id` dedupe removed | DST: signal delivered twice |
| Stale activity attempt's completion accepted | DST: recorded attempt is the accepted one |
| Start `request_id` dedupe removed | DST: AlreadyExists on a retried start |
| UnhandledCommand check removed | DST: acknowledged signal missing from history |
| Activity retry ignores backoff | DST: attempt dispatched before backoff ends |
| Activity StartToClose timeout never fires | DST: liveness |
| Workflow task timeout never fires | DST: liveness |
| Signals visible one task early in replay | DST: replay agreement |
| Terminate drops buffered events | unit: terminate writes buffered signals |
| `wait_any` picks the last ready handle | unit: hand-built history, both ready |
| Replay skips command matching | unit: code-change table |
| Replay ignores commands missing from code | unit: dropped-command history |

Four bugs first survived. Each pointed at a missing oracle, now added: an
acknowledged-signals ledger, an accepted-attempt ledger, a backoff check,
and "ping" signals sent to every workflow so some land mid-task. The last
four rows can't come up from the demo workflows under faults. They need
targeted unit tests, which is the honest limit of the scenario set.

## 7. Dual verification

Our two halves each get a trusted counterpart:

```
 (A) reference:  Rust SDK 1.4.0  ⇄  Temporal v1.33.0      → golden transcript
 (B) server:     Rust SDK 1.4.0  ⇄  temporal.server (gRPC)      → diff vs golden
 (C) client:     temporal.sdk          ⇄  Temporal v1.33.0      → diff vs golden
 (D) ours:       temporal.sdk          ⇄  temporal.server (in-proc)   → DST (no network)
```

- **Scenarios** are written once as data (workflow name, inputs, signals,
  activity behaviors) and implemented twice: as a Rust workflow (harness
  crate) and as a Blood workflow. The scenario set starts with: hello
  activity, timer, parallel activities, signal-then-complete, activity retry,
  cancel, terminate.
- **Transcripts** are recorded by a gRPC recording proxy written in Blood with
  `pkg/grpc` server plus client. It logs each RPC as
  `{method, request, response | status}` in protobuf JSON, one per line.
- **Normalization** before diffing: workflow, run and request IDs, task
  tokens, identities, timestamps → placeholders (`$run1`, `$t+60s`);
  long-poll empties dropped; the order of independent pollers canonicalized.
  The main artifact compared is the **final history per workflow**. RPC
  transcripts serve as debugging context.
- **Offline replay:** recorded server responses replay against our client
  without a server, and recorded client requests replay against our server
  without a client. That runs in CI, with no Docker, on every commit.
- **Differences** that are legal variation (event batching, timestamps) go in
  an explicit, reviewed allowlist. Everything else fails.

## 8. Benchmarks

The same scenario suite (hello, timer, parallel, signals, retry, race) runs
on three stacks:

| Stack | Client | Server | Time |
|---|---|---|---|
| A | Rust SDK 1.4.0 | Temporal time-skipping test server | skipped by the server |
| B | Rust SDK 1.4.0 | `temporal server start-dev` (v1.33.0) | real |
| C | `temporal` (Blood) | in-process server, `Store.Memory` or `Store.Sqlite`+MemFs | virtual |

Metrics: workflows per second, wall time per scenario, and for C also DST
seeds per second with faults on. A and B use the same harness crate as dual
verification (§7), so the benchmark is also a behaviour check: final
histories must normalise to the same transcript on all three. For now, C
runs 2000 fault-injected seeds (12 workflows each, about 100 steps and
100s of virtual time) in about 16.5s. A and B land with milestones 2 and 3.

## 8. Milestones

1. ✅ **Pure core plus in-process server plus DST**, all in-process, on the
   generated `temporal.api`: timers, activities, signals; fault plan;
   invariants; seed sweeps; mutation-tested oracles; `Store.Memory` and
   `Store.Sqlite` with a differential test.
2. `Frontend.Grpc` and a worker loop on the generated `WorkflowServiceClient`;
   run against the pinned dev server (path C); benchmark stack B.
3. gRPC front for `temporal.server`; connect the Rust SDK 1.4.0 harness (path B).
4. Recording proxy, normalizer, differ, golden transcripts, offline replay in
   CI.
5. Breadth: cancellation, child workflows, continue-as-new, queries, updates,
   patching, local activities; sticky cache optimization.
