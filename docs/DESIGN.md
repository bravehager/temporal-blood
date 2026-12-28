# temporal-blood: design

A Temporal SDK written in pure Blood, plus an in-process Temporal server for
deterministic simulation testing (DST). Modeled on Temporal's Rust SDK.

Status: draft, 2026-12-28. What the server models, feature by feature, is in
[SUPPORT.md](SUPPORT.md).

## 1. Why Blood is a good fit for Temporal

Temporal workflow code must be deterministic. Every other SDK enforces that by
convention (docs saying "don't call `time.Now()`") plus runtime detection
(sandboxes in Python/TS, a non-SDK-wake detector in Rust). Blood can enforce it
**statically**:

- **Traits are strictly pure.** A trait method cannot declare `needs`, and a
  function without `needs { std.sys.Clock }` cannot read the clock
  (`service_wiring` is a compile error). Workflows are trait impls, so the
  compiler proves they do no I/O, read no clock, draw no randomness and touch
  no network. The only way out is the `temporal.Workflow` service, which
  `run` provides around the workflow function, and through it workflow code
  reaches only the engine. (A workflow that calls a `needs { std.sys.Clock }`
  helper is refused at `blood check`.)
- **Failures are typed rows.** Suspension is a normal failure
  (`fails { temporal.Suspend }`) rather than a hidden coroutine yield. User code
  cannot catch it by accident: a `catch` must name what it handles.
- **No globals, no hidden sharing.** There is no ambient mutable state for a
  workflow to read across runs.
- **Services and layers are dependency injection the compiler checks.** Workers
  and clients talk to the server through the `temporal.Frontend` service.
  `provide` picks the in-process server, a fault-injecting wrapper around it,
  or a gRPC client to a real server, without changing any caller.
- **DST is built into the toolchain.** `blood test` has seeded tests
  (`(seed: u64)`), `std.sim` (a shared choice tape, a simulated disk with
  power loss), and `pkg/verify` (simulation campaigns that shrink failures to
  `bt1_` replay tokens, reachability tracking, mutation gates).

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
| Blood | **0.0.26** | `toolchain:` pin in `workspace.blood` |

The reference server is the CLI's dev server, run by `tools/dev-server.sh`:
it downloads the v1.11.0 release binary into `build/temporal-cli/`, checks
its SHA-256 against the pin in the script, and serves on `127.0.0.1:7233`
in memory, with no UI and no container. The Rust harness (§7) will build in a
pinned `rust` image. Bumping any pin re-records the golden transcripts (§7).

## 3. Architecture

```
     user workflows (impl temporal.WorkflowSet, pure)     user activities (layer temporal.Activities, does I/O)
                          │                                        │
                    ┌─────▼────────────────────────────────────────▼─────┐
                    │ replay engine (temporal.Context), sans-IO task     │
                    │ handlers (handle_workflow_task / _activity_task)   │
                    └─────────────────────────┬──────────────────────────┘
                                              │  temporal.Frontend (service)
              ┌───────────────────────────────┼──────────────────────────────┐
              ▼                               ▼                              ▼
   Frontend.InProcess              Frontend.Faulty (wrapper)        Frontend.Grpc
   → server over Store             → RPC faults from Chaos          → real Temporal server
              │
              ▼  temporal.Store (service)
   Store.Memory │ Store.Sqlite(path)   (Store.Faulty wraps either)
```

Layout (one Blood workspace, `workspace.blood`):

| Path | Package | Role |
|---|---|---|
| `proto/` | — | Vendored `temporalio/api` v1.64.3 protos (`proto/VERSION` pins the commit) plus `google/protobuf`. |
| `schema/` | — | Our own protos: `temporal/persistence/v1/mutable_state.proto`, the record `Store.Sqlite` persists (§5.1). |
| `tools/` | — | `gen-protos.sh [check]`: strips proto2 annotations (`strip_proto_options.py`) into `build/proto`, then runs `bproto --grpc` over `proto/` and `schema/`. |
| `pkg/api/` | `temporal.api` | **Generated**, never hand-edited: all of `temporal.api.*`, `temporal.persistence.*` and `google.protobuf.*` as Blood types with wire codecs, plus a typed `WorkflowServiceClient`. `tools/gen-protos.sh check` fails if `pkg/api/gen` is stale. |
| `pkg/temporal/` | `temporal` | The SDK: workflows, activities, the worker and the client. Depends on nothing but `temporal.api`, `grpc` and `http`. |
| `pkg/server/` | `temporal.server` | Our server: RPC handlers over a `Store`, the stores, `serve_grpc`, and `Frontend.InProcess`. |
| `pkg/testing/` | `temporal.testing` | Testing: `execute_locally`, the simulator, fault injection, and the scenario workflows. Holds the tests that run the SDK against a server. |
| `cmd/server/` | `temporal.server.cmd` | `temporal-blood-server [port]`: `serve_grpc` on 127.0.0.1 (default 7243), in memory. A binary of its own, so the library packages have no `main` and need no `.Env`. |
| `samples/` | `temporal.samples` | Official Temporal samples ported, each with its tests ported one for one (samples/README.md). |

The split follows the other SDKs: Go has `workflow`, `activity`, `client`
and `worker` beside `testsuite`; Rust has `temporalio-sdk` (with a `testing`
module) and `temporalio-client`. The server is a separate package, as
Temporal's server is a separate project. Dependencies run one way: `samples`
and `temporal.testing` use `temporal.server`, which uses `temporal`.

By file:

| File | Holds |
|---|---|
| `pkg/temporal/types.blood` | `Payload`, `Failure`, `RetryPolicy`, `ActivityOptions`; argument, result and task queue wire conversions; `std.time` to proto time conversions |
| `pkg/temporal/typed.blood` | Typed payloads (`Payload.encode`/`decode`) and `@derive(temporal.WorkflowInput)` (§4.2) |
| `pkg/temporal/core.blood` | The replay engine: `WorkflowSet`, the `Workflow` service and its `Workflow.On` layer, `Context`, `activate`, `replay` |
| `pkg/temporal/definitions.blood` | Typed definitions (`ActivityDef`, `WorkflowDef`, `External`, `named`), `execute_activity`, `ActivityDef.serve`, `start` and `WorkflowHandle.result` (DEFINITIONS.md) |
| `pkg/temporal/derives.blood` | `@derive(temporal.WorkflowDefinition)` and `@derive(temporal.ActivityDefinitions)` |
| `pkg/temporal/worker.blood` | The `Activities` service and the sans-IO task handlers |
| `pkg/temporal/frontend.blood` | The `Frontend` service and `Error` |
| `pkg/temporal/frontend_grpc.blood` | `Frontend.Grpc` over the generated `WorkflowServiceClient`, `Endpoint`, gRPC status to and from `Error` |
| `pkg/temporal/run.blood` | Poll loops (`poll_workflow_tasks`, `poll_activity_tasks`), `run_worker`, `wait_closed` |
| `pkg/server/handlers.blood` | RPC handlers as functions of (request, now, `Store`), plus the timer queue (`tick`, `next_wakeup`) |
| `pkg/server/frontend.blood` | `Frontend.InProcess`: the handlers as a `Frontend` |
| `pkg/server/store.blood`, `store/` | `Store`, `MutableState`; `memory.blood`, `sqlite.blood`, `record.blood` (the persistence codec) |
| `pkg/server/grpc.blood` | `serve_grpc`: our server over gRPC (§5.2) |
| `pkg/server/bugs.blood` | Planted server bugs for the mutation gate (§6.4) |
| `pkg/server/dispatch.blood` | `Dispatch`: which ready activity task a poll gets (§7) |
| `pkg/testing/local.blood` | `execute_locally`: a workflow run to completion in process, time skipped to each timer |
| `pkg/testing/faults.blood` | `Fault`, `Chaos`, `Frontend.Faulty`, `Store.Faulty` (§6) |
| `pkg/testing/sim.blood` | The simulator: actors, invariants, coverage (§6) |
| `pkg/testing/demo.blood` | The scenario workflows and activities |
| `pkg/testing/live_tests.blood` | The scenarios against a real server over gRPC, tagged `live` (§3.2) |
| `pkg/testing/worker_tests.blood` | The real poll loops against our server on virtual time: failed polls, resent answers |
| `pkg/testing/grpc_server_tests.blood` | The scenarios through `Frontend.Grpc` against `serve_grpc` |
| `pkg/testing/conformance.blood`, `conformance_tests.blood` | Our server's histories against Temporal's: lockstep driver, normalizer, differ, recorded fixtures (§7) |
| `pkg/testing/schema.blood` | Any message in protobuf text format, field names from the descriptor set |
| `pkg/testing/fixtures/conformance/` | The real server's recorded histories (§7) |

We generate rather than hand-write the API so the server and SDK speak the
exact wire format of the pinned server, and so new RPCs and event types cost
a regeneration, not a port. Generated messages model oneofs as enums
(`HistoryEvent_Attributes`, `Command_Attributes`), keep unknown enum values
(`Unknown(i32)`), and use `Option` for message fields.

### 3.1 Mapping to the Rust SDK

| Rust (`sdk-rust` v1.4.0) | temporal-blood |
|---|---|
| `temporalio-sdk-core`: workflow state machines, activations, polling | `temporal.activate` (replay engine), the task handlers, and `run_worker` (one poller per task kind) |
| `temporalio-sdk`: `#[workflow]`, `#[activities]`, `WorkflowContext`, `ctx.timer`, `ctx.execute_activity` | `@derive(temporal.WorkflowDefinition)`, `@derive(temporal.ActivityDefinitions)`, `needs { temporal.Workflow }`, `temporal.Workflow.sleep(d)?`, `Greetings.execute_greet(input, options)?` |
| `#[workflow]` macros' generated registry and typed inputs | `@derive(temporal.WorkflowInput)` (§4.2) |
| `temporalio-client` | `temporal.Frontend` with `Frontend.Grpc`; `wait_closed` for a result |
| `temporalio-common` / protos | `temporal.api` |
| `WorkflowReplayer` | `temporal.replay(workflows, history)`: every workflow task is already a replay (§4) |
| ephemeral dev server / `WorkflowEnvironment::start_local` | the in-process server and the pinned CLI dev server (conformance) |

We reuse Core's vocabulary so the two codebases read side by side: workflow
commands (`StartTimer`, `ScheduleActivityTask`, `CompleteWorkflowExecution`,
`FailWorkflowExecution`), following `workflow_commands.proto`.

### 3.2 Running against a real server

`Frontend.Grpc(host, port, namespace)` opens a cleartext `pkg/grpc` channel
and fills in `namespace` on every request. Long polls get a 70s deadline (the
server answers empty after about 60s, which the layer returns as `.None`,
like `Frontend.InProcess` with nothing ready); other calls get 10s. gRPC
statuses map onto `Error.Kind`: `NotFound`, `AlreadyExists`,
`InvalidArgument` (also `FailedPrecondition`, `OutOfRange`), `Unavailable`
(also `DeadlineExceeded`, `ResourceExhausted`, `Aborted`, `Cancelled`: worth
retrying) and `Internal` for the rest.

A channel carries one call at a time here, and a long poll holds it for up
to a minute, so `run_worker` gives the workflow-task poller and the
activity-task poller a connection each, in two forks. Both stop when the
caller cancels the scope token it passed in, which also cuts short a poll
waiting on the server. A poller backs off 100ms after `Unavailable`, drops
`NotFound` on a respond (the task timed out or was answered already), and
reports anything else in `PollerReport.errors`.

```
tools/dev-server.sh &                       # pinned CLI, 127.0.0.1:7233
blood test --skip-tag live --skip-tag slow  # the everyday run, no server: about 6s
blood test --tag live                       # against the dev server
blood test pkg/testing --tag record         # re-record the conformance fixtures (§7)
```

The live tests skip when nothing answers on 7233. They check each
scenario's result, not its history: comparing histories with the Rust SDK's
is milestone 4 (§7).

## 4. Workflow execution model: re-execution with a visibility horizon

Rust Core keeps a live future per workflow and feeds it activations. Blood has
no async/await, and stored closures can't capture or carry effects, so
temporal-blood **re-executes** the workflow function from the start on every
workflow task. That's deterministic by construction (§1):

```blood
impl temporal.WorkflowSet for App {
    fn handles(w: App, workflow_type: str) -> bool { workflow_type == "Greet" }
    fn run(w: App, engine: temporal.Engine, workflow_type: str, args: Vec<temporal.Payload>) -> temporal.Payload fails { temporal.Suspend, temporal.Failure } {
        provide { temporal.Workflow.On(engine) } { greet(temporal.arg(args, 0)?.text()?)? }
    }
}

fn greet(name: str) -> temporal.Payload needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure } {
    temporal.Workflow.sleep(std.time.seconds(60))?
    let a = temporal.Workflow.start_activity("compose", [temporal.text(name)], temporal.ActivityOptions {})?
    let b = temporal.Workflow.start_activity("lookup", [temporal.text(name)], temporal.ActivityOptions {})?
    let msg = temporal.Workflow.wait(a)?     // suspends if not resolved yet
    let _ = temporal.Workflow.wait(b)?
    msg
}
```

A worker asked to run a type its set doesn't `handles` fails the workflow task
with `WorkflowWorkerUnhandledFailure`, leaving the run open for a worker that
has the type, as every Temporal SDK does.

Before each run, the engine builds a **resolution table** from history:

- `Handle → Resolution` for every timer and activity (`TimerFired`,
  `ActivityTaskCompleted`/`Failed`/`TimedOut`), and signals in arrival order.
- Each resolution is tagged with its **visibility task**: the index of the
  first workflow task that could have seen it (the first `WorkflowTaskStarted`
  after the event).
- Per completed workflow task, the command events its completion wrote, in
  order.

The engine (`temporal.Context`, behind the `Workflow.On` layer) tracks a **horizon** `h`, the workflow task the original
execution was in at this point of the code. It starts at 1.

- `Workflow.start_*` emits a command at horizon `h` and never blocks.
- `Workflow.wait(x)` checks whether `x` resolved with visibility `≤ h`. If so, it
  returns the result. If `x` resolved later, the original run must have
  blocked here, so it sets `h` to that visibility task and returns. If `x`
  never resolved, the workflow is at the frontier and `wait` fails
  `temporal.Suspend`.
- `Workflow.wait_any([..])` advances `h` to the minimum visibility task among the
  awaited items, then picks the first one in argument order among those
  visible. That's what a live coroutine would have seen.
- `Workflow.now()` returns the `WorkflowTaskStarted` time of task `h`.
- Signals are channels (Go SDK style): `Workflow.recv_signal("name")?` returns the
  next signal's arguments and follows the same rule.

**Nondeterminism detection** is exact: a command emitted at horizon `k < N`
must equal the next unconsumed command of task `k` (same type, same ID, same
activity type and timer duration). Commands emitted at the frontier horizon
`N` that have no history counterpart become the workflow task completion. A
mismatch fails the workflow task with `NonDeterministicError`, as Core does.

A workflow can also swallow suspension (a catch-all in user code). If the
function returns normally after a `Suspend` was raised, the engine treats it
as a nondeterminism bug and reports it.

**Cost:** re-execution makes every task O(history), so a whole run is O(n²).
That's acceptable for v0: Blood is native, and every task doubles as a replay
test. A later sticky-cache optimization can snapshot `temporal.Context` plus
user state at the horizon when Blood gains a way to resume, or the engine can
skip already-verified prefixes.

Not in v0: queries, updates, child workflows, local activities, patching,
continue-as-new, cancellation, Nexus, search attributes. Each one is an
activation job and command pair in this model, and none needs new machinery.
SUPPORT.md tracks them.

### 4.1 Arguments and payloads

Like every Temporal SDK, arguments go out as one payload each inside
`Payloads`: workflow, activity and signal inputs are `Vec<Payload>`, and
`temporal.arg(args, i)` reads one, failing `MissingArgument` if the caller
sent too few. Results are a single value. Everything we write is `json/plain`.
A `binary/null` payload, which other SDKs send for nil, reads as JSON `null`.
Other encodings (`binary/plain`, `json/protobuf`, `binary/protobuf`) and
payload codecs are not supported yet.

### 4.2 Typed inputs

Other SDKs decode arguments by reflection (Go, Java, .NET), type hints
(Python), the exported function (TypeScript) or macros (Rust 1.4.0). Blood
has no runtime reflection, so we generate the code at compile time.
A workflow set's inputs are one enum, a variant per workflow type, and
`@derive(temporal.WorkflowInput)` generates:

- `workflow_type`: the variant's name, exactly as written (`SendInvoice`).
  Every SDK takes the name from code unchanged; .NET's leading-`I` trim on
  interfaces is the only exception.
- `knows(workflow_type)`, for `WorkflowSet.handles`.
- `to_args` and `from_args`: each field is one argument, so
  `SendInvoice(Invoice, u64)` is a two-argument workflow.

`run` then matches on `temporal.decode_input<Inputs>(workflow_type, args)?`,
which the compiler checks is exhaustive, and a client builds a start request
from a typed value with `temporal.start_request`. Arguments that don't
decode fail the workflow (`PayloadDecode` or `MissingArgument`) before
workflow code runs. A hand-written string match, as in `demo.blood`, still
works; the two can be mixed.

Limits: a variant must have at least one field (no-argument workflows are
refused at compile time), names can't be overridden, and activity calls are
still untyped.

## 5. In-process server (`pkg/server/`)

It's a set of RPC handlers, each a function of (request, now, `Store`).
Nothing in it reads a real clock: time is an argument. `Frontend.InProcess`
reads it from `std.sys.Clock`, which tests provide as `std.sys.Clock.Test`.

- **Persistence** is the `Store` service (§5.1). Every RPC is one
  transaction: load mutable state, append events, write back with a
  conditional update.
- **Workflow task state machine:** idle → scheduled → started → completed,
  failed or timed out (`WorkflowTask` in `store.blood`). Events that arrive
  while a task is started are **buffered** and written after
  `WorkflowTaskCompleted`, as the real history service does. If anything was
  written, a new task is scheduled. A completion that would close the
  workflow while events are buffered fails with `UnhandledCommand`.
- **Matching:** a poll scans open runs for a scheduled task on its queue and
  returns `Option`; it never blocks. The caller decides when pollers run,
  which is how the simulator controls interleaving.
- **Timer queue:** `tick(now)` fires due timers and timeouts;
  `next_wakeup()` says when the next one is due. Both scan open runs; there
  are no shards or task queues.
- **Activity retries** happen server-side and are invisible in history:
  `ActivityTaskStarted` is written with the final attempt, as on the real
  server, and `RetryPolicy` backoff delays the next dispatch.
- **Timeouts:** workflow task start-to-close (10s default) and activity
  start-to-close. A timed-out activity attempt is retried like a failed one.
- **Task tokens** are `(run_id, scheduled_id, attempt)`. Stale tokens get
  `NotFound`, as on the real server.

Frontend RPCs implemented: `StartWorkflowExecution` (deduped by request ID),
`SignalWorkflowExecution` (deduped by request ID),
`TerminateWorkflowExecution`, `GetWorkflowExecutionHistory`,
`PollWorkflowTaskQueue`, `RespondWorkflowTaskCompleted`,
`RespondWorkflowTaskFailed`, `PollActivityTaskQueue`,
`RespondActivityTaskCompleted`, `RespondActivityTaskFailed`.

### 5.1 Pluggable persistence (`Store`)

Shaped like Temporal's `ExecutionManager`:

```
service Store {
    create(state, events)  // fails AlreadyExists while the current run is open
    update(state, events)  // conditional: stored db_version == state.db_version - 1
                           // and events start at the stored next_event_id
    load(run_id) -> MutableState
    history(run_id) -> Vec<HistoryEvent>
    current_run(workflow_id) -> Option<run_id>
    runs() -> Vec<run_id>  // in creation order
    next_seq() -> u64
}
```

Failures are `Store.Error` (`NotFound`, `ConditionFailed`, `AlreadyExists`,
`Unavailable`). The shared `check_update` holds the conditional-write rules,
so both backends refuse the same writes.

- **`Store.Memory`**: maps behind a `std.sync.Mutex`. The default for DST.
- **`Store.Sqlite(path)`**: pure-Blood `bsqlite`, laid out like Temporal's
  SQL schema: `executions` (the run's state as an encoded
  `temporal.persistence.v1.MutableState` blob, plus `db_version`,
  `next_event_id`, `running`), `current_executions`, and `history` rows of
  encoded `HistoryEvent` protos. Each update runs in one transaction guarded
  by `UPDATE … WHERE db_version = ?`. `bsqlite` runs over `std.sys.Fs`, so it
  runs deterministically on `std.sys.MemFs` or `std.sim`'s simulated disk.

The persistence record is our own proto, like Temporal's own persistence
records (`temporal/server/api/persistence/v1`), with times as
`google.protobuf.Timestamp`/`Duration` and payloads kept encoded. The domain
type (`MutableState`) uses `std.time`, and `store/record.blood` converts. We
keep one record per run where Temporal splits activities, timers and
buffered events into their own tables. Moving to Temporal's records is a
possible next step; SUPPORT.md is its checklist.

**Differential test** (`store/backends_tests.blood`): one seeded,
fault-injected simulation runs on `Store.Memory`, then again on
`Store.Sqlite`, strictly replaying the first run's tape, so any difference in
what the server read back shows up as tape drift. Both runs must keep every
invariant, take the same number of steps, end at the same virtual time, and
produce a byte-identical digest of every mutable state and history event.

**Crash test** (`store/crash_tests.blood`): `Store.Sqlite` on `std.sim`'s
simulated disk, 200 trials of four epochs each. Writes to three runs meet
one EIO (SimDisk counts writes, syncs and truncates across the whole trial)
and sometimes a space limit, then power loss tears or drops unsynced writes,
and the store reopens. Every acknowledged write must survive, a write that
failed must land whole or not at all, and history must match the recovered
state. Planting a non-atomic update (state committed before its history)
fails it. bsqlite acknowledges only after sync and rolls back on an I/O
error, so a failed write is always lost there; "landed but reported failed"
is what `Store.Faulty` covers in the DST.

### 5.2 The gRPC front (`pkg/server/grpc.blood`)

`serve_grpc(listener, stop)` serves the WorkflowService over the caller's
`Store` and `Bugs`, so any Temporal client can use our server: the
`temporal` CLI starts and shows workflows against it, and our own client
runs every scenario through it (`grpc_server_tests.blood`).

It doesn't use pkg/grpc's server. That calls handlers through a trait, Blood
traits are pure, and a plain generic parameter must be discardable, so a
handler can't reach `Store` or the clock, or share state with another
connection. Instead one task owns every connection and pulls whole requests
from `http.H2Socket.next`, using pkg/grpc only for header parsing, framing
and status trailers. Each pass it accepts new connections, fires due timers,
answers up to 16 ready requests per connection, and retries parked waits.

A poll with no task, and a close-event history wait (`wait_new_event` with
`CloseEvent`, what `wait_closed` and every SDK's `result()` send) is parked
and answered when there is something to return, or empty after 60s, as a
real server's long poll is.

```
blood build temporal.server.cmd.main -o build/temporal-blood-server
build/temporal-blood-server 7243
temporal workflow start --address 127.0.0.1:7243 --task-queue q --type hello -i '"x"'
```

Limits: 12 RPCs (the ten in §5 plus `GetSystemInfo` and
`DescribeNamespace`); the rest answer `Unimplemented`. Cleartext only. Any
namespace is accepted, and all of them share one set of runs. One task
serves everything, so throughput is bounded by one core. The binary uses
`Store.Memory`; `serve_grpc` itself takes any `Store`.

## 6. Fault injection and the simulator

Rule one: **only inject behavior a real Temporal server can exhibit.**
Otherwise the sim reports bugs that can't happen, and nobody will trust it.
Conformance testing (§7) checks that the in-process server's fault-free
behavior matches the real one.

### 6.1 Faults as wrapping layers

Faults sit at the service boundaries, as layers that wrap the real ones, so
nothing inside the server knows about them:

```
provide { Store.Memory, Store.Faulty, Chaos.Swarm, Frontend.InProcess, Frontend.Faulty } { sim.run(..) }
```

`Chaos` decides when a fault strikes; the actors and wrappers ask it.

| Fault | Struck by | Real cause | What must still hold |
|---|---|---|---|
| `RpcUnavailable` | `Frontend.Faulty`, before the call | overload, shard movement | callers retry; nothing applied twice |
| `RpcLostReply` | `Frontend.Faulty`, after the call applied | timeout after commit, dropped connection | retried starts and signals are deduped by request ID; a lost poll reply strands a task until it times out |
| `StoreUnavailable` | `Store.Faulty`, before the call | persistence outage | the RPC fails `Unavailable`; nothing half-written |
| `StoreLostReply` | `Store.Faulty`, after a write landed | timeout after commit | the server can't tell, so it must stay consistent either way |
| `WorkerCrashWorkflowTask` | the simulator's worker | crash, GC pause | the task times out and replays from full history |
| `WorkerSlowWorkflowTask` | the simulator's worker | CPU starvation | a late completion is rejected; the retried task completes |
| `WorkerCrashActivity` | the simulator's worker, before or after running | crash | at least once: the activity may run again; its result is recorded once |
| `WorkerSlowActivity` | the simulator's worker | slow worker | a late completion gets `NotFound`; the retry's result wins |
| `LateTimers` | the simulator's clock | timer backlog, failover | **never early**: `TimerFired` ≥ start + duration; late is legal |
| `Terminate` | the simulator's operator | `temporal workflow terminate` | buffered signals are written first; nothing after the close |

Not modeled yet: duplicate task delivery, heartbeats, cancellation, run and
execution timeouts, reset, history limits, and faults below the RPC layer.
`Frontend.Grpc` and `serve_grpc` are not under simulation;
`std.sim.Env.set_net_faults` could put the pair there.

### 6.2 How faults are chosen

- **One tape.** Every choice in a run (the actor order, which worker polls,
  delays, and whether each fault strikes) is a draw from `std.sim`'s shared
  tape. A run is a pure function of its tape, so `pkg/verify` can replay and
  shrink it.
- **Swarm testing** (Groce et al.): `Chaos.Swarm` turns each fault on or off
  for the whole run (`verify.swarm_fault_mask`), and an enabled fault strikes
  1%, 5% or 20% of the time. A draw of 0 means off and 1%, so shrinking a
  failure turns off the faults it doesn't need.
- **Healing:** faults run for the first 600 steps, then `Chaos.heal()` stops
  them, after which every workflow must close (liveness). A run counts as
  stuck only once healed.
- **Repro:** a failure prints the run's log and a `bt1_` token;
  `blood test --replay <token>` replays it exactly.

The sweep, `test "seeded runs under faults keep every invariant" (seed)`, runs
a `verify.simulate` campaign of 8 runs per seed, 12 workflows each across the
seven demo scenarios. `blood test pkg/testing -k 'seeded runs' --seeds 0:250` is
2000 runs.

### 6.3 Invariants (oracles)

Each is a `sim.Invariant`, checked during the run or on the final histories:

1. **Client calls succeed** once the client retries through faults, and no RPC
   fails with a status a caller can't handle.
2. **Liveness:** every workflow closes once faults heal.
3. **History well-formedness:** event IDs are contiguous; exactly one close
   event.
4. **Timers are never early.**
5. **Activities:** every `ActivityTaskCompleted` comes from a run a worker
   really did; no completion is accepted twice; history records the attempt
   whose result was accepted; a retry waits out its backoff.
6. **Results match** the fault-free result of the same scenario; no workflow
   fails.
7. **Signals exactly once:** none applied twice, none the server acknowledged
   missing.
8. **No nondeterminism** for unchanged code, and **replay agreement:**
   replaying the final history reproduces it.

A check that never sees its situation proves nothing, so `sim.Coverage`
lists situations a campaign must reach (a `verify.ReachTracker` `sometimes`
site each): a signal landing mid-task, an activity retry, both kinds of
timeout, `UnhandledCommand`, a stale completion, a termination, a
termination with events buffered, and a deduped retry. The test "a campaign
reaches every situation the invariants guard" checks all of them in 300 runs.

### 6.4 Do the oracles have teeth? (mutation testing)

`bugs.blood` plants ten server bugs behind a `Bugs` service (`Bugs.None` in
normal runs). The test "every planted bug breaks an invariant" runs a
500-run campaign per bug and requires, through `verify.breaks`, that it
breaks the invariant expected to catch it:

| Planted bug | Caught by |
|---|---|
| Timers fire up to 1s early | `TimersNeverFireEarly` |
| No buffering while a workflow task is in flight | `Liveness` |
| Signal `request_id` dedupe removed | `SignalsExactlyOnce` |
| Start `request_id` dedupe removed | `NoUnexpectedErrors` (AlreadyExists on a retried start) |
| Stale activity attempt's completion accepted | `AcceptedAttemptRecorded` |
| UnhandledCommand check removed | `SignalsExactlyOnce` (acknowledged signal missing) |
| Terminate drops buffered events | `SignalsExactlyOnce` |
| Activity retry ignores backoff | `RetriesWaitForBackoff` |
| Activity StartToClose timeout never fires | `Liveness` |
| Workflow task timeout never fires | `Liveness` |

With nothing planted, the gate fails, which is how we know it can.

Four more bugs live in the replay engine, which is pure and so can't read a
service: signals visible one task early, `wait_any` picking the last ready
handle, replay skipping command matching, and replay ignoring commands
missing from code. They were caught when planted by hand (the first by
replay agreement, the rest by unit tests in `core_tests.blood` and
`e2e_tests.blood`), but they are not in the in-tree gate.

## 7. Conformance

Our two halves each get a trusted counterpart:

```
 (A) reference:  Rust SDK 1.4.0   ⇄  Temporal v1.33.0           → golden transcript
 (B) server:     Rust SDK 1.4.0   ⇄  temporal server (gRPC)     → diff vs golden
 (C) client:     temporal SDK     ⇄  Temporal v1.33.0           → diff vs golden
 (D) ours:       temporal SDK     ⇄  temporal server (in-proc)  → DST (no network)
```

Built so far: (C) against (D), comparing our server with Temporal's through
our own client (`pkg/testing/conformance.blood`).

- **Scenarios:** the demo workflows (hello, a five-second timer, parallel,
  signals, retry, race, repeat), and one for each way things go wrong:
  `exhausted` (an activity runs out of attempts), `task_failure` (a worker
  fails the same task twice), `bad_command` (a worker sends an invalid
  command), `terminated` (while a worker holds the task), `long` (a history
  of more than one page) and `long_interval` (a retry policy whose first
  delay is over 100 seconds). Each runs alone on its own task queue, and its
  signals are sent before any task runs. For the ones where the worker
  misbehaves, the driver does it (`make_trouble`).
- **Lockstep driver:** one task at a time, choosing from the history what to
  poll (an open activity before the workflow task), so both servers get the
  same calls in the same order. A concurrent worker's timing would decide
  how results batch into workflow tasks, which is not server behavior.
- **Dispatch order:** Temporal hands out ready tasks on a queue in no fixed
  order (history hands tasks to matching from a pool of workers, partitions
  are picked at random, and only one partition is first in, first out). Our
  server makes that choice through `Dispatch` (`pkg/server/dispatch.blood`):
  first in, first out by default, drawn from the tape in the simulator, and
  in conformance runs the order the real server took, read from its history.
  The check is then whether our server can produce exactly Temporal's
  history.
- **Comparison:** the final history per workflow, every field, printed in
  protobuf text format with field names from the descriptor set
  (`pkg/testing/schema.blood`, `pkg/api/gen/temporal.desc`). Normalized:
  run and request IDs become `$id1`, `$id2`, ... by first appearance;
  timestamps become `$time`; task IDs are dropped; `history_size_bytes`
  compares only as present, since the encoded sizes include the times. A
  difference fails with a line diff.
- **Fixtures:** the real server's histories are recorded in
  `pkg/testing/fixtures/conformance` (`<scenario>.pb`, with `<scenario>.txt`
  for review), and replayed against our server in every `blood test`, with
  no server. `blood test pkg/testing --tag record` re-records them against
  the dev server; do that when the pinned server changes, and review the
  `.txt` diff, which leaves out names that differ between recordings.
  GitHub collapses both files in diffs (`.gitattributes`). The `live` conformance tests compare against the running
  server directly.

Still to come: the Rust SDK harness, (A) and (B), which checks our client
against the reference SDK and our server against a client that isn't ours;
and RPC transcripts (a recording proxy) as debugging context.

## 8. Benchmarks

The same scenario suite runs on three stacks:

| Stack | Client | Server | Time |
|---|---|---|---|
| A | Rust SDK 1.4.0 | Temporal time-skipping test server | skipped by the server |
| B | Rust SDK 1.4.0 | `temporal server start-dev` (v1.33.0) | real |
| C | `temporal` (Blood) | in-process server, `Store.Memory` or `Store.Sqlite` | virtual |

Metrics: workflows per second, wall time per scenario, and for C also DST
runs per second with faults on. A and B use the same harness crate as conformance
testing (§7), so the benchmark is also a behaviour check: final
histories must normalise to the same transcript on all three. For now, C
runs the 2000-run sweep (12 workflows each, faults on) in about 21s wall on
the development Mac. A and B land with milestones 2 and 3.

## 9. Milestones

1. **Pure core plus in-process server plus DST**, all in-process, on the
   generated `temporal.api`: timers, activities, signals; faults as wrapping
   layers; invariants and coverage on `pkg/verify`; an in-tree mutation gate;
   `Store.Memory` and `Store.Sqlite` with differential and crash tests.
   Done.
2. `Frontend.Grpc` and a worker loop on the generated `WorkflowServiceClient`;
   run against the pinned dev server (path C); benchmark stack B. The client
   side is done: every scenario completes on the dev server (§3.2). Stack B
   needs the Rust harness, which is still to come.
3. gRPC front for the server; connect the Rust SDK 1.4.0 harness (path B).
   The front is done (§5.2); the Rust harness is still to come.
4. Normalizer, differ, recorded histories, offline replay (§7). Done for
   histories; the recording proxy for RPC transcripts is still to come.
5. Breadth, tracked in SUPPORT.md: cancellation, child workflows,
   continue-as-new, queries, updates, patching, local activities, heartbeats;
   sticky cache optimization.
