# Survey: child workflows and continue-as-new

What Temporal's server and SDKs do when a workflow starts another one, or
closes and starts its own successor, and what that means for the model in
[DEFINITIONS.md](../DEFINITIONS.md) and the services in
[SERVICES.md](../SERVICES.md). Both start a new run. A child is a run that
another workflow starts and may wait for or cancel. Continue-as-new closes a
run and starts the next one with the same workflow ID.

Checked against source at the releases below on 2026-12-29. "Seen" marks what
was also tried on a real 1.33.0 server, with commands written by hand.
"Inferred" marks what follows from the source but wasn't tried. Neither feature
is built here, in the server or the SDK.

| Source | Release | Links below are relative to |
|---|---|---|
| Rust SDK | v1.4.0 | `https://github.com/temporalio/sdk-rust/blob/v1.4.0/crates/` |
| Go SDK | v1.53.0 | `https://github.com/temporalio/sdk-go/blob/v1.53.0/` |
| Java SDK | v1.42.0 | `https://github.com/temporalio/sdk-java/blob/v1.42.0/temporal-sdk/src/main/java/io/temporal/` |
| TypeScript SDK | v1.28.0 | `https://github.com/temporalio/sdk-typescript/blob/v1.28.0/packages/` |
| Python SDK | 1.38.0 | `https://github.com/temporalio/sdk-python/blob/1.38.0/temporalio/` |
| .NET SDK | 1.23.0 | `https://github.com/temporalio/sdk-dotnet/blob/1.23.0/src/Temporalio/` |
| Ruby SDK | v1.9.0 | `https://github.com/temporalio/sdk-ruby/blob/v1.9.0/temporalio/lib/temporalio/` |
| Temporal server, history | v1.33.0 | `https://github.com/temporalio/temporal/blob/v1.33.0/service/history/` |
| Temporal server, elsewhere | v1.33.0 | `https://github.com/temporalio/temporal/blob/v1.33.0/`, for paths starting `common/`, `proto/`, `schema/` or `service/` |
| API | v1.64.3 | `https://github.com/temporalio/api/blob/v1.64.3/`, for paths starting `temporal/api/` |

## The protocol: children

The parent sends `StartChildWorkflowExecution`
(`temporal/api/command/v1/message.proto#L194-L228`). These events follow in the
parent's history:

| Event | When | Holds |
|---|---|---|
| `StartChildWorkflowExecutionInitiated` | With the command, always | The whole request |
| `ChildWorkflowExecutionStarted` | The child exists | Its run ID |
| or `StartChildWorkflowExecutionFailed` | It couldn't start | A cause |
| `ChildWorkflowExecutionCompleted`, `Failed`, `Canceled`, `TimedOut` or `Terminated` | The child closed | A result, a failure and retry state, or details |

Each but the first schedules a workflow task and names the initiated event
(`temporal/api/history/v1/message.proto#L755-L910`). Completed, failed, canceled
and a failed start were seen. Timed out and terminated were only read.

- **Defaults.** No parent close policy means Terminate, and no reuse policy
  means AllowDuplicate. The initiated event has the values filled in (seen). The
  task queue is the parent's if unset. A child isn't retried unless the command
  has a retry policy
  (`api/respondworkflowtaskcompleted/workflow_task_completed_handler.go#L1265-L1378`,
  `api/command_attr_validator.go#L458-L556`).
- **An ID in use.** The cause is `WORKFLOW_ALREADY_EXISTS`, both while a run with
  that ID is open and when it has closed and the reuse policy refuses it (seen,
  with RejectDuplicate). The parent can't tell the two apart. The other causes
  are a missing namespace and a bad versioning override
  (`temporal/api/enums/v1/failed_cause.proto#L113-L118`).
- **Reuse policy.** It matters only if the last run with that ID is closed. If
  one is open, the start always fails: the conflict policy is Fail, and the
  command has no field for another (`api/workflow_id_dedup.go#L45-L97`).
- **The child knows its parent.** Its first event has the parent's workflow and
  run ID, the initiated event's ID, and the root of the tree (seen). Otherwise it
  is a workflow like any other.
- **Limit.** A parent may have 2000 pending children. One more fails the
  workflow task with `PENDING_CHILD_WORKFLOWS_LIMIT_EXCEEDED`
  (`common/dynamicconfig/constants.go#L453`).

### Canceling and signaling a child

There is no command of its own for either. The parent uses the ones for any
external workflow, with `child_workflow_only` set
(`temporal/api/command/v1/message.proto#L106-L156`):

| Command | Events | If there is no such open run |
|---|---|---|
| `RequestCancelExternalWorkflowExecution` | `RequestCancelExternalWorkflowExecutionInitiated`, then `ExternalWorkflowExecutionCancelRequested` | `RequestCancelExternalWorkflowExecutionFailed`. A closed run counts as success (seen) |
| `SignalExternalWorkflowExecution` | `SignalExternalWorkflowExecutionInitiated`, then `ExternalWorkflowExecutionSignaled` | `SignalExternalWorkflowExecutionFailed`, also for a closed run (seen) |

- `CancelRequested` says only that the child was asked. How it ended comes later,
  as its close event.
- With `child_workflow_only`, the target's recorded parent must be this very
  run. Anything else gives `NotFound` (`api/requestcancelworkflow/api.go#L64-L71`).
- Without a run ID, the request goes to the current run, so it reaches a child
  that has continued as new (seen).
- The child's `WorkflowExecutionCancelRequested` has the parent's reason, its
  execution and its event ID, with identity `history-service` (seen).
- Starting and canceling the same child in one workflow task fails that task with
  `BadRequestCancelExternalWorkflowExecutionAttributes` (seen). An SDK has to
  take the start back instead.

### When the parent closes

Each pending child is treated by its parent close policy:

| Policy | The child |
|---|---|
| Terminate | Is terminated, with reason "by parent close policy" (seen) |
| Request cancel | Is asked to cancel, with no reason (seen) |
| Abandon | Goes on (seen) |

- It applies however the parent closed, **continuing as new included** (seen). The
  next run doesn't take over its predecessor's children.
- It reaches later runs of a child that continued as new, through the ID of the
  child's first run (`transfer_queue_active_task_executor.go#L2144-L2215`).
- **A child started in the task that closes the parent never starts, not even
  with Abandon** (seen, for completing with Abandon and for continuing as new
  with Terminate). The initiated event is in history, and nothing follows it. A
  comment in the server says why (`#L869-L890`): a closed parent can't record
  the child, so a repeated start couldn't tell it from a later workflow with the
  same ID. To leave a child behind, wait until it has started.

## The protocol: continue-as-new

The workflow closes with `ContinueAsNewWorkflowExecution`
(`temporal/api/command/v1/message.proto#L158-L192`). Its history ends with
`WorkflowExecutionContinuedAsNew`, which has the new run's ID. The new run
begins with a `WorkflowExecutionStarted` that points back (seen).

| The new run gets | From |
|---|---|
| Workflow ID, parent, root, first run's ID, completion callbacks, priority | The old run |
| Execution timeout **and its deadline**, which spans all the runs | The old run. The command can't change it |
| Type, task queue, run timeout, task timeout | The command, or the old run if unset |
| Input, memo, search attributes, headers, retry policy, cron | **The command only.** Unset means none |
| Pending activities, timers and children, and signals it hasn't received | Nobody |

Source: `api/command_attr_validator.go#L391-L456`,
`workflow/mutable_state_impl.go#L2774-L3001`. So the SDKs copy the memo, search
attributes and retry policy into the command ([below](#continue-as-new)).

- **What is left behind.** Timers go with the old run. The result of an activity
  still running is dropped. Children get their close policy.
- **A signal that arrives during the last task isn't lost.** The server refuses
  the command with `UnhandledCommand`, as for any other close, and the workflow
  gets another task that shows the signal (seen, also with a parent's request to
  cancel). An update that arrives then is no reason to refuse. It is retried
  inside the server and lands on the new run
  (`api/respondworkflowtaskcompleted/api.go#L735-L767`).
- **A signal already delivered but never received is lost.** The server doesn't
  know that the code ignored it. The Go SDK logs a warning
  (`internal/internal_workflow.go#L728-L730`).
- **The first task may wait.** If the old run lasted less than a second, the new
  one's first workflow task is put off by the rest of that second (seen: 0.996 s
  and 0.478 s). This keeps a workflow that only continues as new from spinning.
  The setting is `history.workflowIdReuseMinimalInterval`
  (`common/dynamicconfig/constants.go#L3410-L3414`). Signals sent meanwhile are
  there when the first task comes.
- **The parent doesn't notice.** A child that continues as new reports nothing.
  The last run reports, and the parent's event looks as if there had been only
  one (seen).
- **When to do it.** Each `WorkflowTaskStarted` says whether the server suggests
  it, why, and how large history is. By default it does from 4 MiB or 4096 events
  (`workflow/workflow_task_state_machine.go#L485-L489`,
  `common/dynamicconfig/constants.go#L487-L548`). Above 50 MiB or 51,200 events
  the server terminates the run (`workflow/context.go#L1511-L1572`).
- **A client's `result()`** reads the close event of the run it started, and goes
  on to the run named there, until one has no successor. A run that completed,
  failed or timed out can have one too, because of cron or retries
  (`client/src/workflow_handle.rs#L646-L752`).

## The server

Temporal's history service is divided into shards by a hash of the namespace and
workflow ID (`common/util.go#L420-L428`), and a transaction covers one shard. That
settles what can be atomic:

- **Two runs of one workflow ID** are in one shard, so continue-as-new is one
  write.
- **A parent and its child** have different IDs, and usually different shards.
  They never share a transaction. **Transfer tasks** pass requests between them.

### Transfer tasks

A transfer task says that a run has something to do elsewhere. It is written in
the same transaction as the state that calls for it, so there is never one
without the other. A queue then carries it out. If that fails, or the process
dies, it is done again. So each task is done at least once, and every step has to
recognize a repeat.

| Task | Written with | Does |
|---|---|---|
| `TRANSFER_START_CHILD_EXECUTION` | `StartChildWorkflowExecutionInitiated` | Starts the child |
| `TRANSFER_CANCEL_EXECUTION` | `RequestCancelExternalWorkflowExecutionInitiated` | Asks the target to cancel |
| `TRANSFER_SIGNAL_EXECUTION` | `SignalExternalWorkflowExecutionInitiated` | Signals the target |
| `TRANSFER_CLOSE_EXECUTION` | Any close event | Tells the parent, then applies the close policies of the run's own children |

Sources: `workflow/task_generator.go#L199-L225`, `#L628-L731`,
`proto/internal/temporal/server/api/enums/v1/task.proto#L20-L25`.

### What is atomic

Each numbered row is one transaction. Between two rows anything can fail, and
other requests can come in.

| Step | Run | What the transaction writes |
|---|---|---|
| **Start a child** | | |
| 1 | Parent | `WorkflowTaskCompleted`, `Initiated`, a `ChildExecutionInfo`, the start task |
| 2 | Child | A new run with its first event and its parent's address, as the ID's current run. No workflow task yet |
| 3 | Parent | `Started`, the child's run ID in `ChildExecutionInfo`, a workflow task. Or `StartFailed`, and the info is deleted |
| 4 | Child | Its first workflow task |
| **A child closes** | | |
| 1 | Child | Its close event, the close task |
| 2 | Parent | The child's close event, a workflow task. `ChildExecutionInfo` is deleted |
| **A parent closes** | | |
| 1 | Parent | Its close event, the close task. The infos of its pending children stay |
| 2 and on | Each child | A termination, or a request to cancel. One transaction each |
| **Cancel or signal a child** | | |
| 1 | Parent | `Initiated`, a `RequestCancelInfo` or `SignalInfo`, the task |
| 2 | Child | The request or the signal, a workflow task |
| 3 | Parent | `CancelRequested`, `Signaled` or a failure, and a workflow task. The info is deleted |
| **Continue as new** | | |
| 1 | Both runs | The old run's `ContinuedAsNew`, status, new run ID and close task, the whole new run, and the ID's current run |

Sources: start `transfer_queue_active_task_executor.go#L819-L1205`, close
`#L376-L511`, cancel `#L513-L637`, signal `#L639-L817`. Continue as new
`api/respondworkflowtaskcompleted/api.go#L650-L672`,
`common/persistence/sql/execution.go#L334-L456`.

Events are appended just before the transaction that makes them count
(`common/persistence/sql/execution.go#L339-L349`). A crash in between leaves
events that nobody refers to.

One close task does both of its jobs. It tells the parent first. If a close
policy then fails, the whole task repeats, and the parent ignores the second
report.

### What a crash leaves, and what repairs it

| Between | State | On the repeat |
|---|---|---|
| Start, 1 and 2 | `Initiated`, no child | The child starts |
| Start, 2 and 3 | The child exists, and its parent doesn't know | A start with the same request ID finds that run and returns it (`api/startworkflow/api.go#L457-L492`). The ID is made from the parent's run and event, so it doesn't change (`workflow/mutable_state_impl.go#L6612`) |
| Start, 3 and 4 | The parent knows, and the child has nothing to do | Sees `Started`, and only schedules the child's first task |
| Close, 1 and 2 | The child is closed, and its parent waits | Reports. A second report finds no such pending child, and is dropped (`api/recordchildworkflowcompleted/api.go#L63-L200`) |
| Cancel or signal, 2 and 3 | The child has it, and its parent doesn't know | The child knows the request ID, and ignores it |
| Parent closes, partway | Some children were stopped | All are asked again. A closed one gives `NotFound`, which is ignored |

Two overlaps need care even without a crash:

- **A child can close before its parent has recorded the start**, for example if a
  client terminates it. The parent then writes `Started` and the close event
  together (`api/recordchildworkflowcompleted/api.go#L176-L200`).
- **A parent can close between steps 2 and 3 of a start.** The repeat then does
  nothing, so the child never gets its first task. Terminate and Request cancel
  still find it by its ID. An abandoned child stays open and idle until something
  else, such as a signal, gives it a task (inferred).

### What is persisted, and where

All of it is in history's part of persistence. Messages are in
`proto/internal/temporal/server/api/persistence/v1/executions.proto`, tables in
`schema/sqlite/v3/temporal/schema.sql`.

| What | Message | Table |
|---|---|---|
| Pending children: initiated and started event, workflow and run ID, type, request ID, close policy | `ChildExecutionInfo`, `#L799` | `child_execution_info_maps` |
| Pending requests to cancel | `RequestCancelInfo`, `#L819` | `request_cancel_info_maps` |
| Pending signals to others | `SignalInfo`, `#L828` | `signal_info_maps` |
| `parent_workflow_id`, `parent_run_id`, `parent_initiated_id`, `root_workflow_id`, `root_run_id`, `new_execution_run_id`, `workflow_execution_expiration_time` | `WorkflowExecutionInfo`, `#L57` | `executions` |
| `first_execution_run_id`, `create_request_id`, `status` | `WorkflowExecutionState`, `#L411` | `executions`, `current_executions` |
| Transfer tasks: kind, run, target, event | `TransferTaskInfo`, `#L441` | `transfer_tasks` |
| The delay before a new run's first task | `TimerTaskInfo`, `#L540` | `timer_tasks` |
| How far each queue has got | `ShardInfo.queue_states`, `#L34` | `shards` |

A finished transfer task isn't deleted by itself. The queue deletes finished tasks in ranges
and saves its position, by default about every 30 seconds
(`queues/queue_base.go#L374-L421`,
`common/dynamicconfig/constants.go#L2477-L2481`). After a crash it does again
what it did since. So even a task that succeeded can be repeated.

### What ours needs

[SERVICES.md](../SERVICES.md) has the parts: transfer tasks written with the
state, one write for a run and its successor, and `History` as the only way to
another workflow. Our server has none of them yet. A poll looks through the open
runs for work, and `tick` does the same for timers. Children can't be added
to that: a closed run still has work to do, and a scan that reads one run and
writes another would hide every gap in the tables above.

**Persistence.**

| Operation | What this needs of it | `Store` today |
|---|---|---|
| `create` | Takes transfer and timer tasks | State and events only |
| `update` | Takes tasks, and a successor with its own events and tasks. The ID's current run moves in the same write, if it is still the old run | One run. `create` refuses while the current run is open, and two writes can be cut in half |
| `tasks`, `complete_task` | The transfer queue, in order from a position | None |

The state gets the messages and fields in the table above, under the same names,
and a continued-as-new status.

**Calls through `History`**, each with what the public request lacks:

| Call | From | Carries |
|---|---|---|
| `StartWorkflowExecution` | Start, step 2 | Parent, initiated event, root |
| `ScheduleWorkflowTask` | Start, step 4 | That this is the first one |
| `RecordChildExecutionCompleted` | Close, step 2 | The initiated event, the close event, the child's first run |
| `RequestCancelWorkflowExecution`, `SignalWorkflowExecution`, `TerminateWorkflowExecution` | Cancel, signal and close policies | The caller's execution, `child_workflow_only` |

They are in
`proto/internal/temporal/server/api/historyservice/v1/service.proto`. A layer
around `History` can fail each of them, or lose its answer.

**The queue.**

- Each repeat starts from the stored state, not from where the last try stopped.
- Steps 1 and 3 on the parent are separate writes, with the call in between.
  The parent can change during the call, so step 3 has to check its version again.
- A failure that may pass leaves the task in the queue. `NotFound` and "already
  started" are answers, and become events.
- The order of tasks isn't promised, since Temporal does many at once.
- Finished tasks must be repeatable too, as after a crash there.

**Buffering.** The child and external events are buffered while a worker holds the
parent's workflow task. When written, ends of children go last, with those of
activities (`historybuilder/event_store.go#L303-L366`, `#L473-L503`).

**What a client can see.** Temporal's run IDs are UUIDs, and the server refuses
a cancel or signal command whose run ID isn't one. Ours are `run-1`, `run-2`.

**Ten or more pending children.** History then starts a system workflow on the
worker service to apply the close policies (`#L2082-L2137`,
`common/dynamicconfig/constants.go#L2940`). That workflow calls history directly
rather than the frontend, because the public API can't say `child_workflow_only`
(`service/worker/parentclosepolicy/workflow.go#L90-L136`). The children see the
same requests, only later.

## The SDKs

### Children

| | Rust | Go | Java | TypeScript | Python | .NET | Ruby |
|---|---|---|---|---|---|---|---|
| Start | `start_child_workflow` | `ExecuteChildWorkflow` | `Async.function(stub::run)` | `startChild` | `start_child_workflow` | `StartChildWorkflowAsync` | `start_child_workflow` |
| Start and wait for the result, in one call | **no** | the same, then `Get` | calling the stub | `executeChild` | `execute_child_workflow` | `ExecuteChildWorkflowAsync` | `execute_child_workflow` |
| Waiting for the start | before you get a handle | a second future | a promise | before you get a handle | same | same | same |
| ID, if you give none | a UUID | `<run ID>_<number>` | a UUID | a UUID | a UUID | a UUID | a UUID |
| Cancel by | `started.cancel(reason)`, token | context | scope | scope | the task | token | token |
| When canceled, by default | waits for the child to close | same | same | same | same | same | same |
| ID in use | `ChildWorkflowStartError` | `ChildWorkflowExecutionAlreadyStartedError` | `ChildWorkflowFailure` with that cause | `WorkflowExecutionAlreadyStartedError` | `WorkflowAlreadyStartedError` | `WorkflowAlreadyStartedException` | `WorkflowAlreadyStartedError` |

```rust
// Rust
let started = ctx.start_child_workflow(Charge::run, order, ChildWorkflowOptions::workflow_id(id)).await?;
let receipt = started.result().await?;
```
```go
// Go
f := workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, opts), Charge, order)
err := f.GetChildWorkflowExecution().Get(ctx, nil) // it has started
err = f.Get(ctx, &receipt)
```
```java
// Java
Charge charge = Workflow.newChildWorkflowStub(Charge.class, options);
String receipt = charge.run(order);
```
```ts
// TypeScript
const receipt = await executeChild(charge, { workflowId: id, args: [order] });
```
```python
# Python. .NET and Ruby have the same two calls.
handle = await workflow.start_child_workflow(charge, order, id=id)
receipt = await handle
```

Sources: Rust `workflow/src/workflow_context.rs#L2125`, `#L1455-L1580`; Go
`internal/workflow.go#L1409-L1580`; Java `workflow/Workflow.java#L450-L507`;
TypeScript `workflow/src/workflow.ts#L447-L545`, `#L995-L1065`; Python
`workflow/_workflow_ops.py#L54-L170`; .NET `Workflows/ChildWorkflowOptions.cs`;
Ruby `workflow.rb#L197-L220`, `#L410-L464`.

**Rust in more detail**, since we follow it:

- Options are in `workflow/src/workflow_context/options.rs#L487-L540`. Close and
  reuse policy are left to the server if unset.
- A child canceled in the task that started it sends no command, and the start
  fails as canceled
  (`sdk-core/src/worker/workflow/machines/child_workflow_state_machine.rs#L267-L286`).
- The recorded start must have the same workflow ID and type. Otherwise the
  workflow isn't deterministic (`#L246-L262`).
- With the default type, a child canceled between its initiated and started
  events still starts. The start succeeds, and the result is canceled
  (`sdk-core/tests/integ_tests/workflow_tests/child_workflows.rs#L1168-L1269`).
  But the request to cancel is sent at once. If the server gets to it before the
  child exists, it fails with `NotFound`, and nobody asks again (inferred).
- A failure passed on with `?` keeps its chain. If a grandchild is canceled, the
  child fails, and the parent sees a child failure caused by a child failure
  (`child_workflows.rs#L652-L770`).

**Cancellation types.** All but Go name the same four:

| Type | The parent's wait ends | Sent to the child |
|---|---|---|
| Wait for cancellation completed (default) | When the child closes, however it does | A request to cancel |
| Wait for cancellation requested | Meant to be when the server has passed the request on | A request to cancel |
| Try cancel | At once | A request to cancel |
| Abandon | At once | Nothing |

Only Java does what the second says
(`internal/statemachines/WorkflowStateMachines.java#L996-L1041`). Rust's core
treats only the last two specially
(`child_workflow_state_machine.rs#L454-L461`), so there the second is the same as the first.
TypeScript, Python, .NET and Ruby use that core. Go has a `WaitForCancellation` option that
nothing reads for a child (`internal/internal_event_handlers.go#L651`), so it
always waits.

"However it does" matters: a child asked to cancel can still complete, and the
parent then gets its result.

### Continue-as-new

| | Form | From a signal handler | Copied if unset |
|---|---|---|---|
| Rust | `ctx.continue_as_new(input, options)?`, which always gives an error | no: a handler returns nothing | memo, search attributes, retry policy |
| Go | `return workflow.NewContinueAsNewError(ctx, fn, args...)` | has no handlers | same |
| Java | `Workflow.continueAsNew(args)`, or a typed stub | yes | search attributes, retry policy |
| TypeScript | `await continueAsNew<typeof wf>(args)` throws | yes | as Rust, whose core does it |
| Python | `workflow.continue_as_new(arg)` raises a `BaseException` | yes | as Rust |
| .NET | `throw Workflow.CreateContinueAsNewException(...)` | yes | as Rust |
| Ruby | `raise Workflow::ContinueAsNewError.new(args)` | yes | as Rust |

Sources: Rust `workflow/src/workflow_context.rs#L2004-L2060`,
`sdk-core/src/worker/workflow/machines/workflow_machines.rs#L1839-L1868`; Go
`internal/error.go#L643-L725`, `internal/internal_task_handlers.go#L1979-L2002`;
Java `internal/sync/SyncWorkflowContext.java#L1537-L1649`; TypeScript
`workflow/src/workflow.ts#L1211-L1287`; Python
`workflow/_workflow_ops.py#L722-L735`; .NET `Workflows/Workflow.cs#L294-L336`;
Ruby `workflow.rb#L649-L711`.

- Everywhere it is a way to leave the main function. Code that catches it has
  not continued as new. In Python it is a `BaseException`, so that
  `except Exception` lets it through.
- There is a call that says whether the server suggests it:
  `ctx.continue_as_new_suggested()` in Rust (`#L1950`).
- None waits for handlers that are still running. The way to do it is to wait
  first: `all_handlers_finished()` in Rust (`#L1945`). TypeScript and Python warn
  about unfinished ones.
- State goes in the input. The next run has to put it back **before** any handler
  runs, which is what `#[init]`, `@WorkflowInit` and `@workflow.init` are for.

## Where the SDKs differ

| Question | Most | Rust |
|---|---|---|
| One call to start and wait? | Yes | No, two |
| A missing ID | A random one | A random one, the same on replay |
| Wait for cancellation requested | The same as completed | The same as completed. Java differs |
| Continue as new from a handler | Yes | No |
| Continue as another workflow type | Yes | Yes, by name in the options. The input stays this workflow's type |
| The client has asked to cancel, and the code continues as new | Continues (inferred) | Continues (inferred). Java closes as canceled (`internal/replay/ReplayWorkflowExecutor.java#L130-L136`) |

## What this means here

### The engine

**A child is one command with two answers**, where an activity has one. So the
engine needs a handle for the start and one for the result. Each is tagged with
the first workflow task that could have seen it, as activity results are
([DESIGN.md](../DESIGN.md#how-a-workflow-runs)).

- **Matching.** An `Initiated` event is compared with the command by workflow ID
  and type when the code leaves the task, as in Rust. So an ID has to come out
  the same on every rerun. Workflow code can't read a random number, and the
  engine has none to give yet.
- **Cancellation** goes by scope, as for activities. In the task that started the
  child, the command is taken back and the start raises `temporal.Canceled`.
  Later, unless the type is Abandon, the engine sends a request to cancel. The
  engine matches that request's events in history itself, and the workflow never
  sees them.
- **By default, cancellation doesn't end the wait.** The wait for the start and
  the one for the result go on until the server answers. An activity's default is
  Try cancel, so this differs from what our users know.
- **A late answer** is accepted and dropped, such as a close event after a Try
  cancel.
- **Branches** need nothing new.
- **Handlers can start children.** What a handler has done is kept in a list, so
  that its rerun finds the same child. The list gets entries for both answers.

**Continue-as-new is one more way to leave**, beside returning, failing, being
canceled and having stopped to wait. The present rules carry over:

- After a wait that has no result yet, nothing counts. Continuing as new there
  raises `Suspend`, and the run is still waiting.
- Handlers that wait are dropped, as when the main function returns.
- Commands from the same task go before it. An activity nobody waited for is
  scheduled and at once abandoned, and a child never starts.
- The engine has to copy memo, search attributes and retry policy into the
  command once it supports them.

**What depends on full reruns.** Every task reads the whole history, so a long
run is slower here than in an SDK that keeps workflows in memory, and continuing
as new helps more. The list of what a handler did exists only because of reruns.
The two handles, and dropping late answers, don't depend on them.

### Blood

The derives write the calls, as they do for activities. For a workflow function
`charge` they write `charge.start_child`, `charge.execute_child` and
`charge.continue_as_new`, and for a service `Party.start_child` and so on. One
generic function can't do it: a function can't be passed as a value that carries
its name, and a type parameter can't stand in a `fails` row for the workflow's
own failures.

**Start a child and wait for it.** A declared failure comes back as itself, as
from an activity:

```blood
@derive(temporal.WorkflowFunction)
pub fn checkout(order: str) -> str needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    charge.execute_child(order, temporal.ChildWorkflowOptions { id: "charge-$order" }) catch {
        ChargeError.Declined { code } => "declined: $code",
        temporal.ChildWorkflowStartError.AlreadyStarted { .. } => "already being charged",
        _ => ?,
    }
}
```

`execute_child` isn't in Rust, but the other SDKs have it, and our activities
have the same pair. Any other end is a `temporal.Failure`, with a `child` field
beside its `activity`: workflow ID, run ID, type, retry state and cause. A child
that timed out or was terminated is one of those. So is one that was canceled,
unless this workflow's own scope was canceled too: then it is
`temporal.Canceled`. Otherwise the parent would close as canceled when nobody
asked it to.

**Start one and don't wait for its result.** `start_child` returns once the child
has started. From then on it can outlive its parent:

```blood
let child = charge.start_child(order, temporal.ChildWorkflowOptions { id: "charge-$order", parent_close_policy: .Abandon })?
child.run_id.clone()
```

**Cancel it**, by its scope or by its handle:

```blood
let child = charge.start_child(order, temporal.ChildWorkflowOptions { id: "charge-$order", cancellation_type: .TryCancel })?
temporal.Workflow.sleep(std.time.seconds(60))?
child.cancel("too slow")?
```

A service's child has a function for each signal, as the client's handle does:
`child.invite("Cy")?`. It is another type than the client's, since it needs
`temporal.Workflow` and not `temporal.Frontend`. It fails if the child has
closed.

**Continue as new, from a function.** The call always fails, with a failure that
the row has to list:

```blood
@derive(temporal.WorkflowFunction)
pub fn counter(n: u64) -> u64 needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled, temporal.ContinueAsNew } {
    temporal.Workflow.sleep(std.time.seconds(60))?
    if n < 10 { counter.continue_as_new(n + 1)? }
    n
}
```

This is Rust's form: an error to pass up with `?`. The signature shows which
workflows do it, and a helper that doesn't pass it on doesn't compile. Two
things follow:

- **A catch-all swallows it**, as in the other SDKs. After `catch { _ => .. }` or
  `??`, the workflow just goes on.
- **`errdefer` runs**, because the function leaves with a failure. A refund there
  would be issued each time the workflow continued as new. Put steps to undo in a
  function that has finished by then.

*Why not a return value, such as `-> temporal.Next<u64>`?* It avoids both. But a
helper couldn't do it, and the result type would no longer be what callers get.

*Why not a failure that a catch-all lets through, as in Python?* Blood has none.

**Continue as new, with handlers and state.** The state goes in the input:

```blood
@derive(temporal.WorkflowDefinition)
pub service Party {
    @temporal.init   fn init(carried: Guests) -> Guests;
    @temporal.run    fn run(state: temporal.State<Guests>, carried: Guests) -> u64 fails { temporal.Suspend, temporal.Failure, temporal.Canceled, temporal.ContinueAsNew };
    @temporal.signal fn invite(mut s: Guests, name: str);
}

// in the layer
fn run(state: temporal.State<Guests>, carried: Guests) -> u64 fails { temporal.Suspend, temporal.Failure, temporal.Canceled, temporal.ContinueAsNew } {
    state.wait_until { s => s.closed || temporal.Workflow.continue_as_new_suggested() }?
    if !(state.read { s => s.closed }) {
        temporal.Workflow.wait_for_handlers()?
        Party.continue_as_new(state.read { s => s.clone() })?
    }
    state.read { s => s.names.len() }
}
```

`init` is the state made from the input that
[DEFINITIONS.md](../DEFINITIONS.md#state) leaves open, and it is needed here.
Handlers run before the main function does, and the delay of up to a second makes
an early signal likely. If `run` put the state in place, it would overwrite what
they did. As `#[init]` in Rust, it takes the input and returns the state. It
can't wait, which its row shows.

`wait_for_handlers` is Rust's `wait_condition` on `all_handlers_finished`.
Forgetting it loses the rest of a handler's work, which
[`each_order`](../TESTING.md#try-every-order-of-signals) can find.

A signal handler can't continue as new, as in Rust. Its row allows only
`temporal.Suspend`. It changes the state, and the main function does the rest.

**What was compiled.** Blood 0.0.26 checked these, with what the derives and the
engine would provide written by hand as stubs. None was run.

| Tried | Result |
|---|---|
| `charge.start_child` and the like, as functions named under a function | Compiles |
| A function calling what is written for it, as `counter` does | Compiles, also with a constant that today's derive writes |
| The declared failure, the start failure and `_ => ?` in one `catch` | Compiles |
| Children in `temporal.all` | Compiles |
| `id: "c", parent_close_policy: .Abandon` as labels, without the struct's name | Compiles |
| Options without an `id` | Refused: `missing_struct_field: id` |
| `continue_as_new` where the row lacks `ContinueAsNew` | Refused: `unhandled_failure` |
| `if c { counter.continue_as_new(n)? } else { n }` | Refused: the call gives `()`. If it gave any type `R`, this would compile, but the plain statement wouldn't, since nothing says what `R` is |
| `init` as an operation, the state cloned into `continue_as_new`, the wait on the state or the suggestion | Compiles |
| `ContinueAsNew` in a function's row, with today's `temporal.WorkflowFunction` | Refused: the derive takes it for a declared failure |
| `ContinueAsNew` in a signal's row, with today's `temporal.WorkflowDefinition` | Refused, but the message is about the state |

The marks on `init`, `wait_for_handlers`, a child's signal functions and the
tests below weren't tried.

### Tests

The test tools run one workflow at a time. A parent needs its children's code
too, so the tools take a worker with all of them, as `simulate_with_client` and
`each_order` already do:

```blood
test "an order is charged once, whichever fault strikes" {
    let shop = temporal.Worker.new("shop").register_workflow(checkout_workflow).register_workflow(charge_workflow)
    let faults = temporal.testing.each_fault()
    while faults.next()? {
        provide { temporal.testing.Simulated, Ledger.Memory, Payments.Live, Payments.Worker } {
            let _ = faults.simulate_on(shop, checkout_workflow, "order-1")?
            assert Ledger.charges("order-1") == 1
        }
    }
}

test "counts to ten" {
    provide { temporal.Worker.Live } { assert temporal.testing.execute_locally(counter_workflow, 1)? == 10 }
}

test "no guest is lost across runs" (seed: u64, mut tape: std.Tape) {
    provide { temporal.testing.Simulated } {
        let h = temporal.testing.simulate_with_client(mut tape, party_workflow, Party.definition(), Guests {}, { h =>
            h.invite("Cy")?
            h.close()?
        })?
        assert h.result()? == 1
    }
}
```

A child whose type isn't registered fails the test at once, as a missing activity
does.

| Tool | With several runs |
|---|---|
| `execute_locally` | Goes on until the workflow's last run has closed, and gives its result. An abandoned child may still be open |
| `simulate` | The same, with the tasks of all runs in any order. Every run is replayed, not only the first |
| `each_fault` | Each transfer task is a new place for a fault: a call that fails, one that loses its answer, and a finished task done again |
| `each_termination`, `each_cancellation` | Stop the workflow under test, in whichever run is current. Its children follow by their close policies. Stopping a child instead is a separate choice, since a parent should handle that too |
| `each_order` | A child's steps are more things to order, so the number of orders grows quickly |

### What to check in simulation

- Each initiated child gets exactly one `Started` or `StartFailed`, and each
  started one exactly one close event, as long as its parent stays open.
- What the parent is told is how the child's last run closed.
- One `Initiated` never starts two children, whatever repeats.
- Once everything has settled, no child with policy Terminate is open while its
  parent is closed, and no transfer task is left.
- A run that continued as new has exactly one successor, which names it and has
  the same first run.
- A signal the server acknowledged is in the history of exactly one of the
  workflow's runs.

Situations to require: a child that closes before its parent has recorded the
start, a parent that closes while a child is starting, a signal during the task that
continues as new, and a close task that repeats halfway. Mistakes to plant: a new
request ID on each try, a close policy given up after the first error, a run that
continues as new and reports to its parent, and a successor without the parent's
address.
