# Survey: updates and validators

What Temporal's server and SDKs do with a workflow update, and what that means
for the design in [DEFINITIONS.md](../DEFINITIONS.md#with-handlers). Checked
against source at the releases below on 2026-12-29. "Seen" marks what was also
tried on a real 1.33.0 server, with a worker that ignores updates or with none.
Updates aren't built here, in the server or the SDK.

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

## The protocol

A client calls `UpdateWorkflowExecution` with a name, an input, an update ID
and the stage to wait for. `PollWorkflowExecutionUpdate` asks again by ID. The
stages are admitted (the server has it), accepted (the validator passed) and
completed (`temporal/api/enums/v1/update.proto#L21-L35`). The server refuses a
request to wait for admitted.

The request isn't an event. It reaches the worker as a message beside the
history, and the worker answers with messages
(`temporal/api/update/v1/message.proto#L63-L97`):

| The worker sends | The server writes | The client gets |
|---|---|---|
| `Acceptance`, holding the request | `WorkflowExecutionUpdateAccepted`, with the request (`workflow/update/update.go#L652-L750`) | accepted |
| `Response`, a result or a failure | `WorkflowExecutionUpdateCompleted` (`#L815-L856`) | the outcome |
| `Rejection`, holding a failure | **nothing** (`#L756-L809`) | the failure, as an outcome |

For the first two, the worker also sends a `ProtocolMessage` command naming the
message, which fixes the event's place among those of other commands. A command
that names no message fails the task
(`api/respondworkflowtaskcompleted/workflow_task_completed_handler.go#L437-L464`).

Each request says which event it comes after. That is the last one before the
task started, so in a live task updates come after all its signals
(`workflow/update/registry.go#L351-L382`).

**A rejection leaves no trace on purpose.** The server's
[design](https://github.com/temporalio/temporal/blob/v1.33.0/docs/architecture/workflow-update.md)
wants bad requests to be cheap, and history to hold only what changed the
workflow. It has two consequences. A rejected ID can't be asked about later
(`NotFound`, seen), and sending it again runs the validator again. And a client
can't tell a rejection from a failed handler by the reply's shape.

## The server

### Speculative workflow tasks

A task normally writes three events, so a rejection alone would still leave a
trace. For an update to an idle workflow, the server therefore makes a
speculative task: it exists only in memory, and goes straight to matching
(`api/updateworkflow/api.go#L235-L283`). If a task is already waiting, the
update rides on that. If one is running, another follows it.

| What happens to the task | Result | Source |
|---|---|---|
| The worker only rejects, and sends no command | Dropped, history unchanged (seen, the server rejecting for the worker). The reply tells the worker to go back to the previous task | `workflow/workflow_task_state_machine.go#L687-L759` |
| Anything is accepted | Its events are written | same |
| A signal, timer or activity result arrives meanwhile | It becomes a normal task and stays in history, even if the update is rejected | `#L1519-L1594` |
| No worker takes it for 5 seconds | `Scheduled` and `TimedOut` are written and a normal task is scheduled (seen) | `#L280-L301`, `tasks/workflow_task_timer.go#L15-L18` |
| The worker fails it, or takes too long | Written, then retried as usual, with the update sent again | `#L905-L1019` |
| The server forgets it | It is gone. The client's call is retried inside the server and makes a new one | `workflow/update/abort_reason.go#L35-L51` |

If the server forgot the update while the worker had it, the answer still
counts: it carries the request, which is enough to rebuild the update
(`workflow/update/registry.go#L262-L307`).

### Everything else

| When | What happens | Source |
|---|---|---|
| The ID is known | The same update, its result included. No second run | `api/updateworkflow/api.go#L213-L245` |
| The stage isn't reached in 20 seconds | Not an error: a reply with the stage reached so far. SDKs send the call again | `#L438-L448` |
| No worker is running | The client waits. The update stays, and a worker that returns later gets it even if the client gave up (seen) | above |
| The workflow has closed | A known ID gives its result, others `NotFound`, "workflow execution already completed" (seen) | `#L166-L173` |
| The workflow closes before accepting it | `NotFound`, "workflow update was aborted by closing workflow". If another run follows, the update goes to that one | `api/respondworkflowtaskcompleted/api.go#L748-L767` |
| The workflow closes after accepting it | The update fails with `AcceptedUpdateCompletedWorkflow` | `#L486-L492` |
| The client terminates the workflow, or it times out | The same two answers | `workflow/update/abort_reason.go#L53-L64` |
| The workflow task is on its third attempt or later | Fails at once with `WorkflowNotReady` | `api/updateworkflow/api.go#L180-L191` |
| The server refuses the worker's commands | An update already sent fails with `WorkflowNotReady`. One not sent yet is retried | `api/respondworkflowtaskcompleted/api.go#L507-L513` |
| The worker doesn't answer the message | The server rejects it: `UnprocessedUpdate`. Our worker does this today (seen) | `workflow_task_completed_handler.go#L227-L273` |
| Ten updates are unfinished, or 2000 were accepted in the run | `ResourceExhausted`, `FailedPrecondition` | `workflow/update/registry.go#L434-L489` |

**A waiting update doesn't stop a workflow from closing**, though a waiting
signal does. A buffered signal fails the closing task with `UnhandledCommand`.
An update that came during the same task is refused
(`api/respondworkflowtaskcompleted/api.go#L394-L402`).

**Buffered events** stay as they are: an update's own events are never buffered
(`historybuilder/event_store.go#L344-L347`). **Queries** wait while any workflow
task is pending, a speculative one included, and are answered by it
(`api/queryworkflow/api.go#L173-L215`). **Cancellation** is an ordinary event to
an update: it converts the task, and reaches the handler as it reaches any other.

### Without speculative tasks

A server that schedules a normal task for each update gives clients the same
stages, results and errors. The differences are in history:

- A rejection leaves `Scheduled`, `Started` and `Completed`. Temporal does this
  too whenever another event arrives in time, so SDKs replay it correctly.
- With no worker, one `Scheduled` event waits, where Temporal has the
  timed-out pair first.
- Rejected calls make history longer, and it has a size limit.

The feature `update/non_durable_reject` says such events must not land in
history, but its code only looks for a rejected event
(`update/non_durable_reject/feature.go`, `feature.py`).

## The SDKs

### At a glance

| | Rust | Go | Java | TypeScript | Python | .NET | Ruby |
|---|---|---|---|---|---|---|---|
| Validator paired by | attribute naming the handler | option | annotation naming the update | option | decorator on the handler | attribute naming the handler | call naming the handler |
| A validator that changes state | **doesn't compile** | not caught | not caught | not caught | not caught | not caught | not caught |
| A validator that starts work | **doesn't compile** | fails the task | fails the task | not checked | fails the task | rejects | rejects |
| A validator that panics or throws anything else | rejects | rejects | rejects | rejects | rejects | rejects | rejects |
| Input that can't be read | rejects if there is a validator, **else accepts and fails** | rejects | rejects | rejects | rejects | rejects | rejects |
| No handler of that name | rejects | rejects, after `main` had a chance to set one | rejects | as Go | rejects | rejects | rejects |
| A handler returns an error or throws a Temporal failure | fails the update | fails the update | same | same | same | same | same |
| A handler throws anything else | a panic fails the task | a panic fails the task | fails the task | fails the task | fails the task | fails the task | fails the task |
| A handler that waits starts before the next update's validator | **no** | yes | yes | yes | yes | yes | yes |
| Warns if `main` returns with handlers running | **no** | updates only | yes | yes | yes | yes | yes |
| Starting waits for | accepted, no choice | a required choice | a required choice | accepted, no other value | a required choice | a required choice | a required choice |
| A client timeout is | an RPC error | its own type | its own type | its own type | its own type | its own type | its own type |

### Per SDK

**Rust.**
- `#[update]` marks a plain function on `&mut self`, or an async one that reaches the state through its context. `#[update_validator(name)]` takes `&self`, a view with no commands, and `&Input`, and can't be async (`macros/src/workflow_definitions.rs#L397-L438`). Naming no update is a compile error (`#L230-L243`).
- A panic in a validator rejects (`workflow/src/runtime/instance.rs#L646-L658`). A panic in a handler fails the task (`sdk/src/workflow_future.rs#L442-L448`). Any error a handler returns fails the update, never the workflow (`workflow/src/runtime/instance.rs#L1033-L1053`).
- Without a validator, the input is first read after accepting (`#L616-L640`, `#L700`).
- Signals and updates are taken in one list, in order, before timers and activities (`sdk-core/src/worker/workflow/mod.rs#L1888-L1947`). A plain handler finishes in its turn. An async one only gets its place: its body starts after the whole list, before `main` (`workflow/src/runtime/mod.rs#L124-L140`, `sdk/src/workflow_future.rs#L451-L527`).
- If a task holds only updates and all are rejected, no workflow code runs apart from the validators. Otherwise a condition could let `main` go on in a task that then disappears (`sdk/src/workflow_future.rs#L244-L253`, `#L701-L715`).
- `all_handlers_finished()` counts signal and update handlers (`workflow/src/workflow_context.rs#L1945`).
- The client has `execute_update`, `start_update` and `get_update_handle` (`client/src/workflow_handle.rs#L938-L983`, `#L1106-L1127`). A rejection and a failure are both `WorkflowUpdateError::Failed` (`client/src/errors.rs#L179-L199`).

**Go.** `SetUpdateHandlerWithOptions` takes a `Validator` (`workflow/workflow.go#L761`). Each update is a coroutine that goes ahead of `main` (`internal/internal_workflow.go#L1278-L1292`). If `main` hasn't set any handler yet, updates wait until it does (`internal/internal_update.go#L324-L336`). Starting work in a validator panics, and that one panic isn't turned into a rejection (`#L372-L386`).

**Java.** `@UpdateValidatorMethod(updateName = "..")` sits on the workflow's interface, so clients see it. The parameters must match the update's, checked at registration (`common/metadata/POJOWorkflowInterfaceMetadata.java#L173-L205`). Validating and running happen on one workflow thread (`internal/sync/SyncWorkflow.java#L149-L200`).

**TypeScript.** `setHandler(def, fn, { validator })` (`workflow/src/workflow.ts#L1602`). Updates without a handler are kept, then rejected at the end of the task (`workflow/src/internals.ts#L1136-L1168`). An error type configured to fail the workflow does that from an update handler too, where Python fails only the update (`#L1113-L1118`, `#L1409-L1436`).

**Python.** `@handler.validator` (`workflow/_handlers.py#L397`). The input is read again after validating, so a validator that changes it has no effect (`worker/_workflow_instance.py#L779-L790`). TypeScript, .NET and Ruby do the same.

**.NET and Ruby.** As Python, but starting work in a validator raises an ordinary error, which rejects the update (`Worker/WorkflowInstance.cs#L471-L477`, `internal/worker/workflow_instance.rb#L257-L261`, `#L600-L612`).

They agree on the rest:

- **Replay never validates.** An accepted update is rebuilt from its event, so a stricter validator can ship without breaking open runs (feature `update/validation_replay`).
- **Handlers run before `main`** in each task. In Go and TypeScript a first task is the exception, since `main` sets the handlers.
- **Handlers interleave** only where they wait. None has a lock of its own.
- **`main` doesn't wait for handlers.** Code asks for it with a condition.
- **Starting a rejected update succeeds.** The failure comes from the handle's result.
- **The client makes an ID** if given none, and sends the call again until the update is accepted.

## Where the SDKs differ

| Question | Most | Rust |
|---|---|---|
| Can a validator change the state? | The documentation forbids it | The compiler does |
| Unreadable input, no validator | Rejected, so history stays clean | Accepted, then failed: two events |
| Two updates in one task, the first handler waits | The second validator sees what the first did before its wait | It doesn't |
| Handlers left running | A warning, which a handler can turn off | Silent |
| Stage for starting | The caller says | Always accepted |

The third row matters for a handler that sets a "busy" flag and then waits. In
Rust, a validator that checks the flag lets a second update in if both arrive in
one task. The flag has to be checked in the handler too.

## What this means here

### Server and simulator

- **State per update.** An accepted update has to survive with the run, as a pending activity does. A completed one is an ID and an event. An admitted one is in memory in Temporal. Queries here are kept the same way ([DESIGN.md](../DESIGN.md)).
- **Waiting clients.** An update has a client waiting on a workflow task, as a buffered query has. Unlike a query, it changes the run, and it outlives the client's call.
- **Nothing gets lost.** Temporal's rules for forgotten tasks and rebuilt updates come from a cache that drops runs. This server has no such cache, so they apply only when it restarts.
- **The reset to an earlier task** isn't needed by our own worker, which reads the whole history each time. Other SDKs need it from any server that drops tasks.
- **Timing decides the outcome** in three places a simulator can control: whether two updates share a task, whether an event arrives before a rejection, and whether the workflow closes between accepting and completing.

### The engine

- An `Accepted` event holds the request and its place, so rebuilding the run from history covers updates as it covers signals. The event comes after the task that ran the handler, so the engine has to look ahead for it, as Rust does (`sdk-core/src/worker/workflow/machines/workflow_machines.rs#L962-L977`).
- A handler that waited runs again from its start. Accepting has to happen once, before the first run. What a validator reads can't go in the handler's list of what it did, since replay has no validator.
- Rust's rule for a task with only rejections comes nearly free: `wait_until` sees only the state, which a rejected update didn't change.
- Our engine starts signal handlers one after another, each up to its first wait. That is the order most SDKs use for updates, and not Rust's.

### Blood

These were compiled with Blood 0.0.26, with empty `update` and `validator`
markers added and without the derive, which refuses them today. None was run.

```blood
pub service Cart {
    @temporal.validator fn check_add(item: str) fails { CartError };
    @temporal.update    fn add(item: str) -> u64 fails { temporal.Suspend, temporal.Failure, CartError };
}
```

| A validator that | Result |
|---|---|
| waits, or starts an activity or timer, with `?` | refused: `temporal.Suspend` isn't in its `fails` row |
| does so and catches everything | **compiles** |
| calls `state.update` | **compiles**: the layer holds the state and `temporal.Workflow` for all its operations |
| takes `s: CartState` and changes it | refused: `cannot_mutate_immutable_borrow` |
| starts work, in a layer without `needs { temporal.Workflow }` | refused, caught or not |

- **Failure rows fit well.** A validator's row says what it can reject with, and an update's says what it can fail with. An update without `temporal.Suspend` is Rust's plain handler. A client function could list both rows, which no SDK offers. On the wire they still arrive as one kind of failure.
- **Reading isn't enforced yet.** Today a validator is as free as a query, whose changes are caught at run time. Passing the state to each operation, one of the open proposals for the engine, would make it a compile error: `mut s: S` for an update, `s: S` for its validator. Without that, only the engine can catch it. For a validator that starts work, Go, Java and Python fail the task, .NET and Ruby reject the update.
- **`needs` can't help.** It belongs to a layer, not to one operation, so a validator can't be denied what the handlers need.
- **The derive can pair them.** It sees both signatures, so it can refuse a validator without an update or with another input, as Rust and Java do. An attribute argument such as `@temporal.validator(of: "add")` compiles.
- **A validator in the service is visible to clients**, as in Java. In Rust it is part of the implementation. A service with an operation nobody can call remotely is new here.
- **Names.** The handle has one function per operation. An update has two forms, waiting for the result or only for acceptance, and `result` is taken.
- **State from the input** matters more with updates. One can come in the first task, before `main` has run, and its validator sees only the defaults.
