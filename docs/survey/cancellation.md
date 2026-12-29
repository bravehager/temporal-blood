# Survey: what canceling a workflow does

What Temporal's server and SDKs do when a workflow, activity or timer is
canceled, and why cancellation works the way
[DEFINITIONS.md](../DEFINITIONS.md#cancellation) describes. Checked against
source at the releases below on 2026-12-28. Our server does
what [the server table](#what-the-server-does) says, checked against a real
one.

| Source | Release | Links below are relative to |
|---|---|---|
| Rust SDK | v1.4.0 | `https://github.com/temporalio/sdk-rust/blob/v1.4.0/crates/` |
| Go SDK | v1.53.0 | `https://github.com/temporalio/sdk-go/blob/v1.53.0/` |
| Java SDK | v1.42.0 | `https://github.com/temporalio/sdk-java/blob/v1.42.0/temporal-sdk/src/main/java/io/temporal/` |
| TypeScript SDK | v1.28.0 | `https://github.com/temporalio/sdk-typescript/blob/v1.28.0/packages/` |
| Python SDK | 1.38.0 | `https://github.com/temporalio/sdk-python/blob/1.38.0/temporalio/` |
| .NET SDK | 1.23.0 | `https://github.com/temporalio/sdk-dotnet/blob/1.23.0/src/Temporalio/` |
| Ruby SDK | v1.9.0 | `https://github.com/temporalio/sdk-ruby/blob/v1.9.0/temporalio/lib/temporalio/` |
| effect-temporal (community) | v0.6.1 | `https://github.com/TeamSpringbird/effect-temporal/blob/v0.6.1/` |
| Temporal server | v1.33.0 | `https://github.com/temporalio/temporal/blob/v1.33.0/service/history/` |

## At a glance

| | Rust | Go | Java | TypeScript | Python | .NET | Ruby |
|---|---|---|---|---|---|---|---|
| Part of the work is canceled by | token | context | scope | scope | asyncio task | token | token |
| A canceled sleep | **returns `Cancelled`** | returns an error | throws | throws | raises | throws | raises |
| A canceled activity | error | error | throws | throws | raises | throws | raises |
| A canceled wait for a condition | error | error | throws | throws | raises | throws | raises |
| A signal receive | through a condition | **not canceled** | through a condition | through a condition | through a condition | through a condition | through a condition |
| Work started after the cancel | canceled at once | canceled at once | throws at once | throws at once | **runs** | throws at once | raises at once |
| Cleanup runs in | a new token | a disconnected context | a detached scope | a non-cancellable scope | ordinary code | another token | a new or shielded token |
| A waiting signal handler, when the client cancels | gets it, and has to handle it | no handlers | **isn't canceled** | gets it, and an error closes the workflow | **isn't canceled** | as TypeScript | as TypeScript |
| Waits for a canceled activity by default | no | no | no | no | no | no | no |
| Closes as Canceled if the error is a cancellation and | the client asked, or the code says so | nothing else | the client asked | the client asked | the client asked | the client asked | the client asked |

## Per SDK

**Rust.**
- `WorkflowCancellationToken` has `new()` (detached), `child_token()`, `cancel()`, `is_cancelled()`, `reason()` and an awaitable `cancelled()` (`workflow/src/cancellation.rs#L47-L98`). Canceling goes down to children, never up.
- Timers, activities and conditions take an optional token, and use the workflow's own if given none (`workflow/src/workflow_context.rs#L1250-L1266`, `#L1313-L1339`).
- A timer returns `TimerResult`, `Cancelled` or `Fired` (`workflow/src/runtime/model.rs#L56-L61`). A workflow that ignores it wakes at once when canceled and carries on. The SDK's own test ends as Completed (`workflow/src/runtime/instance.rs#L1268-L1314`).
- An activity gives `ActivityExecutionError::Cancelled` (`common-wasm/src/error.rs#L1133-L1143`). `wait_condition` gives `WorkflowCancellationError`, but looks at the condition first (`workflow/src/workflow_context.rs#L2909-L2950`).
- A failure closes the workflow as Canceled if the workflow's token was canceled and the failure is a cancellation (`workflow/src/runtime/instance.rs#L868-L876`). `WorkflowTermination::Cancelled` closes it as Canceled whether or not anyone asked, and `?` on a `WorkflowCancellationError` makes one (`workflow/src/runtime/model.rs#L197-L248`).
- `ActivityCancellationType` is `TryCancel` (default), `WaitCancellationCompleted` or `Abandon` (`workflow/src/workflow_context/options.rs#L54-L62`).
- A timer or activity canceled in the task that started it sends no command at all (`sdk-core/src/worker/workflow/machines/timer_state_machine.rs#L35`, `sdk-core/src/worker/workflow/machines/activity_state_machine.rs#L218-L219`).
- Within one workflow task, signals are delivered first, then cancellation, timers and activities in history order (`sdk-core/src/worker/workflow/mod.rs#L1905-L1947`).
- An activity asks `ctx.is_cancelled()` or awaits `ctx.cancelled()` (`sdk/src/activities.rs#L301-L307`), and reports it with `ActivityError::cancelled()` (`common-wasm/src/activity_definition.rs#L63-L69`). The worker learns from the reply to a heartbeat, or from `NotFound` (`sdk-core/src/worker/activities/activity_heartbeat_manager.rs#L163-L206`).

**Go.**
- `workflow.WithCancel` makes a child context, `NewDisconnectedContext` one for cleanup (`internal/context.go#L89`, `#L144`).
- `Sleep` returns a `*CanceledError` (`internal/workflow.go#L1844-L1862`). `Await` does too, after trying its condition (`#L779-L794`).
- `Channel.Receive` ignores cancellation (`internal/internal_workflow.go#L835-L875`). Code selects on `ctx.Done()` beside it.
- Any `CanceledError` closes the workflow as Canceled, whether or not anyone asked (`internal/internal_task_handlers.go#L1966-L1973`).
- Children were once canceled in map order, which isn't deterministic. The fix needed a flag recorded in history (`internal/context.go#L322`).

**Java.**
- `CancellationScope` and `newDetachedCancellationScope` run a block (`workflow/CancellationScope.java`). `Promise.get()` ignores the surrounding scope, `cancellableGet()` doesn't (`workflow/Promise.java#L47-L60`).
- Calling an activity in a canceled scope throws `CanceledFailure` (`internal/sync/SyncWorkflowContext.java#L782`).
- Closes as Canceled if the client asked and a `CanceledFailure` is anywhere in the chain of causes (`internal/sync/WorkflowExecutionHandler.java#L205-L222`).

**TypeScript.**
- `CancellationScope.cancellable`, `.nonCancellable` and `.withTimeout` run a function in a scope (`workflow/src/cancellation-scope.ts#L235-L245`). Everything the function starts belongs to the scope.
- A sleep or activity in a canceled scope throws at once (`workflow/src/workflow.ts#L148`, `#L233`).
- Closes as Canceled if the client asked and the error is a cancellation (`workflow/src/internals.ts#L1410`).

**Python.**
- A request cancels the workflow's asyncio task once (`worker/_workflow_instance.py#L707-L719`). Code that catches `CancelledError` can go on to start activities, with no shield.
- Closes as Canceled if the client ever asked and the error is a cancellation, even one that came later from something else. The source calls this a limitation: "cancellation is a state not an event" (`worker/_workflow_instance.py#L2950-L2963`).
- Cancels a running activity's own task or thread (`activity.py`).

**.NET.** Every wait takes a `CancellationToken`, by default `Workflow.CancellationToken` (`Workflows/Workflow.cs#L38`). A delay with a canceled token never starts a timer (`Worker/WorkflowInstance.cs#L2342-L2350`). Closes as Canceled if the token was canceled and the error is a cancellation (`#L1223-L1233`).

**Ruby.** `Cancellation` tokens have parents and a `shield` block (`cancellation.rb#L18`, `#L94`). Every wait takes one, by default the workflow's (`workflow.rb#L399`). The closing rule is .NET's (`internal/worker/workflow_instance.rb#L678`).

**effect-temporal.**
- Built on TypeScript's SDK. Cancellation is Effect interruption, which isn't an error: finalizers and `withCompensation` steps run, and the activities they call aren't canceled ([guide](https://github.com/TeamSpringbird/effect-temporal/blob/v0.6.1/docs/guide/cancellation.md)).
- The whole run is one non-cancellable scope with a scope for each call, because Temporal's nested scopes don't follow Effect's fibers ([how it works](https://github.com/TeamSpringbird/effect-temporal/blob/v0.6.1/docs/reference/how-it-works.md)).
- Losing a race or a timeout cancels the activity on the server.
- A canceled run waits up to 30 seconds for its canceled calls before it closes (`src/engine-sandbox.ts#L576`, `#L928-L940`).

## Where the SDKs differ

- **Is a canceled sleep an error?** In six of seven, yes. In Rust it is a value, so forgetting it changes how a workflow closes.
- **Does cancellation last?** In Python it is raised once. Elsewhere a canceled scope stays canceled, so cleanup needs its own.
- **Must someone have asked?** Go never checks. Rust checks for failures but lets code close as Canceled. The others always check.
- **Can a receive be canceled?** Not in Go.
- **Does it reach signal handlers?** Not in Java or Python.

They agree that an activity isn't waited for by default, that cancel
requests never stop a workflow by force, and that an activity has to
heartbeat to find out.

## What the server does

| When | What happens | Source |
|---|---|---|
| A client asks | `WorkflowExecutionCancelRequested` is written with the reason, and a workflow task is scheduled if none is waiting | `api/requestcancelworkflow/api.go#L82-L86` |
| A client asks again | Success, nothing written. The first reason stays, whatever the request ID | `#L73-L80` |
| The workflow has closed | Success, nothing written | `#L46-L53` |
| A workflow task is running | The event is buffered. If the task tries to close the workflow, it fails with `UnhandledCommand` and the workflow runs again, seeing the request | `historybuilder/event_store.go#L303-L366`, `api/respondworkflowtaskcompleted/workflow_task_completed_handler.go#L1061-L1066` |
| The workflow closes as Canceled | `WorkflowExecutionCanceled`, with details. The server doesn't check that anyone asked | `#L1061-L1089` |
| `CancelTimer`, timer running | `TimerCanceled` | `workflow/mutable_state_impl.go#L5696-L5739` |
| `CancelTimer`, `TimerFired` buffered | The buffered event is removed, and `TimerCanceled` written instead | `#L5709-L5723` |
| `CancelTimer`, `TimerFired` in history, or no such timer | The task fails with `BadCancelTimerAttributes` | `workflow_task_completed_handler.go#L1052` |
| `RequestCancelActivityTask`, waiting for a worker or between retries | `ActivityTaskCancelRequested`, then `ActivityTaskCanceled` at once, with details `ACTIVITY_ID_NOT_STARTED`, and a new workflow task | `#L812-L827` |
| The same, activity running | `ActivityTaskCancelRequested`. The activity goes on until it finds out | `#L790-L875` |
| The same, its end buffered | `ActivityTaskCancelRequested`, and nothing else | `workflow/mutable_state_impl.go#L4842-L4885` |
| The same, twice while it runs, or no such activity | The task fails with `BadRequestCancelActivityAttributes` | `workflow_task_completed_handler.go#L809` |
| The activity heartbeats | The reply has `cancel_requested`. After the workflow closes, `NotFound` | `api/recordactivitytaskheartbeat/api.go#L77-L98` |
| The activity reports it was canceled | `ActivityTaskCanceled` with its details. Refused if nobody asked | `api/respondactivitytaskcanceled/api.go#L88-L89`, `consts/const.go#L49` |
| It completes anyway | `ActivityTaskCompleted`, as usual | |
| It fails or times out after the request | Not retried. `retry_state` is `CANCEL_REQUESTED` | `workflow/mutable_state_impl.go#L7003-L7004` |

The server can also push cancellations to workers without a heartbeat, but
that is off by default
([`enableCancelActivityWorkerCommand`](https://github.com/temporalio/temporal/blob/v1.33.0/common/dynamicconfig/constants.go#L228-L232)).

## What we chose

Cancellation is a failure of its own, `temporal.Canceled`, raised wherever a
workflow waits. Work is grouped in scopes, which code enters with `provide`.
This is closest to Java and TypeScript.

- **Why not a `temporal.Failure`?** That is what Java, TypeScript, .NET and
  Ruby do: one kind of error, told apart by a check. Then code that falls back
  when an activity fails also catches a cancellation, and the compiler can't
  say so. A canceled workflow here would carry on with "no label":

  ```blood
  Shop.execute_ship(order, quick()) catch { temporal.Failure { .. } => "no label", _ => ? }
  ```

  The price is one more entry in the `fails` row of every workflow that waits.
- **Why not Rust's tokens?** There an operation takes a token, and a canceled
  timer returns a value. A workflow that ignores the value closes as Completed
  though it was canceled, and Blood doesn't warn about a dropped value. A
  workflow ported from Rust that relies on this closes differently here.
- **Why does it last?** In Python it is raised once, and cleanup needs no
  shield. "Once" has no clear meaning when several branches wait. The price is
  that cleanup outside `temporal.Workflow.Detached` compiles and never runs.
- **Why can a receive be canceled?** Go's can't, but Go code selects on the
  context beside it. Ours has no such select, and in the other SDKs waiting
  for a signal is waiting for a condition, which is canceled.
- **Why must a client have asked?** Five SDKs require it. Otherwise a workflow
  that cancels part of its own work, and lets that through, would look as if
  someone had canceled it.

An operation that finished before the cancel keeps its result.

## Activities

How a running activity finds out, and what it does to stop:

| | Finds out by | Stops by |
|---|---|---|
| Rust | `ctx.is_cancelled()` or awaiting `ctx.cancelled()` (`sdk/src/activities.rs#L301-L307`) | returning `ActivityError::cancelled()` |
| Go | its context's `Done()` (`internal/internal_task_handlers.go#L2367-L2376`) | returning the context's error, or a `CanceledError` with details |
| Java | `heartbeat` throws, or a cancellation token (`internal/activity/HeartbeatContextImpl.java#L192-L214`) | letting `ActivityCanceledException` through |
| Python | `CancelledError` raised in its task or thread, or `is_cancelled()` (`activity.py#L374`) | letting it through |
| .NET | `ActivityExecutionContext.Current.CancellationToken` (`Activities/ActivityExecutionContext.cs#L114`) | letting `OperationCanceledException` through |

All learn of it from heartbeats, keep sending them afterwards, and let the
activity complete instead. In Rust, a heartbeat that gets `NotFound` cancels
the activity as well, and its answer isn't sent
(`sdk-core/src/worker/activities.rs#L398-L399`, `#L704-L708`).

We do what Rust does, with `Activity.is_canceled()` and `temporal.Canceled`. We
send the answer after a `NotFound` too, which the server drops.

- **Why not raise it from `heartbeat`, as Java does?** Then every activity with
  heartbeats lists `temporal.Canceled`, also one that never means to stop.
- **Why not cancel the activity's Blood task, as Python does?** Its calls would
  fail in the middle with errors of their own, and its cleanup would be cut
  short too.
- **Why no token, as in .NET?** A Blood `CancelToken` can't outlive the
  function that holds its source, so `Activity` can't hand one out.
- **What if nobody asked?** Go reports an ordinary failure
  (`internal/internal_task_pollers.go#L2221-L2225`). Rust sends the report, the
  server refuses it, and the attempt times out. We do as Go does, so that the
  retry doesn't have to wait.

## Handlers

A workflow's handlers for signals and updates can wait, so one may be waiting
when the client cancels. The SDKs disagree on what happens then:

- In TypeScript, .NET and Ruby the handler's wait is canceled, and its error
  is treated like the main function's: it closes the workflow as Canceled,
  even if the main function is still cleaning up
  (`workflow/src/internals.ts#L1237`, `Worker/WorkflowInstance.cs#L1165`,
  `internal/worker/workflow_instance.rb#L438`).
- In Rust the wait is canceled too, but a signal handler returns nothing
  (`workflow/src/runtime/entry.rs#L163-L174`). It has to handle the
  cancellation, and when it ends the workflow goes on. An update handler can
  return the error, which fails the update
  (`workflow/src/runtime/instance.rs#L1049`).
- In Java and Python only the main function is canceled. Java cancels the
  main thread's scope, which isn't the handlers'
  (`internal/sync/DeterministicRunnerImpl.java#L271`, `#L500`), and Python the
  main task (`worker/_workflow_instance.py#L715`).

We do what Rust does. A waiting handler gets `temporal.Canceled`, and a signal
handler can't let it through, which the compiler checks. So a handler can't
close the workflow, and a refund in the main function always gets to finish. A
handler that is still cleaning up when the main function returns is dropped,
like any handler, unless the workflow waits for its handlers.

A handler for a signal that arrives after the cancel starts in a canceled
scope, so its first wait raises.

## Branches

[concurrency.md](concurrency.md) describes branches, which run several
sequences of steps side by side. Canceling the workflow reaches each branch
at its own wait, and the others can go on cleaning up meanwhile.

A branch can't cancel another. Our engine runs one branch as far as it gets
before it starts the next, so it would learn of the cancel after the other
branch had run. The other SDKs allow it, because their branches take turns.

The scope comes from `provide`, not from a current scope kept in the engine.
A kept one would be shared by branches that take turns. effect-temporal met
this with TypeScript's scopes and Effect's fibers.

## Forms that don't work

- **Blood's own `scope`, `race` and `with_timeout`.** They need real tasks and
  real time, and a workflow has neither.
- **A `shielded { .. }` helper**, as in TypeScript. It compiles and doesn't
  shield: a closure uses the `Workflow` in scope where it is written, so a
  `provide` inside the helper doesn't reach it.
