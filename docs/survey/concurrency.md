# Survey: how a workflow should do several things at once

A workflow can start several activities and timers and wait for the first.
It can't yet do two other things:

- **Branches:** run several sequences of steps side by side, such as "for
  each order, charge it, then ship it, all at once".
- **Handlers:** react to a signal or update by changing the workflow's state
  while the main function waits.

This compares how other SDKs do both with what Blood allows. Nothing
described here is built. All of it except updates, and the derive that would
write a handler's wiring, has run in a prototype.

## Summary

Recommended: branches are plain closures, and handlers share the workflow's
state through `temporal.State`.

```blood
let receipts = temporal.all(orders) { order =>
    let _ = Shop.execute_charge(order, options())?
    Shop.execute_ship(order, options())?
}?

let (paid, packed) = temporal.both({ => pay(order)? }, { => pack(order)? })?
```

```blood
/// Runs when an "item" signal arrives, while `close_tab` waits.
fn item(tab: temporal.State<Tab>, name: str) needs { temporal.Workflow } fails { temporal.Suspend } {
    let price = Shop.execute_price(name, options()) catch { temporal.Failure { .. } => return, _ => ? }
    tab.update { mut t => t.owed += price; t.items += 1 }
}

fn close_tab(tab: temporal.State<Tab>, want: u64) -> u64 needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure } {
    tab.wait_until { t => t.items >= want }?
    tab.read { t => t.owed }
}
```

A handler can wait, as this one does. Branches can be nested, can fail with
their own typed failures, and can run while handlers do.

One thing is refused: a branch can't use the workflow's state. It takes what
it needs and returns a result.

## How other SDKs do it

Every one of them pauses a branch at a wait and resumes it later. Branches
take turns in a fixed order, one at a time, so they can share state.

| SDK | A branch is | What pauses it |
|---|---|---|
| Rust | a future, in `join!`, `join_all` or `select!`, [polled in the order written](https://github.com/temporalio/sdk-rust/blob/v1.4.0/crates/workflow/src/workflows.rs) | the compiler's state machine |
| Go | a coroutine, `workflow.Go` | [a goroutine that waits for its turn](https://github.com/temporalio/sdk-go/blob/v1.53.0/internal/internal_workflow.go) |
| Java | `Async.function` | [a thread that waits for its turn](https://github.com/temporalio/sdk-java/blob/v1.42.0/temporal-sdk/src/main/java/io/temporal/internal/sync/WorkflowThreadContext.java) |
| Python | an asyncio task | [the SDK's own event loop](https://github.com/temporalio/sdk-python/blob/1.38.0/temporalio/worker/_workflow_instance.py) |
| .NET | a `Task` | [the SDK's own task scheduler](https://github.com/temporalio/sdk-dotnet/blob/1.23.0/src/Temporalio/Worker/WorkflowInstance.cs) |
| Ruby | a fiber | [the SDK's own fiber scheduler](https://github.com/temporalio/sdk-ruby/blob/v1.9.0/temporalio/lib/temporalio/internal/worker/workflow_instance/scheduler.rb) |

Handlers work the same way: each is one more thing that takes turns.

The Rust SDK is the closest to Blood. A handler and the main function share
the workflow's struct, and reach it only
[inside a closure](https://github.com/temporalio/sdk-rust/blob/v1.4.0/crates/workflow/src/workflow_context.rs),
`ctx.state(|s| ..)` and `ctx.state_mut(|s| ..)`, so that nothing holds it
across a wait. `State` copies that.

### Engines that can't pause either

Some workflow engines stop a function by unwinding it, then run it again from
its start, as ours does. They have met the same problems.

- **Infinitic** is the closest. Several methods of a workflow share its
  state. It saves
  [a copy of the state when each wait ends](https://github.com/infiniticio/infinitic/blob/707eceab27e93cf97b600c9b8a26a5663adeaf60/infinitic-workflow-engine/src/main/kotlin/io/infinitic/workflows/engine/helpers/CommandTerminated.kt#L100),
  and [puts it back at that wait](https://github.com/infiniticio/infinitic/blob/707eceab27e93cf97b600c9b8a26a5663adeaf60/infinitic-workflow-task/src/main/kotlin/io/infinitic/workflows/workflowTask/WorkflowDispatcherImpl.kt#L211)
  when the method runs again. Our copies do the same job for each access.
- **Durable Task for Java** moves through history
  [inside the wait](https://github.com/microsoft/durabletask-java/blob/709d288b14a928a6dadb41d08348a3f7962f855b/client/src/main/java/com/microsoft/durabletask/TaskOrchestrationExecutor.java#L2250-L2275),
  and unwinds only when history runs out. Our handlers run at that point.
- **AWS durable functions** identify a step
  [by its path](https://github.com/aws/aws-durable-execution-sdk-python/blob/f850356472b6f81b0e132a89361808dc9a87d1e8/packages/aws-durable-execution-sdk-python/src/aws_durable_execution_sdk_python/identifier.py#L29),
  such as branch 2 of step 3, so that branches can't shift each other's
  numbers. Our groups do too.
- **Restate** avoids shared changes: in a workflow, only
  [`run` may write state](https://github.com/restatedev/documentation/blob/de0378c9d7e6499cde94ac743f460161900b1e4c/docs/develop/java/workflows.mdx#L61).
  Temporal's handlers do more than that.

Their bugs are worth testing for here:

- [Cleanup that runs at every wait](https://github.com/aws/aws-durable-execution-sdk-java/issues/645),
  because unwinding runs it. Our engine fails the workflow task if a `defer`
  does this.
- [A race with a different winner on replay](https://github.com/aws/aws-durable-execution-sdk-java/issues/900).
- [A waiter that lost its race and still takes the next message](https://github.com/microsoft/durabletask-java/issues/187).

## What Blood allows

Checked with Blood 0.0.26.

- **Nothing can pause a function in a native build.** `fork` under
  `Tasks.Deterministic` runs each task to its end before the next. Fibers
  exist only in the VM, for tests.
- **Threads are out of reach.** Workflow code is pure, which is what stops it
  from reading a clock. Pure code can't provide `PoolTasks`.
- **A helper can't catch what a closure it was given raises.** It can pass it
  on, and run code on the way out with `errdefer`. So `temporal.all` can't
  move on to the next branch after one stops.
- **`fork` doesn't help.** A callback's failures can't leave it, and its body
  can raise only one type.
- **A layer can't be generic.** Handlers have to be a service, with a layer
  for each workflow.

## How it works without pausing

Our engine already runs a workflow again from its start for each workflow
task, and history says which task saw each result.

### Branches

`all` runs each branch straight through, from the task the group started in.
If a branch stops early, because it waits or fails, `errdefer` tells the
engine how far it got and what it had issued. The workflow then runs again.
This time the engine skips that branch, issues its commands in its place, and
goes on to the next one. When every branch is accounted for, the group waits,
returns, or raises the first failure in item order. To raise it, that branch
runs once more with the results it had.

Branches are identified by their place in the workflow, not by a count, so
nested groups are the same in every pass.

### Handlers

A handler only has to run while the main function waits, and then the engine
is in control. As the engine moves the main function from one workflow task
to the next, it runs the handlers of each task on the way.

A handler that waits stops there. When it can go on, it runs again from its
start. The engine has a log of what it did, so it gets the same timers,
activities and times. The state would differ, because others have changed it
since. So `State` keeps a copy from before each access by a handler, and
gives it that copy when it runs again. Its changes are not applied twice.

Within a workflow task, handlers go first, in the order their signals came,
and then the main function or its branches.

### What was tested

- Four workflows with branches (different lengths, typed failures, nested,
  two different sequences), over 300 seeds each of crashes, outages and lost
  answers.
- A workflow with two kinds of handler, one of which waits twice, and three
  branches, over 150 random orders of signals, tasks, timers and activities.
  After each workflow task, the workflow has to replay, and its account of
  the past must not change.
- With the state copies turned off, the handler test fails.
- Every existing everyday test passes.

Not tested: the order of commands against the Rust SDK's histories, updates,
`all` inside a handler, and handlers under `simulate`, which has no signals.

### What it costs

- **Branches that wait cost a pass each.** A workflow with 20 branches of two
  activities took 77 ms from start to end, and 10 took 14 ms. Time grows with
  about the cube of the number of branches. Hundreds of branches need a
  better way, such as remembering between workflow tasks which branches wait.
  One activity for each item needs no branches: `start_` and `wait_` are
  enough.
- **A handler that waits is run again** each time it can go on, and keeps a
  copy of the state for each access. One that waits many times costs about
  the square of its waits. That hasn't been measured.
- **`wait_until` in a handler adds to its log** at every workflow task it
  waits through.

## Other options

- **A derive that makes a helper function a branch.** It works, in one pass,
  because a derive knows which failures to catch. But every branch has to be
  a named function with generated `start_` and `wait_` functions.
- **Branches and handlers that share nothing.** Simpler, but a workflow that
  reacts to signals would have to be written as a loop. That isn't how any
  Temporal SDK works.
- **Wait for native fibers in Blood.** They would match the other SDKs
  exactly. There is no date for them. The functions above could keep their
  form if they come.
- **Threads that take turns**, as in Java. Workflow code would no longer be
  pure, and the compiler could no longer refuse a workflow that reads a clock.

## Decisions

1. **What happens to the others when one branch fails?** Pick: wait for all,
   then raise the first failure in item order. Against: Python's `gather`
   raises at once. Stopping the others needs cancellation.
2. **May a branch use the workflow's state?** Pick: no, and the workflow task
   fails with a message that says what to do. One branch runs far ahead of
   the next, so it would see changes too early. Against: the other SDKs allow
   it, and the compiler can't refuse it. A list that branches push to from
   outside has the same problem and isn't detected.
3. **How is a workflow with handlers declared?** Decided: a service and a
   layer. See [DEFINITIONS.md](../DEFINITIONS.md#with-handlers).
4. **What happens to handlers still running when the main function returns?**
   Pick: they are dropped, with a `wait_for_handlers()` for workflows that
   care, like Rust's `all_handlers_finished`.

## With cancellation

[cancellation.md](cancellation.md) has the design. Cancellation needs a scope
to follow the code that entered it. Closures and handlers can each enter one with `provide`. Canceling one
branch from another needs more: the engine learns of it after that branch has
run, and would have to run the workflow again with that known.

## Before building

- **`defer` in a branch or handler** runs each time it stops to wait. The
  engine refuses a command from one in a main function. Branches and handlers
  need the same check.
- **Racing branches** aren't prototyped. The winner has to come from the
  order in history, and a branch that lost must not take later signals.

## Building it

1. Record branches and handlers from the Rust SDK on Temporal's server, to
   settle the order of commands.
2. Branches: `all` and `both`.
3. Handlers: `State`, signals, and `wait_until`.
4. The derives for a workflow with handlers.
5. Signals in `simulate`, so that handlers meet its faults.
6. Make many branches cheap.
7. Updates, which are handlers that also validate and answer.
