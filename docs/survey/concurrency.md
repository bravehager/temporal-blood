# Survey: how a workflow does several things at once

A workflow can need two kinds of concurrency:

- **Branches:** several sequences of steps side by side, such as "for each
  order, charge it, then ship it, all at once".
- **Handlers:** a signal or update changes the workflow's state while the
  main function waits.

This compares how other SDKs do both, and gives the reasons for our choices.
[DEFINITIONS.md](../DEFINITIONS.md) describes how to use them, and
[DESIGN.md](../DESIGN.md) how they work.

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
across a wait. Our `State` follows that.

### Engines that can't pause either

Some workflow engines stop a function by unwinding it, then run it again from
its start, as ours does. They have met the same problems.

- **Infinitic** is the closest. Several methods of a workflow share its
  state. It saves
  [a copy of the state when each wait ends](https://github.com/infiniticio/infinitic/blob/707eceab27e93cf97b600c9b8a26a5663adeaf60/infinitic-workflow-engine/src/main/kotlin/io/infinitic/workflows/engine/helpers/CommandTerminated.kt#L100),
  and [puts it back at that wait](https://github.com/infiniticio/infinitic/blob/707eceab27e93cf97b600c9b8a26a5663adeaf60/infinitic-workflow-task/src/main/kotlin/io/infinitic/workflows/workflowTask/WorkflowDispatcherImpl.kt#L211)
  when the method runs again.
- **Durable Task for Java** moves through history
  [inside the wait](https://github.com/microsoft/durabletask-java/blob/709d288b14a928a6dadb41d08348a3f7962f855b/client/src/main/java/com/microsoft/durabletask/TaskOrchestrationExecutor.java#L2250-L2275),
  and unwinds only when history runs out. Our handlers run at that point too.
- **AWS durable functions** identify a step
  [by its path](https://github.com/aws/aws-durable-execution-sdk-python/blob/f850356472b6f81b0e132a89361808dc9a87d1e8/packages/aws-durable-execution-sdk-python/src/aws_durable_execution_sdk_python/identifier.py#L29),
  such as branch 2 of step 3, so that branches can't shift each other's
  numbers. Our groups do too.
- **Restate** avoids shared changes: in a workflow, only
  [`run` may write state](https://github.com/restatedev/documentation/blob/de0378c9d7e6499cde94ac743f460161900b1e4c/docs/develop/java/workflows.mdx#L61).
  Temporal's handlers do more than that.

Their bugs are worth testing for here:

- [Cleanup that runs at every wait](https://github.com/aws/aws-durable-execution-sdk-java/issues/645),
  because unwinding runs it. Our engine refuses commands from code that is
  only on its way out.
- [A race with a different winner on replay](https://github.com/aws/aws-durable-execution-sdk-java/issues/900).
- [A waiter that lost its race and still takes the next message](https://github.com/microsoft/durabletask-java/issues/187).

## What Blood allows

Checked with Blood 0.0.28.

- **Nothing can pause a function in a native build.** `fork` under
  `Tasks.Deterministic` runs each task to its end before the next. Fibers
  exist only in the VM, for tests.
- **Threads are out of reach.** Workflow code is pure, which is what stops it
  from reading a clock. Pure code can't provide `PoolTasks`.
- **A helper can't catch what a closure it was given raises.** But a `defer`
  in the helper runs however the closure leaves, and it can call the next
  closure. That is enough for `temporal.all` to go on to the next branch, and to
  run one again. But the failure still goes up in the end, so the code around
  the group has to run again too.
- **`fork` doesn't help.** A callback's failures can't leave it, and its body
  can raise only one type.
- **A layer can't be generic.** Handlers have to be a service, with a layer
  for each workflow.

## Other options

- **A derive that makes a helper function a branch.** It works, because a
  derive knows which failures to catch. But every branch has to be a named
  function with generated `start_` and `wait_` functions.
- **Branches and handlers that share nothing.** Simpler, but a workflow that
  reacts to signals would have to be written as a loop. That isn't how any
  Temporal SDK works.
- **Native fibers in Blood.** They would match the other SDKs exactly, but
  there is no date for them. `temporal.all` and `State` could keep their form
  if they come.
- **Threads that take turns**, as in Java. Workflow code would no longer be
  pure, and the compiler could no longer refuse a workflow that reads a clock.

## Decisions

1. **When one branch fails, the rest still finish**, and then the first
   failure in item order is raised. Python's `gather` raises at once. Stopping
   the others needs [cancellation](cancellation.md).
2. **A branch can use the workflow's state and receive signals**, as in the
   other SDKs. For that, branches take turns in the order of time, and each runs
   again from its start after a wait. A variable outside of the branches is no
   way to share: what a branch did to it isn't undone when it runs again. The
   compiler can't refuse that.
3. **A workflow with handlers is a service and a layer.**
   [handlers.md](handlers.md) has the reasons.
4. **Handlers still running when the main function returns are dropped**, as
   in the other SDKs. A workflow that cares has to wait for them.
5. **There is no race between branches.** The winner would have to come from
   the order in history, and a branch that lost must not take later signals.
