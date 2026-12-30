# Bugs found in Temporal

Bugs in Temporal's own server that we found while building ours, each confirmed on a real server. Our server copies them, because it does what Temporal does, unless noted.

## An update that a reset carried over never ends

Seen on v1.33.0. On 2026-12-29, Temporal's main branch had the same code. Not reported yet.

If a run closes before a worker takes such an update, and the server then restarts, a client that asks for the update waits 20 seconds and is told `Admitted`, with no outcome, every time. A client that waits for the result keeps asking until its own timeout, if it has one. Before the restart the answer was right: `NotFound`, "workflow update was aborted by closing workflow".

To see it, with `temporal server start-dev --db-filename temporal.db`:

1. Run a workflow, complete update `u1` in it, and stop the worker.
2. Reset the workflow to its first workflow task. The new run's history gets `WorkflowExecutionUpdateAdmitted` for `u1`.
3. Terminate the new run. Asking for `u1` fails with `NotFound`.
4. Restart the server and ask for `u1` again.

```
before the restart: workflow update was aborted by closing workflow, after 0.0 s
after the restart:  Admitted, no outcome, after 20.0 s
again:              Admitted, no outcome, after 20.0 s
```

**Cause.** When Temporal loads a run, `NewRegistry` (`service/history/workflow/update/registry.go`) rebuilds its updates from the stored state. If the run has closed, it aborts those that were accepted, but not those that were only admitted. Such an update then waits for a workflow task that never comes. Aborting it too, with `AbortReasonWorkflowCompleted`, should fix it. We haven't tried that.

**How we found it.** In the simulation of our server, a client was still asking after 20,000 steps. Now the simulated client gives up in this case (`Sim.change_went` in `tests/sim.blood`).

## A retry of a cron run forgets the last result

Seen on v1.33.0. Not reported yet.

A run with a cron schedule is told the result of the last run that completed (`last_completion_result`). If a run fails and its retry policy gives it another attempt, that attempt isn't told, and neither are the runs after it, until one completes again. If a run times out and is retried, or fails without a retry, the result is kept.

To see it, start a workflow with the cron schedule `@every 2s` and a retry policy of two attempts. Complete the first run with `1`, and fail the next two:

```
run  initiator     last result  ends
1    CronSchedule  none         completes with 1
2    CronSchedule  1            fails
3    Retry         none         fails
4    CronSchedule  none
```

**Cause.** `handleRetry` (`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go`) gives the new run no last result, and `handleCron` later copies that from the run's start event. The same step for a run that timed out, in `timer_queue_active_task_executor.go`, passes the result on.

**How we found it.** The test "a cron schedule's runs are what they should be on a real server" (`tests/cron_tests.blood`) shows both.

## A request to cancel breaks a schedule

Seen on v1.33.0. Not reported yet.

A schedule is a workflow, `temporal-sys-scheduler:` and the schedule's ID, in the client's own namespace. If a client asks to cancel that workflow, its next workflow task fails, and so does each attempt after it. The schedule starts nothing more, and describing it waits until the client's deadline.

To see it, create schedule `s`, call `RequestCancelWorkflowExecution` for the workflow `temporal-sys-scheduler:s`, and describe `s`.

A client can also start an ordinary workflow with such an ID while there is no schedule by that name. Describing the schedule then waits in the same way, as no worker answers.

**What ours does.** This is an exception: it refuses the request, and a start with such an ID. A client can only terminate the workflow.
