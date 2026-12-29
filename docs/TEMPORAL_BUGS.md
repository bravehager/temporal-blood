# Bugs found in Temporal

Bugs in Temporal's own server that our simulator found, each confirmed on a real server. Our server copies them, because it does what Temporal does.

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
