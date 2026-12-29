# hello_continue_as_new

| File | What |
|---|---|
| [`hello_continue_as_new.blood`](hello_continue_as_new.blood) | The port: a workflow that loops through eleven runs |
| [`hello_continue_as_new_tests.blood`](hello_continue_as_new_tests.blood) | Our tests; the Python sample has none |
| [`python/`](python/) | The original Python sample, unmodified (MIT; [`python/LICENSE`](python/LICENSE)) |

Ported from Python's
[hello_continue_as_new](https://github.com/temporalio/samples-python/blob/54c984d4dc8456d29ced8c65304a61e0e4e6b41d/hello/hello_continue_as_new.py):
each run waits a second and starts the next, until iteration 10 returns.

| | Python | Blood |
|---|---|---|
| Workflow | `@workflow.defn class LoopingWorkflow`, `async def run(self, iteration: int) -> None` | `@derive(temporal.WorkflowFunction) fn looping(iteration: u64)` |
| Waiting | `await asyncio.sleep(1)` | `temporal.Workflow.sleep(std.time.seconds(1))?` |
| Going on | `workflow.continue_as_new(iteration + 1)`, which raises | `fail temporal.Workflow.continue_as_new(looping_workflow, iteration + 1)` |

Not ported: the log line, since there is no workflow logger yet, and `main`,
which connects to a server and runs the workflow once.
