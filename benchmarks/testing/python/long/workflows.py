"""A workflow with a long history."""

from datetime import timedelta

from temporalio import activity, workflow


@activity.defn
async def step(n: int) -> int:
    return n + 1


@workflow.defn
class ManySteps:
    @workflow.run
    async def run(self, steps: int) -> int:
        n = 0
        for _ in range(steps):
            n = await workflow.execute_activity(step, n, start_to_close_timeout=timedelta(seconds=10))
        return n
