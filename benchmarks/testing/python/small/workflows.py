"""The four workflows, and the activities that they call."""

import asyncio
from datetime import timedelta

from temporalio import activity, workflow


@activity.defn
async def greet(name: str) -> str:
    raise NotImplementedError("the tests mock this")


@activity.defn
async def step(n: int) -> int:
    raise NotImplementedError("the tests mock this")


@activity.defn
async def flaky() -> str:
    raise NotImplementedError("the tests mock this")


@workflow.defn
class OneActivity:
    @workflow.run
    async def run(self, name: str) -> str:
        return await workflow.execute_activity(greet, name, start_to_close_timeout=timedelta(seconds=10))


@workflow.defn
class TenActivities:
    @workflow.run
    async def run(self, n: int) -> int:
        for _ in range(10):
            n = await workflow.execute_activity(step, n, start_to_close_timeout=timedelta(seconds=10))
        return n


@workflow.defn
class RetriedActivity:
    @workflow.run
    async def run(self) -> str:
        return await workflow.execute_activity(flaky, start_to_close_timeout=timedelta(seconds=10))


@workflow.defn
class SleepADay:
    @workflow.run
    async def run(self) -> str:
        await asyncio.sleep(24 * 60 * 60)
        return "all done"
