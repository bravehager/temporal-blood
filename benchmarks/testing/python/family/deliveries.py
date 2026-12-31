"""A delivery that keeps a locker while it runs, by way of a child workflow."""

import asyncio
from dataclasses import dataclass
from datetime import timedelta

from temporalio import activity, workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError


@dataclass
class Case:
    """How often each activity fails first, and whether the courier refuses."""

    take: int
    renew: int
    free: int
    pick_up: int
    hand_over: int
    is_refused: bool
    travel_ms: int


@dataclass
class Kept:
    """What happened in the world. A locker that was freed can't be taken again."""

    case: Case
    is_taken: bool = False
    is_freed: bool = False
    handed_over: int = 0


class Activities:
    """The activities of all deliveries. Each has a locker of its own."""

    def __init__(self) -> None:
        self.kept: dict[str, Kept] = {}

    def after(self, failures: int) -> None:
        if activity.info().attempt <= failures:
            raise RuntimeError("it failed")

    @activity.defn
    async def take_locker(self, id: str) -> None:
        self.after(self.kept[id].case.take)
        self.kept[id].is_taken = not self.kept[id].is_freed

    @activity.defn
    async def renew_locker(self, id: str) -> None:
        self.after(self.kept[id].case.renew)

    @activity.defn
    async def free_locker(self, id: str) -> None:
        self.after(self.kept[id].case.free)
        self.kept[id].is_freed, self.kept[id].is_taken = True, False

    @activity.defn
    async def pick_up(self, id: str) -> None:
        if self.kept[id].case.is_refused:
            raise ApplicationError("no courier", type="Refused", non_retryable=True)
        self.after(self.kept[id].case.pick_up)

    @activity.defn
    async def hand_over(self, id: str) -> None:
        self.after(self.kept[id].case.hand_over)
        self.kept[id].handed_over = 1


# Short waits, as Temporal's dev server really waits.
QUICKLY = {"start_to_close_timeout": timedelta(seconds=10), "retry_policy": RetryPolicy(initial_interval=timedelta(milliseconds=50))}


@workflow.defn
class KeepLocker:
    """Keeps a locker until it is canceled, and then frees it."""

    @workflow.run
    async def run(self, id: str) -> str:
        try:
            await workflow.execute_activity_method(Activities.take_locker, id, **QUICKLY)
            for _ in range(1000):
                await asyncio.sleep(0.2)
                await workflow.execute_activity_method(Activities.renew_locker, id, **QUICKLY)
            return "gave up"
        except (ActivityError, asyncio.CancelledError):
            await workflow.execute_activity_method(Activities.free_locker, id, **QUICKLY)
            return "freed"


@workflow.defn
class Deliver:
    """Picks a parcel up and hands it over. A child workflow keeps a locker for it
    meanwhile. However this one ends, Temporal then cancels the child, as its
    `parent_close_policy` says."""

    @workflow.run
    async def run(self, id: str, travel_ms: int) -> str:
        await workflow.start_child_workflow(
            KeepLocker.run, id, id=f"locker-{id}", parent_close_policy=workflow.ParentClosePolicy.REQUEST_CANCEL
        )
        await workflow.execute_activity_method(Activities.pick_up, id, **QUICKLY)
        await asyncio.sleep(travel_ms / 1000)
        await workflow.execute_activity_method(Activities.hand_over, id, **QUICKLY)
        return "delivered"
