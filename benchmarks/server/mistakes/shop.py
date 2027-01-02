"""A shop that charges a card, waits an hour and ships, and undoes what it did if it
can't ship. The right one, and three that each have a mistake that people make."""

import asyncio
from collections import defaultdict
from datetime import timedelta

from temporalio import activity, workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

TEN_SECONDS = {"start_to_close_timeout": timedelta(seconds=10)}
THREE_TIMES = {**TEN_SECONDS, "retry_policy": RetryPolicy(maximum_attempts=3)}


class World:
    """The payment provider and the carrier. What is refunded or recalled can't be charged
    or shipped any more."""

    def __init__(self):
        self.charges, self.parcels = defaultdict(int), defaultdict(int)
        self.refunded, self.recalled = set(), set()

    def charge(self, order, key=None):
        if order not in self.refunded and not (key and self.charges[order]):
            self.charges[order] += 1

    def check(self, order, end):
        assert self.charges[order] <= 1, f"{end}: charged {self.charges[order]} times"
        paid = 0 if order in self.refunded else self.charges[order]
        gone = 0 if order in self.recalled else self.parcels[order]
        assert (paid, gone) == ((1, 1) if end == "shipped" else (0, 0)), f"{end}: the customer paid {paid} times and has {gone} parcels"


class Activities:
    def __init__(self, world):
        self.world = world

    @activity.defn
    async def price(self, sku: str) -> int:
        return 500

    @activity.defn
    async def charge(self, order: str) -> None:
        self.world.charge(order, key=order)

    @activity.defn
    async def charge_without_key(self, order: str) -> None:
        self.world.charge(order)  # mistake 1: another attempt charges again

    @activity.defn
    async def refund(self, order: str) -> None:
        self.world.refunded.add(order)

    @activity.defn
    async def ship(self, order: str) -> None:
        if order not in self.world.recalled:
            self.world.parcels[order] = 1

    @activity.defn
    async def recall(self, order: str) -> None:
        self.world.recalled.add(order)


async def sell(order, charge=Activities.charge, recalls=True):
    await workflow.execute_activity_method(charge, order, **TEN_SECONDS)
    await asyncio.sleep(3600)  # the customer can still change their mind
    try:
        await workflow.execute_activity_method(Activities.ship, order, **THREE_TIMES)
        return "shipped"
    except ActivityError:
        if recalls:
            await workflow.execute_activity_method(Activities.recall, order, **TEN_SECONDS)
        await workflow.execute_activity_method(Activities.refund, order, **TEN_SECONDS)
        return "refunded"


@workflow.defn
class Right:
    @workflow.run
    async def run(self, order: str) -> str:
        await workflow.execute_activity_method(Activities.price, "tea", **TEN_SECONDS)
        return await sell(order)


@workflow.defn
class ChargesTwice:
    @workflow.run
    async def run(self, order: str) -> str:
        return await sell(order, charge=Activities.charge_without_key)


PRICES = {}


@workflow.defn
class KeepsPrices:
    """Mistake 2: what the code does depends on what this process did before. Another
    worker, or this one once it has dropped the workflow, can't replay it."""

    @workflow.run
    async def run(self, order: str) -> str:
        sku = f"tea for {order}"
        if sku not in PRICES:
            PRICES[sku] = await workflow.execute_activity_method(Activities.price, sku, **TEN_SECONDS)
        return await sell(order)


@workflow.defn
class ForgetsRecall:
    """Mistake 3: shipping may have worked although it failed."""

    @workflow.run
    async def run(self, order: str) -> str:
        return await sell(order, recalls=False)


WORKFLOWS = [Right, ChargesTwice, KeepsPrices, ForgetsRecall]
