"""An order that must never end half done, whatever happens on the way."""

import asyncio
from dataclasses import dataclass
from datetime import timedelta

from temporalio import activity, workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, is_cancelled_exception


@dataclass
class Line:
    sku: int
    quantity: int
    cents: int


@dataclass
class Order:
    id: str
    lines: list[Line]


@dataclass
class Charge:
    order_id: str
    cents: int


@dataclass
class Trouble:
    """What goes wrong with an activity: its first `attempts` attempts fail,
    either before they do anything or after their work, when only the reply is
    lost. If it is `refused`, it fails for good, before it does anything."""

    attempts: int = 0
    after_work: bool = False
    refused: bool = False


class Shop:
    """The store, the payment provider and the carrier of one order. Every
    operation can be repeated. One that is undone can't be done afterward."""

    def __init__(self, trouble: dict[str, Trouble]) -> None:
        self.trouble = trouble
        self.stock = {sku: 100 for sku in range(20)}
        self.reserved: list[Line] | None = None
        self.charges: list[int] = []
        self.refunded = 0
        self.shipments = 0
        self.recalled = 0
        self.emails = 0
        self.closed: set[str] = set()

    def reserve(self, order: Order) -> None:
        if "reserve" not in self.closed and self.reserved is None:
            self.reserved = order.lines
            for line in order.lines:
                self.stock[line.sku] -= line.quantity

    def release(self) -> None:
        self.closed.add("reserve")
        for line in self.reserved or []:
            self.stock[line.sku] += line.quantity
        self.reserved = None

    def charge(self, cents: int) -> None:
        if "charge" not in self.closed and not self.charges:
            self.charges.append(cents)

    def refund(self) -> None:
        self.closed.add("charge")
        self.refunded = sum(self.charges)

    def ship(self) -> None:
        if "ship" not in self.closed and not self.shipments:
            self.shipments += 1

    def recall(self) -> None:
        self.closed.add("ship")
        self.recalled = self.shipments


class Activities:
    """The activities of all orders. Each order has a shop of its own."""

    def __init__(self) -> None:
        self.shops: dict[str, Shop] = {}

    def meet(self, name: str, order_id: str, work) -> None:
        trouble = self.shops[order_id].trouble.get(name, Trouble())
        if trouble.refused:
            raise ApplicationError(f"{name} was refused", type="Refused", non_retryable=True)
        fails = activity.info().attempt <= trouble.attempts
        if not fails or trouble.after_work:
            work()
        if fails:
            raise RuntimeError(f"{name} failed")

    @activity.defn
    async def reserve_stock(self, order: Order) -> None:
        self.meet("reserve", order.id, lambda: self.shops[order.id].reserve(order))

    @activity.defn
    async def release_stock(self, order_id: str) -> None:
        self.meet("release", order_id, self.shops[order_id].release)

    @activity.defn
    async def charge_card(self, charge: Charge) -> None:
        self.meet("charge", charge.order_id, lambda: self.shops[charge.order_id].charge(charge.cents))

    @activity.defn
    async def refund_card(self, order_id: str) -> None:
        self.meet("refund", order_id, self.shops[order_id].refund)

    @activity.defn
    async def ship_parcel(self, order_id: str) -> None:
        self.meet("ship", order_id, self.shops[order_id].ship)

    @activity.defn
    async def recall_parcel(self, order_id: str) -> None:
        self.meet("recall", order_id, self.shops[order_id].recall)

    @activity.defn
    async def send_email(self, order_id: str) -> None:
        self.shops[order_id].emails += 1


# A carrier or a payment provider that is down stays down for a while.
SLOWLY = {"start_to_close_timeout": timedelta(seconds=10), "retry_policy": RetryPolicy(initial_interval=timedelta(minutes=1))}


@workflow.defn
class FulfillOrder:
    """Reserves, charges, waits an hour in which the customer can cancel, and
    ships. If it fails or is canceled before it knows that the parcel is on its
    way, it undoes each step that it has begun, the last one first."""

    @workflow.run
    async def run(self, order: Order) -> str:
        undo = []
        try:
            undo.append(Activities.release_stock)
            await workflow.execute_activity_method(Activities.reserve_stock, order, **SLOWLY)
            undo.append(Activities.refund_card)
            cents = sum(line.quantity * line.cents for line in order.lines)
            await workflow.execute_activity_method(Activities.charge_card, Charge(order.id, cents), **SLOWLY)
            await asyncio.sleep(60 * 60)
            undo.append(Activities.recall_parcel)
            await workflow.execute_activity_method(Activities.ship_parcel, order.id, **SLOWLY)
        except (ActivityError, asyncio.CancelledError) as e:
            undoing = asyncio.create_task(self.undo(reversed(undo), order.id))
            try:
                await asyncio.shield(undoing)
            except asyncio.CancelledError:
                await undoing  # a cancel doesn't stop this
            if isinstance(e, ActivityError) and not is_cancelled_exception(e):
                return "failed"
            return "canceled"
        try:
            await workflow.execute_activity_method(Activities.send_email, order.id, **SLOWLY)
        except (ActivityError, asyncio.CancelledError):
            pass
        return "shipped"

    async def undo(self, steps, order_id: str) -> None:
        for step in steps:
            await workflow.execute_activity_method(step, order_id, **SLOWLY)
