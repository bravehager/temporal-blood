import uuid
from contextlib import asynccontextmanager
from datetime import timedelta

import pytest
from temporalio import activity, workflow
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle, WorkflowUpdateFailedError
from temporalio.exceptions import ActivityError, ApplicationError, CancelledError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

import examples
from activities import Activities, Store
from models import Charge, Close, Decision, Email, Order, Part, PartResult, Receipt, Region, Rejection, SubscriptionStatus, Summary
from workflows import ALL, ApproveExpense, CloseMonth, ImportRows, PlaceOrder, Subscribe


@pytest.fixture
def store() -> Store:
    return Store()


class App:
    """The app on a worker of its own."""

    def __init__(self, client: Client, task_queue: str) -> None:
        self.client, self.task_queue = client, task_queue

    async def start(self, run, input) -> WorkflowHandle:
        return await self.client.start_workflow(run, input, id=str(uuid.uuid4()), task_queue=self.task_queue)

    async def execute(self, run, input):
        return await (await self.start(run, input)).result()


@asynccontextmanager
async def app(client: Client, store: Store, *planted, workflows=ALL):
    """Runs the app. An activity in `planted` takes the place of the one that
    has its name."""
    replaced = {activity._Definition.must_from_callable(a).name for a in planted}
    real = [a for a in Activities(store).all() if a.__name__ not in replaced]
    async with Worker(client, task_queue=str(uuid.uuid4()), workflows=workflows, activities=[*real, *planted]) as worker:
        yield App(client, worker.task_queue)


def cause_of(failed: pytest.ExceptionInfo) -> str:
    """The type of the application failure that ended the workflow."""
    cause = failed.value.cause
    while isinstance(cause, ActivityError):
        cause = cause.cause
    assert isinstance(cause, ApplicationError)
    return cause.type


# Orders


RESERVED, CHARGED, SHIPPED = "reserved order-1", "charged order-1 43400", "shipped order-1 to Leeds"
EMAILED, UNDONE = "emailed ann@example.com: Your order order-1", ["refunded order-1 43400", "released order-1"]


async def test_order_succeeds(client: Client, store: Store):
    async with app(client, store) as running:
        receipt = await running.execute(PlaceOrder.run, examples.order())
    assert receipt == Receipt("order-1", 43400, "track-order-1", True)
    assert store.log == [RESERVED, CHARGED, SHIPPED, EMAILED]


async def test_order_adds_up_its_lines(client: Client, store: Store):
    order = examples.order()
    order.lines = order.lines[:3]
    async with app(client, store) as running:
        assert (await running.execute(PlaceOrder.run, order)).cents == 1100
    assert store.charged == {"order-1": 1100}


async def test_order_out_of_stock(client: Client, store: Store):
    store.stock["sku-20"] = 0
    async with app(client, store) as running:
        with pytest.raises(WorkflowFailureError) as failed:
            await running.execute(PlaceOrder.run, examples.order())
    assert cause_of(failed) == "OutOfStock"
    assert store.log == []


async def test_order_card_declined(client: Client, store: Store):
    async with app(client, store) as running:
        with pytest.raises(WorkflowFailureError) as failed:
            await running.execute(PlaceOrder.run, examples.order(card="declined"))
    assert cause_of(failed) == "CardDeclined"
    assert store.log == [RESERVED, "released order-1"]
    assert store.stock["sku-01"] == 100


async def test_order_shipping_refused(client: Client, store: Store):
    @activity.defn(name="create_shipment")
    async def refused(order: Order) -> str:
        raise ApplicationError("no such address", type="NoSuchAddress", non_retryable=True)

    async with app(client, store, refused) as running:
        with pytest.raises(WorkflowFailureError) as failed:
            await running.execute(PlaceOrder.run, examples.order())
    assert cause_of(failed) == "NoSuchAddress"
    assert store.log == [RESERVED, CHARGED, *UNDONE]


async def test_order_charge_retried(client: Client, store: Store):
    @activity.defn(name="charge_card")
    async def fails_twice(charge: Charge) -> None:
        if activity.info().attempt < 3:
            raise RuntimeError("the payment provider is down")
        await Activities(store).charge_card(charge)

    async with app(client, store, fails_twice) as running:
        assert (await running.execute(PlaceOrder.run, examples.order())).cents == 43400
    assert store.log == [RESERVED, CHARGED, SHIPPED, EMAILED]


async def test_order_shipping_times_out(client: Client, store: Store):
    attempts = 0

    @activity.defn(name="create_shipment")
    async def down(order: Order) -> str:
        nonlocal attempts
        attempts += 1
        raise RuntimeError("the carrier is down")

    async with app(client, store, down) as running:
        with pytest.raises(WorkflowFailureError):
            await running.execute(PlaceOrder.run, examples.order())
    assert attempts > 3
    assert store.log == [RESERVED, CHARGED, *UNDONE]


async def test_order_receipt_fails(client: Client, store: Store):
    @activity.defn(name="send_email")
    async def down(email: Email) -> None:
        raise RuntimeError("the mail server is down")

    async with app(client, store, down) as running:
        receipt = await running.execute(PlaceOrder.run, examples.order())
    assert receipt == Receipt("order-1", 43400, "track-order-1", False)
    assert store.log == [RESERVED, CHARGED, SHIPPED]


async def test_order_canceled(client: Client, env: WorkflowEnvironment, store: Store):
    async with app(client, store) as running:
        handle = await running.start(PlaceOrder.run, examples.order())
        await env.sleep(timedelta(minutes=30))
        await handle.cancel()
        with pytest.raises(WorkflowFailureError) as failed:
            await handle.result()
    assert isinstance(failed.value.cause, CancelledError)
    assert store.log == [RESERVED, CHARGED, *UNDONE]


async def test_order_without_lines(client: Client, store: Store):
    order = examples.order()
    order.lines = []
    async with app(client, store) as running:
        with pytest.raises(WorkflowFailureError) as failed:
            await running.execute(PlaceOrder.run, order)
    assert cause_of(failed) == "InvalidOrder"
    assert store.log == []


# Subscriptions


def payments(cents: int, months: int = 12) -> list[str]:
    return [f"charged sub-1-{month} {cents}" for month in range(1, months + 1)]


async def test_subscription_runs_its_year(client: Client, store: Store):
    async with app(client, store) as running:
        status = await running.execute(Subscribe.run, examples.subscription())
    assert status == SubscriptionStatus("completed", "basic", 12)
    assert store.log == payments(900)


async def test_subscription_canceled_in_trial(client: Client, env: WorkflowEnvironment, store: Store):
    async with app(client, store) as running:
        handle = await running.start(Subscribe.run, examples.subscription())
        await env.sleep(timedelta(days=1))
        await handle.signal(Subscribe.cancel_subscription)
        assert await handle.result() == SubscriptionStatus("canceled", "basic", 0)
    assert store.log == []


async def test_subscription_plan_changed_in_trial(client: Client, env: WorkflowEnvironment, store: Store):
    async with app(client, store) as running:
        handle = await running.start(Subscribe.run, examples.subscription())
        await env.sleep(timedelta(days=1))
        await handle.signal(Subscribe.change_plan, "pro")
        assert await handle.result() == SubscriptionStatus("completed", "pro", 12)
    assert store.log == payments(2900)


async def test_subscription_two_signals(client: Client, env: WorkflowEnvironment, store: Store):
    async with app(client, store) as running:
        handle = await running.start(Subscribe.run, examples.subscription())
        await env.sleep(timedelta(days=1))
        await handle.signal(Subscribe.change_plan, "pro")
        await handle.signal(Subscribe.change_plan, "team")
        assert await handle.result() == SubscriptionStatus("completed", "team", 12)
    assert store.log == payments(4900)


async def test_subscription_unpaid(client: Client, store: Store):
    async with app(client, store) as running:
        status = await running.execute(Subscribe.run, examples.subscription(card="declined"))
    assert status == SubscriptionStatus("unpaid", "basic", 0)
    assert store.log == []


async def test_subscription_charge_retried(client: Client, store: Store):
    @activity.defn(name="charge_card")
    async def fails_once(charge: Charge) -> None:
        if charge.id == "sub-1-1" and activity.info().attempt == 1:
            raise RuntimeError("the payment provider is down")
        await Activities(store).charge_card(charge)

    async with app(client, store, fails_once) as running:
        status = await running.execute(Subscribe.run, examples.subscription())
    assert status == SubscriptionStatus("completed", "basic", 12)
    assert store.log == payments(900)


# The end of a month


REGIONS = ["north", "south", "east", "west", "online"]
CLOSE = Close("2026-12", REGIONS)
MAILED = "emailed books@example.com: 2026-12 is closed"


def broken_reports(store: Store, *broken: str):
    @activity.defn(name="build_report")
    async def build_report(region: Region) -> int:
        if region.name in broken:
            raise ApplicationError("the ledger is damaged", type="Damaged", non_retryable=True)
        return await Activities(store).build_report(region)

    return build_report


async def test_close_succeeds(client: Client, store: Store):
    async with app(client, store) as running:
        assert await running.execute(CloseMonth.run, CLOSE) == Summary(16500, [])
    assert sorted(store.log[:5]) == sorted(f"reported {name}" for name in REGIONS)
    assert store.log[5:] == [MAILED]


async def test_close_one_region_fails(client: Client, store: Store):
    async with app(client, store, broken_reports(store, "east")) as running:
        assert await running.execute(CloseMonth.run, CLOSE) == Summary(13200, ["east"])
    assert len(store.log) == 5 and store.log[4] == MAILED


async def test_close_every_region_fails(client: Client, store: Store):
    async with app(client, store, broken_reports(store, *REGIONS)) as running:
        with pytest.raises(WorkflowFailureError) as failed:
            await running.execute(CloseMonth.run, CLOSE)
    assert cause_of(failed) == "NothingClosed"
    assert store.log == []


async def test_close_without_regions(client: Client, store: Store):
    async with app(client, store) as running:
        assert await running.execute(CloseMonth.run, Close("2026-12", [])) == Summary(0, [])
    assert store.log == [MAILED]


@workflow.defn(name="CloseRegion")
class FakeRegion:
    @workflow.run
    async def run(self, region: Region) -> int:
        return 7


async def test_close_with_fake_regions(client: Client, store: Store):
    async with app(client, store, workflows=[CloseMonth, FakeRegion]) as running:
        assert await running.execute(CloseMonth.run, CLOSE) == Summary(35, [])
    assert store.log == [MAILED]


async def test_close_canceled(client: Client, env: WorkflowEnvironment, store: Store):
    async with app(client, store) as running:
        handle = await running.start(CloseMonth.run, CLOSE)
        await env.sleep(timedelta(minutes=30))
        await handle.cancel()
        with pytest.raises(WorkflowFailureError) as failed:
            await handle.result()
    assert isinstance(failed.value.cause, CancelledError)
    assert sorted(store.log) == sorted(f"recorded {name}: canceled" for name in REGIONS)


# Imports


def processed(*numbers: int) -> list[str]:
    return [f"processed {n}" for n in numbers]


async def test_import_succeeds(client: Client, store: Store):
    async with app(client, store) as running:
        result = await running.execute(ImportRows.run, examples.rows(8))
    assert (result.rows, result.cents) == (64, 3168)
    assert sorted(store.log[:8]) == processed(*range(1, 9))
    assert store.log[8:] == ["merged import-1"]


async def test_import_part_retried(client: Client, store: Store):
    @activity.defn(name="process_part")
    async def fails_once(part: Part) -> PartResult:
        if part.number == 3 and activity.info().attempt == 1:
            raise RuntimeError("the disk is full")
        return await Activities(store).process_part(part)

    async with app(client, store, fails_once) as running:
        assert (await running.execute(ImportRows.run, examples.rows(8))).cents == 3168
    assert sorted(store.log[:8]) == processed(*range(1, 9))
    assert store.log[8:] == ["merged import-1"]


async def test_import_part_fails(client: Client, store: Store):
    @activity.defn(name="process_part")
    async def unreadable(part: Part) -> PartResult:
        if part.number == 3:
            raise ApplicationError("part 3 can't be read", type="Unreadable", non_retryable=True)
        return await Activities(store).process_part(part)

    async with app(client, store, unreadable) as running:
        with pytest.raises(WorkflowFailureError) as failed:
            await running.execute(ImportRows.run, examples.rows(8))
    assert cause_of(failed) == "Unreadable"
    assert "merged import-1" not in store.log


async def test_import_part_times_out(client: Client, store: Store):
    attempts = 0

    @activity.defn(name="process_part")
    async def never_works(part: Part) -> PartResult:
        nonlocal attempts
        if part.number == 3:
            attempts += 1
            raise RuntimeError("the disk is full")
        return await Activities(store).process_part(part)

    async with app(client, store, never_works) as running:
        with pytest.raises(WorkflowFailureError):
            await running.execute(ImportRows.run, examples.rows(8))
    assert attempts > 3
    assert "merged import-1" not in store.log


async def test_import_keeps_the_order(client: Client, store: Store):
    job = examples.rows(8)
    job.parts.reverse()
    async with app(client, store) as running:
        result = await running.execute(ImportRows.run, job)
    assert result.parts == [8, 7, 6, 5, 4, 3, 2, 1]


async def test_import_one_part(client: Client, store: Store):
    async with app(client, store) as running:
        result = await running.execute(ImportRows.run, examples.rows(1))
    assert (result.parts, result.rows, result.cents) == ([1], 8, 116)
    assert store.log == [*processed(1), "merged import-1"]


# Expenses


async def test_expense_approved(client: Client, store: Store):
    async with app(client, store) as running:
        handle = await running.start(ApproveExpense.run, examples.expense())
        await handle.execute_update(ApproveExpense.approve, "Bob")
        assert await handle.result() == Decision("approved", "Bob", False)
    assert store.log == ["recorded expense-1: approved by Bob"]


async def test_expense_rejected(client: Client, store: Store):
    async with app(client, store) as running:
        handle = await running.start(ApproveExpense.run, examples.expense())
        await handle.execute_update(ApproveExpense.reject, Rejection("Bob", "no receipts"))
        assert await handle.result() == Decision("rejected", "Bob", False)
    assert store.log == ["recorded expense-1: rejected by Bob"]


async def test_expense_nobody_answers(client: Client, store: Store):
    async with app(client, store) as running:
        assert await running.execute(ApproveExpense.run, examples.expense()) == Decision("rejected", "nobody", True)
    assert store.log == ["emailed Bob: Expense expense-1 waits for you", "recorded expense-1: rejected by nobody"]


async def refusal(update) -> str:
    """The type of the failure that an update gets."""
    with pytest.raises(WorkflowUpdateFailedError) as refused:
        await update
    assert isinstance(refused.value.cause, ApplicationError)
    return refused.value.cause.type


async def test_expense_wrong_person(client: Client, store: Store):
    async with app(client, store) as running:
        handle = await running.start(ApproveExpense.run, examples.expense())
        assert await refusal(handle.execute_update(ApproveExpense.approve, "Ann")) == "WrongPerson"
        await handle.execute_update(ApproveExpense.approve, "Bob")
        assert await handle.result() == Decision("approved", "Bob", False)
    assert store.log == ["recorded expense-1: approved by Bob"]


async def test_expense_decided_twice(client: Client, store: Store):
    async with app(client, store) as running:
        handle = await running.start(ApproveExpense.run, examples.expense())
        await handle.execute_update(ApproveExpense.approve, "Bob")
        assert await refusal(handle.execute_update(ApproveExpense.reject, Rejection("Bob", "too late"))) == "AlreadyDecided"
        assert await handle.result() == Decision("approved", "Bob", False)
    assert store.log == ["recorded expense-1: approved by Bob"]


async def test_expense_canceled(client: Client, env: WorkflowEnvironment, store: Store):
    async with app(client, store) as running:
        handle = await running.start(ApproveExpense.run, examples.expense())
        await env.sleep(timedelta(hours=1))
        await handle.cancel()
        with pytest.raises(WorkflowFailureError) as failed:
            await handle.result()
    assert isinstance(failed.value.cause, CancelledError)
    assert store.log == []


async def test_expense_small(client: Client, store: Store):
    async with app(client, store) as running:
        assert await running.execute(ApproveExpense.run, examples.expense(items=3)) == Decision("approved", "policy", False)
    assert store.log == ["recorded expense-1: approved by policy"]
