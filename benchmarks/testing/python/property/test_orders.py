import asyncio
import os
import uuid
from datetime import timedelta

import pytest
import pytest_asyncio
from hypothesis import given, settings
from hypothesis import strategies as st
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from orders import Activities, FulfillOrder, Line, Order, Shop, Trouble


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def running(env: WorkflowEnvironment):
    """One worker for all cases, as starting one takes longer than a case."""
    activities = Activities()
    async with Worker(
        env.client,
        task_queue="orders",
        workflows=[FulfillOrder],
        activities=[
            activities.reserve_stock, activities.release_stock, activities.charge_card, activities.refund_card,
            activities.ship_parcel, activities.recall_parcel, activities.send_email,
        ],
    ):
        yield env, activities


lines = st.lists(st.builds(Line, sku=st.integers(0, 19), quantity=st.integers(1, 5), cents=st.integers(1, 10_000)), min_size=1, max_size=20)
trouble = st.builds(Trouble, attempts=st.integers(0, 3), after_work=st.booleans(), refused=st.just(False))
# One in eight is refused.
trouble_or_refused = st.builds(Trouble, attempts=st.integers(0, 3), after_work=st.booleans(), refused=st.integers(0, 7).map(lambda n: n == 7))
troubles = st.fixed_dictionaries(
    {
        "reserve": trouble_or_refused, "charge": trouble_or_refused, "ship": trouble_or_refused,
        "release": trouble, "refund": trouble, "recall": trouble,
    }
)
# In minutes. Temporal's test server stands still if a cancellation comes in the
# same moment as the end of an activity, so not at once.
cancel_after = st.none() | st.integers(1, 120)


@settings(max_examples=int(os.environ.get("CASES", "100")), deadline=None)
@given(lines=lines, troubles=troubles, cancel_after=cancel_after)
async def test_an_order_is_never_left_half_done(running, lines, troubles, cancel_after):
    env, activities = running
    order = Order(str(uuid.uuid4()), lines)
    shop = activities.shops[order.id] = Shop(troubles)
    # Without a timeout, the server's clock goes on by ten years with each case,
    # and leaves the calendar after some hundred.
    handle = await env.client.start_workflow(
        FulfillOrder.run, order, id=order.id, task_queue="orders", execution_timeout=timedelta(days=1)
    )
    if cancel_after is not None:
        await env.sleep(timedelta(minutes=cancel_after))
        try:
            await handle.cancel()
        except Exception:
            pass  # it has ended
    end = await handle.result()
    del activities.shops[order.id]
    check(order, shop, end)


def check(order: Order, shop: Shop, end: str) -> None:
    total = sum(line.quantity * line.cents for line in order.lines)
    kept = shop.shipments - shop.recalled
    paid = sum(shop.charges) - shop.refunded
    assert len(shop.charges) <= 1 and shop.shipments <= 1
    if end == "shipped":
        assert kept == 1 and paid == total and shop.reserved == order.lines
    else:
        assert kept == 0 and paid == 0 and all(n == 100 for n in shop.stock.values())
