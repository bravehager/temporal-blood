import logging
import os
import random
import uuid
from datetime import timedelta

import pytest
import pytest_asyncio
from hypothesis import given, settings
from hypothesis import strategies as st
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import UnsandboxedWorkflowRunner, Worker

from tally import counted
from orders import Activities, FulfillOrder, Line, Order, Shop, Trouble


CASES, PARTS = int(os.environ.get("CASES", "100")), int(os.environ.get("PARTS", "1"))
# Each failed attempt would be logged with its stack, which takes time.
logging.getLogger("temporalio.activity").setLevel(logging.CRITICAL)


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def running(env: WorkflowEnvironment):
    """One worker for all cases, as starting one takes longer than a case.
    Without the sandbox, a case is a tenth quicker."""
    activities = Activities()
    async with Worker(
        env.client,
        task_queue="orders",
        workflows=[FulfillOrder],
        activities=[
            activities.reserve_stock, activities.release_stock, activities.charge_card, activities.refund_card,
            activities.ship_parcel, activities.recall_parcel, activities.send_email,
        ],
        workflow_runner=UnsandboxedWorkflowRunner(),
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
# In minutes, and half a minute before that. All else happens at whole minutes.
# Temporal's test server can stand still if a cancellation comes in the same
# moment as an attempt of an activity.
cancel_after = st.none() | st.integers(1, 120)
cases = st.tuples(lines, troubles, cancel_after)


def evenly(seed: bytes):
    """A case drawn as in the other languages, each value as likely as any
    other. Hypothesis prefers simple ones, with which more orders ship."""
    r = random.Random(seed)

    def trouble(can_refuse: bool) -> Trouble:
        return Trouble(r.randint(0, 3), r.random() < 0.5, can_refuse and r.randrange(8) == 7)

    lines = [Line(r.randrange(20), r.randint(1, 5), r.randint(1, 10_000)) for _ in range(r.randint(1, 20))]
    troubles = {name: trouble(name in ("reserve", "charge", "ship")) for name in ("reserve", "charge", "ship", "release", "refund", "recall")}
    return lines, troubles, r.randint(1, 120) if r.random() < 0.5 else None


if os.environ.get("DRAW") == "evenly":
    cases = st.binary(min_size=8, max_size=8).map(evenly)


# Hypothesis runs one case after another, and the server has one clock for all.
# So pytest-xdist runs the parts side by side, each with a server of its own.
# In CI, Hypothesis would try the same cases each time, and in each part.
@pytest.mark.parametrize("part", range(PARTS))
@settings(max_examples=CASES // PARTS, deadline=None, database=None, derandomize=False)
@given(case=cases)
async def test_an_order_is_never_left_half_done(running, part, case):
    lines, troubles, cancel_after = case
    env, activities = running
    order = Order(str(uuid.uuid4()), lines)
    shop = activities.shops[order.id] = Shop(troubles)
    # Without a timeout, the server's clock goes on by ten years with each case,
    # and leaves the calendar after some hundred.
    handle = await env.client.start_workflow(
        FulfillOrder.run, order, id=order.id, task_queue="orders", execution_timeout=timedelta(days=1)
    )
    if cancel_after is not None:
        await env.sleep(timedelta(minutes=cancel_after - 0.5))
        try:
            await handle.cancel()
        except Exception:
            pass  # it has ended
    end = await handle.result()
    del activities.shops[order.id]
    with counted():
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
