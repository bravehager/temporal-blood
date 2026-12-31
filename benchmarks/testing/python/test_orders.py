"""SERVER is `dev` or `test`. CASES orders are shared out among PROCESSES, which
pytest-xdist runs. Each has a server and a worker, and AT_ONCE threads that run
the property, each one order after another."""

import asyncio
import logging
import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from temporalio.common import TimeSkippingConfig
from temporalio.testing import FastForwardInterruptedError, TimeSkipper, WorkflowEnvironment
from temporalio.worker import UnsandboxedWorkflowRunner, Worker

from orders import Activities, FulfillOrder, Line, Order, Shop, Trouble

SERVER, CASES, PROCESSES, AT_ONCE = os.environ["SERVER"], *(int(os.environ[name]) for name in ("CASES", "PROCESSES", "AT_ONCE"))
logging.getLogger("temporalio.activity").setLevel(logging.CRITICAL)  # a stack for each failed attempt takes time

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
# Canceled half a minute before this minute, or not at all. All else happens at
# whole minutes, and the test server can stand still if both come at once.
canceled_at = st.none() | st.integers(1, 120)


async def start_server() -> WorkflowEnvironment:
    if SERVER == "test":
        return await WorkflowEnvironment.start_time_skipping(test_server_existing_path=os.environ["TEMPORAL_TEST_SERVER"])
    return await WorkflowEnvironment.start_local(dev_server_existing_path=os.environ["TEMPORAL_DEV_SERVER"], dev_server_log_level="never")


async def fulfill(env: WorkflowEnvironment, order: Order, canceled_at: int | None) -> str:
    """Runs the workflow to its end, and skips its waits."""
    # Without a timeout, the test server's clock leaves the calendar in the end.
    options = {"id": order.id, "task_queue": "orders", "execution_timeout": timedelta(days=1)}
    if SERVER == "test":
        handle = await env.client.start_workflow(FulfillOrder.run, order, **options)
        if canceled_at:
            await env.sleep(timedelta(minutes=canceled_at - 0.5))
            await cancel(handle)
        return await handle.result()
    skipper = TimeSkipper(env.client)
    if not canceled_at:
        return await skipper.client.execute_workflow(FulfillOrder.run, order, **options)
    handle = await env.client.start_workflow(FulfillOrder.run, order, **options)
    try:
        await skipper.fast_forward(handle, timedelta(minutes=canceled_at - 0.5))
        await cancel(handle)
        await skipper.fast_forward(handle)
    except FastForwardInterruptedError:
        pass  # it was over before that
    return await handle.result()


async def cancel(handle) -> None:
    try:
        await handle.cancel()
    except Exception:
        pass  # it is over


@pytest.mark.parametrize("process", range(PROCESSES))
def test_an_order_is_never_left_half_done(process):
    loop = asyncio.new_event_loop()
    threading.Thread(target=loop.run_forever, daemon=True).start()
    wait = lambda coroutine: asyncio.run_coroutine_threadsafe(coroutine, loop).result()
    activities = Activities()

    # In CI, Hypothesis would otherwise try the same cases everywhere.
    @settings(max_examples=CASES // PROCESSES // AT_ONCE, deadline=None, database=None, derandomize=False)
    @given(lines=lines, troubles=troubles, canceled_at=canceled_at)
    def never_half_done(lines, troubles, canceled_at):
        order = Order(str(uuid.uuid4()), lines)
        shop = activities.shops[order.id] = Shop(troubles)
        end = wait(fulfill(env, order, canceled_at))
        del activities.shops[order.id]
        check(order, shop, end)
        ran.append(end)

    async def start():
        env = await start_server()
        steps = [
            activities.reserve_stock, activities.release_stock, activities.charge_card, activities.refund_card,
            activities.ship_parcel, activities.recall_parcel, activities.send_email,
        ]
        worker = Worker(env.client, task_queue="orders", workflows=[FulfillOrder], activities=steps, workflow_runner=UnsandboxedWorkflowRunner())
        await worker.__aenter__()
        return env, worker

    async def stop():
        await worker.__aexit__(None, None, None)
        await env.shutdown()

    ran = []
    env, worker = wait(start())
    try:
        with ThreadPoolExecutor(AT_ONCE) as threads:
            for thread in [threads.submit(never_half_done) for _ in range(AT_ONCE)]:
                thread.result()
    finally:
        wait(stop())
    with open(os.environ["TALLY"], "a") as tally:
        tally.write("." * len(ran))


def check(order: Order, shop: Shop, end: str) -> None:
    total = sum(line.quantity * line.cents for line in order.lines)
    kept = shop.shipments - shop.recalled
    paid = sum(shop.charges) - shop.refunded
    assert len(shop.charges) <= 1 and shop.shipments <= 1
    if end == "shipped":
        assert kept == 1 and paid == total and shop.reserved == order.lines
    else:
        assert kept == 0 and paid == 0 and all(n == 100 for n in shop.stock.values())
