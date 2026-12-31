import asyncio
import logging
import os
import uuid

import pytest
import pytest_asyncio
from hypothesis import given, settings
from hypothesis import strategies as st
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import CancelledError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import UnsandboxedWorkflowRunner, Worker

from tally import counted
from deliveries import Activities, Case, Deliver, KeepLocker, Kept

CASES, PARTS, AT_ONCE = (int(os.environ.get(name, "1")) for name in ("CASES", "PARTS", "AT_ONCE"))
# Each failed attempt would be logged with its stack, which takes time.
logging.getLogger("temporalio.activity").setLevel(logging.CRITICAL)


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def running(env: WorkflowEnvironment):
    activities = Activities()
    async with Worker(
        env.client,
        task_queue="deliveries",
        workflows=[Deliver, KeepLocker],
        activities=[activities.take_locker, activities.renew_locker, activities.free_locker, activities.pick_up, activities.hand_over],
        workflow_runner=UnsandboxedWorkflowRunner(),
    ):
        yield env.client, activities


failures = st.integers(0, 2)
case = st.builds(
    Case, take=failures, renew=failures, free=failures, pick_up=failures, hand_over=failures,
    is_refused=st.integers(0, 3).map(lambda n: n == 3), travel_ms=st.integers(0, 500),
)


# Hypothesis runs one example after another, and the dev server waits in real
# time. So an example can be several deliveries at once, and pytest-xdist runs
# the parts side by side, each with a server of its own.
@pytest.mark.parametrize("part", range(PARTS))
@settings(max_examples=max(CASES // PARTS // AT_ONCE, 1), deadline=None, database=None, derandomize=False)
@given(cases=st.lists(case, min_size=AT_ONCE, max_size=AT_ONCE))
async def test_a_delivery_never_leaves_a_locker_taken(running, part, cases):
    client, activities = running
    await asyncio.gather(*(deliver(client, activities, case) for case in cases))


async def deliver(client, activities, case):
    id = str(uuid.uuid4())
    kept = activities.kept[id] = Kept(case)
    try:
        end = await client.execute_workflow(Deliver.run, args=[id, case.travel_ms], id=id, task_queue="deliveries")
    except WorkflowFailureError:
        end = "failed"
    try:
        await asyncio.wait_for(client.get_workflow_handle(f"locker-{id}").result(), 60)
    except WorkflowFailureError as e:
        assert isinstance(e.cause, CancelledError)  # before its first step
    del activities.kept[id]
    with counted():
        assert not kept.is_taken
        assert end == ("failed" if case.is_refused else "delivered")
        assert kept.handed_over == (0 if case.is_refused else 1)
