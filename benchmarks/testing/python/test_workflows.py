import uuid

from temporalio import activity
from temporalio.client import Client
from temporalio.worker import Worker

from workflows import OneActivity, RetriedActivity, SleepADay, TenActivities


@activity.defn(name="greet")
async def greet_mocked(name: str) -> str:
    return f"Hello {name}!"


@activity.defn(name="step")
async def step_mocked(n: int) -> int:
    return n + 1


@activity.defn(name="flaky")
async def flaky_mocked() -> str:
    attempt = activity.info().attempt
    if attempt < 3:
        raise RuntimeError(f"attempt {attempt} fails")
    return f"attempt {attempt} worked"


# The tests that `run.py` repeats start here.


async def test_one_activity(client: Client):
    task_queue = str(uuid.uuid4())
    async with Worker(client, task_queue=task_queue, workflows=[OneActivity], activities=[greet_mocked]):
        assert "Hello Temporal!" == await client.execute_workflow(
            OneActivity.run, "Temporal", id=str(uuid.uuid4()), task_queue=task_queue
        )


async def test_ten_activities(client: Client):
    task_queue = str(uuid.uuid4())
    async with Worker(client, task_queue=task_queue, workflows=[TenActivities], activities=[step_mocked]):
        assert 10 == await client.execute_workflow(
            TenActivities.run, 0, id=str(uuid.uuid4()), task_queue=task_queue
        )


async def test_retried_activity(client: Client):
    task_queue = str(uuid.uuid4())
    async with Worker(client, task_queue=task_queue, workflows=[RetriedActivity], activities=[flaky_mocked]):
        assert "attempt 3 worked" == await client.execute_workflow(
            RetriedActivity.run, id=str(uuid.uuid4()), task_queue=task_queue
        )


async def test_sleep_a_day(client: Client):
    task_queue = str(uuid.uuid4())
    async with Worker(client, task_queue=task_queue, workflows=[SleepADay]):
        assert "all done" == await client.execute_workflow(
            SleepADay.run, id=str(uuid.uuid4()), task_queue=task_queue
        )
