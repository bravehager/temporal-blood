import uuid

from temporalio.client import Client
from temporalio.worker import Worker

from workflows import ManySteps, step


async def test_many_steps(client: Client):
    task_queue = str(uuid.uuid4())
    async with Worker(client, task_queue=task_queue, workflows=[ManySteps], activities=[step]):
        assert 500 == await client.execute_workflow(ManySteps.run, 500, id=str(uuid.uuid4()), task_queue=task_queue)
