#!/usr/bin/env python3
"""Tries on Temporal's time-skipping server, and on its dev server, what a
workflow or its client can ask for. Prints a line for each, then all as JSON.

usage: TEMPORAL_TEST_SERVER=.. TEMPORAL_DEV_SERVER=.. python/capabilities.py
"""

import asyncio
import json
import logging
import os
import uuid
from datetime import timedelta

import temporalio.api.batch.v1 as batch
import temporalio.api.common.v1 as common
import temporalio.api.operatorservice.v1 as operator
import temporalio.api.workflowservice.v1 as service
from temporalio import activity, workflow
from temporalio.api.enums.v1 import IndexedValueType
from temporalio.client import Schedule, ScheduleActionStartWorkflow, ScheduleIntervalSpec, ScheduleSpec, WithStartWorkflowOperation, WorkflowUpdateStage
from temporalio.common import RetryPolicy, SearchAttributeKey, VersioningBehavior, WorkerDeploymentVersion, WorkflowIDConflictPolicy
from temporalio.exceptions import ActivityError, ApplicationError, ChildWorkflowError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker, WorkerDeploymentConfig

SHOP = SearchAttributeKey.for_keyword("Shop")
PATIENCE = 8  # seconds
QUEUE = "queue"


@activity.defn
async def say(word: str) -> str:
    return word


@activity.defn
async def third_time() -> str:
    if activity.info().attempt < 3:
        raise ApplicationError("not yet")
    return "third"


@workflow.defn
class Child:
    def __init__(self) -> None:
        self.word = ""

    @workflow.run
    async def run(self, what: str) -> str:
        if what == "fail":
            raise ApplicationError("no")
        if what == "wait":
            await asyncio.sleep(3600)
        if what == "signal":
            await workflow.wait_condition(lambda: self.word != "")
        return self.word or "done"

    @workflow.signal
    def tell(self, word: str) -> None:
        self.word = word


@workflow.defn
class Parent:
    @workflow.run
    async def run(self, what: str, policy: str) -> str:
        close = workflow.ParentClosePolicy[policy]
        child = await workflow.start_child_workflow(Child.run, what, id=workflow.info().workflow_id + "-child", parent_close_policy=close)
        if what == "signal":
            await child.signal(Child.tell, "hello")
        if what == "wait":
            return "left"
        try:
            return await child
        except ChildWorkflowError:
            return "failed"


@workflow.defn
class CancelsChild:
    @workflow.run
    async def run(self) -> str:
        child = await workflow.start_child_workflow(Child.run, "wait")
        child.cancel()
        try:
            return await child
        except ChildWorkflowError as e:
            return type(e.cause).__name__


@workflow.defn
class Again:
    @workflow.run
    async def run(self, n: int) -> int:
        if n < 3:
            workflow.continue_as_new(n + 1)
        return n


@workflow.defn
class Counter:
    def __init__(self) -> None:
        self.n, self.is_over = 0, False

    @workflow.run
    async def run(self) -> int:
        await workflow.wait_condition(lambda: self.is_over)
        return self.n

    @workflow.update
    async def add(self, n: int) -> int:
        self.n += await workflow.execute_activity(say, str(n), start_to_close_timeout=timedelta(seconds=5)) and n
        return self.n

    @workflow.signal
    def finish(self) -> None:
        self.is_over = True

    @workflow.query
    def count(self) -> int:
        return self.n


@workflow.defn
class Attributes:
    @workflow.run
    async def run(self) -> str:
        workflow.upsert_search_attributes([SHOP.value_set("tea")])
        await asyncio.sleep(1)
        return workflow.info().typed_search_attributes.get(SHOP)


@workflow.defn(versioning_behavior=VersioningBehavior.PINNED)
class Pinned:
    @workflow.run
    async def run(self) -> str:
        return "done"


@workflow.defn
class Retries:
    @workflow.run
    async def run(self) -> str:
        await asyncio.sleep(1)
        try:
            policy = RetryPolicy(initial_interval=timedelta(seconds=1))
            return await workflow.execute_activity(third_time, start_to_close_timeout=timedelta(seconds=10), retry_policy=policy)
        except ActivityError:
            return "failed"


WORKFLOWS = [Child, Parent, CancelsChild, Again, Counter, Attributes, Retries]


class Trials:
    """Each method tries one thing, and returns (what came, what should)."""

    def __init__(self, env: WorkflowEnvironment, skips: bool) -> None:
        self.env, self.client, self.skips = env, env.client, skips
        self.space = env.client.namespace

    async def run(self, workflow_run, *args, **options):
        return await self.client.execute_workflow(workflow_run, args=args, id=str(uuid.uuid4()), task_queue=QUEUE, **options)

    async def start(self, workflow_run, *args, **options):
        return await self.client.start_workflow(workflow_run, args=args, id=options.pop("id", None) or str(uuid.uuid4()), task_queue=QUEUE, **options)

    async def child_workflows(self):
        """Child workflows: result, failure, signal"""
        return [await self.run(Parent.run, what, "TERMINATE") for what in ("work", "fail", "signal")], ["done", "failed", "hello"]

    async def child_canceled(self):
        """A child canceled by its parent"""
        return await self.run(CancelsChild.run), "CancelledError"

    async def after_parent(self, policy):
        parent = await self.start(Parent.run, "wait", policy)
        await parent.result()
        await asyncio.sleep(1)
        child = self.client.get_workflow_handle(parent.id + "-child")
        return (await child.describe()).status.name

    async def close_policy_terminate(self):
        """Parent close policy: terminate the child, the default"""
        return await self.after_parent("TERMINATE"), "TERMINATED"

    async def close_policy_cancel(self):
        """Parent close policy: cancel the child"""
        return await self.after_parent("REQUEST_CANCEL"), "CANCELED"

    async def clock_after_child(self):
        """Skipping time while a child outlives its parent"""
        if not self.skips:
            return "real time", "real time"
        await self.after_parent("ABANDON")
        try:
            await asyncio.wait_for(self.env.sleep(600), PATIENCE / 2)
        except asyncio.TimeoutError:
            return "it waits in real time", "time is skipped"
        return "time is skipped", "time is skipped"

    async def continue_as_new(self):
        """Continue-as-new"""
        return await self.run(Again.run, 1), 3

    async def updates(self):
        """Signals, queries and updates"""
        counter = await self.start(Counter.run)
        came = [await counter.execute_update(Counter.add, 2), await counter.query(Counter.count)]
        await counter.signal(Counter.finish)
        return [*came, await counter.result()], [2, 2, 2]

    async def with_start(self):
        """Signal with start, update with start"""
        child = await self.start(Child.run, "signal", start_signal="tell", start_signal_args=["hello"])
        start = WithStartWorkflowOperation(Counter.run, id=str(uuid.uuid4()), task_queue=QUEUE, id_conflict_policy=WorkflowIDConflictPolicy.FAIL)
        update = await self.client.start_update_with_start_workflow(Counter.add, 5, wait_for_stage=WorkflowUpdateStage.COMPLETED, start_workflow_operation=start)
        return [await child.result(), await update.result()], ["hello", 5]

    async def search_attributes(self):
        """Search attributes: define, set, read in the workflow"""
        kinds = {SHOP.name: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD}
        await self.client.operator_service.add_search_attributes(operator.AddSearchAttributesRequest(namespace=self.space, search_attributes=kinds))
        return await self.run(Attributes.run), "tea"

    async def listing(self):
        """Listing and counting workflows"""
        await self.run(Again.run, 3)
        for _ in range(20):
            found = [w.workflow_type async for w in self.client.list_workflows("WorkflowType = 'Again'")]
            if found:
                break
            await asyncio.sleep(0.2)
        return sorted(set(found)), ["Again"]

    async def schedules(self):
        """Schedules"""
        id = str(uuid.uuid4())
        action = ScheduleActionStartWorkflow(Again.run, 3, id=id, task_queue=QUEUE)
        schedule = await self.client.create_schedule(id, Schedule(action=action, spec=ScheduleSpec(intervals=[ScheduleIntervalSpec(every=timedelta(seconds=1))])))
        await self.env.sleep(3)
        came = (await schedule.describe()).info.num_actions
        await schedule.delete()
        return came > 0, True

    async def worker_versions(self):
        """Worker versions"""
        version = WorkerDeploymentVersion("shop", "1")
        config = WorkerDeploymentConfig(version=version, use_worker_versioning=True)
        async with Worker(self.client, task_queue="versions", workflows=[Pinned], deployment_config=config):
            request = service.SetWorkerDeploymentCurrentVersionRequest(namespace=self.space, deployment_name="shop", version="shop.1", build_id="1")
            for left in range(5, -1, -1):  # the server hears of the worker after a moment
                try:
                    await self.client.workflow_service.set_worker_deployment_current_version(request)
                    break
                except Exception:
                    if left == 0:
                        raise
                    await asyncio.sleep(0.5)
            return await self.client.execute_workflow(Pinned.run, id=str(uuid.uuid4()), task_queue="versions"), "done"

    async def reset(self):
        """Resetting a workflow"""
        over = await self.start(Again.run, 3)
        await over.result()
        request = service.ResetWorkflowExecutionRequest(
            namespace=self.space, workflow_execution=common.WorkflowExecution(workflow_id=over.id), reason="again", request_id=str(uuid.uuid4()), workflow_task_finish_event_id=4
        )
        run = await self.client.workflow_service.reset_workflow_execution(request)
        return await self.client.get_workflow_handle(over.id, run_id=run.run_id).result(), 3

    async def batches(self):
        """Batch operations"""
        waits = await self.start(Child.run, "signal")
        await asyncio.sleep(1)  # until it is listed
        request = service.StartBatchOperationRequest(
            namespace=self.space, job_id=str(uuid.uuid4()), reason="over", visibility_query=f"WorkflowId = '{waits.id}'", termination_operation=batch.BatchOperationTermination(identity="me")
        )
        await self.client.workflow_service.start_batch_operation(request)
        await asyncio.sleep(3)
        return (await waits.describe()).status.name, "TERMINATED"

    async def activity_alone(self):
        """An activity without a workflow"""
        return await self.client.execute_activity(say, "hello", id=str(uuid.uuid4()), task_queue=QUEUE, start_to_close_timeout=timedelta(seconds=5)), "hello"

    async def many_at_once(self):
        """50 workflows with timers and retries at once"""
        came = await asyncio.gather(*(asyncio.wait_for(self.run(Retries.run), PATIENCE * 0.8) for _ in range(50)), return_exceptions=True)
        return f"{sum(x == 'third' for x in came)} of 50 finished", "50 of 50 finished"


async def tried(name: str, skips: bool) -> list[str]:
    """What came of one trial, on a server of its own."""
    if skips:
        env = await WorkflowEnvironment.start_time_skipping(test_server_existing_path=os.environ["TEMPORAL_TEST_SERVER"])
    else:
        env = await WorkflowEnvironment.start_local(dev_server_existing_path=os.environ["TEMPORAL_DEV_SERVER"], dev_server_log_level="never")
    try:
        async with Worker(env.client, task_queue=QUEUE, workflows=WORKFLOWS, activities=[say, third_time]):
            came, expected = await asyncio.wait_for(getattr(Trials(env, skips), name)(), PATIENCE)
            return ["works", ""] if came == expected else ["wrong", f"{came}, not {expected}"]
    except asyncio.TimeoutError:
        return ["wrong", f"nothing came within {PATIENCE} seconds"]
    except Exception as e:
        return ["refused", str(e)]
    finally:
        await env.shutdown()


async def main() -> None:
    logging.disable(logging.CRITICAL)
    names = [name for name, trial in vars(Trials).items() if getattr(trial, "__doc__", None) and not name.startswith("_")]
    rows = []
    for name in names:
        skipping, dev = await asyncio.gather(tried(name, True), tried(name, False))
        rows.append([getattr(Trials, name).__doc__, skipping, dev])
        print(*rows[-1], sep=" | ", flush=True)
    print(json.dumps(rows))


if __name__ == "__main__":
    asyncio.run(main())
