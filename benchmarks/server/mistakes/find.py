#!/usr/bin/env python3
"""In how many runs is each mistake of shop.py found?

usage: find.py SERVER_BINARY [--faults "workers_fail=often ..."] [--seeds N] [--first N] [--story]
Without --faults it is an ordinary test that skips time. With --plain, SERVER_BINARY is
Temporal's test server, which has one clock and no faults, so one run comes after another."""

import argparse
import asyncio
import collections
import logging
import time

from google.protobuf.duration_pb2 import Duration
from temporalio.api.workflowservice.v1 import DescribeNamespaceRequest, RegisterNamespaceRequest
from temporalio.client import Client
from temporalio.runtime import LoggingConfig, Runtime, TelemetryConfig, TelemetryFilter
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import UnsandboxedWorkflowRunner, Worker

from shop import WORKFLOWS, Activities, World

# The SDK warns of every answer that comes too late, and there are many.
logging.disable(logging.CRITICAL)
Runtime.set_default(Runtime(telemetry=TelemetryConfig(logging=LoggingConfig(filter=TelemetryFilter(core_level="ERROR", other_level="ERROR")))))


async def try_out(env, workflow, seed, faults):
    """Runs the workflow in a namespace of its own. Returns what was wrong, and the story."""
    service, name = env.client.workflow_service, f"{workflow.__name__}-{seed}"
    await service.register_namespace(RegisterNamespaceRequest(
        namespace=name, workflow_execution_retention_period=Duration(seconds=86_400), data={"faults": f"seed={seed} {faults}"} if faults else {}))
    client = Client(**{**env.client.config(), "namespace": name})
    world = World()
    async with worker(client, workflow, world):
        try:
            end = await asyncio.wait_for(client.execute_workflow(workflow.run, name, id=name, task_queue="shop"), 20)
            world.check(name, end)
            wrong = None
        except Exception as e:
            wrong = f"{type(e).__name__}: {e}"
    story = (await service.describe_namespace(DescribeNamespaceRequest(namespace=name))).namespace_info.data.get("story", "")
    return wrong, story


def worker(client, workflow, world):
    a = Activities(world)
    return Worker(client, task_queue="shop", workflows=[workflow], workflow_runner=UnsandboxedWorkflowRunner(),
                  activities=[a.price, a.charge, a.charge_without_key, a.refund, a.ship, a.recall])


async def plain(args):
    async with await WorkflowEnvironment.start_time_skipping(test_server_existing_path=args.server) as env:
        for workflow in WORKFLOWS:
            world, found, begun = World(), 0, time.perf_counter()
            async with worker(env.client, workflow, world):
                for n in range(args.seeds):
                    name = f"{workflow.__name__}-{n}"
                    try:
                        world.check(name, await env.client.execute_workflow(workflow.run, name, id=name, task_queue="shop"))
                    except Exception:
                        found += 1
            print(f"{workflow.__name__}: found in {found} of {args.seeds} runs, {args.seeds / (time.perf_counter() - begun):.0f} runs a second", flush=True)


async def main():
    p = argparse.ArgumentParser()
    p.add_argument("server")
    p.add_argument("--faults", default="")
    p.add_argument("--seeds", type=int, default=100)
    p.add_argument("--first", type=int, default=0)
    p.add_argument("--at-once", type=int, default=20)
    p.add_argument("--story", action="store_true")
    p.add_argument("--plain", action="store_true")
    args = p.parse_args()
    if args.plain:
        return await plain(args)
    async with await WorkflowEnvironment.start_local(dev_server_existing_path=args.server, dev_server_extra_args=["--time-skipping"]) as env:
        for workflow in WORKFLOWS:
            begun, turns, found = time.perf_counter(), asyncio.Semaphore(args.at_once), []

            async def one(seed):
                async with turns:
                    wrong, story = await try_out(env, workflow, seed, args.faults)
                    if wrong:
                        found.append((seed, wrong, story))

            await asyncio.gather(*(one(seed) for seed in range(args.first, args.first + args.seeds)))
            print(f"{workflow.__name__}: found in {len(found)} of {args.seeds} runs, {args.seeds / (time.perf_counter() - begun):.0f} runs a second", flush=True)
            for why, n in collections.Counter(w.split("\n")[0][:150] for _, w, _ in found).most_common(4):
                print(f"    {n} x {why}")
            if found and args.story:
                seed, wrong, story = min(found, key=lambda f: len(f[2]))
                print(f"  seed {seed}: {wrong.splitlines()[0]}\n    " + story.replace("\n", "\n    "))


asyncio.run(main())
