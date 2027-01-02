#!/usr/bin/env python3
"""How fast is the order workflow of benchmarks/testing on a test server, and who
spends the time? One Python process with one worker; the server is a child of it.

usage: orders_on.py KIND SERVER_BINARY [--at-once N] [--seconds N] [--namespaces]
KIND: `skipping` for WorkflowEnvironment.start_time_skipping, `dev` for the dev server
with time skipping for each workflow (start_time_skipping_v2), `auto` for a server that
skips time while a client waits for a result.

Each order has its hour's wait, and activities that fail as in the benchmark, with their
minutes of backoff. Nobody cancels, as that needs another call in each kind."""

import argparse
import asyncio
import contextlib
import json
import logging
import os
import random
import subprocess
import sys
import time
import uuid
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "testing" / "python"))
from orders import Activities, FulfillOrder, Line, Order, Shop, Trouble
from google.protobuf.duration_pb2 import Duration
from temporalio.api.workflowservice.v1 import RegisterNamespaceRequest
from temporalio.client import Client
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import UnsandboxedWorkflowRunner, Worker

logging.getLogger("temporalio.activity").setLevel(logging.CRITICAL)
TICKS = os.sysconf("SC_CLK_TCK")


def cpu(pid):
    """The seconds of CPU that `pid` has used, and its memory in MB now and at most."""
    stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    status = dict(line.split(":", 1) for line in Path(f"/proc/{pid}/status").read_text().splitlines())
    return (int(stat[11]) + int(stat[12])) / TICKS, int(status["VmHWM"].split()[0]) / 1024


def servers():
    """The server's process, and any that it started."""
    found, look = [], [os.getpid()]
    while look:
        children = subprocess.run(["pgrep", "-P", str(look.pop())], stdout=subprocess.PIPE, text=True).stdout.split()
        children = [c for c in children if Path(f"/proc/{c}/comm").exists() and Path(f"/proc/{c}/comm").read_text().strip() != "pgrep"]
        found += children
        look += children
    return found


def random_order(r):
    def trouble(refusable):
        return Trouble(r.randint(0, 3), r.random() < 0.5, refusable and r.randint(0, 7) == 7)

    lines = [Line(r.randint(0, 19), r.randint(1, 5), r.randint(1, 10_000)) for _ in range(r.randint(1, 20))]
    return Order(str(uuid.uuid4()), lines), {name: trouble(name in ("reserve", "charge", "ship")) for name in ("reserve", "charge", "ship", "release", "refund", "recall")}


def check(order, shop, end):
    """What the property of benchmarks/testing checks."""
    kept, paid = shop.shipments - shop.recalled, sum(shop.charges) - shop.refunded
    if end == "shipped":
        assert kept == 1 and paid == sum(line.quantity * line.cents for line in order.lines) and shop.reserved == order.lines
    else:
        assert end == "failed" and kept == 0 and paid == 0 and all(n == 100 for n in shop.stock.values())


async def start(kind, binary):
    if kind == "skipping":
        return await WorkflowEnvironment.start_time_skipping(test_server_existing_path=binary)
    if kind == "dev":
        return await WorkflowEnvironment.start_time_skipping_v2(dev_server_existing_path=binary, dev_server_log_level="never")
    return await WorkflowEnvironment.start_local(dev_server_existing_path=binary, dev_server_log_level="never")


async def main():
    a = argparse.ArgumentParser()
    a.add_argument("kind", choices=["skipping", "dev", "auto"])
    a.add_argument("binary")
    a.add_argument("--at-once", type=int, default=1)
    a.add_argument("--seconds", type=float, default=10)
    a.add_argument("--namespaces", action="store_true", help="a namespace and a worker for each of --at-once")
    a.add_argument("--seed", type=int, default=1)
    args = a.parse_args()
    begun = time.perf_counter()
    env = await start(args.kind, args.binary)
    started = time.perf_counter() - begun
    activities, r, took = Activities(), random.Random(args.seed), []
    steps = [
        activities.reserve_stock, activities.release_stock, activities.charge_card, activities.refund_card,
        activities.ship_parcel, activities.recall_parcel, activities.send_email,
    ]

    def worker(client):
        return Worker(client, task_queue="orders", workflows=[FulfillOrder], activities=steps, workflow_runner=UnsandboxedWorkflowRunner())

    async def orders(client, until):
        while time.perf_counter() < until:
            order, troubles = random_order(r)
            shop = activities.shops[order.id] = Shop(troubles)
            begun = time.perf_counter()
            end = await client.execute_workflow(FulfillOrder.run, order, id=order.id, task_queue="orders", execution_timeout=timedelta(days=1))
            took.append(time.perf_counter() - begun)
            check(order, shop, end)
            if end == "shipped" and len(took) % 50 == 0:  # it waited its hour
                d = await client.get_workflow_handle(order.id).describe()
                assert timedelta(hours=1) <= d.close_time - d.start_time < timedelta(hours=2)
            del activities.shops[order.id]

    clients = [env.client] * args.at_once
    if args.namespaces:
        for i in range(args.at_once):
            await env.client.workflow_service.register_namespace(RegisterNamespaceRequest(namespace=f"test-{i}", workflow_execution_retention_period=Duration(seconds=86_400)))
            clients[i] = Client(**{**env.client.config(), "namespace": f"test-{i}"})
    async with env, contextlib.AsyncExitStack() as workers:
        for client in clients if args.namespaces else [env.client]:
            await workers.enter_async_context(worker(client))
        await asyncio.gather(*(orders(c, time.perf_counter() + 2) for c in clients))  # warms up
        took.clear()
        pids = servers()
        before, mine, begun = [cpu(p)[0] for p in pids], time.process_time(), time.perf_counter()
        await asyncio.gather(*(orders(c, begun + args.seconds) for c in clients))
        wall, mine = time.perf_counter() - begun, time.process_time() - mine
        after = [cpu(p) for p in pids]
        n = len(took)
        took.sort()
        print(json.dumps({
            "kind": args.kind, "binary": Path(args.binary).name, "at_once": args.at_once, "namespaces": args.namespaces, "orders": n,
            "a_minute": round(n / wall * 60), "median_ms": round(took[n // 2] * 1000, 1), "p95_ms": round(took[n * 95 // 100] * 1000, 1),
            "server_cpu_ms": round(sum(x[0] - b for x, b in zip(after, before)) / n * 1000, 2), "python_cpu_ms": round(mine / n * 1000, 2),
            "server_mb": round(sum(x[1] for x in after)), "start_s": round(started, 3),
        }), flush=True)


asyncio.run(main())
