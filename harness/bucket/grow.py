#!/usr/bin/env python3
"""The SQLite disk in a bucket as its database grows.

    harness/bucket/grow.py [MB...]        10 100 1000 by default

Needs what measure.py needs, and the folder where MinIO keeps the bucket, in
$MINIO_BUCKET_FOLDER, to see the sizes of objects. The bucket is as near as it
is. At each size: what a workflow writes over 20 seconds, what checkpoints
write, and how long until a new server has answered a client's first start of a
workflow, after the one before was killed (`start`) and while it is still busy
(`takeover`). With $ALSO, a path to another build of the server, that one starts
first each time, on the same data, for comparison. $CACHE_MB is how much memory
unchanged pages may take, 256 by default.
"""
import os
import re
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

from measure import BUILD, free_port, requests

FOLDER = Path(os.environ["MINIO_BUCKET_FOLDER"])
CLIENT = str(BUILD / "perf-rust/release/temporal-perf-rust")
prefix = f"grow/{uuid.uuid4()}"
folder = tempfile.TemporaryDirectory()
servers = []


def objects(kind):
    """What the bucket has: name to bytes. MinIO keeps small ones inside xl.meta."""
    out = {}
    for meta in (FOLDER / prefix / kind).rglob("xl.meta"):
        try:
            parts = list(meta.parent.rglob("part.*"))
            out[str(meta.parent.relative_to(FOLDER / prefix))] = sum(p.stat().st_size for p in parts) or meta.stat().st_size
        except FileNotFoundError:
            pass  # deleted meanwhile
    return out


def file_mb():
    """The database's length, from the newest checkpoint's root."""
    roots = sorted((FOLDER / prefix / "root").rglob("xl.meta")) if (FOLDER / prefix / "root").exists() else []
    for meta in reversed(roots):
        try:
            data = b"".join(p.read_bytes() for p in meta.parent.rglob("part.*")) or meta.read_bytes()
        except FileNotFoundError:
            continue
        at = data.find(b"TBroo001")
        if at >= 0:
            return struct.unpack_from("<Q", data, at + 8)[0] / 1e6
    return 0


def serve(program=str(BUILD / "temporal-bucket-server")):
    port = str(free_port())
    log = f"{folder.name}/{port}.log"
    p = subprocess.Popen(["taskset", "-c", "0,1", program, port, f"{os.environ['TEMPORAL_BLOOD_BUCKET']}/{prefix}", "none", "4", os.environ.get("CACHE_MB", "256")], stdout=subprocess.DEVNULL, stderr=open(log, "w"))
    servers.append(p)
    return p, f"127.0.0.1:{port}", log


def worker(address):
    p = subprocess.Popen(["taskset", "-c", "3", str(BUILD / "temporal-perf-worker"), address, "q", "1000", "40"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    servers.append(p)
    return p


def load(address, seconds, at_once=20, size=10):
    said = subprocess.run(["taskset", "-c", "2", CLIENT, "load", address, "q", "steps", str(size), str(at_once), str(seconds)], capture_output=True, text=True, timeout=seconds + 120)
    if said.returncode:
        sys.exit(f"the client failed: {said.stderr[-300:]}")
    return int(said.stdout.split()[0]), said.stdout.strip()


def until_answer(address, begun):
    """Seconds from `begun` until a client's start of a workflow is answered."""
    while time.time() - begun < 1800:
        # No worker is needed for that, and none has this queue.
        said = subprocess.run([CLIENT, "start", address, "nobody", str(uuid.uuid4())], capture_output=True, text=True, timeout=1800)
        if said.returncode == 0:
            return time.time() - begun
        time.sleep(0.02)
    sys.exit("the new server never answered")


try:
    server, address, log = serve()
    time.sleep(2)
    work = worker(address)
    time.sleep(1)
    for target in [int(x) for x in sys.argv[1:]] or [10, 100, 1000]:
        begun = time.time()
        while file_mb() < target:
            # IDs come again, which is allowed once a workflow is closed.
            load(address, 10)
        filled = time.time() - begun
        before, pages = requests(log), objects("pages")
        done, said = load(address, 20)
        time.sleep(1.5)
        after, pages_after = requests(log), objects("pages")
        each = [(b - a) / done for a, b in zip(before, after)]
        fresh = [n for k, n in pages_after.items() if k not in pages]
        now = file_mb()
        memory = int(re.search(r"VmHWM:\s+(\d+)", Path(f"/proc/{server.pid}/status").read_text())[1]) // 1024
        print(f"{now:.0f} MB, after {filled:.0f} s of filling: {said}", flush=True)
        print(f"  per workflow: {each[4] / 1024:.0f} KB in {each[0]:.2f} PUTs, {each[1]:.3f} GETs of {each[5] / 1024:.0f} KB, {each[3]:.2f} deletes; {memory} MB of memory", flush=True)
        print(f"  checkpoints in those 20 s: {len(fresh)}, {sum(fresh) / 1e6:.1f} MB in all, so {sum(fresh) / done / 1024:.0f} KB per workflow; pages in the bucket {sum(pages_after.values()) / 1e6:.0f} MB, log {len(objects('log'))} objects of {sum(objects('log').values()) / 1e6:.1f} MB", flush=True)
        # Killed, and a new one.
        load(address, 3)
        for p in (work, server):
            p.send_signal(signal.SIGKILL)
            p.wait()
        logged = objects("log")
        programs = {"this build": str(BUILD / "temporal-bucket-server")}
        if os.environ.get("ALSO"):
            programs = {"the other build": os.environ["ALSO"], **programs}
        for when in ("right after a load", "after 40 quiet seconds"):
            for name, program in programs.items():
                begun = time.time()
                other, address, _ = serve(program)
                print(f"  start {when}, {name}: {until_answer(address, begun):.2f} s", flush=True)
                if when == "right after a load" and name == "this build":
                    time.sleep(42)  # it deletes the tasks that are done
                other.kill()
                other.wait()
        begun = time.time()
        server, address, log = serve()
        took = until_answer(address, begun)
        work = worker(address)
        time.sleep(1)
        print(f"  start after a kill: {took:.2f} s, from {len(logged)} objects of the log with {sum(logged.values()) / 1e6:.1f} MB", flush=True)
        # A third while this one is busy.
        busy = subprocess.Popen(["taskset", "-c", "2", CLIENT, "load", address, "q", "steps", "10", "20", "4"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        servers.append(busy)
        time.sleep(2)
        if os.environ.get("ALSO"):
            begun = time.time()
            other, there, _ = serve(os.environ["ALSO"])
            print(f"  takeover by the other build: {until_answer(there, begun):.2f} s", flush=True)
            other.kill()
            other.wait()
            busy.kill()
            server.wait()
            # Back to this one, busy again.
            server, address, log = serve()
            until_answer(address, time.time())
            servers.append(worker(address))
            busy = subprocess.Popen(["taskset", "-c", "2", CLIENT, "load", address, "q", "steps", "10", "20", "4"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            servers.append(busy)
            time.sleep(2)
        begun = time.time()
        former, _ = server, log
        server, address, log = serve()
        took = until_answer(address, begun)
        idle = worker(address)
        print(f"  takeover from a busy one: {took:.2f} s; it ended: {former.wait(timeout=60) is not None}", flush=True)
        busy.kill()
        work.kill()
        work = idle
finally:
    for p in servers:
        if p.poll() is None:
            p.kill()
        p.wait()
    shutil.rmtree(FOLDER / prefix, ignore_errors=True)
