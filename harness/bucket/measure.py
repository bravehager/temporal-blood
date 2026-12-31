#!/usr/bin/env python3
"""Our server on a bucket beside a file, memory and Temporal's dev server.

    harness/bucket/measure.py [--seconds N] [--polls N] [SERVER...]

SERVER is one or more of `memory`, `file`, `minio`, `express`, `standard`,
`mixed` and `temporal`. `minio` is the bucket as it is. With the next three the
server waits before each request as long as S3 would take by published numbers
(harness/bucket/server.blood). `temporal` is Temporal's dev server with a new
SQLite file.

Needs Linux with four cores, a server that speaks S3 with the environment of
docs/TESTING.md, and these programs in build/:

    blood build temporal.server.cmd.main --release -o build/temporal-blood-server
    blood build temporal.bucket_harness.main --release -o build/temporal-bucket-server
    blood build temporal.perf.worker.main --release -o build/temporal-perf-worker
    cargo build --release --manifest-path harness/perf/rust/Cargo.toml --target-dir build/perf-rust

Each run has a new server, worker and prefix in the bucket. The server has two
cores, which it shares with the store, and the client and the worker have one
each.
"""
import argparse
import os
import re
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

BUILD = Path(__file__).resolve().parents[2] / "build"
# What to do: kind, its size, how many at once.
LOADS = {
    "1 activity, 20 at once": ("steps", 1, 20),
    "10 activities, 20 at once": ("steps", 10, 20),
    "10 activities, alone": ("steps", 10, 1),
    "calls, alone": ("calls", 0, 1),
    "calls, 20 at once": ("calls", 0, 20),
}


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def server_command(name, port, folder):
    prefix = f"{os.environ.get('TEMPORAL_BLOOD_BUCKET', '')}/measure/{uuid.uuid4()}"
    if name == "memory":
        return [str(BUILD / "temporal-blood-server"), port]
    if name == "file":
        return [str(BUILD / "temporal-blood-server"), port, "--db-filename", f"{folder}/temporal.db"]
    if name == "temporal":
        return [str(BUILD / "temporal-cli/temporal"), "server", "start-dev", "--headless", "--ip", "127.0.0.1", "--port", port, "--db-filename", f"{folder}/temporal.db", "--sqlite-pragma", "journal_mode=wal", "--log-level", "error"]
    return [str(BUILD / "temporal-bucket-server"), port, prefix, "none" if name == "minio" else name]


def cpu(process):
    fields = Path(f"/proc/{process.pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) * 10


def requests(log):
    """The last line of counts that a server on a bucket wrote."""
    lines = [x for x in Path(log).read_text().splitlines() if re.fullmatch(r"\d+( \d+){5}", x)]
    return [int(x) for x in lines[-1].split()] if lines else [0] * 6


def run(name, load, seconds, polls):
    kind, size, at_once = LOADS[load]
    port = str(free_port())
    address = f"127.0.0.1:{port}"
    with tempfile.TemporaryDirectory() as folder:
        log = f"{folder}/server.log"
        server = subprocess.Popen(["taskset", "-c", "0,1", *server_command(name, port, folder)], stdout=subprocess.DEVNULL, stderr=open(log, "w"))
        started = [server]
        try:
            time.sleep(6 if name == "temporal" else 2.5)
            worker = subprocess.Popen(["taskset", "-c", "3", str(BUILD / "temporal-perf-worker"), address, "q", "1000", str(polls)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            started.append(worker)
            time.sleep(1)
            client = ["taskset", "-c", "2", str(BUILD / "perf-rust/release/temporal-perf-rust")]
            before, sent = [cpu(p) for p in started], requests(log)
            what = ["calls", address, "q", str(at_once), str(seconds)] if kind == "calls" else ["load", address, "q", kind, str(size), str(at_once), str(seconds)]
            said = subprocess.run([*client, *what], capture_output=True, text=True, timeout=120)
            after = [cpu(p) for p in started]
            time.sleep(1.2 if name not in ("memory", "file", "temporal") else 0)
            now = requests(log)
            if said.returncode != 0:
                return f"failed: {said.stderr.strip()[-300:]}"
            if kind == "calls":
                return " | ".join(said.stdout.strip().splitlines())
            done = int(said.stdout.split()[0])
            each = [(b - a) / done for a, b in zip(sent, now)]
            memory = int(re.search(r"VmHWM:\s+(\d+)", Path(f"/proc/{server.pid}/status").read_text())[1]) // 1024
            asked = f"puts {each[0]:.2f}, gets {each[1]:.2f}, deletes {each[3]:.2f}, {each[4] / 1024:.0f} KB sent" if any(now) else "no requests"
            return f"{said.stdout.strip()} | per workflow: {asked}, server {(after[0] - before[0]) / done:.2f} ms, worker {(after[1] - before[1]) / done:.2f} ms | server at {(after[0] - before[0]) / seconds / 10:.0f}% of a core, {memory} MB"
        finally:
            for p in started:
                p.kill()
                p.wait()


def main():
    args = argparse.ArgumentParser()
    args.add_argument("--seconds", type=int, default=5)
    args.add_argument("--polls", type=int, default=40)
    args.add_argument("--load", action="append")
    args.add_argument("servers", nargs="*", default=["file", "minio", "express", "standard"])
    args = args.parse_args()
    for load in args.load or LOADS:
        if load not in LOADS:
            sys.exit(f"no such load: {load}")
        for name in args.servers:
            print(f"{load:26} {name:9} {run(name, load, args.seconds, args.polls)}", flush=True)


if __name__ == "__main__":
    main()
