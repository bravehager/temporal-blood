#!/usr/bin/env python3
"""Our worker beside the Rust one: the same server, client and scenarios.

    harness/perf/compare.py [--server SERVER] [ROUNDS [SCENARIO...]]

SERVER is `ours`, which keeps everything in memory, `ours-bucket`, `ours-file`
or `temporal-file`. The last two keep it in a new SQLite file. Temporal's dev server
is the one that tools/dev-server.sh downloads.

Needs Linux with four cores or more, and these programs in build/:

    blood build temporal.server.cmd.main -o build/temporal-blood-server
    blood build temporal.perf.worker.main -o build/temporal-perf-worker
    cargo build --release --manifest-path harness/perf/rust/Cargo.toml --target-dir build/perf-rust

Each run has a new server and worker. The worker has a core of its own, so
that the server isn't the limit. Prints the least and the most of all rounds.
"""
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
RUST = str(BUILD / "perf-rust/release/temporal-perf-rust")
BLOOD = str(BUILD / "temporal-perf-worker")
# What follows the address and the queue: how many histories ours keeps. 1000 is
# the default, as it is for Rust.
WORKERS = {"blood": ([BLOOD], []), "no history": ([BLOOD], ["0"]), "rust": ([RUST, "worker"], [])}
OURS = str(BUILD / "temporal-blood-server")
SERVERS = {
    "ours": lambda port, file: [OURS, port],
    "ours-file": lambda port, file: [OURS, port, "--db-filename", file],
    # A new prefix in $TEMPORAL_BLOOD_BUCKET, on the server that docs/TESTING.md says how to start.
    "ours-bucket": lambda port, file: [OURS, port, "--bucket", f"{os.environ['TEMPORAL_BLOOD_BUCKET']}/perf/{uuid.uuid4()}"],
    "temporal-file": lambda port, file: [
        str(BUILD / "temporal-cli/temporal"), "server", "start-dev", "--headless", "--ip", "127.0.0.1", "--port", port, "--db-filename", file, "--sqlite-pragma", "journal_mode=wal", "--log-level", "error"
    ],
}
# What to load the worker with: kind, its size, workflows open at once, seconds.
SCENARIOS = {
    "1 activity": ("steps", 1, 20, 5),
    "10 activities": ("steps", 10, 20, 5),
    "500 activities": ("steps", 500, 1, 1),
    "100 signals": ("signals", 100, 5, 5),
    "50 updates": ("updates", 50, 5, 5),
    "1000 open at once": ("signals", 2, 1000, 3),
    "5 x 100 KB": ("big", 100_000, 10, 5),
}
COLUMNS = ("per s", "p50 ms", "p99 ms", "worker CPU ms", "server CPU ms", "worker MB", "server MB")


def on_cores(cores, command):
    return subprocess.Popen(["taskset", "-c", cores, *command], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def cpu_seconds(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / 100


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_for(port):
    for _ in range(200):
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.1)
    sys.exit("the server didn't start")


def run(server_command, worker, kind, size, at_once, seconds):
    with tempfile.TemporaryDirectory() as folder:
        return run_on(server_command, str(Path(folder) / "temporal.db"), worker, kind, size, at_once, seconds)


def run_on(server_command, file, worker, kind, size, at_once, seconds):
    port = free_port()
    address = f"127.0.0.1:{port}"
    server = on_cores("0,1", server_command(str(port), file))
    wait_for(port)
    # Temporal's opens its port before its default namespace can be used.
    time.sleep(3 if "temporal-cli" in server_command("", "")[0] else 0.5)
    command, options = worker
    process = on_cores("3", [*command, address, "q", *options])
    try:
        time.sleep(0.8)
        before = cpu_seconds(process.pid), cpu_seconds(server.pid)
        load = [RUST, "load", address, "q", kind, str(size), str(at_once), str(seconds)]
        said = subprocess.run(["taskset", "-c", "2", *load], capture_output=True, text=True, timeout=60)
        found = re.match(r"(\d+) done, ([\d.]+) a second, p50 ([\d.]+) ms, p99 ([\d.]+)", said.stdout)
        if not found:
            sys.exit(f"the client failed: {said.stderr.strip()}")
        done = int(found[1])
        used = cpu_seconds(process.pid) - before[0], cpu_seconds(server.pid) - before[1]
        memory = [int(re.search(r"VmHWM:\s+(\d+)", Path(f"/proc/{p.pid}/status").read_text())[1]) / 1024 for p in (process, server)]
        return float(found[2]), float(found[3]), float(found[4]), 1000 * used[0] / done, 1000 * used[1] / done, *memory
    finally:
        for p in (process, server):
            p.kill()
            p.wait()


def shown(value):
    return f"{value:.0f}" if value >= 100 else f"{value:.3g}"


args = sys.argv[1:]
server_name = "ours"
if args[:1] == ["--server"]:
    server_name, args = args[1], args[2:]
rounds = int(args[0]) if args else 3
for name in args[1:] or SCENARIOS:
    for language, worker in WORKERS.items():
        rows = [run(SERVERS[server_name], worker, *SCENARIOS[name]) for _ in range(rounds)]
        spans = [f"{column} {shown(min(values))} to {shown(max(values))}" for column, values in zip(COLUMNS, zip(*rows))]
        print(f"{server_name:13} {name:18} {language:10} {' | '.join(spans)}", flush=True)
