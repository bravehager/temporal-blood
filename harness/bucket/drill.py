#!/usr/bin/env python3
"""Runs servers on a bucket while things go wrong, and checks that they kept their promises.

    harness/bucket/drill.py [--seconds N] [--servers N] [--groups N] [--clients N]
                            [--faults KIND,...] [--every SECONDS] [--seed N] [--mistake NAME] [--keep]

AWS_ENDPOINT_URL has to be a local bucket such as MinIO. Without it the bucket is at
Amazon, with the keys in the environment, and costs money. The bucket itself has no
faults then, and --most-puts and --most-bytes end it all.

It starts servers (harness/bucket/server.blood, built as build/temporal-bucket-server),
workers and the checker of harness/perf/rust (`audit.rs`) against the bucket. Every few seconds one fault
begins, at a random server, and ends again. While the bucket has one, the server sometimes dies as well, or a group
moves. In front of the bucket and between the
servers it has proxies, so each server can have troubles of its own:

    kill       the process is killed and starts again
    stop       it is stopped for some seconds, and goes on
    memory     its memory limit drops until the kernel kills it
    clock      its time of day jumps, for some seconds, by up to ten minutes
    far-clock  by two hours, so the bucket refuses its requests
    cut        no connection to the bucket, old ones break
    silent     the bucket doesn't answer, and connections stay open
    busy       half of the requests get 503 SlowDown
    lost       a third of the requests is done, and the connection breaks before the answer
    late       writes get there seconds later, whoever still waits
    partial    a third of the answers ends in the middle
    trickle    answers come slowly
    flip       a tenth of the objects read has a wrong byte
    full       the bucket takes no more writes
    alone      the other servers can't reach it
    move       a group goes to another server, as planned

The last line says what the checker found. The exit code is 1 if a promise was broken.
"""
import argparse
import asyncio
import collections
import os
import random
import re
import signal
import subprocess
import sys
import threading
import time

KINDS = re.findall(r"^    ([a-z-]+)  +\S", __doc__, re.M)
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SERVER = os.path.join(ROOT, "build/temporal-bucket-server")
RUST = os.path.join(ROOT, "build/perf-rust/release/temporal-perf-rust")
CGROUP = "/sys/fs/cgroup/memory/temporal-blood-drill"


# What the bucket does wrong needs the proxy in front of it.
OF_BUCKET = {"cut", "silent", "busy", "lost", "late", "partial", "trickle", "flip", "full"}


class Bucket:
    """The bucket as one server sees it."""

    def __init__(self, host, port):
        self.host, self.port, self.fault, self.open, self.counts = host, port, "", set(), collections.Counter()

    async def read_message(self, r, head=None):
        head = head or await r.readuntil(b"\r\n\r\n")
        low = head.lower()
        m = re.search(rb"\r\ncontent-length: *(\d+)", low)
        if m:
            return head, await r.readexactly(int(m[1]))
        if b"transfer-encoding: chunked" in low:
            body = b""
            while True:
                line = await r.readline()
                body += line
                size = int(line.split(b";")[0], 16)
                body += await r.readexactly(size + 2)
                if size == 0:
                    return head, body
        return head, b""

    async def ask(self, head, body):
        r, w = await asyncio.open_connection(self.host, self.port)
        try:
            w.write(head + body)
            await w.drain()
            answer = await r.readuntil(b"\r\n\r\n")
            # Nothing follows that, whatever length it says.
            if head.startswith(b"HEAD") or b" 304 " in answer[:20] or b" 204 " in answer[:20]:
                return answer, b""
            return await self.read_message(r, answer)
        finally:
            w.close()

    async def serve(self, r, w):
        self.open.add(w)
        try:
            while True:
                head, body = await self.read_message(r)
                fault, writes = self.fault, head.startswith((b"PUT", b"DELETE"))
                hit = fault and random.random() < {"busy": 0.5, "lost": 0.33, "partial": 0.33, "flip": 0.1}.get(fault, 1)
                if hit:
                    self.counts[fault] += 1
                if fault == "cut":
                    return
                if fault == "silent":
                    while self.fault == "silent":
                        await asyncio.sleep(0.05)
                    return
                if (fault == "busy" and hit) or (fault == "full" and writes):
                    status = b"503 Slow Down" if fault == "busy" else b"507 Insufficient Storage"
                    w.write(b"HTTP/1.1 " + status + b"\r\nContent-Length: 0\r\n\r\n")
                    await w.drain()
                    continue
                if fault == "late" and writes:
                    # It is done even if nobody waits for it any more.
                    answer = await asyncio.shield(asyncio.create_task(self.ask_later(head, body, random.uniform(0.5, 4))))
                else:
                    answer = await self.ask(head, body)
                if fault == "lost" and hit:
                    return
                head, body = answer
                if fault == "flip" and hit and len(body) > 40 and b" 20" in head[:13]:
                    at = random.randrange(len(body))
                    body = body[:at] + bytes([body[at] ^ (1 << random.randrange(8))]) + body[at + 1:]
                if fault == "partial" and hit and len(body) > 1:
                    w.write(head + body[:len(body) // 2])
                    await w.drain()
                    return
                if fault == "trickle":
                    w.write(head)
                    for i in range(0, len(body), 4096):
                        w.write(body[i:i + 4096])
                        await w.drain()
                        await asyncio.sleep(0.05)
                else:
                    w.write(head + body)
                await w.drain()
        except (asyncio.IncompleteReadError, ConnectionError, OSError, asyncio.LimitOverrunError, ValueError):
            pass
        finally:
            self.open.discard(w)
            w.close()

    async def ask_later(self, head, body, seconds):
        await asyncio.sleep(seconds)
        return await self.ask(head, body)

    def begin(self, fault):
        self.fault = fault
        if fault == "cut":
            for w in list(self.open):
                w.transport.abort()


class Door:
    """The way of other servers to one."""

    def __init__(self, port):
        self.port, self.closed, self.open = port, False, set()

    async def serve(self, r, w):
        if self.closed:
            return w.transport.abort()
        try:
            r2, w2 = await asyncio.open_connection("127.0.0.1", self.port)
        except OSError:
            return w.transport.abort()
        self.open |= {w, w2}

        async def pump(a, b):
            try:
                while data := await a.read(65536):
                    b.write(data)
                    await b.drain()
            except (ConnectionError, OSError):
                pass
            b.close()

        await asyncio.gather(pump(r, w2), pump(r2, w))
        self.open -= {w, w2}

    def begin(self):
        self.closed = True
        for w in list(self.open):
            w.transport.abort()


class Server:
    def __init__(self, i, a, env):
        self.i, self.port = i, a.port + i
        self.clock = f"{a.dir}/clock.{i}"
        self.log = open(f"{a.dir}/server.{i}", "a")
        self.most, self.spent = (a.most_puts // a.servers, a.most_bytes // a.servers), (0, 0)
        if a.is_local:
            env = dict(env, AWS_ENDPOINT_URL=f"http://127.0.0.1:{a.port + 100 + i}")
        self.env = dict(env, TEMPORAL_BLOOD_ADDRESS=f"127.0.0.1:{a.port + 200 + i}", TEMPORAL_BLOOD_CLOCK=self.clock, TEMPORAL_BLOOD_MISTAKE=a.mistake)
        self.args = [SERVER, str(self.port), a.bucket, a.latency, "64", "500", "1500", str(a.groups), str(a.namespaces)]
        self.core, self.starts, self.process = str(i % os.cpu_count()), 0, None
        self.start()

    def start(self):
        self.starts += 1
        # What earlier lives have spent counts. Each says so every 200 writes.
        puts = bytes_read = 0
        for life in open(self.log.name).read().split("LIFE"):
            said = re.findall(r"^spent (\d+) (\d+)$", life, re.M)
            if said:
                puts, bytes_read = puts + int(said[-1][0]) + 200, bytes_read + int(said[-1][1])
        self.log.write("LIFE\n")
        self.log.flush()
        self.spent = (puts, bytes_read)
        self.env.update(TEMPORAL_BLOOD_MOST_PUTS=str(max(self.most[0] - puts, 1)), TEMPORAL_BLOOD_MOST_BYTES=str(max(self.most[1] - bytes_read, 1)))
        self.process = subprocess.Popen(["taskset", "-c", self.core, *self.args], env=self.env, stdout=self.log, stderr=self.log)

    def kill(self):
        self.process.kill()
        return self.process.wait()

    def shift(self, seconds):
        with open(self.clock, "w") as f:
            f.write(str(seconds))

    def squeeze(self):
        """The kernel kills it when it needs more than it has."""
        try:
            os.makedirs(CGROUP, exist_ok=True)
            resident = int(open(f"/proc/{self.process.pid}/statm").read().split()[1]) * 4096
            open(CGROUP + "/memory.limit_in_bytes", "w").write(str(8 << 30))
            open(CGROUP + "/cgroup.procs", "w").write(str(self.process.pid))
            open(CGROUP + "/memory.limit_in_bytes", "w").write(str(max(resident // 4, 8 << 20)))
        except OSError as e:
            print(f"    no cgroup: {e}; it is killed instead")
            self.process.kill()


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--seconds", type=int, default=60)
    p.add_argument("--servers", type=int, default=2)
    p.add_argument("--groups", type=int, default=3)
    p.add_argument("--namespaces", type=int, default=4)
    p.add_argument("--clients", type=int, default=40)
    p.add_argument("--every", type=float, default=6)
    p.add_argument("--faults", default=",".join(KINDS))
    p.add_argument("--latency", default="none")
    p.add_argument("--seed", type=int, default=random.randrange(1 << 30))
    p.add_argument("--port", type=int, default=7500)
    p.add_argument("--mistake", default="", help="one that the servers make (harness/bucket/server.blood), which the checker has to find")
    p.add_argument("--most-puts", type=int, default=1 << 50)
    p.add_argument("--most-bytes", type=int, default=1 << 60)
    p.add_argument("--poison", action="store_true", help="a client asks again and again for what crashes a server that makes the mistake `trap`")
    p.add_argument("--single", action="store_true", help="never two faults at once")
    p.add_argument("--keep", action="store_true", help="leave the servers' logs, and the bucket")
    a = p.parse_args()
    random.seed(a.seed)
    kinds = [k for k in a.faults.split(",") if k]
    assert all(k in KINDS for k in kinds), f"faults are {KINDS}"
    at = re.fullmatch(r"http://(127.0.0.1|localhost):(\d+)/?", os.environ.get("AWS_ENDPOINT_URL", ""))
    a.is_local = at is not None
    if not a.is_local:
        assert "AWS_ENDPOINT_URL" not in os.environ, "AWS_ENDPOINT_URL has to be a local bucket"
        assert a.most_puts < 1 << 50 and a.most_bytes < 1 << 60, "at Amazon it needs --most-puts and --most-bytes"
        kinds = [k for k in kinds if k not in OF_BUCKET]
    a.bucket = os.environ.get("TEMPORAL_BLOOD_BUCKET", "drill") + f"/drill-{a.seed}-{os.getpid()}"
    a.dir = os.path.join(ROOT, f"build/drill-{a.seed}-{os.getpid()}")
    os.makedirs(a.dir, exist_ok=True)
    print(f"seed {a.seed}, logs in {a.dir}", flush=True)

    loop = asyncio.new_event_loop()
    buckets = [Bucket(*(at.groups() if at else ("", 0))) for _ in range(a.servers)]
    doors = [Door(a.port + i) for i in range(a.servers)]

    async def listen():
        for i in range(a.servers):
            await asyncio.start_server(buckets[i].serve, "127.0.0.1", a.port + 100 + i, limit=1 << 20)
            await asyncio.start_server(doors[i].serve, "127.0.0.1", a.port + 200 + i)

    threading.Thread(target=loop.run_forever, daemon=True).start()
    asyncio.run_coroutine_threadsafe(listen(), loop).result()
    on_loop = lambda f, *x: loop.call_soon_threadsafe(f, *x)

    servers, others = [], []
    try:
        return play(a, kinds, servers, others, buckets, doors, on_loop)
    finally:
        for o in others:
            o.kill()
        for s in servers:
            s.kill()


def all_run(servers):
    """Starts those again that have ended. False if one has spent what it may."""
    for s in servers:
        code = s.process.poll()
        if code == 3:
            print("the writes or reads that a server may make are used up", flush=True)
            return False
        if code is not None:
            print(f"    server {s.i} ended by itself: {code}", flush=True)
            s.start()
    return True


def play(a, kinds, servers, others, buckets, doors, on_loop):
    for i in range(a.servers):
        servers.append(Server(i, a, dict(os.environ)))
        time.sleep(1.5)
    # Until each group has an owner that serves it.
    until = time.time() + 30 + 3 * a.groups
    while sum(open(f"{a.dir}/server.{s.i}").read().count("took the stores") for s in servers) < a.groups:
        assert time.time() < until and all(s.process.poll() is None for s in servers), "the servers don't start"
        time.sleep(0.2)
    time.sleep(2)
    names = [f"ns{i}" if i else "default" for i in range(a.namespaces)]
    for s in servers:
        for n in names:
            others.append(subprocess.Popen([RUST, "audit-worker", f"127.0.0.1:{s.port}", "q"], env=dict(os.environ, TEMPORAL_NAMESPACE=n), stdout=open(f"{a.dir}/worker.{s.i}.{n}", "w"), stderr=subprocess.STDOUT))
    audit = subprocess.Popen([RUST, "audit", ",".join(f"127.0.0.1:{s.port}" for s in servers), ",".join(names), "q", str(a.clients), str(a.seconds)])
    # It has to have its connections first.
    time.sleep(3)
    begun, counts = time.time() - 3, collections.Counter()
    if a.poison:
        others.append(subprocess.Popen(["bash", "-c", f"while true; do for p in {' '.join(str(s.port) for s in servers)}; do timeout 2 {RUST} start 127.0.0.1:$p q poison-$RANDOM; sleep 0.2; done; done"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True))
    # Each kind once before any comes again.
    plan = []
    while kinds and time.time() < begun + a.seconds - a.every and audit.poll() is None:
        plan = plan or random.sample(kinds, len(kinds))
        kind, i = plan.pop(), random.randrange(a.servers)
        s, length = servers[i], random.uniform(0.5, a.every * 0.8)
        counts[kind] += 1
        print(f"{time.time() - begun:6.1f} s: {kind} at {i} for {length:.1f} s", flush=True)
        if kind in ("kill", "memory"):
            s.kill() if kind == "kill" else s.squeeze()
            time.sleep(length)
            s.kill()
            s.start()
        elif kind == "stop":
            s.process.send_signal(signal.SIGSTOP)
            time.sleep(length)
            s.process.send_signal(signal.SIGCONT)
        elif kind in ("clock", "far-clock"):
            s.shift(random.choice([-7200, 7200]) if kind == "far-clock" else random.randint(-600, 600))
            time.sleep(length)
            s.shift(0)
        elif kind == "alone":
            on_loop(doors[i].begin)
            time.sleep(length)
            doors[i].closed = False
        elif kind == "move":
            subprocess.run([SERVER, "move", a.bucket, str(random.randrange(a.groups)), str(s.port)], env=os.environ)
            time.sleep(length)
        else:
            on_loop(buckets[i].begin, kind)
            time.sleep(length / 2)
            # Troubles come together: in every other such fault the server dies, or another gets a group of its.
            second = random.choice(["", "", "kill", "move"]) if not a.single else ""
            if second == "kill":
                s.kill()
                s.start()
            elif second == "move":
                subprocess.run([SERVER, "move", a.bucket, str(random.randrange(a.groups)), str(random.choice(servers).port)], env=os.environ)
            if second:
                counts[second + " meanwhile"] += 1
                print(f"{time.time() - begun:6.1f} s:     {second} meanwhile", flush=True)
            time.sleep(length / 2)
            on_loop(buckets[i].begin, "")
        time.sleep(a.every * random.uniform(0.2, 1))
        if not all_run(servers):
            audit.kill()
            return 3
    # It still ends what it began, and then reads everything again.
    while audit.poll() is None:
        if not all_run(servers):
            audit.kill()
            return 3
        time.sleep(0.2)
    code = audit.returncode
    if a.most_puts < 1 << 50:
        for s in servers:
            s.kill()
            s.start()
        print("writes and bytes read, by server:", [s.spent for s in servers])
    hit = sum((b.counts for b in buckets), collections.Counter())
    print(f"faults {dict(counts)}, requests that they hit {dict(hit)}, starts of servers {[s.starts for s in servers]}")
    print({0: "every promise was kept", 1: f"PROMISES WERE BROKEN, seed {a.seed}"}.get(code, f"the checker failed: {code}"), flush=True)
    if code == 0 and not a.keep:
        subprocess.run(["rm", "-rf", a.dir])
    return code


if __name__ == "__main__":
    sys.exit(main())
