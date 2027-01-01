#!/usr/bin/env python3
"""Spoils or removes one object after another in a bucket, and says what a server makes of that.

    harness/bucket/damage.py [--seconds N] [--each N] [--keep]

It fills two groups with workflows, and keeps what every history is. Then for each kind of object,
and for some of each: the server stops, the object gets a wrong byte, ends early or goes away, and
the server starts again. Now every history is read once more. Each has to be as before, or be refused with
the name of the object, and the other group must not notice. See drill.py for what it needs, and
build/temporal-bucket-spoil (harness/bucket/spoil.blood).
"""
import argparse
import os
import random
import re
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SERVER = os.path.join(ROOT, "build/temporal-bucket-server")
SPOIL = os.path.join(ROOT, "build/temporal-bucket-spoil")
RUST = os.path.join(ROOT, "build/perf-rust/release/temporal-perf-rust")
PORT = 7700


class Server:
    def __init__(self, bucket, log):
        self.path = log
        self.log = open(log, "w")
        # Little memory for blocks, so that nearly everything is read from the bucket.
        self.process = subprocess.Popen([SERVER, str(PORT), bucket, "none", "1", "0", "1500", "2"], stdout=self.log, stderr=self.log)

    def text(self):
        return open(self.path).read()

    def serves(self, groups, seconds):
        until = time.time() + seconds
        while time.time() < until and self.text().count("took the stores") < groups:
            time.sleep(0.1)
        time.sleep(0.5)
        return self.text().count("took the stores") >= groups

    def stop(self):
        self.process.kill()
        self.process.wait()


def run(*args):
    return subprocess.run(args, capture_output=True, text=True)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--seconds", type=int, default=25, help="how long it fills them")
    p.add_argument("--each", type=int, default=2, help="how many objects of each kind")
    p.add_argument("--keep", action="store_true")
    a = p.parse_args()
    where = os.environ.get("TEMPORAL_BLOOD_BUCKET", "drill") + f"/damage-{os.getpid()}"
    logs = os.path.join(ROOT, f"build/damage-{os.getpid()}")
    os.makedirs(logs, exist_ok=True)
    s = Server(where, f"{logs}/server.fill")
    assert s.serves(2, 30), s.text()
    workers = [subprocess.Popen([RUST, "audit-worker", f"127.0.0.1:{PORT}", "q"], env=dict(os.environ, TEMPORAL_NAMESPACE=n), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) for n in ("default", "ns1")]
    try:
        went = run(RUST, "audit", f"127.0.0.1:{PORT}", "default,ns1", "q", "60", str(a.seconds))
        assert went.returncode == 0, went.stdout + went.stderr
        print(went.stdout.splitlines()[0][:80])
        for n in ("default", "ns1"):
            print(n, run(RUST, "audit-read", f"127.0.0.1:{PORT}", n, f"{logs}/{n}").stdout.strip())
    finally:
        for w in workers:
            w.kill()
        s.stop()
    keys = run(SPOIL, where, "list", "").stdout.split()
    of = lambda part: [k for k in keys if k.startswith(part)]
    some = lambda all, n: random.sample(all, min(n, len(all)))
    cases = [("directory", "all/directory", 50), ("manifest", "g1/manifest", 30)]
    # The log that is still needed: the last objects.
    cases += [("log", k, 60) for k in some(of("g1/log/")[-8:-1], a.each)]
    cases += [(part, k, at) for k in some(of("g1/runs/"), 2 * a.each) for part, at in (("block of a run", 2), ("index of a run", 99))]
    bad = 0
    for what, key, at in cases:
        for how in ("flip", "cut", "remove"):
            if how == "remove" and what.startswith("index"):
                continue
            # As it is before: a server may write something new there.
            went = run(SPOIL, where, how, key, str(at))
            assert went.returncode == 0, went.stderr
            s = Server(where, f"{logs}/server.{len(os.listdir(logs))}")
            s.serves(2, 8)
            other = run(RUST, "audit-read", f"127.0.0.1:{PORT}", "default", f"{logs}/default").stdout.strip()
            mine = run(RUST, "audit-read", f"127.0.0.1:{PORT}", "ns1", f"{logs}/ns1").stdout.strip()
            died = s.process.poll() is not None
            named = key.split("/", 1)[1] in s.text() or key.split("/", 1)[1] in mine
            s.stop()
            # Without the directory no server starts. Those that run go on with what they know.
            is_fine = ("directory" in s.text() and died) if what == "directory" else not died and (other.endswith("refused {}") and " 0 different" in other) and (" 0 different" in mine or not mine) and "NotFound" not in mine and (named or mine.endswith("refused {}"))
            bad += not is_fine
            print(f"{'fine ' if is_fine else 'WRONG'} {how} {what}: {key}\n      the other group: {other[:150] or 'no answer'}\n      its own: {mine[:330] or 'no answer'}{'' if named else '; NOT NAMED'}{'; it ended' if died else ''}", flush=True)
            assert run(SPOIL, where, "mend", key).returncode == 0
    print(f"{bad} of {3 * len(cases)} went wrong, logs in {logs}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
