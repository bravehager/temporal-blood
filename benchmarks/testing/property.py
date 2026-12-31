#!/usr/bin/env python3
"""Measures how many random cases of a workflow each setup tries in a given
time, and how soon it finds a planted bug. README.md says what is compared.

usage: benchmarks/testing/property.py [--main] [--rounds N] [--starts N] [--seed N] [--work DIR] [--out DIR]

With --main, only the rows that compare Python, Rust, temporal-blood and Go
without faults, which is quicker. Needs what run.py needs, and Rust. Writes
property.json, property.csv and property.md, or main.json and so on.
"""

import argparse
import datetime
import json
import os
import random
import re
import shutil
import signal
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import property_report
import run as bench
from run import HERE, ROOT, change_first, copy_of, log, sh

CORES = os.cpu_count()
# Time-skipping servers side by side: more than cores, as a server and its test
# wait for each other part of the time.
SERVERS = 2 * CORES
FIRST_BUG = 100_000  # more cases than any setup needs to find a planted bug
PATIENCE = 180  # seconds for a planted bug
SHRINKING = 3  # starts, in one process, whose search for a smaller case is waited for
OTHER_ROUNDS = 3
SMALLER = 120  # seconds for that
OURS = "an order is never left half done"
OUR_FAULTS = "whatever fails, no order is left half done"
OUR_CHECK = "check that no order is left half done"
OUR_CHECKED_FAULTS = "check that no order is left half done, whatever fails"
OUR_FAMILY = "a delivery never leaves a locker taken"


class Setup:
    """How a setup tries `cases` random cases. `command` gives the arguments and
    what to add to the environment. Python and Go keep a tally of the cases that
    ran. `blood` says how temporal-blood runs them: by "seeds", of which it gives
    the number, or by "check", which tries all or fails."""

    def __init__(self, cwd, env, command, blood=None, one_core=False):
        self.cwd, self.env, self.command, self.blood, self.one_core = cwd, env, command, blood, one_core

    def on_one_core(self):
        """The same, with all its processes and servers on one core."""
        return Setup(self.cwd, self.env, self.command, self.blood, one_core=True)

    def start(self, cases, tally, out):
        command, extra = self.command(cases)
        tally.write_bytes(b"")
        env = {**self.env, **extra, "TALLY": str(tally)}
        if self.one_core:
            command = ["taskset", "-c", "0", *command]
        return subprocess.Popen(command, cwd=self.cwd, env=env, stdout=out, stderr=subprocess.STDOUT, start_new_session=True)


def stop(process):
    """Ends a command and all that it started."""
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait()


def all_pass(setup, cases, work):
    """Seconds until the whole command is over, and how many cases ran. All pass.
    It can be a few less than `cases`, if those don't divide evenly among the
    processes, or if Hypothesis left out a duplicate."""
    tally = work / "tally"
    with tempfile.TemporaryFile("w+") as out:
        start = time.perf_counter()
        status = setup.start(cases, tally, out).wait()
        seconds = time.perf_counter() - start
        out.seek(0)
        output = out.read()
    if setup.blood == "check":
        ran = cases if "passed=1 failed=0" in output else 0
    elif setup.blood:
        ran = sum(int(n) for n in re.findall(r"pass cases=(\d+)", output))
    else:
        ran = tally.stat().st_size
    if status != 0 or not 0.95 * cases <= ran <= cases:
        raise SystemExit(f"exit status {status}, and {ran} of {cases} cases ran\n{output[-6000:]}")
    return {"seconds": seconds, "cases": ran}


def check_failure(setup, work):
    """As `first_failure`, for `check`, which finds a case and then a smaller one
    before it says anything. What the search took is measured on its own: the
    cases before the one that failed, once more."""
    seed = setup.command(1)[1]["TEMPORAL_PROPERTY_SEED"]
    again = Setup(setup.cwd, setup.env, lambda cases: (setup.command(cases)[0], {"CASES": str(cases), "TEMPORAL_PROPERTY_SEED": seed}), blood="check")
    with tempfile.TemporaryFile("w+") as out:
        start = time.perf_counter()
        again.start(FIRST_BUG, work / "tally", out).wait()
        whole = time.perf_counter() - start
        out.seek(0)
        output = out.read()
    failed = re.search(r"Case (\d+) of \d+ fails, with seed .* in (\d+) tries", output)
    if not failed:
        raise SystemExit(f"the planted bug wasn't found\n{output[-6000:]}")
    cases = int(failed[1])
    search = all_pass(again, cases - 1, work)["seconds"]
    return {"found": True, "seconds": search, "cases": cases, "smaller_seconds": max(whole - search, 0), "smaller_cases": int(failed[2]), "over": True}


def first_failure(setup, work, smaller=False):
    """Seconds and cases until a case fails, counted over all processes. Blood
    ends there by itself. The others go on to look for a `smaller` case, and are
    stopped, unless that is wanted. With bad luck no case fails in PATIENCE
    seconds. Then `found` is false, and the numbers say how far it came."""
    if setup.blood == "check":
        return check_failure(setup, work)
    tally = work / "tally"
    with tempfile.TemporaryFile("w+") as out:
        start = time.perf_counter()
        process = setup.start(FIRST_BUG, tally, out)
        while process.poll() is None:
            took = time.perf_counter() - start
            if took > PATIENCE or not setup.blood and b"F" in tally.read_bytes():
                break
            time.sleep(0.005)
        took = time.perf_counter() - start
        if smaller and took < PATIENCE:
            try:
                process.wait(SMALLER)
            except subprocess.TimeoutExpired:
                pass
        ended, over = time.perf_counter() - start, process.poll() is not None
        stop(process)
        out.seek(0)
        output = out.read()
    if setup.blood:
        failed = re.search(r"fail cases=(\d+) ", output)
        if not failed:
            raise SystemExit(f"the planted bug wasn't found\n{output[-6000:]}")
        return {"found": True, "seconds": took, "cases": int(failed[1])}
    said = tally.read_bytes()
    if b"F" not in said:
        if took < PATIENCE:
            raise SystemExit(f"the command ended without finding the planted bug\n{output[-6000:]}")
        return {"found": False, "seconds": took, "cases": len(said)}
    first = said.index(b"F")
    found = {"found": True, "seconds": took, "cases": first + 1}
    return {**found, "smaller_seconds": ended - took, "smaller_cases": len(said) - first - 1, "over": over} if smaller else found


def prepare(work, seeds, only_main):
    """The setups by name, those with a planted bug, and the versions. With
    `only_main`, the ones in MAIN and none with a bug."""
    setups, planted, versions = {}, {}, {}

    python, env = bench.python_tools(work)
    versions.update(bench.python_versions(env))

    def python_project(name, kind):
        return copy_of(HERE / "python" / kind, to=copy_of(HERE / "python", to=work / "python" / name, only_files=True))

    def pytest(parts, server="time-skipping", at_once=1, draw=""):
        side_by_side = ["-n", str(parts)] if parts > 1 else []
        command = [str(python), "-m", "pytest", "-q", "-p", "no:cacheprovider", f"--workflow-environment={server}", *side_by_side]
        return lambda cases: (command, {"CASES": str(cases), "PARTS": str(parts), "AT_ONCE": str(at_once), "DRAW": draw})

    orders = python_project("orders", "property")
    setups["python-skip"] = Setup(orders, env, pytest(SERVERS, draw="evenly"))
    setups["python-skip-hypothesis"] = Setup(orders, env, pytest(SERVERS))
    setups["python-skip-core"] = Setup(orders, env, pytest(1, draw="evenly")).on_one_core()
    broken = python_project("orders-broken", "property")
    change_first(broken / "orders.py", r" *undo\.append\(Activities\.recall_parcel\)\n", "")
    planted["python-skip"] = Setup(broken, env, pytest(SERVERS))
    planted["python-skip-one"] = Setup(broken, env, pytest(1))
    deliveries = python_project("deliveries", "family")
    setups["python-local"] = Setup(deliveries, env, pytest(CORES, "local", at_once=200))
    setups["python-local-one"] = Setup(deliveries, env, pytest(1, "local"))

    test_server = env["TEMPORAL_TEST_SERVER"]
    log("Preparing Rust")

    def rust_project(name, without=None):
        path = copy_of(HERE / "rust" / "property", to=work / "rust" / name)
        shutil.rmtree(path / "target", ignore_errors=True)
        if without:
            change_first(path / "src" / "lib.rs", without, "")
        return path

    def rust(parts):
        return lambda cases: (["cargo", "test", "--release", "--locked", "--offline", "--test", "orders"], {"CASES": str(cases), "PARTS": str(parts)})

    env = {**os.environ, "TEMPORAL_TEST_SERVER": test_server}
    env.pop("CARGO_TARGET_DIR", None)
    compile_tests = ("cargo", "test", "--release", "--locked", "--no-run")

    def broken_rust(orders):
        """Starts from a copy of what is compiled, as the SDK takes some minutes.
        It is changed only now, or Cargo would take it for the same. For that
        reason the two can't share one directory either."""
        broken = rust_project("orders-broken", r" *undo\.push\(Undo::Recall\);\n")
        shutil.copytree(orders / "target", broken / "target", symlinks=True)
        (broken / "src" / "lib.rs").touch()
        sh(*compile_tests, cwd=broken, env=env)
        return Setup(broken, env, rust(SERVERS)), Setup(broken, env, rust(1))

    orders = rust_project("orders")
    sh(*compile_tests, cwd=orders, env=env)
    setups["rust-skip"], setups["rust-skip-core"] = Setup(orders, env, rust(SERVERS)), Setup(orders, env, rust(1)).on_one_core()
    versions["Rust"] = sh("rustc", "--version").split()[1]
    lock = (orders / "Cargo.lock").read_text()
    for package in ("temporalio-sdk", "proptest"):
        versions[f"{package} (Rust)"] = re.search(rf'name = "{package}"\nversion = "(.*)"', lock)[1]
    if not only_main:
        planted["rust-skip"], planted["rust-skip-one"] = broken_rust(orders)

    env = bench.go_env(work)

    def go_project(name):
        path = copy_of(HERE / "go" / "property", to=work / "go" / name)
        if name != "orders":
            for file in ("go.mod", "go.sum"):
                shutil.copy(work / "go" / "orders" / file, path)
        return path

    def go(parts):
        return lambda cases: (["go", "test", "-count=1", ".", "-args", f"-rapid.checks={cases // parts}", "-rapid.nofailfile"], {"PARTS": str(parts), "GOGC": "400"})

    orders = go_project("orders")
    bench.go_module(orders, env, bench.PINS["go_modules"])
    versions.update(bench.go_versions())
    setups["go"], setups["go-core"] = Setup(orders, env, go(CORES)), Setup(orders, env, go(1)).on_one_core()
    broken = go_project("orders-broken")
    change_first(broken / "orders.go", r".*undo = append\(undo, shop\.RecallParcel\)\n", "")
    planted["go"], planted["go-one"] = Setup(broken, env, go(CORES)), Setup(broken, env, go(1))
    late = go_project("orders-late")
    change_first(late / "orders.go", r'.*s\.closed\["charge"\] = true\n', "")
    setups["go-late-charge"] = Setup(late, env, go(CORES))

    base, env = bench.blood_base(work)
    versions.update(bench.blood_versions())

    def checked(kind):
        """A project in which `blood check` and `blood lint` pass."""
        path, own = copy_of(base, HERE / "blood" / kind, to=work / "blood" / kind), {**env, "XDG_CACHE_HOME": str(work / "blood-cache" / kind)}
        for command in ("check", "lint"):
            sh("blood", command, cwd=path, env=own)

    def blood(name, kind, selection, *arguments, without=None, form="seeds"):
        """Has a project of its own for each command, as Blood would compile
        again each time that the selection changes."""
        path = copy_of(work / "blood" / kind, to=work / "blood" / name)
        cache = shutil.copytree(work / "blood-cache" / kind, work / "blood-cache" / name, symlinks=True)
        if without:
            change_first(path / without[0], without[1], "")

        def command(cases):
            first = seeds.randrange(1 << 40)
            if form == "check":
                return ["blood", "test", "-k", selection, "--exact", "--timeout", "300", *arguments], {"CASES": str(cases), "TEMPORAL_PROPERTY_SEED": str(first)}
            return ["blood", "test", "-k", selection, *arguments, "--seeds", f"{first}:{cases}"], {}

        own = {**env, "XDG_CACHE_HOME": str(cache)}
        # Compiles it. A planted bug may show already.
        compiling.append(pool.submit(bench.run, command(1)[0], path, own))
        return Setup(path, own, command, blood=form)

    pool, compiling = ThreadPoolExecutor(3), []
    no_recall = ("orders.blood", r".*Work\.execute_recall_parcel.*\n")
    late_charge = ("orders_tests.blood", r"s\.no_more_charging = true; ")
    checked("property")
    if only_main:
        for how, arguments in (("", []), ("-release", ["--release"])):
            setups["check" + how] = blood("check" + how, "property", OUR_CHECK, *arguments, form="check")
        for compiled in compiling:
            compiled.result()
        return {name: setups[name] for name in MAIN}, {}, versions
    checked("family")
    for how, arguments in (("", []), ("-release", ["--release"])):
        for name, kind, selection in (("blood", "property", OURS), ("blood-faults", "property", OUR_FAULTS), ("blood-family", "family", OUR_FAMILY)):
            if name + how in CASES:
                setups[name + how] = blood(name + how, kind, selection, *arguments)
        for name, selection in (("check", OUR_CHECK), ("check-faults", OUR_CHECKED_FAULTS)):
            setups[name + how] = blood(name + how, "property", selection, *arguments, form="check")
        planted[f"check{how}"] = blood(f"check-no-recall{how}", "property", OUR_CHECK, *arguments, without=no_recall, form="check")
        planted[f"blood{how}"] = blood(f"no-recall{how}", "property", OURS, *arguments, without=no_recall)
    setups["check-core-release"] = setups["check-release"].on_one_core()
    planted["check-faults-release"] = blood("check-late-charge", "property", OUR_CHECKED_FAULTS, "--release", without=late_charge, form="check")
    planted["blood-faults-release"] = blood("late-charge", "property", OUR_FAULTS, "--release", without=late_charge)
    setups["blood-late-charge"] = blood("late-charge-plain", "property", OURS, "--release", without=late_charge)
    for compiled in compiling:
        compiled.result()
    return setups, planted, versions


# How many cases each setup tries. The first number shows what starting costs.
CASES = {
    "python-skip": (100, 1000),
    "python-skip-hypothesis": (100, 1000),
    "python-skip-core": (100, 300),
    "rust-skip": (100, 1000),
    "rust-skip-core": (100, 300),
    "go": (100, 1000, 10_000),
    "go-core": (1000, 10_000),
    "check": (100, 1000, 10_000),
    "check-release": (100, 1000, 10_000),
    "check-core-release": (1000, 10_000),
    "check-faults": (100, 1000),
    "check-faults-release": (100, 1000, 10_000),
    "blood": (100, 1000),
    "blood-release": (100, 1000),
    "blood-faults": (1000,),
    "blood-faults-release": (100, 1000),
    # 200 at once for each core, so these are one and two examples of Hypothesis.
    "python-local": (200 * CORES, 400 * CORES),
    "blood-family": (200 * CORES, 400 * CORES),
    "blood-family-release": (200 * CORES, 400 * CORES),
}


# What the main numbers come from is measured in more rounds.
MAIN = ("python-skip", "rust-skip", "check-release", "check", "go")
# This takes minutes, so once has to do.
ONCE = {"python-skip": 10_000, "rust-skip": 10_000}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--main", action="store_true", help="only the main rows")
    parser.add_argument("--rounds", type=int, default=7, help="of the main setups. The others have three")
    parser.add_argument("--starts", type=int, default=20, help="searches for each planted bug")
    parser.add_argument("--seed", type=int, default=None, help="of the order, and of Blood's cases")
    parser.add_argument("--work", type=Path, default=None, help="an empty directory for the projects, kept afterward")
    parser.add_argument("--out", type=Path, default=ROOT / "build" / "benchmark")
    options = parser.parse_args()
    seed = options.seed if options.seed is not None else random.SystemRandom().randrange(1_000_000)
    order = random.Random(seed)
    commit = bench.measured_commit()
    work = (options.work or Path(tempfile.mkdtemp(prefix="property-benchmark-"))).resolve()
    work.mkdir(parents=True, exist_ok=True)
    try:
        setups, planted, versions = prepare(work, random.Random(seed), options.main)
        # Compiles, and warms up. The late charge has to go unnoticed without faults.
        for name, setup in setups.items():
            cases = 5 if name == "python-local-one" else CASES[name][0] if name in CASES else 1000
            log(f"  {all_pass(setup, cases, work)['seconds']:7.2f} s  {name}, {cases} cases, not counted")
        for name, setup in planted.items():
            found = first_failure(setup, work)
            if not found["found"] and not name.endswith("-one"):
                raise SystemExit(f"{name} found no planted bug in {PATIENCE} s: is it in the program that ran?")
            log(f"  {found['seconds']:7.2f} s  {name}: {'found its bug' if found['found'] else 'nothing found'} in {found['cases']} cases, not counted")

        rates = {name: {str(n): [] for n in counts} for name, counts in CASES.items() if name in setups}
        for number in range(options.rounds):
            log(f"Round {number + 1} of {options.rounds}")
            turn = [(name, n) for name, counts in CASES.items() for n in counts if name in setups and (name in MAIN or number < OTHER_ROUNDS)]
            order.shuffle(turn)
            for name, n in turn:
                rates[name][str(n)].append(all_pass(setups[name], n, work))
        for name, n in ONCE.items() if options.main else ():
            log(f"{n} cases once: {name}")
            rates[name][str(n)] = [all_pass(setups[name], n, work)]
        if not options.main:  # in real time, one after another: once is enough to see it
            rates["python-local-one"] = {"20": [all_pass(setups["python-local-one"], 20, work)]}

        found = {name: [] for name in planted}
        for number in range(0 if options.main else options.starts):
            log(f"Start {number + 1} of {options.starts}")
            turn = [name for name in planted if number < SHRINKING or not name.endswith("-one")]
            order.shuffle(turn)
            for name in turn:
                found[name].append(first_failure(planted[name], work, smaller=name.endswith("-one")))
        can = []
        if not options.main:
            log("Trying what the time-skipping server can do")
            python, env = Path(setups["python-skip"].command(1)[0][0]), setups["python-skip"].env
            can = json.loads(sh(python, HERE / "python" / "capabilities.py", env=env).splitlines()[-1])
    finally:
        if options.work is None:
            shutil.rmtree(work, ignore_errors=True)

    results = {
        "date": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "commit": commit,
        "machine": bench.machine(),
        "versions": versions,
        "seed": seed,
        "rates": rates,
        "found": found,
        "patience": PATIENCE,
        "smaller_limit": SMALLER,
        "servers": SERVERS,
        "capabilities": can,
        "total_seconds": time.monotonic() - bench.BEGAN,
    }
    options.out.mkdir(parents=True, exist_ok=True)
    name, render = ("main", property_report.render_main) if options.main else ("property", property_report.render)
    (options.out / f"{name}.json").write_text(json.dumps(results, indent=1))
    (options.out / f"{name}.csv").write_text(property_report.as_csv(results))
    (options.out / f"{name}.md").write_text(render(results))
    log(f"Done in {results['total_seconds'] / 60:.0f} minutes. See {options.out / name}.md")


if __name__ == "__main__":
    main()
