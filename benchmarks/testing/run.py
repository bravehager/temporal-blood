#!/usr/bin/env python3
"""How many random tests of one workflow finish in a minute? README.md says how
this is measured.

usage: benchmarks/testing/run.py [--rounds N] [--seconds N] [--work DIR]
       benchmarks/testing/run.py --compare RESULTS.json...

Needs Python, Go and Rust in the versions of versions.json, and the Blood version
of workspace.blood. Writes the report to build/benchmark/report.md, and every
measurement to results.json beside it. With --compare, prints a report on the
results of several machines.
"""

import argparse
import datetime
import json
import os
import platform
import random
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
PINS = json.loads((HERE / "versions.json").read_text())
CORES = os.cpu_count()


def sh(*command, cwd=None, env=None):
    """Runs a step of the preparation, and returns its output."""
    done = subprocess.run([str(c) for c in command], cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    if done.returncode != 0:
        sys.exit(f"{' '.join(map(str, command))} failed:\n{done.stdout}")
    return done.stdout


def log(message):
    print(f"{datetime.datetime.now():%H:%M:%S}  {message}", file=sys.stderr, flush=True)


class Setup:
    """A test command. `command` gives it and its environment for a number of
    cases. `cases` is how many take about a minute. They are shared out evenly
    among `shares` threads or processes. `ran` finds in the output, or in the
    file TALLY, how many ran."""

    def __init__(self, name, cwd, env, command, cases, shares, ran):
        self.name, self.cwd, self.env, self.command = name, cwd, env, command
        self.cases, self.shares, self.ran = cases, shares, ran

    def run(self, seconds, work):
        """Runs as many cases as take about `seconds`. Returns how many ran, and
        the seconds of the whole command."""
        cases = max(round(self.cases * seconds / 60 / self.shares), 1) * self.shares
        tally = work / "tally"
        tally.write_text("")
        command, env = self.command(cases)
        start = time.perf_counter()
        done = subprocess.run(command, cwd=self.cwd, env={**self.env, **env, "TALLY": str(tally)}, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        took = time.perf_counter() - start
        ran = self.ran(done.stdout, tally, cases)
        # Hypothesis leaves out duplicates, but they are rare.
        if done.returncode != 0 or not 0.99 * cases <= ran <= cases:
            sys.exit(f"{self.name}: exit status {done.returncode}, and {ran} of {cases} cases ran\n{done.stdout[-6000:]}")
        return ran, took


def tallied(output, tally, cases):
    return tally.stat().st_size


# Preparing the setups


def server():
    """Temporal's dev server, for the environment."""
    sh(ROOT / "tools" / "dev-server.sh", "--help")  # downloads the CLI that the live tests use too
    return {
        "TEMPORAL_CLI": str(ROOT / "build" / "temporal-cli" / "temporal"),
        "TEMPORAL_DEV_SERVER": str(HERE / "dev-server.sh"),
    }


def python(work, server):
    log("Preparing Python")
    venv, project = work / "venv", work / "python"
    sh(sys.executable, "-m", "venv", venv)
    pins = [f"{name}=={version}" for name, version in PINS["python_packages"].items()]
    sh(venv / "bin" / "python", "-m", "pip", "install", "-q", "--disable-pip-version-check", "--no-deps", *pins)
    shutil.copytree(HERE / "python", project, ignore=shutil.ignore_patterns("__pycache__"))

    command = [str(venv / "bin" / "python"), "-m", "pytest", "-q", "-p", "no:cacheprovider", "-n", str(CORES), "test_orders.py"]
    env = {**os.environ, **server, "PROCESSES": str(CORES), "AT_ONCE": "80"}
    return Setup("Python", project, env, lambda n: (command, {"CASES": str(n)}), 2800, CORES * 80, tallied)


def go(work, server):
    log("Preparing Go")
    project = shutil.copytree(HERE / "go", work / "go")
    env = {**os.environ, **server, "GOTOOLCHAIN": "local", "GOWORK": "off", "GOFLAGS": "", "GOGC": "400"}
    sh("go", "mod", "init", "bench", cwd=project, env=env)
    sh("go", "get", *(f"{module}@{version}" for module, version in PINS["go_modules"].items()), cwd=project, env=env)
    sh("go", "mod", "tidy", cwd=project, env=env)
    sh("go", "test", "-count=1", "-run", "^$", ".", cwd=project, env=env)

    def ran(output, tally, cases):
        return sum(int(n) for n in re.findall(r"\[rapid\] OK, passed (\d+) tests", output))

    at_once = 40
    shares = CORES * at_once

    def command(n):
        return ["go", "test", "-count=1", "-v", "-parallel", str(shares), ".", "-args", f"-rapid.checks={n // shares}", "-rapid.nofailfile"], {}

    return Setup("Go", project, {**env, "SERVERS": str(CORES), "AT_ONCE": str(at_once)}, command, 3400, shares, ran)


def rust(work, server):
    log("Preparing Rust")
    project = shutil.copytree(HERE / "rust", work / "rust", ignore=shutil.ignore_patterns("target"))
    env = {**os.environ, **server, "SERVERS": str(CORES), "AT_ONCE": "80"}
    env.pop("CARGO_TARGET_DIR", None)
    command = ["cargo", "test", "--release", "--locked", "--test", "orders"]
    sh(*command, "--no-run", cwd=project, env=env)
    return Setup("Rust", project, env, lambda n: ([*command, "--offline"], {"CASES": str(n)}), 4200, CORES * 80, tallied)


def blood(work):
    log("Preparing temporal-blood")
    # The packages come from a clone of HEAD, as in any project that uses them.
    clone, project = work / "temporal-blood.git", shutil.copytree(HERE / "blood", work / "blood")
    sh("git", "init", "-q", "--bare", clone)
    sh("git", "-C", clone, "fetch", "-q", "--depth", "1", f"file://{ROOT}", "HEAD:refs/heads/main")
    manifest = (ROOT / "template" / "package.blood").read_text()
    manifest = manifest.replace("https://github.com/bravehager/temporal-blood", f"file://{clone}").replace('name: "hello"', 'name: "bench"')
    (project / "package.blood").write_text(re.sub(r"\n *entry: .*", "", manifest))
    env = {**os.environ, "BLOOD_PKG_ALLOW_LOCAL": "1", "BLOOD_PKG_CACHE": str(work / "blood-packages"), "BLOOD_NO_VERDICT_CACHE": "1"}
    sh("blood", "pkg", "lock", cwd=project, env=env)
    for check in ("check", "lint"):
        sh("blood", check, cwd=project, env=env)
    command = ["blood", "test", "--release", "--timeout", "300"]

    def ran(output, tally, cases):
        return cases if "passed=1 failed=0" in output else 0  # `check` passes only if all did

    return Setup("temporal-blood", project, env, lambda n: (command, {"CASES": str(n)}), 250_000, 1, ran)


# The report


def middle(result):
    """The median rate of each setup."""
    return {name: statistics.median(rates) for name, rates in result["rates"].items()}


def lead(result):
    return middle(result)["temporal-blood"] / middle(result)["Python"]


def report(results):
    """The machine where temporal-blood's lead over Python is the middle one
    gives the numbers. The others are beside it."""
    quoted = sorted(results, key=lead)[len(results) // 2]
    rows = [f"| {name} | **{rounded(statistics.median(rates))}** | {rounded(min(rates))} to {rounded(max(rates))} |" for name, rates in quoted["rates"].items()]
    lines = ["# How many random tests of one workflow finish in a minute?", ""]
    lines += [f"The median of {len(quoted['rates']['Python'])} rounds, on {quoted['cpu']}. Python, Go and Rust use Temporal's dev server, and temporal-blood its own. [How it is measured](https://github.com/bravehager/temporal-blood/blob/main/benchmarks/testing/README.md)", ""]
    lines += ["| | Tests a minute | Lowest and highest |", "|---|---|---|", *rows, ""]
    if len(results) > 1:
        names = list(quoted["rates"])
        lines += [f"That is the machine where temporal-blood's lead over Python is the middle one of {len(results)}. The medians of all:", ""]
        lines += [f"| Processor | {' | '.join(names)} |", "|---" * (len(names) + 1) + "|"]
        lines += [f"| {result['cpu']} | {' | '.join(rounded(middle(result)[name]) for name in names)} |" for result in sorted(results, key=lead)]
        lines += [""]
    return "\n".join(lines + [f"- {fact}" for fact in quoted["facts"]]) + "\n"


def rounded(x):
    """Two digits, as more would say too much."""
    return f"{float(f'{x:.2g}'):,.0f}"


def processor():
    if Path("/proc/cpuinfo").exists():
        return re.search(r"model name\s*: (.*)", Path("/proc/cpuinfo").read_text())[1]
    return platform.processor()


def versions():
    packages, modules = PINS["python_packages"], PINS["go_modules"]
    lock = (HERE / "rust" / "Cargo.lock").read_text()
    crate = {name: re.search(rf'name = "{name}"\nversion = "(.*)"', lock)[1] for name in ("temporalio-sdk", "proptest")}
    cli = sh(ROOT / "build" / "temporal-cli" / "temporal", "--version").strip().removeprefix("temporal version ")
    return [
        f"Temporal's dev server: CLI {cli}",
        f"Python {platform.python_version()}, SDK {packages['temporalio']}, Hypothesis {packages['hypothesis']}",
        f"{sh('go', 'env', 'GOVERSION').strip().replace('go', 'Go ')}, SDK {modules['go.temporal.io/sdk']}, rapid {modules['pgregory.net/rapid']}",
        f"Rust {sh('rustc', '--version').split()[1]}, SDK {crate['temporalio-sdk']}, proptest {crate['proptest']}",
        f"Blood {sh('blood', '--version').split()[1]}",
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--seconds", type=int, default=60, help="how long each command takes, about")
    parser.add_argument("--work", type=Path, default=None, help="an empty directory for the projects, kept afterward")
    parser.add_argument("--compare", type=Path, nargs="+", metavar="RESULTS.json", help="only reports on these")
    options = parser.parse_args()
    if options.compare:
        print(report([json.loads(path.read_text()) for path in options.compare]), end="")
        return
    commit = sh("git", "rev-parse", "HEAD", cwd=ROOT).strip()
    if sh("git", "status", "--porcelain", cwd=ROOT).strip():
        commit += " with changes that aren't committed"
    work = (options.work or Path(tempfile.mkdtemp(prefix="temporal-benchmark-"))).resolve()
    work.mkdir(parents=True, exist_ok=True)
    try:
        temporal = server()
        setups = [python(work, temporal), go(work, temporal), rust(work, temporal), blood(work)]
        log("Warming up, not counted")
        for setup in setups:
            setup.run(5, work)
        rates, runs = {setup.name: [] for setup in setups}, []
        for number in range(1, options.rounds + 1):
            for setup in random.sample(setups, len(setups)):
                cases, seconds = setup.run(options.seconds, work)
                rates[setup.name].append(60 * cases / seconds)
                runs.append({"setup": setup.name, "round": number, "cases": cases, "seconds": round(seconds, 2)})
                log(f"Round {number}: {setup.name}, {cases} cases in {seconds:.1f} s, {rounded(rates[setup.name][-1])} a minute")
    finally:
        if options.work is None:
            shutil.rmtree(work, ignore_errors=True)

    out = ROOT / "build" / "benchmark"
    out.mkdir(parents=True, exist_ok=True)
    facts = [f"{datetime.datetime.now(datetime.timezone.utc):%Y-%m-%d %H:%M} UTC, commit {commit}", f"{CORES} cores, {platform.platform()}", *versions()]
    result = {"cpu": processor(), "facts": facts, "rates": rates, "runs": runs}
    (out / "results.json").write_text(json.dumps(result, indent=1) + "\n")
    (out / "report.md").write_text(report([result]))
    log(f"See {out / 'report.md'}")


if __name__ == "__main__":
    main()
