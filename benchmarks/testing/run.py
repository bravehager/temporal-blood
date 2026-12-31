#!/usr/bin/env python3
"""How many random tests of one workflow finish in a minute? README.md says how
this is measured.

usage: benchmarks/testing/run.py [--rounds N] [--seconds N] [--work DIR]

Needs Python, Go and Rust in the versions of versions.json, and the Blood version
of workspace.blood. Writes the report to build/benchmark/report.md, and every
measurement to results.csv beside it.
"""

import argparse
import datetime
import hashlib
import json
import os
import platform
import random
import re
import shutil
import statistics
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request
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


def servers(work):
    """Temporal's servers, for the environment."""
    sh(ROOT / "tools" / "dev-server.sh", "--help")  # downloads the CLI that the live tests use too
    pin = PINS["temporal_test_server"]
    system = {"Linux": "linux", "Darwin": "macOS"}[platform.system()]
    machine = "arm64" if platform.machine() in ("arm64", "aarch64") else "amd64"
    name = f"temporal-test-server_{pin['version']}_{system}_{machine}"
    archive = work / f"{name}.tar.gz"
    with urllib.request.urlopen(f"https://github.com/temporalio/sdk-java/releases/download/v{pin['version']}/{archive.name}") as answer, archive.open("wb") as file:
        shutil.copyfileobj(answer, file)
    if hashlib.sha256(archive.read_bytes()).hexdigest() != pin["sha256"][f"{system}_{machine}"]:
        sys.exit(f"{archive.name}: wrong checksum")
    with tarfile.open(archive) as tar:
        tar.extractall(work, filter="data")
    return {
        "TEMPORAL_CLI": str(ROOT / "build" / "temporal-cli" / "temporal"),
        "TEMPORAL_DEV_SERVER": str(HERE / "dev-server.sh"),
        "TEMPORAL_TEST_SERVER": str(work / name / "temporal-test-server"),
    }


def python(work, servers):
    log("Preparing Python")
    venv, project = work / "venv", work / "python"
    sh(sys.executable, "-m", "venv", venv)
    pins = [f"{name}=={version}" for name, version in PINS["python_packages"].items()]
    sh(venv / "bin" / "python", "-m", "pip", "install", "-q", "--disable-pip-version-check", "--no-deps", *pins)
    shutil.copytree(HERE / "python", project, ignore=shutil.ignore_patterns("__pycache__"))

    def setup(name, server, processes, at_once, cases):
        command = [str(venv / "bin" / "python"), "-m", "pytest", "-q", "-p", "no:cacheprovider", "-n", str(processes), "test_orders.py"]
        extra = {"SERVER": server, "PROCESSES": str(processes), "AT_ONCE": str(at_once)}
        return Setup(name, project, {**os.environ, **servers}, lambda n: (command, {**extra, "CASES": str(n)}), cases, processes * at_once, tallied)

    return setup("Python", "dev", CORES, 80, 2800), setup("Python, older test server", "test", 2 * CORES, 1, 4600)


def go(work, servers):
    log("Preparing Go")
    project = shutil.copytree(HERE / "go", work / "go")
    env = {**os.environ, **servers, "GOTOOLCHAIN": "local", "GOWORK": "off", "GOFLAGS": "", "GOGC": "400"}
    sh("go", "mod", "init", "bench", cwd=project, env=env)
    sh("go", "get", *(f"{module}@{version}" for module, version in PINS["go_modules"].items()), cwd=project, env=env)
    sh("go", "mod", "tidy", cwd=project, env=env)
    sh("go", "test", "-count=1", "-run", "^$", ".", cwd=project, env=env)

    def ran(output, tally, cases):
        return sum(int(n) for n in re.findall(r"\[rapid\] OK, passed (\d+) tests", output))

    def setup(name, test, servers, at_once, cases):
        shares = servers * at_once

        def command(n):
            return ["go", "test", "-count=1", "-v", "-parallel", str(shares), "-run", f"^{test}$", ".", "-args", f"-rapid.checks={n // shares}", "-rapid.nofailfile"], {}

        return Setup(name, project, {**env, "SERVERS": str(servers), "AT_ONCE": str(at_once)}, command, cases, shares, ran)

    return setup("Go", "TestOnDevServer", CORES, 40, 3400), setup("Go, its own test environment", "TestInEnvironment", 1, CORES, 200_000)


def rust(work, servers):
    log("Preparing Rust")
    project = shutil.copytree(HERE / "rust", work / "rust", ignore=shutil.ignore_patterns("target"))
    env = {**os.environ, **servers, "SERVERS": str(CORES), "AT_ONCE": "80"}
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


def table(head, setups, rates):
    rows = [f"| {head} | Tests a minute | Lowest and highest |", "|---|---|---|"]
    for setup in setups:
        middle, low, high = (rounded(f(rates[setup.name])) for f in (statistics.median, min, max))
        rows.append(f"| {setup.name} | **{middle}** | {low} to {high} |")
    return "\n".join(rows)


def rounded(x):
    """Two digits, as more would say too much."""
    return f"{float(f'{x:.2g}'):,.0f}"


def machine():
    cpu = platform.processor()
    if Path("/proc/cpuinfo").exists():
        cpu = re.search(r"model name\s*: (.*)", Path("/proc/cpuinfo").read_text())[1]
    return f"{cpu}, {CORES} cores, {platform.platform()}"


def versions():
    packages, modules = PINS["python_packages"], PINS["go_modules"]
    lock = (HERE / "rust" / "Cargo.lock").read_text()
    crate = {name: re.search(rf'name = "{name}"\nversion = "(.*)"', lock)[1] for name in ("temporalio-sdk", "proptest")}
    cli = sh(ROOT / "build" / "temporal-cli" / "temporal", "--version").strip().removeprefix("temporal version ")
    return [
        f"Temporal's dev server: CLI {cli}. Its older test server: {PINS['temporal_test_server']['version']}",
        f"Python {platform.python_version()}, SDK {packages['temporalio']}, Hypothesis {packages['hypothesis']}",
        f"{sh('go', 'env', 'GOVERSION').strip().replace('go', 'Go ')}, SDK {modules['go.temporal.io/sdk']}, rapid {modules['pgregory.net/rapid']}",
        f"Rust {sh('rustc', '--version').split()[1]}, SDK {crate['temporalio-sdk']}, proptest {crate['proptest']}",
        f"Blood {sh('blood', '--version').split()[1]}",
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--seconds", type=int, default=60, help="how long each command takes, about")
    parser.add_argument("--work", type=Path, default=None, help="an empty directory for the projects, kept afterward")
    options = parser.parse_args()
    commit = sh("git", "rev-parse", "HEAD", cwd=ROOT).strip()
    if sh("git", "status", "--porcelain", cwd=ROOT).strip():
        commit += " with changes that aren't committed"
    work = (options.work or Path(tempfile.mkdtemp(prefix="temporal-benchmark-"))).resolve()
    work.mkdir(parents=True, exist_ok=True)
    try:
        temporal = servers(work)
        python_dev, python_test = python(work, temporal)
        go_dev, go_environment = go(work, temporal)
        setups = [python_dev, go_dev, rust(work, temporal), blood(work)]
        others = [python_test, go_environment]
        log("Warming up, not counted")
        for setup in setups + others:
            setup.run(5, work)
        rates, lines = {setup.name: [] for setup in setups + others}, ["setup,round,cases,seconds"]
        for number in range(1, options.rounds + 1):
            for setup in random.sample(setups + others, len(setups + others)):
                cases, seconds = setup.run(options.seconds, work)
                rates[setup.name].append(60 * cases / seconds)
                lines.append(f'"{setup.name}",{number},{cases},{seconds:.2f}')
                log(f"Round {number}: {setup.name}, {cases} cases in {seconds:.1f} s, {rounded(rates[setup.name][-1])} a minute")
    finally:
        if options.work is None:
            shutil.rmtree(work, ignore_errors=True)

    out = ROOT / "build" / "benchmark"
    out.mkdir(parents=True, exist_ok=True)
    (out / "results.csv").write_text("\n".join(lines) + "\n")
    facts = [f"{datetime.datetime.now(datetime.timezone.utc):%Y-%m-%d %H:%M} UTC, commit {commit}", machine(), *versions()]
    (out / "report.md").write_text(f"""# How many random tests of one workflow finish in a minute?

The median of {options.rounds} rounds. [How it is measured](https://github.com/bravehager/temporal-blood/blob/main/benchmarks/testing/README.md)

{table("Temporal's dev server, or ours for temporal-blood", setups, rates)}

Without the dev server:

{table("Setup", others, rates)}

{chr(10).join("- " + fact for fact in facts)}
""")
    log(f"See {out / 'report.md'}")


if __name__ == "__main__":
    main()
