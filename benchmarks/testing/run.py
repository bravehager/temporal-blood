#!/usr/bin/env python3
"""Measures how long testing a workflow takes in several setups. README.md
says what is compared, and why this way.

usage: benchmarks/testing/run.py [--rounds N] [--seed N] [--work DIR] [--out DIR]

Needs Python, Go, and the Blood version of workspace.blood. Everything else is
downloaded before the first measurement. Writes results.json and report.md.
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
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import report

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
PINS = json.loads((HERE / "versions.json").read_text())

REPEATS = 25  # times four workflows makes 100 tests
SLOW_ROUNDS = 3  # rounds that measure what takes long
SEEDS = 500  # runs of one `simulate` test

# The workflow, and how its test is selected in each language.
WORKFLOWS = {
    "one": ("test_one_activity", "TestOneActivity", "one activity"),
    "ten": ("test_ten_activities", "TestTenActivities", "ten activities"),
    "retry": ("test_retried_activity", "TestRetriedActivity", "retried activity"),
    "sleep": ("test_sleep_a_day", "TestSleepADay", "sleep a day"),
}
PYTHON_SETUPS = {"python-skip": "time-skipping", "python-skip-v2": "time-skipping-v2", "python-local": "local"}

BEGAN = time.monotonic()
START = "The tests that `run.py` repeats start here."


class Cell:
    """One command that is measured. `prepare` runs before it, untimed."""

    def __init__(self, key, command, cwd, env, tests, slow=False, prepare=None, says=None):
        self.key, self.command, self.cwd, self.env, self.tests = key, command, cwd, env, tests
        self.slow, self.prepare, self.says = slow, prepare, says


def sh(*command, cwd=None, env=None):
    """Runs a step of the preparation, and returns its output."""
    done = subprocess.run([str(c) for c in command], cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    if done.returncode != 0:
        sys.exit(f"{' '.join(map(str, command))} failed:\n{done.stdout}")
    return done.stdout


def log(message):
    print(f"{time.monotonic() - BEGAN:6.0f} s  {message}", file=sys.stderr, flush=True)


# Running a command


def children_seconds():
    t = os.times()
    return t.children_user + t.children_system


def run(command, cwd, env):
    """Runs `command` and returns its exit status, output and times. All that
    it started has to be gone when it ends, or its time would be too short."""
    with tempfile.TemporaryFile("w+") as out:
        cpu, start = children_seconds(), time.perf_counter()
        process = subprocess.Popen(command, cwd=cwd, env=env, stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
        status = process.wait()
        seconds = time.perf_counter() - start
        cpu = children_seconds() - cpu
        out.seek(0)
        output = out.read()
    try:
        os.killpg(process.pid, 0)
        raise SystemExit(f"{command} left processes behind")
    except ProcessLookupError:
        pass
    return status, output, {"seconds": seconds, "cpu_seconds": cpu}


def problem_with(cell, status, output):
    """Why this run doesn't count: a test failed or didn't run, or its result
    came from a cache."""
    if status != 0:
        return f"exit status {status}"
    tool = cell.command[0]
    if tool == "go":
        # -count=1 turns the cache off. `go test` prints no number of tests,
        # so `check_setups` counts them once.
        if "(cached)" in output:
            return "cached"
        if not re.search(r"^ok\s+bench\s", output, re.M) or "no tests to run" in output:
            return "no test ran"
    elif tool == "blood":
        # BLOOD_NO_VERDICT_CACHE turns the cache off.
        if re.search(r"cached=[1-9]", output):
            return "cached"
        if not re.search(rf"executed={cell.tests} passed={cell.tests} failed=0 skipped=0 refused=0", output):
            return f"not {cell.tests} tests ran"
    elif not re.search(rf"\b{cell.tests} passed in ", output) or re.search(r"failed|error|skipped", output):
        return f"not {cell.tests} tests ran"
    if cell.says and cell.says not in output:
        return f"the output lacks {cell.says!r}"
    return None


def measure(cell):
    if cell.prepare:
        cell.prepare()
    status, output, times = run(cell.command, cell.cwd, cell.env)
    problem = problem_with(cell, status, output)
    if problem:
        sys.exit(f"{cell.key}: {problem}\n$ {' '.join(map(str, cell.command))}\n{output[-6000:]}")
    return output, times


# Preparing the projects


def change_first(path, pattern, replacement):
    text = path.read_text()
    changed, n = re.subn(pattern, replacement, text, count=1)
    if n != 1:
        sys.exit(f"{path}: nothing matches {pattern}")
    path.write_text(changed)


def repeat_tests(path, names, parallel=False):
    """Replaces the tests in `path` with REPEATS copies of each, with names of
    their own."""
    head, tests = path.read_text().split(START)
    copies = []
    for i in range(1, REPEATS + 1):
        copy = tests
        for name in names:
            suffix = f" {i:02}" if " " in name else f"_{i:02}" if "_" in name else f"{i:02}"
            copy, n = re.subn(rf"((?:def |func |test \"){name})\b", lambda m: m[1] + suffix, copy)
            if n != 1:
                sys.exit(f"{path}: no test {name}")
        if parallel:
            copy = re.sub(r"(func Test\w+\(t \*testing\.T\) \{\n)", r"\1\tt.Parallel()\n", copy)
        copies.append(copy.strip("\n"))
    path.write_text(head + START + "\n\n" + "\n\n".join(copies) + "\n")


class Changed:
    """Changes a line of the project's workflow before each run: the timeout
    of the first activity, to a value that it never had."""

    def __init__(self, path):
        self.path, self.timeout = path, 10

    def __call__(self):
        self.timeout += 1
        change_first(self.path, r"(seconds\(|seconds=|StartToCloseTimeout: )\d+", rf"\g<1>{self.timeout}")


def fetch_test_server(work):
    pin = PINS["temporal_test_server"]
    system = {"Linux": "linux", "Darwin": "macOS"}[platform.system()]
    machine = "arm64" if platform.machine() in ("arm64", "aarch64") else "amd64"
    name = f"temporal-test-server_{pin['version']}_{system}_{machine}"
    archive = work / f"{name}.tar.gz"
    url = f"https://github.com/temporalio/sdk-java/releases/download/v{pin['version']}/{archive.name}"
    with urllib.request.urlopen(url) as answer, archive.open("wb") as file:
        shutil.copyfileobj(answer, file)
    if hashlib.sha256(archive.read_bytes()).hexdigest() != pin["sha256"][f"{system}_{machine}"]:
        sys.exit(f"{url}: wrong checksum")
    with tarfile.open(archive) as tar:
        tar.extractall(work, filter="data")
    return work / name / "temporal-test-server"


def prepare_python(work, cells, checks):
    log("Preparing Python")
    venv = work / "venv"
    sh(sys.executable, "-m", "venv", venv)
    python = venv / "bin" / "python"
    pins = [f"{name}=={version}" for name, version in PINS["python_packages"].items()]
    sh(python, "-m", "pip", "install", "-q", "--disable-pip-version-check", "--no-deps", *pins)
    sh(python, "-m", "pip", "check")
    # Downloads the CLI that the live tests use too, and prints its help.
    sh(ROOT / "tools" / "dev-server.sh", "--help")
    env = dict(os.environ)
    env["TEMPORAL_TEST_SERVER"] = str(fetch_test_server(work))
    env["TEMPORAL_DEV_SERVER"] = str(ROOT / "build" / "temporal-cli" / "temporal")

    projects = {}
    for name in ("few", "hundred", "changed", "broken"):
        projects[name] = shutil.copytree(HERE / "python", work / "python" / name, ignore=shutil.ignore_patterns("__pycache__", ".pytest_cache"))
    names = [w[0] for w in WORKFLOWS.values()]
    repeat_tests(projects["hundred"] / "test_workflows.py", names)
    change_first(projects["broken"] / "workflows.py", r"range\(10\)", "range(9)")

    def pytest(*arguments):
        return [str(python), "-m", "pytest", *arguments]

    parallel = ["-n", "auto", "--dist=worksteal"]
    for setup, kind in PYTHON_SETUPS.items():
        kind = f"--workflow-environment={kind}"
        # The dev server would sleep the whole day.
        no_sleep = ["-k", "not sleep_a_day"] if setup == "python-local" else []
        for workflow, (name, _, _) in WORKFLOWS.items():
            if not (no_sleep and workflow == "sleep"):
                cells.append(Cell(f"test/{setup}/{workflow}", pytest(kind, f"test_workflows.py::{name}"), projects["few"], env, 1))
        tests = (3 if no_sleep else 4) * REPEATS
        shared, own = [kind, *no_sleep], [kind, "--environment-per=function", *no_sleep]
        hundred = projects["hundred"]
        skip = setup == "python-skip"
        if skip:
            cells.append(Cell(f"hundred/{setup}/shared", pytest(*shared), hundred, env, tests))
            cells.append(Cell(f"hundred/{setup}/own", pytest(*own), hundred, env, tests, slow=True))
        cells.append(Cell(f"hundred/{setup}/shared-parallel", pytest(*shared, *parallel), hundred, env, tests, slow=not skip))
        if setup != "python-skip-v2":  # to save time: it takes about as long as a shared one
            cells.append(Cell(f"hundred/{setup}/own-parallel", pytest(*own, *parallel), hundred, env, tests, slow=not skip))
        checks.append((setup, pytest(*shared), projects["broken"], env, r"1 failed, (2|3) passed"))

    one = pytest("--workflow-environment=time-skipping", "test_workflows.py::test_one_activity")
    cells.append(Cell("change/python-skip", one, projects["changed"], env, 1, prepare=Changed(projects["changed"] / "workflows.py")))

    def forget():
        shutil.rmtree(work / "python" / "first", ignore_errors=True)
        shutil.copytree(HERE / "python", work / "python" / "first", ignore=shutil.ignore_patterns("__pycache__", ".pytest_cache"))

    cells.append(Cell("first/python-skip", one, work / "python" / "first", env, 1, slow=True, prepare=forget))
    versions = {"Python": platform.python_version(), **{p: PINS["python_packages"][p] for p in ("temporalio", "pytest", "pytest-asyncio", "pytest-xdist")}}
    versions["Temporal test server"] = PINS["temporal_test_server"]["version"]
    versions["Temporal CLI and dev server"] = sh(env["TEMPORAL_DEV_SERVER"], "--version").strip().removeprefix("temporal version ")
    return versions


def prepare_go(work, cells, checks):
    log("Preparing Go")
    env = {**os.environ, "GOCACHE": str(work / "go-cache"), "GOTOOLCHAIN": "local", "GOWORK": "off", "GOFLAGS": ""}
    projects = {}
    for name in ("few", "hundred", "parallel", "changed", "broken"):
        projects[name] = shutil.copytree(HERE / "go", work / "go" / name)
        if name == "few":
            sh("go", "mod", "init", "bench", cwd=projects[name], env=env)
            sh("go", "get", *(f"{m}@{v}" for m, v in PINS["go_modules"].items()), cwd=projects[name], env=env)
            sh("go", "mod", "tidy", cwd=projects[name], env=env)
        else:
            for file in ("go.mod", "go.sum"):
                shutil.copy(projects["few"] / file, projects[name])
    env["GOPROXY"] = "off"
    names = [w[1] for w in WORKFLOWS.values()]
    repeat_tests(projects["hundred"] / "workflows_test.go", names)
    repeat_tests(projects["parallel"] / "workflows_test.go", names, parallel=True)
    change_first(projects["broken"] / "workflows.go", r"i < 10", "i < 9")

    def test(*arguments):
        return ["go", "test", "-count=1", *arguments, "."]

    for workflow, (_, name, _) in WORKFLOWS.items():
        cells.append(Cell(f"test/go/{workflow}", test("-run", f"^{name}$"), projects["few"], env, 1))
    cells.append(Cell("hundred/go/plain", test(), projects["hundred"], env, 4 * REPEATS))
    cells.append(Cell("hundred/go/parallel", test(), projects["parallel"], env, 4 * REPEATS))
    one = test("-run", "^TestOneActivity$")
    cells.append(Cell("change/go", one, projects["changed"], env, 1, prepare=Changed(projects["changed"] / "workflows.go")))

    empty = work / "go-cache-first"

    def forget():
        shutil.rmtree(empty, ignore_errors=True)

    cells.append(Cell("first/go", one, projects["few"], {**env, "GOCACHE": str(empty)}, 1, slow=True, prepare=forget))
    checks.append(("go", test("-v"), projects["broken"], env, r"(?s)--- FAIL: TestTenActivities"))
    for name in ("hundred", "parallel"):
        passed = sh(*test("-v"), cwd=projects[name], env=env).count("--- PASS: ")
        if passed != 4 * REPEATS:
            sys.exit(f"go/{name}: {passed} tests ran")
    return {"Go": sh("go", "env", "GOVERSION").strip().removeprefix("go"), "Go SDK": PINS["go_modules"]["go.temporal.io/sdk"], "testify": PINS["go_modules"]["github.com/stretchr/testify"]}


def prepare_blood(work, cells, checks):
    log("Preparing Blood")
    # The packages come from a clone of HEAD, fetched with Git as in any
    # project that uses them. tools/check-template.sh does the same.
    clone, base = work / "temporal-blood.git", work / "blood" / "base"
    sh("git", "init", "-q", "--bare", clone)
    sh("git", "-C", clone, "fetch", "-q", "--depth", "1", f"file://{ROOT}", "HEAD:refs/heads/main")
    base.mkdir(parents=True)
    manifest = (ROOT / "template" / "package.blood").read_text()
    manifest = manifest.replace("https://github.com/bravehager/temporal-blood", f"file://{clone}").replace('name: "hello"', 'name: "bench"')
    (base / "package.blood").write_text(re.sub(r"\n *entry: .*", "", manifest))
    for file in ("workflows.blood", "workflows_tests.blood"):
        shutil.copy(HERE / "blood" / file, base)
    env = {**os.environ, "BLOOD_PKG_ALLOW_LOCAL": "1", "BLOOD_PKG_CACHE": str(work / "blood-packages"), "BLOOD_NO_VERDICT_CACHE": "1"}
    sh("blood", "pkg", "lock", cwd=base, env=env)
    env["BLOOD_OFFLINE"] = "1"

    compiled, pool, compiling = work / "blood-cache" / "check", ThreadPoolExecutor(2), []

    def project(name, *selections, repeat=False, faults=False, empty=False):
        """A project with a compiler cache of its own, in which the tests in
        `selections` are compiled. Blood prepares one selection at a time, so
        projects that shared one would slow each other down. To save time, the
        cache begins as that of the first project, unless it is `empty`."""
        path = shutil.copytree(base, work / "blood" / name)
        if repeat:
            repeat_tests(path / "workflows_tests.blood", [w[2] for w in WORKFLOWS.values()])
        if faults:
            shutil.copy(HERE / "blood" / "faults_tests.blood", path)
        cache = work / "blood-cache" / name
        if compiled.exists() and not empty:
            shutil.copytree(compiled, cache, symlinks=True)
        own = {**env, "XDG_CACHE_HOME": str(cache)}
        for selection in selections:
            compiling.append(pool.submit(lambda s=selection: [sh(*test(s), cwd=path, env=own) for _ in range(2)]))
        return path, own, cache

    def test(selection, *arguments):
        return ["blood", "test", *(["-k", selection] if selection else []), *arguments]

    path, own, _ = project("check", faults=True)
    log(sh("blood", "check", cwd=path, env=own).strip())
    log(sh("blood", "lint", cwd=path, env=own).strip())
    sh(*test(""), cwd=path, env=own)
    for workflow, (_, _, name) in WORKFLOWS.items():
        path, own, _ = project(f"test-{workflow}", name)
        cells.append(Cell(f"test/blood/{workflow}", test(name), path, own, 1))
    path, own, _ = project("hundred", "", repeat=True)
    cells.append(Cell("hundred/blood/plain", test(""), path, own, 4 * REPEATS))
    path, own, _ = project("changed", "one activity")
    cells.append(Cell("change/blood", test("one activity"), path, own, 1, prepare=Changed(path / "workflows.blood")))

    path, own, cache = project("another", "one activity", empty=True)
    kept = cache.with_name("another-kept")

    def restore():
        if not kept.exists():
            cache.rename(kept)
        shutil.rmtree(cache, ignore_errors=True)
        shutil.copytree(kept, cache, symlinks=True)

    cells.append(Cell("another/blood", test("ten activities"), path, own, 1, prepare=restore))

    path, own, empty = project("first", empty=True)

    def forget():
        shutil.rmtree(empty, ignore_errors=True)

    cells.append(Cell("first/blood", test("one activity"), path, own, 1, slow=True, prepare=forget))

    path, own, _ = project("faults-random", "random faults", faults=True)
    for runs in (1, SEEDS):
        cells.append(Cell(f"faults/random/{runs}", test("random faults", "--seeds", f"0:{runs}"), path, own, 1, says=f"pass cases={runs}"))
    for workflow, words in (("one", "one activity"), ("ten", "ten activities")):
        name = f"each fault in {words}"
        path, own, _ = project(f"faults-{workflow}", name, faults=True)
        cells.append(Cell(f"faults/each/{workflow}", test(name, "--show-output"), path, own, 1, says="faults_tests.blood:"))

    path, own, _ = project("broken")
    change_first(path / "workflows.blood", r"0\.\.10", "0..9")
    checks.append(("blood", test(""), path, own, r"passed=3 failed=1"))
    for work_done in compiling:
        work_done.result()
    return {"Blood": sh("blood", "--version").strip().removeprefix("blood ")}


# Measuring


def machine():
    cpu, memory = platform.processor(), None
    if Path("/proc/cpuinfo").exists():
        found = re.search(r"model name\s*: (.*)", Path("/proc/cpuinfo").read_text())
        cpu = found[1] if found else cpu
        memory = int(re.search(r"MemTotal:\s*(\d+)", Path("/proc/meminfo").read_text())[1]) * 1024
    elif platform.system() == "Darwin":
        cpu = sh("sysctl", "-n", "machdep.cpu.brand_string").strip()
        memory = int(sh("sysctl", "-n", "hw.memsize"))
    return {
        "cpu": cpu,
        "cores": os.cpu_count(),
        "memory_bytes": memory,
        "system": platform.platform(),
        "image": os.environ.get("ImageVersion"),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rounds", type=int, default=10)
    parser.add_argument("--seed", type=int, default=None, help="of the order within each round")
    parser.add_argument("--work", type=Path, default=None, help="an empty directory for the projects, kept afterward")
    parser.add_argument("--out", type=Path, default=ROOT / "build" / "benchmark")
    options = parser.parse_args()
    if options.rounds < SLOW_ROUNDS:
        parser.error(f"--rounds has to be at least {SLOW_ROUNDS}")
    seed = options.seed if options.seed is not None else random.SystemRandom().randrange(1_000_000)
    commit = sh("git", "rev-parse", "HEAD", cwd=ROOT).strip()
    if sh("git", "status", "--porcelain", cwd=ROOT).strip():
        commit += " with changes that aren't committed (only those to the benchmark count)"
    work = options.work or Path(tempfile.mkdtemp(prefix="workflow-benchmark-"))
    work = work.resolve()
    work.mkdir(parents=True, exist_ok=True)
    try:
        cells, checks, versions = [], [], {}
        for prepare in (prepare_python, prepare_go, prepare_blood):
            versions.update(prepare(work, cells, checks))

        log("Checking that a broken workflow fails its test, and only that one, in each setup")
        for setup, command, cwd, env, expected in checks:
            status, output, _ = run(command, cwd, env)
            if status == 0 or not re.search(expected, output):
                sys.exit(f"{setup}: the broken workflow wasn't noticed\n{output[-6000:]}")

        log("Warming up: every command once, not counted")
        samples, counts = {cell.key: {} for cell in cells}, {}
        for cell in cells:
            output, times = measure(cell)
            log(f"  {times['seconds']:7.2f} s  {cell.key}")
            if cell.key.startswith("faults/each/"):
                counts[cell.key] = int(re.search(r"faults_tests\.blood:\d+: (\d+)", output)[1])
        prepared = time.monotonic() - BEGAN

        order = random.Random(seed)
        slow_rounds = {round(i * (options.rounds - 1) / (SLOW_ROUNDS - 1)) for i in range(SLOW_ROUNDS)}
        for number in range(options.rounds):
            log(f"Round {number + 1} of {options.rounds}")
            turn = [cell for cell in cells if not cell.slow or number in slow_rounds]
            order.shuffle(turn)
            for place, cell in enumerate(turn):
                _, times = measure(cell)
                samples[cell.key][number] = {**times, "place": place}
    finally:
        if options.work is None:
            shutil.rmtree(work, ignore_errors=True)

    results = {
        "date": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "commit": commit,
        "machine": machine(),
        "versions": versions,
        "rounds": options.rounds,
        "order_seed": seed,
        "seeds": SEEDS,
        "each_fault_runs": counts,
        "commands": {cell.key: " ".join(Path(c).name if c.startswith("/") else c for c in cell.command) for cell in cells},
        "samples": samples,
        "prepared_seconds": prepared,
        "total_seconds": time.monotonic() - BEGAN,
    }
    options.out.mkdir(parents=True, exist_ok=True)
    text = json.dumps(results, indent=1)
    (options.out / "results.json").write_text(text)
    (options.out / "report.md").write_text(report.render(json.loads(text)))
    log(f"Done in {results['total_seconds'] / 60:.0f} minutes. See {options.out / 'report.md'}")


if __name__ == "__main__":
    main()
