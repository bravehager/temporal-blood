#!/usr/bin/env python3
"""Measures how long testing a workflow takes in several setups. README.md
says what is compared, and why this way.

usage: benchmarks/testing/run.py [--rounds N] [--seed N] [--work DIR] [--out DIR]

Needs Python, Go, and the Blood version of workspace.blood. Everything else is
downloaded before the first measurement. Writes results.json, summary.csv and report.md.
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

# The small workflows, and how the test of each is selected in each language.
WORKFLOWS = {
    "one": ("test_one_activity", "TestOneActivity", "one activity"),
    "ten": ("test_ten_activities", "TestTenActivities", "ten activities"),
    "retry": ("test_retried_activity", "TestRetriedActivity", "retried activity"),
    "sleep": ("test_sleep_a_day", "TestSleepADay", "sleep a day"),
}
# The tests of the app that are run alone.
SUCCEEDS = ("test_order_succeeds", "TestOrderSucceeds", "order succeeds")
DECLINED = ("test_order_card_declined", "TestOrderCardDeclined", "order card declined")
NOBODY = ("test_expense_nobody_answers", "TestExpenseNobodyAnswers", "expense nobody answers")
YEAR = ("test_subscription_runs_its_year", "TestSubscriptionRunsItsYear", "subscription runs its year")
APP_TESTS = 35

PYTHON_SETUPS = {"python-skip": "time-skipping", "python-skip-v2": "time-skipping-v2", "python-local": "local"}

BEGAN = time.monotonic()
START = "The tests that `run.py` repeats start here."


class Cell:
    """One command that is measured. `prepare` runs before it, untimed.
    `inside` finds in its output how many seconds the tests themselves took."""

    def __init__(self, key, command, cwd, env, tests, slow=False, prepare=None, says=None, inside=None):
        self.key, self.command, self.cwd, self.env, self.tests = key, command, cwd, env, tests
        self.slow, self.prepare, self.says, self.inside = slow, prepare, says, inside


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
    elif tool.endswith(".test"):
        if "PASS" not in output.splitlines():
            return "no test ran"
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
    if cell.inside:
        times["inside_seconds"] = cell.inside(output)
    return output, times


# Preparing the projects


def change_first(path, pattern, replacement):
    text = path.read_text()
    changed, n = re.subn(pattern, replacement, text, count=1)
    if n != 1:
        sys.exit(f"{path}: nothing matches {pattern}")
    path.write_text(changed)


def repeat_tests(path, names):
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
        copies.append(copy.strip("\n"))
    path.write_text(head + START + "\n\n" + "\n\n".join(copies) + "\n")


class Changed:
    """Changes a line of the app before each run, to one that it never had: what
    a workflow writes in an email, or an activity in a failure. No test looks at
    any of them. The workflow of HANDLERS takes updates."""

    WORKFLOW, HANDLERS, ACTIVITY = r'cents( v\d+)?"', r'within two days( v\d+)?"', r'the card was declined( v\d+)?"'

    def __init__(self, path, line):
        self.path, self.line, self.version = path, line, 0

    def __call__(self):
        self.version += 1
        change_first(self.path, self.line, lambda m: m[0].split(" v")[0].rstrip('"') + f' v{self.version}"')


def test_names(path, pattern):
    """The names of the tests in `path`, spelled in the same way for each
    language."""
    return sorted(re.sub(r"[ _]", "", name).lower() for name in re.findall(pattern, path.read_text(), re.M))


def check_same_tests():
    names = {
        "python": test_names(HERE / "python/app/test_app.py", r"^async def test_(\w+)"),
        "go": test_names(HERE / "go/app/app_test.go", r"^func Test(\w+)"),
        "blood": test_names(HERE / "blood/app/app_tests.blood", r'^test "(.*?)"'),
    }
    if len(names["go"]) != APP_TESTS or not names["python"] == names["go"] == names["blood"]:
        sys.exit(f"the app's tests aren't the same in each language: {names}")


def copy_of(*sources, to, only_files=False):
    """A project with what is in these directories, or only their files."""
    for source in sources:
        if only_files:
            to.mkdir(parents=True, exist_ok=True)
            for file in filter(Path.is_file, source.iterdir()):
                shutil.copy(file, to)
            continue
        shutil.copytree(source, to, dirs_exist_ok=True, ignore=shutil.ignore_patterns("__pycache__", ".pytest_cache"))
    return to


def restored(kept, cache, project, change=lambda: None):
    """Puts the compiler's cache back as it was, for a project whose files are
    new, as on a new machine in CI, and then may have one line changed."""

    def prepare():
        if not kept.exists():
            cache.rename(kept)
        shutil.rmtree(cache, ignore_errors=True)
        shutil.copytree(kept, cache, symlinks=True)
        change()
        for file in project.iterdir():
            file.touch()

    return prepare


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


def python_tools(work):
    """The interpreter with its packages, and the environment with the servers."""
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
    return python, env


def python_versions(env):
    versions = {"Python": platform.python_version(), **{p: PINS["python_packages"][p] for p in ("temporalio", "pytest", "pytest-asyncio", "pytest-xdist", "hypothesis")}}
    versions["Temporal test server"] = PINS["temporal_test_server"]["version"]
    versions["Temporal CLI and dev server"] = sh(env["TEMPORAL_DEV_SERVER"], "--version").strip().removeprefix("temporal version ")
    return versions


def prepare_python(work, cells, checks):
    python, env = python_tools(work)
    shared_files = work / "python" / "shared"
    shared_files.mkdir(parents=True)
    for file in ("conftest.py", "pytest.ini"):
        shutil.copy(HERE / "python" / file, shared_files)

    def project(name, kind):
        return copy_of(HERE / "python" / kind, shared_files, to=work / "python" / name)

    def pytest(*arguments):
        return [str(python), "-m", "pytest", *arguments]

    def durations(output):
        return sum(float(s) for s in re.findall(r"^([\d.]+)s (?:setup|call|teardown) ", output, re.M))

    def inside(key, command, cwd, tests):
        cells.append(Cell(f"inside/python-skip/{key}", [*command, "--durations=0", "--durations-min=0", "-vv"], cwd, env, tests, slow=True, inside=durations))

    parallel = ["-n", "auto", "--dist=worksteal"]
    few, hundred, broken = project("few", "small"), project("hundred", "small"), project("broken", "small")
    repeat_tests(hundred / "test_workflows.py", [w[0] for w in WORKFLOWS.values()])
    change_first(broken / "workflows.py", r"range\(10\)", "range(9)")
    for setup, kind in PYTHON_SETUPS.items():
        kind = f"--workflow-environment={kind}"
        skip = setup == "python-skip"
        # The dev server would sleep the whole day.
        no_sleep = ["-k", "not sleep_a_day"] if setup == "python-local" else []
        for workflow, (name, _, _) in WORKFLOWS.items():
            if not (no_sleep and workflow == "sleep"):
                cells.append(Cell(f"test/{setup}/{workflow}", pytest(kind, f"test_workflows.py::{name}"), few, env, 1, slow=not skip))
        tests = (3 if no_sleep else 4) * REPEATS
        shared, own = [kind, *no_sleep], [kind, "--environment-per=function", *no_sleep]
        if skip:
            cells.append(Cell(f"hundred/{setup}/shared", pytest(*shared), hundred, env, tests))
            cells.append(Cell(f"hundred/{setup}/own", pytest(*own), hundred, env, tests, slow=True))
        if setup != "python-skip-v2":  # too slow for 100 tests, at a second or more for each wait
            cells.append(Cell(f"hundred/{setup}/shared-parallel", pytest(*shared, *parallel), hundred, env, tests, slow=not skip))
        if skip:  # the others take about as long as with a shared one
            cells.append(Cell(f"hundred/{setup}/own-parallel", pytest(*own, *parallel), hundred, env, tests))
        checks.append((setup, pytest(*shared), broken, env, r"1 failed, (2|3) passed"))

    skip = "--workflow-environment=time-skipping"
    app, changed, broken = project("app", "app"), project("app-changed", "app"), project("app-broken", "app")
    change_first(broken / "workflows.py", r'"basic": 900', '"basic": 901')
    checks.append(("python-skip app", pytest(skip), broken, env, r"2 failed, 33 passed"))
    succeeds, declined, nobody = (pytest(skip, f"test_app.py::{name[0]}") for name in (SUCCEEDS, DECLINED, NOBODY))
    cells.append(Cell("app/python-skip/all", pytest(skip), app, env, APP_TESTS))
    cells.append(Cell("app/python-skip/all-parallel", pytest(skip, *parallel), app, env, APP_TESTS))
    cells.append(Cell("app/python-skip/all-own", pytest(skip, "--environment-per=function"), app, env, APP_TESTS, slow=True))
    cells.append(Cell("app/python-skip/one", succeeds, app, env, 1))
    cells.append(Cell("app/python-skip/another-same", declined, app, env, 1, slow=True))
    cells.append(Cell("app/python-skip/another-other", pytest(skip, f"test_app.py::{YEAR[0]}"), app, env, 1, slow=True))
    cells.append(Cell("app/python-skip/workflow-changed", succeeds, changed, env, 1, prepare=Changed(changed / "workflows.py", Changed.WORKFLOW)))
    cells.append(Cell("app/python-skip/activity-changed", declined, changed, env, 1, slow=True, prepare=Changed(changed / "activities.py", Changed.ACTIVITY)))
    cells.append(Cell("app/python-skip/handlers-changed", nobody, changed, env, 1, slow=True, prepare=Changed(changed / "workflows.py", Changed.HANDLERS)))

    def forget():
        shutil.rmtree(work / "python" / "app-first", ignore_errors=True)
        project("app-first", "app")

    cells.append(Cell("app/python-skip/first", pytest(skip), work / "python" / "app-first", env, APP_TESTS, slow=True, prepare=forget))
    long = project("long", "long")
    cells.append(Cell("long/python-skip", pytest(skip), long, env, 1))
    inside("one", pytest(skip, "test_workflows.py::test_one_activity"), few, 1)
    inside("hundred", pytest(skip), hundred, 4 * REPEATS)
    inside("app", pytest(skip), app, APP_TESTS)
    inside("long", pytest(skip), long, 1)
    return python_versions(env)


def go_env(work):
    log("Preparing Go")
    return {**os.environ, "GOCACHE": str(work / "go-cache"), "GOTOOLCHAIN": "local", "GOWORK": "off", "GOFLAGS": ""}


def go_module(path, env, modules):
    """Pins these modules in the project at `path`, and downloads them."""
    sh("go", "mod", "init", "bench", cwd=path, env=env)
    sh("go", "get", *(f"{m}@{PINS['go_modules'][m]}" for m in modules), cwd=path, env=env)
    sh("go", "mod", "tidy", cwd=path, env=env)
    env["GOPROXY"] = "off"


def go_versions():
    names = {"go.temporal.io/sdk": "Go SDK", "github.com/stretchr/testify": "testify", "pgregory.net/rapid": "rapid"}
    return {"Go": sh("go", "env", "GOVERSION").strip().removeprefix("go"), **{name: PINS["go_modules"][m] for m, name in names.items()}}


def prepare_go(work, cells, checks):
    env = go_env(work)
    module = work / "go" / "module"

    def project(name, kind, repeat=False, parallel=False):
        path = copy_of(HERE / "go" / kind, to=work / "go" / name)
        if module.exists():
            copy_of(module, to=path)
        tests = path / ("app_test.go" if kind == "app" else "workflows_test.go")
        if repeat:
            repeat_tests(tests, [w[1] for w in WORKFLOWS.values()])
        if parallel:
            text = re.sub(r"(func Test\w+\(t \*testing\.T\) \{\n)", r"\1\tt.Parallel()\n", tests.read_text())
            tests.write_text(text)
        return path

    few = project("few", "small")
    go_module(few, env, ["go.temporal.io/sdk", "github.com/stretchr/testify"])
    module.mkdir()
    for file in ("go.mod", "go.sum"):
        shutil.copy(few / file, module)

    def test(*arguments):
        return ["go", "test", "-count=1", *arguments, "."]

    def only(name):
        return test("-run", f"^{name[1]}$")

    def inside(key, cwd, tests, *arguments):
        """The compiled test program, run by itself: its whole time is inside."""
        program = cwd / f"{key}.test"
        sh("go", "test", "-c", "-o", program, ".", cwd=cwd, env=env)
        cells.append(Cell(f"inside/go/{key}", [str(program), "-test.count=1", *arguments], cwd, env, tests, slow=True))

    hundred, parallel = project("hundred", "small", repeat=True), project("parallel", "small", repeat=True, parallel=True)
    for workflow, name in WORKFLOWS.items():
        cells.append(Cell(f"test/go/{workflow}", only(name), few, env, 1))
    cells.append(Cell("hundred/go/plain", test(), hundred, env, 4 * REPEATS))
    cells.append(Cell("hundred/go/parallel", test(), parallel, env, 4 * REPEATS))
    broken = project("broken", "small")
    change_first(broken / "workflows.go", r"i < 10", "i < 9")
    checks.append(("go", test("-v"), broken, env, r"(?s)--- FAIL: TestTenActivities"))

    app, app_parallel, changed, broken = project("app", "app"), project("app-parallel", "app", parallel=True), project("app-changed", "app"), project("app-broken", "app")
    change_first(broken / "workflows.go", r'"basic": 900', '"basic": 901')
    checks.append(("go app", test("-v"), broken, env, r"(?s)--- FAIL: TestSubscriptionRunsItsYear.*--- FAIL: TestSubscriptionChargeRetried"))
    cells.append(Cell("app/go/all", test(), app, env, APP_TESTS))
    cells.append(Cell("app/go/all-parallel", test(), app_parallel, env, APP_TESTS))
    cells.append(Cell("app/go/one", only(SUCCEEDS), app, env, 1))
    cells.append(Cell("app/go/another-same", only(DECLINED), app, env, 1, slow=True))
    cells.append(Cell("app/go/another-other", only(YEAR), app, env, 1, slow=True))
    cells.append(Cell("app/go/workflow-changed", only(SUCCEEDS), changed, env, 1, prepare=Changed(changed / "workflows.go", Changed.WORKFLOW)))
    cells.append(Cell("app/go/activity-changed", only(DECLINED), changed, env, 1, slow=True, prepare=Changed(changed / "activities.go", Changed.ACTIVITY)))
    cells.append(Cell("app/go/handlers-changed", only(NOBODY), changed, env, 1, slow=True, prepare=Changed(changed / "workflows.go", Changed.HANDLERS)))

    empty = work / "go-cache-first"

    def forget():
        shutil.rmtree(empty, ignore_errors=True)

    cells.append(Cell("app/go/first", test(), app, {**env, "GOCACHE": str(empty)}, APP_TESTS, slow=True, prepare=forget))
    for what, file, line in (("workflow", "workflows.go", Changed.WORKFLOW), ("activity", "activities.go", Changed.ACTIVITY)):
        again, cache = project(f"app-again-{what}", "app"), work / f"go-cache-again-{what}"
        own = {**env, "GOCACHE": str(cache)}
        sh(*test(), cwd=again, env=own)
        prepare = restored(work / f"go-cache-again-{what}-kept", cache, again, Changed(again / file, line))
        cells.append(Cell(f"app/go/restored-{what}", test(), again, own, APP_TESTS, slow=True, prepare=prepare))

    long = project("long", "long")
    cells.append(Cell("long/go", test(), long, env, 1))
    inside("one", few, 1, "-test.run=^TestOneActivity$")
    inside("hundred", hundred, 4 * REPEATS)
    inside("app", app, APP_TESTS)
    inside("long", long, 1)
    for path, tests in ((hundred, 4 * REPEATS), (parallel, 4 * REPEATS), (app, APP_TESTS), (app_parallel, APP_TESTS)):
        passed = sh(*test("-v"), cwd=path, env=env).count("--- PASS: ")
        if passed != tests:
            sys.exit(f"{path}: {passed} tests ran")
    return go_versions()


def blood_base(work):
    """A project that uses this repository's packages, and its environment."""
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
    env = {**os.environ, "BLOOD_PKG_ALLOW_LOCAL": "1", "BLOOD_PKG_CACHE": str(work / "blood-packages"), "BLOOD_NO_VERDICT_CACHE": "1"}
    sh("blood", "pkg", "lock", cwd=base, env=env)
    env["BLOOD_OFFLINE"] = "1"
    return base, env


def blood_versions():
    return {"Blood": sh("blood", "--version").strip().removeprefix("blood ")}


def prepare_blood(work, cells, checks):
    base, env = blood_base(work)
    pool, compiling = ThreadPoolExecutor(3), []

    def test(selection, *arguments):
        return ["blood", "test", *(["-k", selection] if selection else []), *arguments]

    def project(name, kind, *selections, repeat=False, faults=False, empty=False, checked=False):
        """A project with a compiler cache of its own, in which the tests in
        `selections` are compiled. Blood prepares one selection at a time, so
        projects that shared one would slow each other down. To save time, the
        cache begins as that of the first project of its `kind`, unless it is
        `empty`. That doesn't make the project one where `blood check` has run,
        as Blood goes by its path. With `checked`, it runs there first."""
        path = copy_of(base, HERE / "blood" / kind, to=work / "blood" / name)
        if not faults:
            (path / "faults_tests.blood").unlink(missing_ok=True)
        if repeat:
            repeat_tests(path / "workflows_tests.blood", [w[2] for w in WORKFLOWS.values()])
        cache, compiled = work / "blood-cache" / name, work / "blood-cache" / f"check-{kind}"
        if compiled.exists() and not empty:
            shutil.copytree(compiled, cache, symlinks=True)
        own = {**env, "XDG_CACHE_HOME": str(cache)}
        # In their order: Blood goes on from what it did last in a project.
        steps = [["blood", "check"]] * checked + [test(s) for s in selections for _ in range(2)]
        compiling.append(pool.submit(lambda: [sh(*step, cwd=path, env=own) for step in steps]))
        return path, own, cache

    def test_run(output):
        """What Blood says it spent on running the tests."""
        return float(re.search(r"^test_run\s+([\d.]+)", output, re.M)[1]) / 1000

    def inside(key, selection, path, own, tests):
        cells.append(Cell(f"inside/blood/{key}", test(selection, "--self-profile"), path, own, tests, slow=True, inside=test_run))

    def check(kind):
        path, own, _ = project(f"check-{kind}", kind, faults=True)
        for command in (["blood", "check"], ["blood", "lint"], test("")):
            sh(*command, cwd=path, env=own)

    list(pool.map(check, ("app", "small", "long")))

    for workflow, (_, _, name) in WORKFLOWS.items():
        path, own, _ = project(f"test-{workflow}", "small", name)
        cells.append(Cell(f"test/blood/{workflow}", test(name), path, own, 1))
        if workflow == "one":
            inside("one", name, path, own, 1)
    path, own, _ = project("hundred", "small", "", repeat=True)
    cells.append(Cell("hundred/blood/plain", test(""), path, own, 4 * REPEATS))
    inside("hundred", "", path, own, 4 * REPEATS)

    path, own, _ = project("app", "app", "", checked=True)
    cells.append(Cell("app/blood/all", test(""), path, own, APP_TESTS))
    inside("app", "", path, own, APP_TESTS)
    path, own, _ = project("app-one", "app", SUCCEEDS[2], checked=True)
    cells.append(Cell("app/blood/one", test(SUCCEEDS[2]), path, own, 1))
    for what, name, file, line in (
        ("workflow-changed", SUCCEEDS[2], "workflows.blood", Changed.WORKFLOW),
        ("handlers-changed", NOBODY[2], "workflows.blood", Changed.HANDLERS),
        ("activity-changed", DECLINED[2], "activities.blood", Changed.ACTIVITY),
        ("activity-changed-unchecked", DECLINED[2], "activities.blood", Changed.ACTIVITY),
    ):
        path, own, _ = project(f"app-{what}", "app", name, checked=not what.endswith("unchecked"))
        cells.append(Cell(f"app/blood/{what}", test(name), path, own, 1, slow=what != "workflow-changed", prepare=Changed(path / file, line)))
    # All tests have run, and then one of them. Nothing has changed since.
    for what, name in (("same", DECLINED[2]), ("other", YEAR[2])):
        path, own, cache = project(f"app-another-{what}", "app", "", SUCCEEDS[2], checked=True)
        prepare = restored(cache.with_name(f"app-another-{what}-kept"), cache, path)
        cells.append(Cell(f"app/blood/another-{what}", test(name), path, own, 1, slow=True, prepare=prepare))
    path, own, empty = project("app-first", "app", empty=True)

    def forget():
        shutil.rmtree(empty, ignore_errors=True)

    cells.append(Cell("app/blood/first", test(""), path, own, APP_TESTS, slow=True, prepare=forget))
    # What the job before did: only the tests, or `blood check` too.
    for what, file, line, checked in (
        ("workflow", "workflows.blood", Changed.WORKFLOW, False),
        ("activity", "activities.blood", Changed.ACTIVITY, False),
        ("activity-checked", "activities.blood", Changed.ACTIVITY, True),
    ):
        path, own, cache = project(f"app-again-{what}", "app", "", empty=True, checked=checked)
        prepare = restored(cache.with_name(f"app-again-{what}-kept"), cache, path, Changed(path / file, line))
        cells.append(Cell(f"app/blood/restored-{what}", test(""), path, own, APP_TESTS, slow=True, prepare=prepare))

    path, own, _ = project("long", "long", "")
    cells.append(Cell("long/blood", test(""), path, own, 1))
    inside("long", "", path, own, 1)

    path, own, _ = project("faults-random", "small", "random faults", faults=True)
    for runs in (1, SEEDS):
        cells.append(Cell(f"faults/random/{runs}", test("random faults", "--seeds", f"0:{runs}"), path, own, 1, slow=True, says=f"pass cases={runs}"))
    for workflow, words in (("one", "one activity"), ("ten", "ten activities")):
        name = f"each fault in {words}"
        path, own, _ = project(f"faults-{workflow}", "small", name, faults=True)
        cells.append(Cell(f"faults/each/{workflow}", test(name, "--show-output"), path, own, 1, slow=True, says="faults_tests.blood:"))

    path, own, _ = project("broken", "small")
    change_first(path / "workflows.blood", r"0\.\.10", "0..9")
    checks.append(("blood", test(""), path, own, r"passed=3 failed=1"))
    path, own, _ = project("app-broken", "app")
    change_first(path / "workflows.blood", r'"basic" => 900', '"basic" => 901')
    checks.append(("blood app", test(""), path, own, r"passed=33 failed=2"))
    for work_done in compiling:
        work_done.result()
    return blood_versions()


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


def measured_commit():
    commit = sh("git", "rev-parse", "HEAD", cwd=ROOT).strip()
    if sh("git", "status", "--porcelain", cwd=ROOT).strip():
        commit += " with changes that aren't committed (only those to the benchmark count)"
    return commit


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rounds", type=int, default=7)
    parser.add_argument("--seed", type=int, default=None, help="of the order within each round")
    parser.add_argument("--work", type=Path, default=None, help="an empty directory for the projects, kept afterward")
    parser.add_argument("--out", type=Path, default=ROOT / "build" / "benchmark")
    options = parser.parse_args()
    if options.rounds < SLOW_ROUNDS:
        parser.error(f"--rounds has to be at least {SLOW_ROUNDS}")
    seed = options.seed if options.seed is not None else random.SystemRandom().randrange(1_000_000)
    commit = measured_commit()
    work = options.work or Path(tempfile.mkdtemp(prefix="workflow-benchmark-"))
    work = work.resolve()
    work.mkdir(parents=True, exist_ok=True)
    check_same_tests()
    try:
        cells, checks, versions = [], [], {}
        for prepare in (prepare_python, prepare_go, prepare_blood):
            versions.update(prepare(work, cells, checks))

        log("Checking that a broken workflow fails its test, and only that one, in each setup")
        for setup, command, cwd, env, expected in checks:
            status, output, _ = run(command, cwd, env)
            if status == 0 or not re.search(expected, output):
                sys.exit(f"{setup}: the broken workflow wasn't noticed\n{output[-6000:]}")

        log("Warming up: what isn't slow once, and first runs, not counted")
        samples, counts = {cell.key: {} for cell in cells}, {}
        for cell in cells:
            if not cell.slow or cell.key.endswith("/first"):
                _, times = measure(cell)
                log(f"  {times['seconds']:7.2f} s  {cell.key}")
        prepared = time.monotonic() - BEGAN

        order = random.Random(seed)
        slow_rounds = {round(i * (options.rounds - 1) / (SLOW_ROUNDS - 1)) for i in range(SLOW_ROUNDS)}
        for number in range(options.rounds):
            log(f"Round {number + 1} of {options.rounds}")
            turn = [cell for cell in cells if not cell.slow or number in slow_rounds]
            order.shuffle(turn)
            for place, cell in enumerate(turn):
                output, times = measure(cell)
                if cell.key.startswith("faults/each/"):
                    counts[cell.key] = int(re.search(r"faults_tests\.blood:\d+: (\d+)", output)[1])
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
    (options.out / "summary.csv").write_text(report.as_csv(json.loads(text)))
    (options.out / "report.md").write_text(report.render(json.loads(text)))
    log(f"Done in {results['total_seconds'] / 60:.0f} minutes. See {options.out / 'report.md'}")


if __name__ == "__main__":
    main()
