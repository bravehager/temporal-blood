#!/usr/bin/env python3
"""Runs our tests with every store in a bucket.

    tools/test-on-bucket.py [ARGUMENTS OF `blood test`]

Makes a copy of this package in build/on-bucket. There the stores in memory and
those in an SQLite file are both on `std.sys.Fs.OnMovingDisks`: SQLite, on a
disk in a bucket in memory, which another server takes every few commits
(pkg/server/persistence/bucket/moving.blood). Nothing else differs, so what
passes there says that the server is the same with its data in a bucket.

Without arguments it runs the everyday tests.
"""
import pathlib
import re
import shutil
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
COPY = ROOT / "build/on-bucket"
EVERYDAY = ["tests", "pkg", "samples", "--skip-tag", "live", "--skip-tag", "slow", "--skip-tag", "record"]


def change(name, *changes):
    """Replaces each text in a file of the copy, which has to have it once."""
    path = COPY / name
    text = path.read_text()
    for old, new in changes:
        if text.count(old) != 1:
            sys.exit(f"{name} has this {text.count(old)} times, not once: {old}")
        text = text.replace(old, new)
    path.write_text(text)


def add_sure(name, layer, opened):
    """Adds a layer like `layer` that stops the program if it can't open.

    The stores in memory always can, so what provides them doesn't say what to
    do otherwise."""
    path = COPY / name
    text = path.read_text()
    start = text.index(f"pub layer {layer}")
    end = text.index("\n}\n", start) + 3
    head, rest = text[start:end].replace(f"pub layer {layer}", f"pub layer {layer}Surely", 1).split("\n", 1)
    needs = re.search(r"needs (\{[^}]*\})", head)[1]
    database = "std.sync.Shared<std.sync.Mutex<bsqlite.Database>>"
    surely = f"""
priv fn opened_surely() -> {database} needs {needs} {{
    let went: Option<{database}> = try {opened}
    match move went {{
        .Some(d) => d,
        // There is no other way to stop here.
        .None => {{ let none: Vec<u64> = []; let _ = none[0]; opened_surely() }},
    }}
}}
"""
    # A group of layers can't give one of them a path.
    surely, head = surely.replace("path", '"/server.db"'), head.replace("(path: str)", "")
    path.write_text(text + surely + re.sub(r" fails \{[^}]*\} \{$", " {", head) + "\n" + rest.replace(f"{opened}?", "opened_surely()", 1))


names = subprocess.run(["git", "ls-files", "-co", "--exclude-standard"], cwd=ROOT, check=True, capture_output=True, text=True).stdout.split("\n")
wanted = {n for n in names if n and (ROOT / n).is_file()}
for old in [p for p in COPY.rglob("*.blood") if p.is_file()]:
    name = str(old.relative_to(COPY))
    if not name.startswith(".blood/") and name not in wanted:
        old.unlink()
for n in wanted:
    (COPY / n).parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(ROOT / n, COPY / n)

change("pkg/server/persistence/sqlite/sqlite.blood", ("open(path, true)?", "open(path, false)?"))
add_sure("pkg/server/persistence/sqlite/sqlite.blood", "Connection.FileWithoutLog", "open(path, false)")
layers = ["std.sys.MemFs", "std.sys.Fs.OnMovingDisks", "temporal.server.persistence.sqlite.Connection.FileWithoutLogSurely"]
for store in ("Executions", "Tasks", "Visibility"):
    package = store.lower()
    add_sure(f"pkg/server/persistence/{package}/sqlite.blood", f"{store}.Sqlite", "opened()")
    layers.append(f"temporal.server.persistence.{package}.{store}.SqliteSurely")
server = COPY / "pkg/server/frontend.blood"
server.write_text(re.sub(r"pub layer Persistence\.Memory = \{[^}]*\}", "pub layer Persistence.Memory = { " + ", ".join(layers) + ", Commits.Sqlite }", server.read_text(), count=1))
for path in (COPY / "tests").glob("*.blood"):
    # These have a disk of their own that fails, or a bucket.
    if path.name != "crash_tests.blood":
        path.write_text(path.read_text().replace("std.sys.MemFs,", "std.sys.MemFs, std.sys.Fs.OnMovingDisks,"))

sys.exit(subprocess.run(["blood", "test", *(sys.argv[1:] or EVERYDAY)], cwd=COPY).returncode)
