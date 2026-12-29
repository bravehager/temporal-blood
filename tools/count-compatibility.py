#!/usr/bin/env python3
"""Recounts the two summary tables in docs/COMPATIBILITY.md from its rows.

With --check, changes nothing and fails if they are out of date.
"""
import pathlib, re, sys

DOC = pathlib.Path(__file__).resolve().parent.parent / "docs/COMPATIBILITY.md"
STATUSES = ["works", "untested", "blocked", "not planned"]


def cells(line):
    return [c.strip() for c in line.strip().strip("|").split(" | ")]


def table(text, heading):
    """The rows of the first table under `heading`."""
    part = text.split(f"\n## {heading}\n", 1)[1].split("\n## ", 1)[0]
    lines = [l for l in part.splitlines() if l.startswith("|")]
    return [cells(l) for l in lines[2:]]


def replace_table(text, heading, rows):
    before, after = text.split(f"\n## {heading}\n", 1)
    lines = after.split("\n")
    first = next(i for i, l in enumerate(lines) if l.startswith("|")) + 2
    last = next(i for i in range(first, len(lines)) if not lines[i].startswith("|"))
    lines[first:last] = ["| " + " | ".join(map(str, r)) + " |" for r in rows]
    return f"{before}\n## {heading}\n" + "\n".join(lines)


text = DOC.read_text()
features, samples, rust = (table(text, h) for h in ("Features", "Python hello samples", "Rust SDK workflow tests"))
known = {r[0]: r[1:3] for r in table(text, "Blockers")}
for row in features + samples + rust:
    if row[1] not in STATUSES:
        sys.exit(f"{row[0]}: no such status: {row[1]}")


def blockers(row):
    """What a blocked row names: a list of blockers, up to the first period."""
    if row[1] != "blocked":
        return []
    names = [n.strip() for n in row[2].split(". ")[0].split(",")]
    for n in names:
        if n not in known:
            sys.exit(f"{row[0]}: no such blocker: {n}")
    return names


def tests(row):
    return row[3].count("`") // 2


def totals(name, rows, size=lambda row: 1):
    counts = [sum(size(r) for r in rows if r[1] == s) for s in STATUSES]
    return [name, sum(counts), *counts]


def ranked(name):
    out = []
    for rows, size in ((features + samples, lambda row: 1), (rust, tests)):
        out.append(sum(size(r) for r in rows if name in blockers(r)))
        out.append(sum(size(r) for r in rows if blockers(r) == [name]))
    return [name, *known[name], *out]


new = replace_table(text, "Totals", [
    totals("Features", features),
    totals("Python hello samples", samples),
    totals("Rust tests, in groups", rust),
    totals("Rust tests, one by one", rust, tests),
])
order = sorted((ranked(n) for n in known), key=lambda r: (-r[3], -r[5], r[0].lower()))
new = replace_table(new, "Blockers", order)
if "--check" in sys.argv[1:]:
    if new != text:
        sys.exit("docs/COMPATIBILITY.md: the counts are out of date. Run tools/count-compatibility.py")
else:
    DOC.write_text(new)
