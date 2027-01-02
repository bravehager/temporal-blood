#!/usr/bin/env python3
"""Searching open runs while they change, for docs/OBJECT_STORAGE.md.

    harness/bucket/open_runs_sim.py [--worlds 3000] [--bug NAME] [--sizes]

A shard has the newest record of each run that has changed in memory. Files have older ones,
sorted by start, each with an index from value to rows. A file never changes. So a newer file says
which rows of older files it hides: those of runs that it has anew, and of runs that closed. A
count reads dictionaries and these masks, and no record.

Each world does random things, with merges that take long while the rest goes on, and compares
random conditions with a look at every run.
"""
import argparse
import random
from bisect import bisect_left
from collections import defaultdict

BUGS = {
    "mask-last": "hidden rows are taken out after NOT, and not before",
    "no-translate": "a merge forgets what newer files hide of the files that it replaces",
    "no-before": "a count forgets that memory hides rows of files",
    "last-only": "only the newest file's mask counts",
    "close-silent": "a run that closes is taken out of memory, and its rows aren't hidden",
}
p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
p.add_argument("--worlds", type=int, default=3000)
p.add_argument("--bug", choices=BUGS)
p.add_argument("--sizes", action="store_true")
a = p.parse_args()


class File:
    def __init__(self, number, rows, hides):
        self.number = number
        self.keys = sorted(rows)  # a run's start, which never changes
        self.rows = [rows[k] for k in self.keys]  # only for merges and lists
        self.index = defaultdict(set)
        for i, record in enumerate(self.rows):
            for field, value in enumerate(record):
                self.index[field, value].add(i)
        self.hides = hides  # number of an older file: rows of it

    def row(self, key):
        i = bisect_left(self.keys, key)
        return i if i < len(self.keys) and self.keys[i] == key else None


def matches(record, c):
    if c[0] == "is":
        return record[c[1]] == c[2]
    if c[0] == "not":
        return not matches(record, c[1])
    return (all if c[0] == "and" else any)(matches(record, x) for x in c[1:])


def rows_of(f, c, there):
    """The rows of a file that fit, of those that are `there`. From the index alone."""
    if c[0] == "is":
        return f.index.get((c[1], c[2]), set()) & there
    if c[0] == "not":
        return there - rows_of(f, c[1], there)
    sets = [rows_of(f, x, there) for x in c[1:]]
    return set.intersection(*sets) if c[0] == "and" else set.union(*sets)


class Shard:
    def __init__(self):
        self.files, self.number, self.merging = [], 0, None  # the oldest first
        self.memory = {}  # run: its record, or None if it has closed
        self.before = {}  # run in memory: its record in the files, if they have one

    def change(self, key, record, old):
        if key not in self.memory:
            self.before[key] = self.in_files(key)
        if record is None and a.bug == "close-silent":
            self.memory.pop(key, None), self.before.pop(key, None)
            return
        self.memory[key] = record
        if record is None and self.before[key] is None:
            del self.memory[key], self.before[key]  # no file has heard of it

    def in_files(self, key):
        """In a server this is the run's own state, which knows what was written out last."""
        for f in reversed(self.files):
            if (i := f.row(key)) is not None and i not in self.hidden(f):
                return f.rows[i]

    def hidden(self, f):
        newer = [n for n in self.files if n.number > f.number]
        if a.bug == "last-only":
            newer = newer[-1:]
        return set().union(*(n.hides.get(f.number, ()) for n in newer))

    def write_out(self):
        hides = defaultdict(set)
        for key in self.memory:
            for f in reversed(self.files):
                if (i := f.row(key)) is not None:
                    hides[f.number].add(i)  # older ones are hidden by that file already
                    break
        self.number += 1
        self.files.append(File(self.number, {k: v for k, v in self.memory.items() if v is not None}, dict(hides)))
        self.memory, self.before = {}, {}

    def begin_merge(self, r):
        if self.merging or len(self.files) < 2:
            return
        i = r.randrange(len(self.files) - 1)
        some = self.files[i : i + r.choice((2, 2, 3))]
        rows = {}
        for f in some:
            hidden = self.hidden(f)
            rows |= {k: v for j, (k, v) in enumerate(zip(f.keys, f.rows)) if j not in hidden}
        self.merging = some, rows

    def end_merge(self):
        if not self.merging:
            return
        some, rows = self.merging
        self.merging = None
        gone = {f.number for f in some}
        hides = defaultdict(set)
        for f in some:
            for n, those in f.hides.items():
                if n not in gone:
                    hides[n] |= those
        new = File(some[-1].number, rows, dict(hides))
        for f in self.files:
            if f.number > new.number:
                # What it hides of the old files, by the rows of the new one.
                keys = {o.keys[i] for o in some for i in f.hides.get(o.number, ())}
                f.hides = {n: v for n, v in f.hides.items() if n not in gone}
                if a.bug != "no-translate":
                    f.hides[new.number] = {i for k in keys if (i := new.row(k)) is not None}
        at = self.files.index(some[0])
        self.files[at : at + len(some)] = [new]

    def count(self, c):
        n = 0
        for f in self.files:
            there, hidden = set(range(len(f.keys))), self.hidden(f)
            n += len(rows_of(f, c, there) - hidden) if a.bug == "mask-last" and c[0] != "not" else len(rows_of(f, c, there - (hidden if a.bug != "mask-last" else set())))
        n += sum(v is not None and matches(v, c) for v in self.memory.values())
        if a.bug != "no-before":
            n -= sum(v is not None and matches(v, c) for v in self.before.values())
        return n


def condition(r, deep=0):
    kind = r.choice(("is", "is", "not", "and", "or")) if deep < 2 else "is"
    if kind == "is":
        field = r.randrange(3)
        return ("is", field, r.randrange((2, 4, 12)[field]))
    return ("not", condition(r, deep + 1)) if kind == "not" else (kind, condition(r, deep + 1), condition(r, deep + 1))


def world(seed):
    r, s, all_, key = random.Random(seed), Shard(), {}, 0
    some = lambda: (r.randrange(2), r.randrange(4), r.randrange(12))
    for _ in range(300):
        what = r.random()
        if what < 0.3 or not all_:
            key += 1
            s.change(key, some(), None)
            all_[key] = some_now = s.memory[key]
        elif what < 0.75:
            k = r.choice(list(all_))
            new = list(all_[k])
            new[r.randrange(3)] = some()[2] % 2
            s.change(k, tuple(new), all_[k])
            all_[k] = tuple(new)
        elif what < 0.85:
            k = r.choice(list(all_))
            s.change(k, None, all_.pop(k))
        elif what < 0.9:
            s.write_out()
        elif what < 0.95:
            s.begin_merge(r)
        else:
            s.end_merge()
        if r.random() < 0.2:
            c = condition(r)
            if s.count(c) != sum(matches(v, c) for v in all_.values()):
                return False
    return True


if a.sizes:
    # 200,000 open runs in a shard. 20 rounds in which 2,000 start, 6,000 change and 2,000 close.
    r, s, all_ = random.Random(1), Shard(), {}
    value = lambda: (r.randrange(2), r.randrange(4), r.randrange(12))
    for k in range(200_000):
        all_[k] = s.memory[k] = value()
    s.write_out()
    top = 200_000
    for _ in range(20):
        live = r.sample(list(all_), 8_000)
        for k in live[:6_000]:
            all_[k] = s.memory[k] = value()
        for k in live[6_000:]:
            s.memory[k] = None
            del all_[k]
        for k in range(top, top + 2_000):
            all_[k] = s.memory[k] = value()
        top += 2_000
        s.write_out()
    marks = [sum(len(v) for v in f.hides.values()) for f in s.files[1:]]
    c = ("and", ("is", 1, 2), ("not", ("is", 2, 5)))
    assert s.count(c) == sum(matches(v, c) for v in all_.values())
    print(f"{len(all_):,} open runs in {len(s.files)} files. A file of {len(s.files[-1].keys):,} rows hides {max(marks):,} of others: {max(marks) * 2 / 1024:.0f} KB at 2 bytes each")
    print(f"As bits, all masks together are {sum(len(f.keys) for f in s.files) / 8192:.0f} KB in memory, and the starts of all runs, to find rows, {sum(len(f.keys) for f in s.files) * 4 / 1e6:.1f} MB at 4 bytes each")
else:
    wrong = [i for i in range(a.worlds) if not world(i)]
    print(f"{'bug ' + a.bug if a.bug else 'no bug'}: {len(wrong)} of {a.worlds} worlds count wrong")
    raise SystemExit(bool(wrong) != bool(a.bug))
