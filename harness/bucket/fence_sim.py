#!/usr/bin/env python3
"""One log for each server, many shards in it, and files that shards share: is it safe?

    harness/bucket/fence_sim.py [--worlds 5000] [--seed 0] [--bug NAME] [--zones 3]

A model, not a server. It decides what docs/OBJECT_STORAGE.md rests on. All shards of a
server share one log, in one bucket or in three zonal ones of which two have to answer.
What a server writes out is one file for all its shards, and each shard names a slice of it.
Nobody counts who names a file: a sweep looks. Can shards be cut, joined and moved, and
servers die, stand still and come back, without anything being undone that somebody was told?

    zonal buckets    log/<log>/<n>         an entry or a seal, created only if absent
    regional bucket  map                   replaced by compare-and-set: which logs are over, and
                                           for each shard (a range of keys) its log, the version
                                           of the map that gave it that (its term) and the files
                                           that it starts from
                     checkpoint/<log>/<n>  what the log's shards are after its first n objects.
                                           Objects before that are deleted
                     file/<log>/<n>        rows that some shards had in memory, or a merge

The rules:
- A server applies requests in memory, writes them, and answers once the object and all before
  it are saved. An answer that changes nothing waits for an object that was begun after the
  question.
- A takeover occupies the log's first free number in two zones. What it found before that it
  writes as a file, and then the map says that the log is over and who has its shards.
- A move, a cut or a join: stop, wait until all is saved, write out, and have the map say it.
- A sweep lists the files, reads the map, the checkpoints of its logs and the map again. A file
  goes if none of them names it, and if its log is over or says that it is done with it.

A request adds its name to a key, and its answer says what was before it. A key can send another
one a message. In the end each key has one list, and each answer has to fit it. Requests take
effect at any time, also after their sender is gone, and answers get lost. Zones go away, and
one loses all that it had. After the trouble each key has to work again.
"""
import argparse
import heapq
import multiprocessing
import random

BUGS = {
    "one-zone": "a takeover asks one zone only",
    "drop-single": "a takeover ignores an entry that it found in one zone only",
    "no-seal": "a takeover looks for the end and doesn't occupy it",
    "gap": "a server answers before all earlier objects are saved",
    "own-end": "a takeover goes on though the map says that the log is over",
    "keep-serving": "a server takes requests for a shard that it is giving away",
    "forget-source": "a takeover forgets what a shard started from that was never adopted",
    "seal-gone": "seals are deleted with the log",
    "early-answer": "a server answers before the object is saved",
    "no-term": "a shard that comes back isn't told from its earlier stay",
    "old-checkpoint": "a takeover doesn't look for a newer checkpoint once it has found the end",
    "cut-first": "a server deletes a part of its log before the checkpoint that replaces it is there",
    "unsaved-checkpoint": "a checkpoint has changes that aren't saved yet",
    "sweep-new": "a sweep deletes files that aren't named yet",
    "sweep-moved": "a sweep doesn't read the map again",
    "sweep-log": "a sweep forgets what the map says that shards start from",
    "dead-heir": "a server whose own log is over takes a dead server's shards for itself",
    "old-stay": "a takeover's file has rows twice: of a shard before it was cut, and of its halves",
    "file-early": "a server says that it is done with a file which the map is about to name",
    "move-unsaved": "a shard is given away with changes whose object isn't saved yet",
    "split-by-map": "somebody cuts a shard in the map alone, from what the map says it starts from",
    "wide-slice": "after a cut both halves keep the whole range of each file",
    "blank-zone": "a zone that lost everything comes back and answers as if it were whole",
    "tail-pointer": "the map names the tail's objects and nobody copies them to the regional bucket",
    "stale-read": "a read waits for what it has seen, and for nothing newer",
}
p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
p.add_argument("--worlds", type=int, default=5000)
p.add_argument("--seed", type=int, default=0)
p.add_argument("--bug", choices=BUGS)
p.add_argument("--zones", type=int, default=3, choices=(1, 3))
p.add_argument("--servers", type=int, default=3)
p.add_argument("--shards", type=int, default=3)
p.add_argument("--keys", type=int, default=12)
a = p.parse_args()
NEED = a.zones // 2 + 1
WINDOW = 3  # objects of a log on their way at once


class Lost(Exception):
    """No answer came. It may have happened, or may still."""


class Wrong(Exception):
    pass


class World:
    def __init__(self, seed):
        self.r = random.Random(seed)
        self.queue, self.now, self.count = [], 0, 0
        self.zone = [{} for _ in range(a.zones)]
        self.down = [0] * a.zones
        self.wiped = [0] * a.zones  # a zone that lost everything has no say for logs below this number
        self.done, self.last, self.needs = {}, {}, {}
        self.map, self.version = {"over": {}, "shard": {}}, 0
        self.regional = {}  # checkpoints and files
        self.told = []  # (shard, what was before, name)
        self.logs = 0
        self.stats = dict.fromkeys(("answers", "moves", "takeovers", "entries in one zone", "files", "merges", "cuts", "swept", "splits", "joins", "reads", "messages", "wipes"), 0)

    def at(self, delay, f):
        self.count += 1
        heapq.heappush(self.queue, (self.now + delay, self.count, f))

    def spawn(self, g, alive=lambda: True):
        self.at(0, lambda: self.step(g, alive, None))

    def step(self, g, alive, value, error=None):
        if not alive():
            return
        server = getattr(alive, "server", None)
        if server and server.paused > self.now:  # it stands still, and goes on as if nothing had been
            self.at(server.paused - self.now, lambda: self.step(g, alive, value, error))
            return
        try:
            want = g.throw(error) if error else g.send(value)
        except StopIteration:
            return
        want(lambda v=None, e=None: self.step(g, alive, v, e))

    def run(self, steps, until=1e18):
        for _ in range(steps):
            if not self.queue or self.now > until:
                return
            self.now, _, f = heapq.heappop(self.queue)
            f()

    # Requests. Each takes effect once, at some time, or never. Whoever asked hears of it
    # later, or gives up before.
    def request(self, effect, slow=0.05, lose=0.05, zone=None):
        def start(resume):
            done = [False]

            def finish(v=None, e=None):
                if not done[0]:
                    done[0] = True
                    resume(v, e)

            took = self.r.expovariate(1) + (self.r.random() * 60 if self.r.random() < slow else 0)
            if zone is not None and self.down[zone] > self.now:
                took += 50 if self.r.random() < 0.3 else 1e9

            def happen():
                v = effect()
                if self.r.random() >= lose:
                    self.at(self.r.expovariate(2), lambda: finish(v))

            if took < 1e8:
                self.at(took, happen)
            self.at(12, lambda: finish(None, Lost()))

        return start

    def sleep(self, t):
        return lambda resume: self.at(t, resume)

    def create(self, z, key, value):
        if key[0] < self.wiped[z]:
            return lambda resume: self.at(12, lambda: resume(None, Lost()))

        def effect():
            if key[0] < self.wiped[z]:
                return None
            have = self.zone[z].get(key)
            if have is None:
                self.zone[z][key] = value
                return value
            return have

        return self.request(effect, zone=z)

    def look(self, z, key):
        return self.request(lambda: self.zone[z].get(key), zone=z)

    def store(self, key, value):
        return self.request(lambda: self.regional.__setitem__(key, value) or True)

    def newest_checkpoint(self, log):
        def effect():
            n = max((k[2] for k in self.regional if k[:2] == ("checkpoint", log)), default=None)
            return (0, 0, {}) if n is None else (n, *self.regional[("checkpoint", log, n)])

        return self.request(effect)

    def read_map(self):
        return self.request(lambda: (self.version, self.map))

    def swap_map(self, version, new):
        def effect():
            if self.version != version:
                return False
            self.map, self.version = new, self.version + 1
            return True

        return self.request(effect)

    def together(self, wants, enough):
        """Asks all at once and goes on once `enough(answers)` is true, or all are over."""

        def start(resume):
            answers, over, went = [None] * len(wants), [0], [False]

            def one(i):
                def got(v=None, e=None):
                    over[0] += 1
                    if e is None:
                        answers[i] = v
                    if not went[0] and (enough(answers) or over[0] == len(wants)):
                        went[0] = True
                        resume(list(answers))

                return got

            for i, w in enumerate(wants):
                w(one(i))

        return start


SEAL = "seal"

# What a shard is: its term, the files that have the oldest of it, and what came after.


def replay(shards, entry):
    """`shards` after one more object of a log. They are never changed in place."""
    for kind, shard, what in entry:
        if kind == "adopt":
            shards[shard] = what
        elif kind == "left":
            shards.pop(shard, None)
        elif shard in shards and kind != "low":
            term, files, rest = shards[shard]
            if kind == "add":
                shards[shard] = (term, files, rest + (what,))
            elif what[0] == term and kind == "file":
                shards[shard] = (term, files + ((what[1], *shard),), rest[what[2]:])
            elif what[0] == term and kind == "merged":
                shards[shard] = (term, ((what[2], *shard),) + files[what[1]:], rest)


def cut(source, lo, hi):
    """The part of a shard between two keys: the same files, other slices."""
    files, rest = source
    if a.bug != "wide-slice":
        files = tuple((f, max(lo, x), min(hi, y)) for f, x, y in files if max(lo, x) < min(hi, y))
    return files, tuple(r for r in rest if lo <= r[0] < hi)


class Server:
    def __init__(self, w):
        self.w = w
        self.begin()

    def begin(self):
        """A new process, with a log that nobody has used."""
        w = self.w
        self.log, w.logs = w.logs, w.logs + 1
        self.up = True
        self.shards, self.moving, self.terms = {}, set(), {}
        self.saved_shards = {}
        self.waiting, self.changes = [], []  # what the next object has, and who waits for it
        self.next, self.saved, self.have = 0, 0, {}
        self.files, self.busy = 0, set()  # files that aren't named yet, or given up
        self.saved_low = 0
        me = self.log
        self.alive = lambda: self.up and self.log == me
        self.alive.server, self.paused = self, 0
        for g in (self.writer(), self.looker(), self.flusher(), self.cutter()):
            w.spawn(g, self.alive)

    def die(self):
        self.up = False

    def change(self, kind, shard, what, then=None):
        replay(self.shards, [(kind, shard, what)])
        self.changes.append((kind, shard, what))
        if then:
            self.waiting.append(then)

    def writer(self):
        w = self.w
        while True:
            while (not self.changes) or self.next - self.saved >= WINDOW:
                yield w.sleep(0.3)
            # Every file below this number is named by now, or never will be.
            self.changes.append(("low", None, min(self.busy, default=self.files)))
            n, entry, then = self.next, tuple(self.changes), self.waiting
            self.next, self.changes, self.waiting = n + 1, [], []
            if a.bug == "early-answer":
                for f in then:
                    f()
                then = []
            w.spawn(self.write(n, ("entry", entry), then), self.alive)

    def write(self, n, value, then):
        w = self.w
        key = (self.log, n)
        have = [False] * a.zones
        while sum(have) < NEED:
            zs = [z for z in range(a.zones) if not have[z]]
            got = yield w.together([w.create(z, key, value) for z in zs], lambda g: sum(have) + sum(v == value for v in g) >= NEED or SEAL in g)
            for z, v in zip(zs, got):
                if v == SEAL:
                    self.die()
                    return
                if v == value:
                    have[z] = True
        self.have[n] = value[1]
        if a.bug == "gap":
            for f in then:
                f()
            then = []
        while self.saved in self.have:
            entry = self.have.pop(self.saved)
            replay(self.saved_shards, entry)
            self.saved_low = entry[-1][2]
            self.saved += 1
        while self.saved <= n:
            yield w.sleep(0.2)
        for f in then:
            f()

    def has(self, key):
        """Our shard with this key, if we give answers for it."""
        return next((s for s in self.shards if s[0] <= key < s[1] and s not in self.moving), None) if self.up and self.paused <= self.w.now else None

    def names(self, key):
        """All that we know of a key. None if we are behind and its files are gone."""
        shard = self.has(key)
        try:
            _, files, rest = self.shards[shard]
            return [n for k, n in content(self.w, shard, files) + rest if k == key]
        except Wrong:
            if self.log in self.w.map["over"]:
                return None
            raise

    def ask(self, key, name, then=None):
        """A client's request. Answered if this server is the owner, as far as it knows."""
        w, shard = self.w, self.has(key)
        if shard is None:
            return
        before = self.names(key)

        def answer():
            w.told.append((key, before, name))
            w.done.setdefault(key, []).append(name)
            w.last[key] = w.now
            w.stats["answers"] += 1
            if then:
                then()

        self.change("add", shard, (key, name), answer)

    def send(self, key, to, i):
        """A message from one key to another. Between two shards of a server it arrives at once,
        in memory. To another server it goes when it is saved, and may arrive twice."""
        w = self.w
        if self.has(key) is None:
            return

        def deliver():
            s = next((s for s in w.r.sample(w.servers, len(w.servers)) if s.has(to) is not None), None)
            if s and (have := s.names(to)) is not None and ("got", i, key) not in have:
                s.ask(to, ("got", i, key))
                w.stats["messages"] += 1

        here = self.has(to) is not None
        self.ask(key, ("sent", i, to), None if here else lambda: [w.at(w.r.random() * 20, deliver) for _ in range(w.r.choice((1, 2)))])
        if here:
            self.ask(to, ("got", i, key))
            w.stats["messages"] += 1

    def read(self, key):
        """A query or describe. It has to show all that anybody was told before it was asked."""
        w = self.w
        if self.has(key) is None:
            return
        told, seen = list(w.done.get(key, ())), self.names(key)

        def answer():
            w.stats["reads"] += 1
            if seen is not None and not set(told) <= set(seen):
                raise Wrong(f"a read of key {key} at log {self.log} doesn't show what was told before it")

        if a.bug == "stale-read":
            w.spawn(self.when_saved(answer), self.alive)
        else:
            self.change("noop", None, None, answer)

    def when_saved(self, then=None):
        n = self.next + bool(self.changes)
        while self.saved < n:
            yield self.w.sleep(0.2)
        if then:
            then()

    def keep(self, rows):
        """Rows as a file that only the map will name. It is busy until we know whether it does."""
        name = None
        while not name:
            name = yield from self.new_file(rows)
        if a.bug == "file-early":
            self.busy.discard(name[1])
        return name

    def give(self, olds, parts, to):
        """A planned move, cut or join: stop, save, and have the map say what there is now.
        `parts` are the new ranges, which cover the old ones, and `to` who gets each."""
        w = self.w
        if any(s not in self.shards or s in self.moving for s in olds):
            return
        terms = {s: self.terms[s] for s in olds}
        what = {s: self.shards[s] for s in olds}
        if a.bug != "keep-serving":
            self.moving |= set(olds)
        if a.bug != "move-unsaved":
            yield from self.when_saved()
        source, mine = (sum((what[s][1] for s in olds), ()), sum((what[s][2] for s in olds), ())), None
        if source[1]:
            mine = yield from self.keep(source[1])
            source = (source[0] + tuple((mine, *s) for s in olds), ())
        while True:
            try:
                version, m = yield w.read_map()
                if self.log in m["over"]:
                    return
                if any(m["shard"].get(s, ())[:2] != (self.log, terms[s]) for s in olds):
                    for s in olds:
                        self.change("left", s, None)
                    if mine:
                        self.busy.discard(mine[1])
                    self.moving -= set(olds)
                    w.stats["moves" if len(olds) == len(parts) else "splits" if len(olds) == 1 else "joins"] += 1
                    return
                if any(t in m["over"] for t in to):
                    self.moving -= set(olds)
                    if mine:
                        self.busy.discard(mine[1])
                    return
                new = {s: v for s, v in m["shard"].items() if s not in olds}
                new |= {p: (t, version + 1, source if len(parts) == 1 else cut(source, *p)) for p, t in zip(parts, to)}
                yield w.swap_map(version, {"over": m["over"], "shard": new})
            except Lost:
                pass

    def looker(self):
        """Adopts what the map says is ours."""
        w = self.w
        while True:
            yield w.sleep(w.r.random() * 4)
            try:
                _, m = yield w.read_map()
            except Lost:
                continue
            if self.log in m["over"]:
                self.die()
                return
            for shard, (log, term, source) in m["shard"].items():
                if log == self.log and shard not in self.shards and (term > self.terms.get(shard, -1) or a.bug == "no-term"):
                    for log, n in w.needs.get((shard, term), ()):
                        if all(w.zone[z].get((log, n)) in (None, SEAL) for z in range(a.zones)):
                            raise Wrong(f"object {n} of log {log}, which the map names for shard {shard}, is gone")
                    self.terms[shard] = term
                    self.change("adopt", shard, (term, *source))

    def new_file(self, content):
        """Writes a file. It isn't named by anybody yet."""
        name = (self.log, self.files)
        self.files += 1
        self.busy.add(name[1])
        for _ in range(3):
            try:
                yield self.w.store(("file", *name), content)
                return name
            except Lost:
                pass
        # Given up. It may still come to be there.
        self.busy.discard(name[1])

    def flusher(self):
        """Writes out what all shards have in memory, as one file. Merges the files of a shard."""
        w = self.w
        while True:
            yield w.sleep(3 + w.r.random() * 15)
            had = {s: (v[0], v[2]) for s, v in self.shards.items() if v[2] and s not in self.moving}
            if had:
                name = yield from self.new_file(sum((rest for _, rest in had.values()), ()))
                if name:
                    for s, (term, rest) in had.items():
                        if s in self.shards and s not in self.moving and self.shards[s][0] == term:
                            self.change("file", s, (term, name, len(rest)))
                    self.busy.discard(name[1])
                    w.stats["files"] += 1
            for s in list(self.shards):
                if s in self.shards and s not in self.moving and len(self.shards[s][1]) > 2:
                    term, files, _ = self.shards[s]
                    try:
                        rows = content(w, s, files)
                    except Wrong:
                        if self.log in w.map["over"]:
                            return  # we are behind, and learn of it soon
                        raise
                    name = yield from self.new_file(rows)
                    if name:
                        if s in self.shards and s not in self.moving and self.shards[s][0] == term and self.shards[s][1][: len(files)] == files:
                            self.change("merged", s, (term, len(files), name))
                            w.stats["merges"] += 1
                        self.busy.discard(name[1])

    def cutter(self):
        """Writes down what the shards are, and deletes the log before that."""
        w = self.w
        while True:
            yield w.sleep(5 + w.r.random() * 20)
            n, what = self.saved, (self.saved_low, dict(self.saved_shards))
            if a.bug == "unsaved-checkpoint":
                n, what = self.next, (self.saved_low, dict(self.shards))
            try:
                if a.bug != "cut-first":
                    yield w.store(("checkpoint", self.log, n), what)
                for z in range(a.zones):
                    for key in [k for k in w.zone[z] if k[0] == self.log and k[1] < n]:
                        w.at(w.r.expovariate(0.5), lambda z=z, key=key: w.zone[z].pop(key, None))
                if a.bug == "cut-first":
                    yield w.store(("checkpoint", self.log, n), what)
                w.stats["cuts"] += 1
            except Lost:
                pass

    def take_over(self, log):
        """Ends another server's log, and gives its shards to those that live."""
        w = self.w
        while True:
            try:
                n, _, shards = yield w.newest_checkpoint(log)
                break
            except Lost:
                pass
        shards, tail = dict(shards), []
        while True:
            key = (log, n)
            if a.bug == "no-seal":
                got = yield w.together([w.look(z, key) for z in range(a.zones)], lambda g: False)
            else:
                need = 1 if a.bug == "one-zone" else NEED
                got = [None] * a.zones
                while sum(v is not None for v in got) < need:
                    zs = [z for z in range(a.zones) if got[z] is None]
                    more = yield w.together([w.create(z, key, SEAL) for z in zs], lambda g: sum(v is not None for v in got) + sum(v is not None for v in g) >= need)
                    for z, v in zip(zs, more):
                        got[z] = v
            entries = [v for v in got if v not in (None, SEAL)]
            if entries and SEAL in got:
                w.stats["entries in one zone"] += 1
            if entries and not (a.bug == "drop-single" and a.zones > 1 and len(entries) < NEED):
                replay(shards, entries[0][1])
                tail.append(key)
                n += 1
                continue
            # The number is free. Is that the end, or was it deleted?
            try:
                newer = yield w.newest_checkpoint(log)
            except Lost:
                continue
            if newer[0] <= n or a.bug == "old-checkpoint":
                break
            n, shards = newer[0], dict(newer[2])
        mine, m = None, None
        while m is None:
            try:
                _, m = yield w.read_map()
            except Lost:
                pass
        if a.bug != "old-stay":
            # A log can have a shard and its halves. Only what the map has now may share a file.
            shards = {s: v for s, v in shards.items() if m["shard"].get(s, ())[:2] == (log, v[0])}
        if any(v[2] for v in shards.values()):
            mine = yield from self.keep(sum((v[2] for v in shards.values()), ()))
            shards = {s: (t, files + ((mine, *s),) if rest else files, ()) for s, (t, files, rest) in shards.items()}
        while True:
            try:
                version, m = yield w.read_map()
                if log in m["over"] and a.bug != "own-end":
                    if mine:
                        self.busy.discard(mine[1])  # named by now, or never will be
                    return
                if self.log in m["over"] and a.bug != "dead-heir":
                    self.die()  # Somebody ended ours. What we would take would be nobody's
                    return
                new = dict(m["shard"])
                live = [s.log for s in w.servers if s.up and s.log not in m["over"] and s.log != log] or [self.log]
                for shard, (owner, term, source) in m["shard"].items():
                    if owner == log or (a.bug == "own-end" and m["over"].get(("was", shard)) == log):
                        if shard in shards and (shards[shard][0] == term or a.bug in ("no-term", "own-end")):
                            source = shards[shard][1:]
                        elif a.bug == "forget-source":
                            source = ((), ())
                        new[shard] = (w.r.choice(live), version + 1, source)
                was = {("was", s): log for s, v in m["shard"].items() if v[0] == log} if a.bug == "own-end" else {}
                done = yield w.swap_map(version, {"over": {**m["over"], log: n, **was}, "shard": new})
                if done:
                    if a.bug == "tail-pointer":
                        w.needs.update({(s, version + 1): tail for s, v in new.items() if v[1] == version + 1})
                    w.stats["takeovers"] += 1
                    if mine:
                        self.busy.discard(mine[1])
                    return
            except Lost:
                pass


def content(w, shard, files):
    """What these slices have."""
    out = ()
    for name, lo, hi in files:
        if ("file", *name) not in w.regional:
            raise Wrong(f"file {name} of shard {shard} is gone")
        out += tuple(r for r in w.regional[("file", *name)] if lo <= r[0] < hi)
    return out


def sweep(w):
    """Deletes files that nobody names, and never will. Anyone may do it, at any time, and may
    stop for long between any two steps."""
    pause = lambda: w.sleep(w.r.random() * 100 if w.r.random() < 0.2 else 0)
    try:
        there = yield w.request(lambda: [k[1:] for k in w.regional if k[0] == "file"])
        yield pause()
        _, m = yield w.read_map()
        sources = lambda m: set() if a.bug == "sweep-log" else {f[0] for _, _, source in m["shard"].values() for f in source[0]}
        named, low = sources(m), {}
        for log in {log for log, _ in there} | {log for log, _, _ in m["shard"].values()}:
            if log not in m["over"]:
                _, low[log], shards = yield w.newest_checkpoint(log)
                named |= {f[0] for _, files, _ in shards.values() for f in files}
                yield pause()
        _, again = yield w.read_map()
        if a.bug != "sweep-moved":
            named |= sources(again)
        yield pause()
        for log, n in there:
            if (log, n) not in named and (log in m["over"] or n < low[log] or a.bug == "sweep-new"):
                yield w.request(lambda log=log, n=n: w.regional.pop(("file", log, n), None))
                w.stats["swept"] += 1
    except Lost:
        pass


def split_by_map(w):
    try:
        version, m = yield w.read_map()
        s = w.r.choice(list(m["shard"]))
        owner, _, source = m["shard"][s]
        if s[1] - s[0] > 1 and owner not in m["over"]:
            mid = (s[0] + s[1]) // 2
            new = {k: v for k, v in m["shard"].items() if k != s}
            new |= {p: (owner, version + 1, cut(source, *p)) for p in ((s[0], mid), (mid, s[1]))}
            yield w.swap_map(version, {"over": m["over"], "shard": new})
    except Lost:
        pass


def clean(w):
    """Deletes the objects of logs that are over. The seal stays."""
    needed = {k for s, v in w.map["shard"].items() for k in w.needs.get((s, v[1]), ())}
    for z in range(a.zones):
        for log, n in list(w.zone[z]):
            if log in w.map["over"] and (log, n) not in needed and (w.zone[z][(log, n)] != SEAL or a.bug == "seal-gone"):
                del w.zone[z][(log, n)]


def world(seed):
    w = World(seed)
    w.servers = [Server(w) for i in range(a.servers)]
    w.map["shard"] = {(a.keys * s // a.shards, a.keys * (s + 1) // a.shards): (w.r.randrange(a.servers), 0, ((), ())) for s in range(a.shards)}
    names = iter(range(10**9))

    def client():
        while True:
            yield w.sleep(w.r.expovariate(1.5))
            s, key, kind = w.r.choice(w.servers), w.r.randrange(a.keys), w.r.random()
            if kind < 0.5:
                s.ask(key, next(names))
            elif kind < 0.75:
                s.send(key, w.r.choice([k for k in range(a.keys) if k != key]), next(names))
            else:
                s.read(key)

    def trouble():
        while True:
            yield w.sleep(w.r.expovariate(0.15))
            if w.calm:
                return
            kind = w.r.random()
            s, other = w.r.choice(w.servers), w.r.choice(w.servers)
            if kind < 0.08 and s.up:
                # Others take it for dead meanwhile. The first that it does then is to answer reads.
                log, s.paused = s.log, w.now + w.r.random() * 60
                for key in range(a.keys):
                    w.at(s.paused - w.now, lambda s=s, log=log, key=key: s.log == log and s.read(key))
                if other is not s:
                    w.spawn(other.take_over(log), other.alive)
            elif kind < 0.15:
                s.die()
            elif kind < 0.55 and s.up and other.up and s is not other and s.shards:
                x = w.r.choice(list(s.shards))
                shape = w.r.random()
                near = next((y for y in s.shards if y[0] == x[1]), None)
                if shape > 0.6 and x[1] - x[0] > 1:
                    if a.bug == "split-by-map":
                        w.spawn(split_by_map(w))
                        continue
                    mid = w.r.randrange(x[0] + 1, x[1])
                    w.spawn(s.give([x], [(x[0], mid), (mid, x[1])], [w.r.choice((s, other)).log for _ in range(2)]), s.alive)
                elif shape > 0.2 and near:
                    w.spawn(s.give([x, near], [(x[0], near[1])], [w.r.choice((s, other)).log]), s.alive)
                else:
                    w.spawn(s.give([x], [x], [other.log]), s.alive)
            elif kind < 0.65 and s is not other:
                # It is taken for dead, though it may not be.
                w.spawn(other.take_over(s.log), other.alive)
            elif kind < 0.75:
                w.down[w.r.randrange(a.zones)] = w.now + w.r.random() * 40
            elif kind < 0.8:
                clean(w)
            elif kind < 0.83 and a.zones == 3 and not w.stats["wipes"]:
                z = w.r.randrange(3)
                w.zone[z].clear()
                w.stats["wipes"] += 1
                if a.bug != "blank-zone":
                    w.wiped[z] = w.logs
            else:
                w.spawn(sweep(w))

    def nurse():
        """Starts dead servers again, and has the living take over what the dead left."""
        while True:
            yield w.sleep(5 + w.r.random() * 10)
            live = [s for s in w.servers if s.up]
            dead = {log for log, _, _ in w.map["shard"].values() if log not in {s.log for s in live}}
            for s in w.servers:
                if not s.up and w.r.random() < 0.5:
                    s.begin()
            for log in dead:
                for s in w.r.sample(live, min(len(live), w.r.choice((1, 1, 2)))):
                    w.spawn(s.take_over(log), s.alive)

    w.calm = False
    for g in (client(), client(), trouble(), nurse()):
        w.spawn(g)
    w.run(4000)
    # Nothing goes wrong any more but lost answers. Does each key get an answer again?
    w.calm, w.down, since = True, [0] * a.zones, w.now
    w.run(10**9, since + 250)
    for key in range(a.keys):
        if w.last.get(key, 0) <= since:
            raise Wrong(f"key {key} is stuck")
    # What each shard is in the end, by the map and its log.
    final = {}
    for shard, (log, term, source) in w.map["shard"].items():
        n = max((k[2] for k in w.regional if k[:2] == ("checkpoint", log)), default=None)
        shards = {} if n is None else dict(w.regional[("checkpoint", log, n)][1])
        n = n or 0
        while True:
            entry = next((v for z in range(a.zones) if (v := w.zone[z].get((log, n))) not in (None, SEAL)), None)
            if entry is None:
                break
            replay(shards, entry[1])
            n += 1
        mine = shards.get(shard)
        files, rest = mine[1:] if mine and mine[0] == term else source
        for key, name in content(w, shard, files) + rest:
            if shard[0] <= key < shard[1]:
                final.setdefault(key, []).append(name)
    if sorted(w.map["shard"]) != sorted(w.map["shard"], key=lambda s: s[1]) or sum(y - x for x, y in w.map["shard"]) != a.keys:
        raise Wrong("the map doesn't cover each key once")
    for key, before, name in w.told:
        have = final.get(key, [])
        at = have.index(name) if name in have else None
        if at is None or (before is not None and have[:at] != before):
            raise Wrong(f"key {key} told {name}, and in the end it is " + ("not there" if at is None else "after something else"))
    for key, names in final.items():
        if len(set(names)) < len(names):
            raise Wrong(f"key {key} has something twice")
        for n in names:
            if isinstance(n, tuple) and n[0] == "got" and ("sent", n[1], key) not in final.get(n[2], []):
                raise Wrong(f"key {key} has a message {n[1]} that key {n[2]} never sent")
    return w.stats


def attempt(seed):
    try:
        return world(seed)
    except Wrong as e:
        return f"world {seed}: {e}"


total, wrong, first, done = {}, 0, None, 0
with multiprocessing.Pool() as pool:
    for done, found in enumerate(pool.imap(attempt, range(a.seed, a.seed + a.worlds), 20), 1):
        if isinstance(found, str):
            wrong += 1
            first = first or (done, found)
            if a.bug:
                pool.terminate()
                break
        else:
            for k, v in found.items():
                total[k] = total.get(k, 0) + v
name = f"bug {a.bug}" if a.bug else "no bug"
print(f"{name}, {a.zones} zone(s): {wrong} wrong" + (f", the first after {first[0]} worlds: {first[1]}" if first else f" in {done} worlds; {total}"))
raise SystemExit(bool(wrong) != bool(a.bug))
