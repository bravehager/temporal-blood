#!/usr/bin/env python3
"""One log for each server, many shards in it, and files that shards share: is it safe?

    harness/bucket/fence_sim.py [--worlds 2000] [--seed 0] [--bug NAME] [--zones 3]

A model, not a server. It decides what docs/OBJECT_STORAGE.md rests on. All shards of a
server share one log, in one bucket or in three zonal ones of which two have to answer.
What a server writes out is one file for all its shards, and each shard names it. Nobody
counts who names a file: a sweep looks. Can shards move, and servers die, pause and come
back, without anything being undone that somebody was told?

    zonal buckets    log/<log>/<n>    an entry or a seal, created only if absent
    regional bucket  map              replaced by compare-and-set: which logs are over, and
                                      for each shard its log, the number of this
                                      assignment (its term) and what it starts from
                     checkpoint/<log>/<n>  what the log's shards are after its first n objects.
                                      Objects before that are deleted
                     file/<log>/<n>   what some shards had in memory, or a merge

A server applies requests in memory, writes them, and answers once the object and all
before it are saved. A takeover occupies the log's first free number in two zones, and has
the map say what it found before that. A planned move is: stop, and have the map say it.

A request adds its name to a shard's list, and its answer says what is before it. In the
end each answer has to fit the one list that is left, and every file that it needs has to
be there. Requests take effect at any time, also after their sender is gone, and answers
get lost.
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
    "sweep-moved": "a sweep doesn't notice that the map has changed meanwhile",
    "sweep-log": "a sweep forgets what the map says that shards start from",
}
p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
p.add_argument("--worlds", type=int, default=2000)
p.add_argument("--seed", type=int, default=0)
p.add_argument("--bug", choices=BUGS)
p.add_argument("--zones", type=int, default=3, choices=(1, 3))
p.add_argument("--servers", type=int, default=3)
p.add_argument("--shards", type=int, default=3)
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
        self.map, self.version = {"over": {}, "shard": {}}, 0
        self.regional = {}  # checkpoints and files
        self.told = []  # (shard, what was before, name)
        self.logs = 0
        self.stats = dict.fromkeys(("answers", "moves", "takeovers", "entries in one zone", "files", "merges", "cuts", "swept"), 0)

    def at(self, delay, f):
        self.count += 1
        heapq.heappush(self.queue, (self.now + delay, self.count, f))

    def spawn(self, g, alive=lambda: True):
        self.at(0, lambda: self.step(g, alive, None))

    def step(self, g, alive, value, error=None):
        if not alive():
            return
        try:
            want = g.throw(error) if error else g.send(value)
        except StopIteration:
            return
        want(lambda v=None, e=None: self.step(g, alive, v, e))

    def run(self, steps):
        for _ in range(steps):
            if not self.queue:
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
        def effect():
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
                shards[shard] = (term, files + (what[1],), rest[what[2]:])
            elif what[0] == term and kind == "merged":
                shards[shard] = (term, (what[2],) + files[what[1]:], rest)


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

    def ask(self, shard, name):
        """A client's request. Answered if this server is the owner, as far as it knows."""
        if not self.up or shard not in self.shards or shard in self.moving:
            return
        before = self.shards[shard]

        def answer():
            self.w.told.append((shard, before, name))
            self.w.stats["answers"] += 1

        self.change("add", shard, name, answer)

    def give(self, shard, to):
        """A planned move: stop, and have the map say who is next and what it starts from."""
        w = self.w
        if shard not in self.shards or shard in self.moving:
            return
        term, what = self.terms[shard], self.shards[shard]
        if a.bug != "keep-serving":
            self.moving.add(shard)
        while True:
            try:
                version, m = yield w.read_map()
                if self.log in m["over"]:
                    return
                if m["shard"][shard][:2] != (self.log, term):
                    self.change("left", shard, None)
                    self.moving.discard(shard)
                    w.stats["moves"] += 1
                    return
                if to in m["over"]:
                    self.moving.discard(shard)
                    return
                yield w.swap_map(version, {"over": m["over"], "shard": {**m["shard"], shard: (to, version + 1, what[1:])}})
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
                name = yield from self.new_file({s: rest for s, (_, rest) in had.items()})
                if name:
                    for s, (term, rest) in had.items():
                        if s in self.shards and s not in self.moving and self.shards[s][0] == term:
                            self.change("file", s, (term, name, len(rest)))
                    self.busy.discard(name[1])
                    w.stats["files"] += 1
            for s in list(self.shards):
                if s in self.shards and s not in self.moving and len(self.shards[s][1]) > 2:
                    term, files, _ = self.shards[s]
                    name = yield from self.new_file({s: content(w, s, files)})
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
        shards = dict(shards)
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
        while True:
            try:
                version, m = yield w.read_map()
                if log in m["over"] and a.bug != "own-end":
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
                    w.stats["takeovers"] += 1
                    return
            except Lost:
                pass


def content(w, shard, files):
    """What these files have of a shard."""
    out = ()
    for name in files:
        if ("file", *name) not in w.regional:
            raise Wrong(f"file {name} of shard {shard} is gone")
        out += w.regional[("file", *name)][shard]
    return out


def sweep(w):
    """Deletes files that nobody names, and never will. Anyone may do it, at any time."""
    try:
        there = yield w.request(lambda: [k[1:] for k in w.regional if k[0] == "file"])
        version, m = yield w.read_map()
        named = set() if a.bug == "sweep-log" else {f for _, _, source in m["shard"].values() for f in source[0]}
        low = {}
        for log in {log for log, _ in there} | {log for log, _, _ in m["shard"].values()}:
            if log not in m["over"]:
                _, low[log], shards = yield w.newest_checkpoint(log)
                named |= {f for _, files, _ in shards.values() for f in files}
        again, _ = yield w.read_map()
        if again != version and a.bug != "sweep-moved":
            return
        for log, n in there:
            if (log, n) not in named and (log in m["over"] or n < low[log] or a.bug == "sweep-new"):
                yield w.request(lambda log=log, n=n: w.regional.pop(("file", log, n), None))
                w.stats["swept"] += 1
    except Lost:
        pass


def clean(w):
    """Deletes the objects of logs that are over. The seal stays."""
    for z in range(a.zones):
        for log, n in list(w.zone[z]):
            if log in w.map["over"] and (w.zone[z][(log, n)] != SEAL or a.bug == "seal-gone"):
                del w.zone[z][(log, n)]


def world(seed):
    w = World(seed)
    w.servers = [Server(w) for i in range(a.servers)]
    w.map["shard"] = {s: (w.r.randrange(a.servers), 0, ((), ())) for s in range(a.shards)}
    names = iter(range(10**9))

    def client():
        while True:
            yield w.sleep(w.r.expovariate(1.5))
            w.r.choice(w.servers).ask(w.r.randrange(a.shards), next(names))

    def trouble():
        while True:
            yield w.sleep(w.r.expovariate(0.15))
            kind = w.r.random()
            s, other = w.r.choice(w.servers), w.r.choice(w.servers)
            if kind < 0.15:
                s.die()
            elif kind < 0.55 and s.up and other.up and s is not other and s.shards:
                w.spawn(s.give(w.r.choice(list(s.shards)), other.log), s.alive)
            elif kind < 0.65 and s is not other:
                # It is taken for dead, though it may not be.
                w.spawn(other.take_over(s.log), other.alive)
            elif kind < 0.75:
                w.down[w.r.randrange(a.zones)] = w.now + w.r.random() * 40
            elif kind < 0.8:
                clean(w)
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

    for g in (client(), client(), trouble(), nurse()):
        w.spawn(g)
    w.run(4000)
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
        final[shard] = content(w, shard, files) + rest
    for shard, before, name in w.told:
        # What was before it: the end of that is enough, as files may be gone since.
        at = final[shard].index(name) if name in final[shard] else None
        rest = before[2]
        if at is None or final[shard][max(0, at - len(rest)) : at] != rest:
            raise Wrong(f"shard {shard} told {name}, and in the end it is " + ("not there" if at is None else "elsewhere"))
    for shard, names in final.items():
        if len(set(names)) < len(names):
            raise Wrong(f"shard {shard} has something twice")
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
