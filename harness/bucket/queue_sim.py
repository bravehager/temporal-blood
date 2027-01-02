#!/usr/bin/env python3
"""Tasks stay with their runs, and polls go to them: does a poll find the shard with a task?

    harness/bucket/queue_sim.py [--worlds 5000] [--seed 0] [--shards 12] [--homes 1] [--bug NAME]

A model of one task queue of a namespace that is over many shards, for docs/OBJECT_STORAGE.md.
Nothing of the queue is stored apart from the tasks, which are in the shards.

    shard   has tasks, each with a priority and a time. Tells its home what it has: for each
            priority how many and how old the oldest is. It always tells all of it, with a
            number, so a message that is lost, late or doubled does no harm. It may tell of a
            task before that is saved: it is advice
    home    has the polls that wait and what each shard said last. Offers a poll to the shard
            that has the best task, and to no second one until that has answered. Each offer
            has a number, and the answer names it. Only in memory
    homes   a busy queue has several. Each shard has one of them, and so has each poll. To the
            others a home is as a shard: it tells what its shards have beyond the polls that it
            has, and takes an offer of a poll or says that it has nothing
    door    has the worker's connection, and the poll's ID. Asks the same home again if it hears
            nothing

Shards move, homes die, and runs close with their tasks. Messages are lost, doubled and late. The checks:
- a task is started once. One whose start reaches nobody times out and is tried again, as in
  Temporal, and that only happens if a home has died or a shard has moved
- once all is quiet, no poll waits while there is a task, and every task has gone out
Order is only counted: how many tasks went out while a better one had waited for long, in worlds
where nothing goes wrong.
"""
import argparse
import heapq
import multiprocessing
import random

BUGS = {
    "differences": "a shard tells what has changed, and not all that it has",
    "no-number": "the home believes what comes last, not what was sent last",
    "no-term": "the home doesn't tell a shard's new owner from the old one",
    "wipe": "a shard that had nothing for a poll is believed, however late that comes",
    "late-offer": "a shard that had nothing for a poll takes a late copy of the same",
    "old-answer": "the home takes an answer to an earlier offer for one to the last (rare: --homes 4 --shards 6)",
    "no-repeat": "a shard tells once, and doesn't repeat it until the home has answered",
    "two-shards": "a home that hears nothing sends the poll to another shard",
    "new-id": "a poll that is sent again has another ID",
    "same-number": "a home tells other things under the same number (needs --homes)",
    "once-only": "a home answers another one's offer once, and not again (needs --homes)",
    "alone": "a home with polls and no tasks doesn't ask the others (needs --homes)",
    "home-forgets": "a shard doesn't notice that the home is another one",
}
p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
p.add_argument("--worlds", type=int, default=5000)
p.add_argument("--seed", type=int, default=0)
p.add_argument("--shards", type=int, default=12)
p.add_argument("--homes", type=int, default=1)
p.add_argument("--tasks", type=int, default=60)
p.add_argument("--bug", choices=BUGS)
a = p.parse_args()


class Wrong(Exception):
    pass


class World:
    def __init__(self, seed):
        self.r, self.now, self.queue, self.n = random.Random(seed), 0.0, [], 0
        self.calm = seed % 4 == 0  # nothing is lost and nobody dies
        self.quiet = False
        self.messages = 0
        self.home_number = 0  # of homes that died
        self.homes = [Home(self, i, 0) for i in range(a.homes)]
        self.passed = 0
        self.closed = set()  # tasks whose run has closed before they were started
        self.shards = [Shard(self, i) for i in range(a.shards)]
        self.started, self.got = {}, {}  # task to poll, poll to task
        self.skipped = self.again = 0

    def answer(self, poll, task):
        """A worker takes the first answer to its poll."""
        self.got.setdefault(poll[0], task)

    def times_out(self, shard, poll, task):
        if self.got.get(poll[0]) != task:
            if not self.home_number and not any(s.term > 1 for s in self.shards):
                raise Wrong(f"task {task} was started for poll {poll} and never got there")
            self.again += 1
            shard.add((*task[:3], task[3] + 1))

    def at(self, t, f):
        self.n += 1
        heapq.heappush(self.queue, (self.now + t, self.n, f))

    def send(self, f):
        """A message: lost, doubled or late."""
        self.messages += 1
        bad = not (self.calm or self.quiet)
        for _ in range(0 if bad and self.r.random() < 0.15 else 2 if bad and self.r.random() < 0.1 else 1):
            self.at(self.r.expovariate(1) * (20 if bad and self.r.random() < 0.05 else 1), f)


class Teller:
    """Who tells a home what it has: all of it, with a number, and again until that has heard it."""

    def begin(self):
        self.number, self.told = 0, {}

    def now(self):
        return self.number, self.what()

    def changed(self):
        self.number += 1
        self.say()

    def say(self):
        (n, what), w, term = self.now(), self.w, self.term
        for home in self.tells():
            if a.bug == "home-forgets" and self.told.get(home.i, (home.life,))[0] != home.life:
                continue
            if self.told.get(home.i) == (home.life, n):
                continue
            if a.bug == "differences":
                before, self.before = getattr(self, "before", {}), what
                what = {p: (what.get(p, (0, 0))[0] - before.get(p, (0, 0))[0], what.get(p, (0, 0))[1]) for p in {*what, *before}}
            w.send(lambda home=home, what=what: home.hears(self, term, n, what))

    def repeat(self, term):
        """Says it again to who hasn't confirmed it."""
        if term != self.term:
            return
        if a.bug != "no-repeat":
            self.say()
        self.w.at(5, lambda: self.repeat(term))


class Shard(Teller):
    """Its tasks and starts are saved, so they outlive its owner. The rest doesn't."""

    def __init__(self, w, i):
        self.w, self.i, self.term = w, i, 0
        self.tasks, self.starts = [], {}  # (priority, time, id, attempt); poll to task
        self.own()

    def own(self):
        """A new owner. It knows what is saved, and not what the last one has told."""
        self.term += 1
        self.begin()
        self.empty = set()  # offers that it had nothing for
        term = self.term
        self.w.at(0, lambda: self.repeat(term))

    def tells(self):
        return [self.w.homes[self.i % a.homes]]

    def what(self):
        have = {}
        for priority, time, *_ in self.tasks:
            count, oldest = have.get(priority, (0, time))
            have[priority] = (count + 1, min(oldest, time))
        return have

    def add(self, task):
        self.tasks.append(task)
        self.changed()

    def close(self):
        """A run closes, and its task goes with it."""
        if self.tasks:
            task = self.tasks.pop(self.w.r.randrange(len(self.tasks)))
            self.w.closed.add(task[2])
            self.changed()

    def poll(self, home, poll, offer=0):
        """A poll from the home. Asked again, it gives the same task, or again none."""
        w = self.w
        if poll not in self.starts:
            if not self.tasks or (offer in self.empty and a.bug != "late-offer"):
                self.empty.add(offer)
                self.number += 1
                term, n = self.term, self.number
                what = self.what()
                return w.send(lambda: home.back(poll, self, None, offer, term, n, what))
            task = min(self.tasks)
            self.tasks.remove(task)
            self.starts[poll] = task
            w.at(150, lambda: w.times_out(self, poll, task))
            if task in w.started:
                raise Wrong(f"task {task} is started twice")
            w.started[task] = poll
            if w.calm:
                better = [t for s in w.shards for t in s.tasks if (t[0], t[1]) < (task[0], task[1]) and w.now - t[1] > 15]
                w.skipped += bool(better)
            self.changed()
        task = self.starts[poll]
        term, n, what = self.term, self.number, self.what()
        w.send(lambda: w.answer(poll, task))
        w.send(lambda: home.back(poll, self, task, offer, term, n, what))


class Home(Teller):
    """Only in memory. `life` counts the homes that were here before."""

    def __init__(self, w, i, before):
        self.w, self.i, self.life = w, ("home", i), before
        self.place, self.term = i, before
        self.polls, self.sent, self.over = [], {}, {}
        self.offers, self.offer = 0, {}
        self.knows = {}  # shard or home: (term, number), {priority: (count, oldest)}
        self.guests = {}  # a poll that another home has offered: that home and its offer
        self.refused, self.last = set(), None
        self.begin()
        w.at(0, lambda: self.repeat(before))

    def alive(self):
        return self.w.homes[self.place] is self

    def tells(self):
        return [h for h in self.w.homes if h is not self] if self.alive() else []

    def what(self):
        """What our shards have beyond the polls that we have ourselves. For other homes."""
        have = {}
        for s, (_, what) in self.knows.items():
            if not isinstance(s, tuple):
                for priority, (count, oldest) in what.items():
                    n, old = have.get(priority, (0, oldest))
                    have[priority] = (n + count, min(old, oldest))
        busy = sum(not isinstance(s, tuple) for s in self.sent.values()) + len(self.polls)
        for priority in sorted(have):
            n, old = have[priority]
            have[priority] = (max(0, n - busy), old)
            busy = max(0, busy - n)
        return {p: v for p, v in have.items() if v[0]}

    def now(self):
        """What it has depends on much, so here the number rises when that differs. Two things
        with the same number would be taken for the same."""
        what = self.what()
        if what != self.last and a.bug != "same-number":
            self.last, self.number = what, self.number + 1
        return self.number, what

    def hears(self, teller, term, number, what):
        w = self.w
        old, had = self.knows.get(teller.i, ((0, -1), {}))
        new = (0 if a.bug == "no-term" else term, number)
        if a.bug == "differences":
            what = {p: (had.get(p, (0, 0))[0] + n, t) for p, (n, t) in what.items()} | {p: v for p, v in had.items() if p not in what}
            what = {p: v for p, v in what.items() if v[0] > 0}
        if new > old or a.bug in ("no-number", "differences"):
            self.knows[teller.i] = (new, what)
        key, life = self.i, self.life

        def confirmed():
            if teller.term == term and teller.told.get(key, (life, -1)) <= (life, number):
                teller.told[key] = (life, number)

        w.send(confirmed)
        self.match()

    def asks(self, poll):
        """A poll, perhaps again."""
        if poll in self.over:
            self.w.send(lambda: self.over[poll][0].poll(self, poll))  # its answer was lost
        elif poll not in self.polls and poll not in self.sent:
            self.polls.append(poll)
            self.match()

    def best(self, own):
        """Who has the best task for one more poll. Another home only if our shards have none."""
        on_way = {}
        for s in self.sent.values():
            on_way[s] = on_way.get(s, 0) + 1
        best = None
        for s, (_, what) in self.knows.items():
            if isinstance(s, tuple) == own:
                continue
            busy = on_way.get(s, 0)
            for priority in sorted(what):
                count, oldest = what[priority]
                if count > busy:
                    best = min(best or (9, 0, 0), (priority, oldest, s))
                    break
                busy -= count
        return best

    def match(self):
        while self.polls and self.alive():
            best = self.best(True) or (None if a.bug == "alone" else self.best(False))
            if best is None:
                break
            self.give(self.polls.pop(0), best[2])
        if a.homes > 1:
            before = self.number
            if self.now()[0] != before:
                self.say()

    def give(self, poll, s):
        self.sent[poll] = s
        self.offers += 1
        self.w.passed += isinstance(s, tuple)
        self.go(poll, s, (self.life, self.place, self.offers), 0)

    def go(self, poll, s, offer, tries):
        w = self.w
        if self.sent.get(poll) != s or not self.alive() or self.offer.setdefault(poll, offer) > offer:
            return
        if a.bug == "two-shards" and tries:
            s = self.sent[poll] = w.r.randrange(a.shards)
        self.offer[poll] = offer
        w.send(lambda: (w.homes[s[1]] if isinstance(s, tuple) else w.shards[s]).poll(self, poll, offer))
        w.at(8, lambda: self.go(poll, s, offer, tries + 1))

    def poll(self, home, poll, offer=0):
        """Another home's poll. It goes to one of our shards, or back."""
        if poll in self.over:
            # Our answer was lost, or the worker's.
            self.w.send(lambda: self.over[poll][0].poll(self, poll))
            t, (n, left) = self.term, self.now()
            if a.bug != "once-only":
                self.w.send(lambda: home.back(poll, self, self.over[poll][1], offer, t, n, left))
            return
        if poll in self.sent:
            self.guests[poll] = (home, offer)
            return
        best = self.best(True)
        if offer in self.refused or best is None:
            self.refused.add(offer)
            term, (n, what) = self.term, self.now()
            return self.w.send(lambda: home.back(poll, self, None, offer, term, n, what))
        self.guests[poll] = (home, offer)
        self.give(poll, best[2])

    def back(self, poll, teller, task, offer, term=0, number=0, what=()):
        if (term, number) > self.knows.get(teller.i, ((0, -1),))[0] or (task is None and a.bug == "wipe"):
            self.knows[teller.i] = (max((term, number), self.knows.get(teller.i, ((0, -1),))[0]), dict(what))
        if self.sent.get(poll) != teller.i or (self.offer[poll] != offer and a.bug != "old-answer"):
            return self.match()
        del self.sent[poll]
        guest = self.guests.pop(poll, None)
        if task is None and guest:
            home, its = guest
            self.refused.add(its)
            t, (n, left) = self.term, self.now()
            self.w.send(lambda: home.back(poll, self, None, its, t, n, left))
        elif task is None:
            self.polls.insert(0, poll)
        else:
            self.over[poll] = (teller, task)
            if guest:
                home, its = guest
                t, (n, left) = self.term, self.now()
                self.w.send(lambda: home.back(poll, self, task, its, t, n, left))
        self.match()


def world(seed):
    w = World(seed)
    r = w.r
    spread = r.choice((1, 3, a.shards))  # shards that have tasks at all
    ids = iter(range(10**9))

    def new_task():
        s = w.shards[r.randrange(spread)]
        s.add((r.choice((1, 3, 3, 3, 5)), round(w.now, 3), next(ids), 1))

    def door(i, tries=0):
        """A worker's connection: a poll until it has a task, then the next one."""
        if i in w.got:
            return
        home = w.homes[i % a.homes]
        w.send(lambda: home.asks((i, tries if a.bug == "new-id" else 0)))
        w.at(10, lambda: door(i, tries + 1))

    for _ in range(a.tasks):
        w.at(r.random() * 60, new_task)
    for i in range(a.tasks + 10):
        w.at(r.random() * (90 if r.random() < 0.7 else 10), lambda i=i: door(i))
    for _ in range(r.choice((0, a.tasks // 3))):
        w.at(r.random() * 90, lambda: r.choice(w.shards[:spread]).close())
    if not w.calm:
        for _ in range(r.randrange(8)):
            w.at(r.random() * 90, lambda: w.shards[r.randrange(a.shards)].own())
        for _ in range(r.randrange(4)):

            def dies():
                i = r.randrange(a.homes)
                w.home_number += 1
                w.homes[i] = Home(w, i, w.homes[i].life + 1)

            w.at(r.random() * 90, dies)
    w.at(100, lambda: setattr(w, "quiet", True))
    while w.queue and w.now < 900:
        w.now, _, f = heapq.heappop(w.queue)
        f()
    left = sum(len(s.tasks) for s in w.shards)
    if left:
        raise Wrong(f"{left} tasks are left, and {a.tasks + 10 - len(w.got)} polls wait")
    there = len({task[2] for task in w.got.values()} | w.closed)
    if there != a.tasks:
        raise Wrong(f"{there} of {a.tasks} tasks have got to a worker")
    return {"worlds": 1, "messages": w.messages, "tasks": len(w.started), "tried again": w.again, "homes died": w.home_number, "passed to another home": w.passed, "out of order": w.skipped, "calm": w.calm}


def attempt(seed):
    try:
        return world(seed)
    except Wrong as e:
        return f"world {seed}: {e}"


total, wrong, first = {}, 0, None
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
print(f"{name}, {a.shards} shards, {a.homes} home(s): {wrong} wrong" + (f", the first after {first[0]} worlds: {first[1]}" if first else f"; {total}; {total['messages'] / total['tasks']:.1f} messages for a task"))
raise SystemExit(bool(wrong) != bool(a.bug))
