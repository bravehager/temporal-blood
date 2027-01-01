#!/usr/bin/env python3
"""Tasks stay with their runs, and polls go to them: does a poll find the shard with a task?

    harness/bucket/queue_sim.py [--worlds 2000] [--seed 0] [--shards 100] [--bug NAME]

A model of one task queue of a namespace that is over many shards, for docs/OBJECT_STORAGE.md.
Nothing of the queue is stored apart from the tasks, which are in the shards.

    shard   has tasks, each with a priority and a time. Tells the home what it has: for each
            priority how many and how old the oldest is. It always tells all of it, with a
            number, so a message that is lost, late or doubled does no harm. It may tell of a
            task before that is saved: it is advice
    home    has the polls that wait and what each shard said last. Sends a poll to the shard
            that has the best task, and never to two. Only in memory
    door    has the worker's connection. Asks the home again if it hears nothing

Shards move and homes die. Messages are lost, doubled and late. The checks:
- a task is started once. One whose start reaches nobody times out and is tried again, as in
  Temporal, and that only happens if a home has died or a shard has moved
- once all is quiet, no poll waits while there is a task, and every task has gone out
- while nothing is lost, tasks go out in the order of priority and then of age, apart from
  what was on its way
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
    "old-answer": "the home takes an answer to an earlier offer for one to the last",
    "no-repeat": "a shard tells once, and doesn't repeat it until the home has answered",
    "two-shards": "a home that hears nothing sends the poll to another shard",
    "new-id": "a poll that is sent again has another ID",
    "home-forgets": "a shard doesn't notice that the home is another one",
}
p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
p.add_argument("--worlds", type=int, default=2000)
p.add_argument("--seed", type=int, default=0)
p.add_argument("--shards", type=int, default=12)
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
        self.home_number = 0
        self.home = Home(self)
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


class Shard:
    """Its tasks and starts are saved, so they outlive its owner. The rest doesn't."""

    def __init__(self, w, i):
        self.w, self.i, self.term = w, i, 0
        self.tasks, self.starts = [], {}  # (priority, time, id, attempt); poll to task
        self.own()

    def own(self):
        """A new owner. It knows what is saved, and not what the last one has told."""
        self.term += 1
        self.number, self.told, self.home = 0, None, 0
        self.empty = set()  # offers that it had nothing for
        term = self.term
        self.w.at(0, lambda: self.tell(term))

    def what(self):
        have = {}
        for priority, time, *_ in self.tasks:
            count, oldest = have.get(priority, (0, time))
            have[priority] = (count + 1, min(oldest, time))
        return have

    def changed(self):
        self.number += 1
        self.say()

    def say(self):
        w, home, n, what = self.w, self.w.home, self.number, self.what()
        if a.bug == "home-forgets" and self.home not in (0, w.home_number):
            return
        self.home = w.home_number
        term = self.term
        if a.bug == "differences":
            before, self.before = getattr(self, "before", {}), what
            what = {p: (what.get(p, (0, 0))[0] - before.get(p, (0, 0))[0], what.get(p, (0, 0))[1]) for p in {*what, *before}}
        w.send(lambda: home.hears(self, term, n, what))

    def tell(self, term):
        """Repeats what the home hasn't answered."""
        if term != self.term:
            return
        if self.told != (self.w.home_number, self.number) and a.bug != "no-repeat":
            self.say()
        self.w.at(5, lambda: self.tell(term))

    def add(self, task):
        self.tasks.append(task)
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
        w.send(lambda: w.answer(poll, task))
        w.send(lambda: home.back(poll, self, task, offer))


class Home:
    def __init__(self, w):
        self.w, self.number = w, w.home_number
        self.polls, self.sent, self.over = [], {}, {}
        self.offers, self.offer = 0, {}
        self.knows = {}  # shard: (term, number), {priority: (count, oldest)}

    def hears(self, shard, term, number, what):
        old, had = self.knows.get(shard.i, ((0, -1), {}))
        new = (0 if a.bug == "no-term" else term, number)
        if a.bug == "differences":
            what = {p: (had.get(p, (0, 0))[0] + n, t) for p, (n, t) in what.items()} | {p: v for p, v in had.items() if p not in what}
            what = {p: v for p, v in what.items() if v[0] > 0}
        if new > old or a.bug in ("no-number", "differences"):
            self.knows[shard.i] = (new, what)

        def answer():
            if shard.term == term:
                shard.told = (self.number, number)

        self.w.send(answer)
        self.match()

    def asks(self, poll):
        """A poll, perhaps again."""
        if poll in self.over:
            self.w.send(lambda: self.over[poll].poll(self, poll))  # its answer was lost
        elif poll not in self.polls and poll not in self.sent:
            self.polls.append(poll)
            self.match()

    def match(self):
        while self.polls:
            on_way = {}
            for s in self.sent.values():
                on_way[s] = on_way.get(s, 0) + 1
            best = None
            for s, (_, what) in self.knows.items():
                busy = on_way.get(s, 0)
                for priority in sorted(what):
                    count, oldest = what[priority]
                    if count > busy:
                        best = min(best or (9, 0, 0), (priority, oldest, s))
                        break
                    busy -= count
            if best is None:
                return
            poll = self.polls.pop(0)
            self.sent[poll] = best[2]
            self.offers += 1
            self.go(poll, best[2], (self.number, self.offers), 0)

    def go(self, poll, s, offer, tries):
        w = self.w
        if self.sent.get(poll) != s or w.home is not self or self.offer.setdefault(poll, offer) > offer:
            return
        if a.bug == "two-shards" and tries:
            s = self.sent[poll] = w.r.randrange(a.shards)
        self.offer[poll] = offer
        w.send(lambda: w.shards[s].poll(self, poll, offer))
        w.at(8, lambda: self.go(poll, s, offer, tries + 1))

    def back(self, poll, shard, task, offer, term=0, number=0, what=()):
        if self.sent.get(poll) != shard.i or (self.offer[poll] != offer and a.bug != "old-answer"):
            return
        del self.sent[poll]
        if task is None:
            self.polls.insert(0, poll)
            # It had nothing, whatever it said. That has a number as well, as it can be late.
            if (term, number) > self.knows[shard.i][0] or a.bug == "wipe":
                self.knows[shard.i] = (max((term, number), self.knows[shard.i][0]), dict(what))
        else:
            self.over[poll] = shard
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
        w.send(lambda h=w.home: h.asks((i, tries if a.bug == "new-id" else 0)))
        w.at(10, lambda: door(i, tries + 1))

    for _ in range(a.tasks):
        w.at(r.random() * 60, new_task)
    for i in range(a.tasks + 10):
        w.at(r.random() * (90 if r.random() < 0.7 else 10), lambda i=i: door(i))
    if not w.calm:
        for _ in range(r.randrange(8)):
            w.at(r.random() * 90, lambda: w.shards[r.randrange(a.shards)].own())
        for _ in range(r.randrange(4)):

            def dies():
                w.home_number += 1
                w.home = Home(w)

            w.at(r.random() * 90, dies)
    w.at(100, lambda: setattr(w, "quiet", True))
    while w.queue and w.now < 900:
        w.now, _, f = heapq.heappop(w.queue)
        f()
    left = sum(len(s.tasks) for s in w.shards)
    if left:
        raise Wrong(f"{left} tasks are left, and {a.tasks + 10 - len(w.got)} polls wait")
    there = len({task[2] for task in w.got.values()})
    if there != a.tasks:
        raise Wrong(f"{there} of {a.tasks} tasks have got to a worker")
    return {"worlds": 1, "messages": w.messages, "tasks": len(w.started), "tried again": w.again, "homes died": w.home_number, "out of order": w.skipped, "calm": w.calm}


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
print(f"{name}, {a.shards} shards: {wrong} wrong" + (f", the first after {first[0]} worlds: {first[1]}" if first else f"; {total}; {total['messages'] / total['tasks']:.1f} messages for a task"))
raise SystemExit(bool(wrong) != bool(a.bug))
