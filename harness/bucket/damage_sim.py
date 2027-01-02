#!/usr/bin/env python3
"""A server is gone, and some of what it left is damaged. What do its shards become?

    harness/bucket/damage_sim.py [--worlds 20000] [--zones 3] [--bug NAME]

For docs/OBJECT_STORAGE.md. A model of one takeover; who may take over at all is
fence_sim.py's question. A log has objects with a part for each shard that changed, each part
with a checksum, and the head of an object names its shards and those of the object before it,
and how far the log was saved when it was begun. There are two checkpoints, and the log is
deleted only before the older one. Copies lose a part, their head, or are gone altogether, and
a zone may be silent for a while.

What has to be true in the end:
- a shard that opens has all that was told, in order, and nothing that wasn't written;
- a shard is marked as broken only if no copy of something that it needs is good.

The rules:
- A bad copy is not a free number. Who finds one asks all zones, however long that takes.
- A part that is bad everywhere breaks its shard, and the others go on.
- An object whose head is bad everywhere breaks those that the next one names, or all if there
  is no next.
- At the end of the log it looks as far ahead as objects may be on their way. If one of these
  was begun after the free number had been saved, then an object is missing there.
- If a shard can't be read from the newer checkpoint on, the older one is tried.

One loss can't be noticed: that of copies of the newest objects, when nothing that was begun
after they had been saved can be read. Then the log just looks shorter. The model counts such
worlds and leaves them out.
"""
import argparse
import multiprocessing
import random

BUGS = {
    "all-stop": "one bad part stops the takeover for all shards",
    "believes-bad": "a part isn't checked",
    "bad-is-free": "a bad copy counts as a number that nobody has used",
    "hasty": "with a bad copy it goes on once two zones have answered",
    "skips": "a bad part is left out, and the shard goes on after it",
    "no-look-ahead": "the first free number is taken for the end",
    "one-checkpoint": "the log is deleted up to the newer checkpoint",
    "silent-head": "an object without a head is left out, and nobody is marked",
}
p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
p.add_argument("--worlds", type=int, default=20000)
p.add_argument("--zones", type=int, default=3, choices=(1, 3))
p.add_argument("--bug", choices=BUGS)
a = p.parse_args()
SHARDS, WINDOW, NEED = range(4), 3, a.zones // 2 + 1
BAD, SEAL = "bad", "seal"


def world(seed):
    r = random.Random(seed)
    # The log: what each object has for each shard, and where it has come to be.
    length = r.randrange(4, 14)
    parts = [{s: (n, s) for s in SHARDS if r.random() < 0.6} for n in range(length)]
    saved = max(0, length - r.randrange(WINDOW + 1))  # all before this are saved; later ones may be there
    zones = [{} for _ in range(a.zones)]
    for n in range(length):
        if n < saved:
            where = r.sample(range(a.zones), r.randrange(NEED, a.zones + 1))
        elif n == saved:
            where = r.sample(range(a.zones), r.randrange(0, NEED))  # not enough, or it would be saved
        else:
            where = r.sample(range(a.zones), r.randrange(0, a.zones + 1))
        for z in where:
            began = max(0, n - WINDOW + 1, min(saved, n - r.randrange(WINDOW)))
            zones[z][n] = dict(head=(tuple(parts[n]), tuple(parts[n - 1]) if n else (), min(began, saved)), parts=dict(parts[n]))
    older = r.randrange(0, saved + 1)
    newer = r.randrange(older, saved + 1)
    upto = lambda n: {s: [parts[i][s] for i in range(n) if s in parts[i]] for s in SHARDS}
    checkpoints = {older: upto(older), newer: upto(newer)}
    for z in zones:
        for n in list(z):
            if n < (newer if a.bug == "one-checkpoint" else older):
                del z[n]

    # Damage.
    lost = set()
    stats = dict(unnoticed=0, damages=0, broken=0, opened=0, older=0, waited=0)
    for _ in range(r.choice((0, 1, 1, 2, 3))):
        stats["damages"] += 1
        kind = r.random()
        everywhere = r.random() < 0.4  # the same object in all zones, as a mistake of ours would do it
        there = sorted({n for z in zones for n in z})
        if kind < 0.25 and newer != older:
            n = r.choice((newer, older))
            for s in SHARDS if r.random() < 0.3 else [r.choice(SHARDS)]:
                checkpoints[n][s] = BAD
        elif there:
            n = r.choice(there)
            s = r.choice(SHARDS)
            for z in zones if everywhere else [r.choice(zones)]:
                if n not in z:
                    continue
                if kind < 0.6:
                    if s in z[n]["parts"]:
                        z[n]["parts"][s] = BAD
                elif kind < 0.8:
                    z[n]["head"] = BAD
                else:
                    del z[n]
                    lost.add(n)

    silent = r.choice((None, None, r.randrange(3))) if a.zones == 3 else None
    evident = lambda n: any(k > n and v["head"] != BAD and v["head"][2] > n for i, z in enumerate(zones) if i != silent for k, v in z.items() if k <= n + WINDOW)
    if any(n < saved and sum(n in z for z in zones) < NEED and not evident(n) for n in lost):
        stats["unnoticed"] += 1  # the one loss that is left out
        return stats

    # What can be known at best: is there a good copy of all that a shard needs, from some checkpoint?
    good = lambda n, s: (a.bug == "one-checkpoint" and older <= n < newer) or any(n in z and z[n]["head"] != BAD and z[n]["parts"].get(s) != BAD for z in zones)
    headless = lambda n: not (a.bug == "one-checkpoint" and older <= n < newer) and not any(n in z and z[n]["head"] != BAD for z in zones)
    # An object in enough zones looks saved, though one before it was in too few. Nobody can tell.
    there = lambda n: sum(n in z for z in zones)
    end = k = saved
    while there(k):
        k += 1
        end = k if there(k - 1) >= NEED else end
    can = {s: any(checkpoints[c][s] != BAD and not any((s in parts[n] or headless(n)) and not good(n, s) for n in range(c, end)) for c in checkpoints) for s in SHARDS}

    # The takeover.
    def find(n, everyone=False):
        """All copies of what is at a number. None if it is free."""
        ask = [z for z in range(a.zones) if z != silent]
        copies = [zones[z].get(n) for z in ask]
        bad = lambda c: c is not None and c is not SEAL and (c["head"] == BAD or BAD in c["parts"].values())
        sound = lambda c: c is not None and c is not SEAL and not bad(c)
        if silent is not None and (everyone or any(map(bad, copies)) and not any(map(sound, copies))) and a.bug != "hasty":
            stats["waited"] += 1
            copies.append(zones[silent].get(n))
        if a.bug == "bad-is-free":
            copies = [None if bad(c) else c for c in copies]
        return [c for c in copies if c is not None]

    def read(first):
        state = {s: (None if v == BAD and a.bug != "believes-bad" else list(v) if v != BAD else [BAD]) for s, v in checkpoints[first].items()}

        def breaks(who):
            for s in who:
                state[s] = None

        n = first
        while True:
            copies = find(n)
            if not copies and any(c["head"] != BAD and c["head"][2] > n for k in range(n + 1, n + WINDOW + 1) for c in find(k)):
                copies = find(n, True)
            heads = [c["head"] for c in copies if c["head"] != BAD]
            if not copies:
                if a.bug == "no-look-ahead":
                    return state
                later = [(k, h) for k in range(n + 1, n + WINDOW + 1) for c in find(k) if (h := c["head"]) != BAD]
                if not any(h[2] > n for _, h in later):
                    return state
                breaks(next((h[1] for k, h in later if k == n + 1), SHARDS))  # it is missing
            else:
                # A copy may be bad and the object not saved. Then nobody was told of it, or of
                # anything after it, and the log ends here.
                was_saved = len(copies) >= NEED or any(c["head"] != BAD and c["head"][2] > n for k in range(n + 1, n + WINDOW + 1) for c in find(k))
                if not heads:
                    if not was_saved:
                        return state
                    if a.bug != "silent-head":
                        breaks(next((c["head"][1] for c in find(n + 1) if c["head"] != BAD), SHARDS))
                else:
                    of = {s: [c["parts"][s] for c in copies if c["head"] != BAD] for s in heads[0][0]}
                    fine = {s: [x for x in v if x != BAD or a.bug == "believes-bad"] for s, v in of.items()}
                    if not all(fine.values()) and not was_saved:
                        return state
                    for s, v in fine.items():
                        if v and state[s] is not None:
                            state[s].append(v[0])
                        elif not v:
                            if a.bug == "all-stop":
                                return {s: None for s in SHARDS}
                            if a.bug != "skips":
                                state[s] = None
            n += 1

    state = read(newer)
    if any(v is None for v in state.values()) and a.bug not in ("one-checkpoint", "all-stop"):
        for s, v in read(older).items():
            if state[s] is None and v is not None:
                state[s] = v
                stats["older"] += 1

    told = upto(saved)
    wrote = upto(length)
    for s in SHARDS:
        v = state[s]
        if v is None:
            stats["broken"] += 1
            if can[s]:
                return f"world {seed}: shard {s} is marked as broken, and could be read"
        else:
            stats["opened"] += 1
            if v[: len(told[s])] != told[s] or v != wrote[s][: len(v)]:
                return f"world {seed}: shard {s} opens with {v}, and was told {told[s]}"
    return stats


total, wrong, first = {}, 0, None
with multiprocessing.Pool() as pool:
    for i, found in enumerate(pool.imap(world, range(a.worlds), 200), 1):
        if isinstance(found, str):
            wrong += 1
            first = first or (i, found)
        else:
            for k, v in found.items():
                total[k] = total.get(k, 0) + v
print(f"{'bug ' + a.bug if a.bug else 'no bug'}, {a.zones} zone(s): {wrong} wrong of {a.worlds}" + (f", the first after {first[0]}: {first[1]}" if first else f"; {total}"))
raise SystemExit(bool(wrong) != bool(a.bug))
