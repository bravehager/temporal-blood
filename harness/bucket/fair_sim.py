#!/usr/bin/env python3
"""Fairness by key over many shards, for docs/OBJECT_STORAGE.md.

    harness/bucket/fair_sim.py [--bug NAME]

First, in which order tasks go out: a large tenant has tasks in all shards, and then many small
ones come. Second, whether the home learns what each shard has of each key, if a shard tells only
the keys that have changed since what the home has confirmed, and messages are lost, late and
doubled.
"""
import argparse
import random
from collections import defaultdict

BUGS = {
    "confirm-newest": "a confirmation counts for all that the shard has by now",
    "no-zero": "a shard doesn't tell of a key that it has nothing of any more",
    "no-key-number": "the home believes a late message about a key",
}
p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
p.add_argument("--bug", choices=BUGS)
a = p.parse_args()


def order(how, r, shards=400, large=10_000, small=100, each=5, heavy=1.0):
    """When the small tenants' tasks go out, counted in tasks after they came."""
    tasks = [("large", 1.0, r.randrange(shards)) for _ in range(large)]
    passes, backlog = defaultdict(float), []
    parts = {"oldest first": 0, "each shard counts": shards, "4 partitions count, as in Temporal": 4}.get(how)
    weight = {"large": 1.0, **{f"s{i}": heavy for i in range(small)}}

    def file(key, shard, i):
        # A pass for each task when it is filed, as Temporal does. The smallest goes first.
        part = shard if parts == shards else r.randrange(parts)
        passes[part, key] += 1 / weight[key]
        backlog.append((passes[part, key], i, key))

    new = [(f"s{i}", r.randrange(shards)) for i in range(small) for _ in range(each)]
    if how == "oldest first":
        out = [k for k, *_ in tasks] + [k for k, _ in new]
    elif parts:
        for i, (key, _, shard) in enumerate(tasks):
            file(key, shard, i)
        for i, (key, shard) in enumerate(new):
            file(key, shard, large + i)
        out = [key for *_, key in sorted(backlog)]
    else:
        # The home chooses when a poll comes: the key that has had the least for its weight.
        left = defaultdict(int)
        for key, *_ in tasks + new:
            left[key] += 1
        had, out = dict.fromkeys(left, 0.0), []
        while left:
            key = min(left, key=lambda k: (had[k], k))
            had[key] += 1 / weight[key]
            left[key] -= 1
            if not left[key]:
                del left[key]
            out.append(key)
    at = sorted(i for i, k in enumerate(out) if k != "large")
    return at[len(at) // 2], at[-1]


def telling(seed):
    """Shard and home, one queue, many keys. Fails if they don't agree in the end."""
    r = random.Random(seed)
    has, changed, number, confirmed = defaultdict(int), {}, 0, 0
    knows, mail, entries = {}, [], 0
    for step in range(400):
        if step < 300:
            key = r.randrange(40)
            number += 1
            has[key] = max(0, has[key] + r.choice((-2, -1, 1, 1)))
            changed[key] = number
        if r.random() < 0.5 or step >= 300:
            # All that is newer than what the home has confirmed: how many of each key, not what changed.
            some = {k: (n, has[k]) for k, n in changed.items() if n > confirmed and (has[k] or a.bug != "no-zero")}
            entries += len(some)
            for _ in range(0 if step < 300 and r.random() < 0.2 else r.choice((1, 1, 2))):
                mail.append(("tells", number, some))
        for _ in range(r.randrange(4)):
            if mail:
                # Mostly in order.
                kind, n, some = mail.pop(0 if r.random() < 0.7 else r.randrange(len(mail)))
                if kind == "tells":
                    for k, (at, count) in some.items():
                        if at > knows.get(k, (0, 0))[0] or a.bug == "no-key-number":
                            knows[k] = (at, count)
                    if r.random() > 0.2:
                        mail.append(("confirms", n, None))
                else:
                    confirmed = max(confirmed, number if a.bug == "confirm-newest" else n)
    while mail:
        kind, n, some = mail.pop(0)
        if kind == "tells":
            for k, (at, count) in some.items():
                if at > knows.get(k, (0, 0))[0] or a.bug == "no-key-number":
                    knows[k] = (at, count)
    return {k: v for k, v in has.items() if v} == {k: v for k, (_, v) in knows.items() if v}, entries / 400


wrong = [s for s in range(3000) if not telling(s)[0]]
print(f"{'bug ' + a.bug if a.bug else 'no bug'}: in {len(wrong)} of 3000 worlds the home has it wrong in the end")
if not a.bug:
    print(f"A message has {sum(telling(s)[1] for s in range(200)) / 200:.1f} keys, of 40 that there are\n")
    print("10,000 tasks of one tenant over 400 shards. Then 100 tenants come with 5 tasks each.")
    print("Of these 500, half and all have gone out after so many tasks:\n")
    print("| Who counts | Half | All |\n|---|---|---|")
    for how in ("oldest first", "each shard counts", "4 partitions count, as in Temporal", "the home chooses the key"):
        half, all_ = order(how, random.Random(1))
        print(f"| {how} | {half:,} | {all_:,} |")
raise SystemExit(bool(wrong) != bool(a.bug))
