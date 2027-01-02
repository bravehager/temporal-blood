#!/usr/bin/env python3
"""One namespace wants more than all there is. What do its neighbors notice?

    harness/bucket/share_sim.py

For docs/OBJECT_STORAGE.md. One thing that is short, such as the thread of a shard or the bytes of
a log, does one second's work a second. Requests cost 1 ms. Nine namespaces want 2% each, and a
tenth wants three times all. A model of waiting, without bytes.
"""
import heapq
import random
from collections import deque


def run(how, seconds=20, loud=3.0, quiet=0.02, cost=0.001):
    r = random.Random(1)
    arrive = []
    for name in range(10):
        rate = (loud if name == 0 else quiet) / cost
        t = r.expovariate(rate)
        while t < seconds:
            arrive.append((t, name))
            t += r.expovariate(rate)
    arrive.sort()
    waits, refused, done = [[] for _ in range(10)], [0] * 10, [0] * 10
    queues, used = [deque() for _ in range(10)], [0.0] * 10
    line, now, i, floor = deque(), 0.0, 0, 0.0
    while i < len(arrive) or line or any(queues):
        while i < len(arrive) and arrive[i][0] <= now:
            t, name = arrive[i]
            i += 1
            mine = queues[name]
            if how == "first come":
                line.append((t, name))
            elif how == "first come, and a limit for all":
                if len(line) * cost > 0.2:
                    refused[name] += 1
                else:
                    line.append((t, name))
            # A namespace may have 200 ms of work waiting, and no more.
            elif len(mine) * cost > 0.2:
                refused[name] += 1
            else:
                if not mine:
                    used[name] = max(used[name], floor)  # who was away has saved nothing up
                mine.append((t, name))
        if line:
            t, name = line.popleft()
        elif any(queues):
            name = min((n for n in range(10) if queues[n]), key=used.__getitem__)
            t, _ = queues[name].popleft()
            floor = used[name]
            used[name] += cost
        else:
            now = arrive[i][0]
            continue
        now += cost
        waits[name].append(now - t)
        done[name] += now <= seconds
    others = sorted(w for n in range(1, 10) for w in waits[n])
    return others[len(others) // 2], others[len(others) * 99 // 100], sum(refused[1:]) / (sum(refused[1:]) + len(others)), done[0] / seconds * cost


print("| | The neighbors wait, median / 99th | of theirs refused | The loud one gets |\n|---|---|---|---|")
for how in ("first come", "first come, and a limit for all", "turns by cost, and a limit for each"):
    mid, high, no, loud = run(how)
    print(f"| {how} | {mid * 1000:,.0f} / {high * 1000:,.0f} ms | {100 * no:.0f}% | {100 * loud:.0f}% |")
