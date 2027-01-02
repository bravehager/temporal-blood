#!/usr/bin/env python3
"""A call that kills its server, a clock that jumps, and a bucket that stands still.

    harness/bucket/trouble_sim.py

Three small models for docs/OBJECT_STORAGE.md, each with the rule and without. None has bytes.

- Poison: a call or a task makes each server die that does it. The client sends it again, or the
  next owner of the shard finds the task again. What goes on while a server dies is noted by its
  parent process, which outlives it. Work that was under way at two deaths is set aside, or first
  gets a process of its own, where only what kills dies. The rest comes back.
  In a second table the caller is that of the study's drill: it doesn't wait, goes to each server
  in turn, and each call starts another workflow. So no execution is there twice.
- Time: a server knows the machine's time of day, what a clock that only counts says since it last
  knew the time, and what the bucket says with each answer. One of them goes wrong at a time. The
  rule: what two of the three say. A new server has the last time in the log in place of the
  counting clock.
- Silence: who may say that another server is gone? All save an object at least each second. One
  dies, one is cut off from the bucket, the bucket answers nobody for a while, or just two servers
  can't reach each other, one of them with so little to do that it saves once a second.
"""
import random


# --- poison -----------------------------------------------------------------


def poison(rule, kind, r, servers=12, others=15, keys=50_000):
    """Servers lost in ten minutes, and how many innocent ones are set aside."""
    up = {s: 0.0 for s in range(servers)}  # from when it is up
    seen, aside, deaths, t, wait = {}, set(), 0, 0.0, 1.0
    while t < 600:
        alive = [s for s in up if up[s] <= t]
        if not alive:
            t = min(up.values())
            continue
        if "poison" in aside:
            if rule == "own":
                return deaths, 0, len(aside) - 1  # its own process dies, and no server
            break
        # It is done, and the server dies. Others' work was under way as well, some of it often.
        deaths += 1
        up[r.choice(alive)] = t + 20
        under_way = {"poison"} | {min(int(r.paretovariate(0.3)), keys) for _ in range(others)}
        for k in under_way:
            seen[k] = seen.get(k, 0) + 1
            if rule and seen[k] >= (2 if rule == "own" else rule):
                aside.add(k)
        if kind == "a task":
            t += 2  # as soon as the shard has an owner again
        else:
            t += 2 + wait
            wait = min(wait * 2, 10)
    return deaths, len(aside - {"poison"})


print("A call or task that kills: servers lost of 12 in ten minutes, and innocent work set aside (mean of 300)\n")
print("| | No rule | Aside after 1 death | after 2 | after 3 | A process of its own after 2 |\n|---|---|---|---|---|---|")
for kind in ("a call that is sent again", "a task"):
    row = []
    for rule in (0, 1, 2, 3, "own"):
        got = [poison(rule, kind, random.Random(i)) for i in range(300)]
        row.append(f"{sum(g[0] for g in got) / 300:.0f}" + (f", {sum(g[1] for g in got) / 300:.1f} innocent" if rule else ""))
    print(f"| {kind} | " + " | ".join(row) + " |")


def caller(rule, r, servers, seconds=46, each=0.25, restart=0.6, heard=0.5):
    """Deaths by a caller that gives each call a new ID. What two deaths had in common is refused,
    once a server knows of both: when it starts again, or after `heard` seconds from the others.
    `each` and `restart` are chosen so that two and three servers die as often as in the drill."""
    up, deaths, t, i = [0.0] * servers, [], 0.0, 0
    while t < seconds:
        s, i = i % servers, i + 1
        if up[s] <= t:
            known = sum(d + heard <= t or d + 0.1 <= up[s] for d in deaths)
            if rule != "by what the call is" or known < 2:
                deaths.append(t)
                up[s] = t + restart * r.uniform(0.9, 1.1)
        t += each * r.uniform(0.9, 1.1)
    return len(deaths)


print("\nThe drill's caller, deaths in 46 s (mean of 100)\n")
print("| | 2 servers | 3 servers | 12 servers |\n|---|---|---|---|")
print("| measured, no rule | 78 | 181 | |")
for rule in ("no rule", "by the execution", "by what the call is"):
    print(f"| {rule} | " + " | ".join(f"{sum(caller(rule, random.Random(i), n) for i in range(100)) / 100:.0f}" for n in (2, 3, 12)) + " |")


# --- time -------------------------------------------------------------------


def clocks(rule, fault, r, seconds=7200):
    """How far the server's time is ahead at most, and how far off it is an hour after all is well."""
    wrong = {"wall": 0.0, "bucket": 0.0}
    known, lost, ahead = None, 0.0, 0.0  # `lost`: what the counting clock has missed
    log = 0.0
    at, size = 1000, r.choice((-1, 1)) * r.choice((30, 600, 36_000))
    for t in range(seconds):
        begins = t in (1100, 4000)  # another server takes over, once during the fault
        if t == at and fault in wrong:
            wrong[fault] = size
        if t == at + 600:
            wrong = dict.fromkeys(wrong, 0.0)
        slept = abs(size) if fault == "the machine sleeps" and t == at else 0
        wall, bucket = t + wrong["wall"], t + wrong["bucket"] + r.random() * 0.5 - 0.5
        if slept:
            lost += slept  # all others have gone on by so much
        wall, bucket = wall + lost, bucket + lost
        true = t + lost
        if begins or known is None:
            counted = log  # all that a new server has
            near = 15 if log else 1e9
        else:
            counted, near = known + 1, 2
        if rule == "the machine's":
            now = wall
        elif rule == "the machine's, and never below the log":
            now = max(wall, log)
        elif rule == "the bucket's":
            now = bucket
        else:
            if abs(wall - bucket) <= 2:
                now = bucket if begins or abs(counted - bucket) > 2 else counted + max(-0.1, min(0.1, bucket - counted))
            elif 0 <= bucket - counted <= near or abs(bucket - counted) <= 2:
                now = bucket if begins else counted
            elif 0 <= wall - counted <= near or abs(wall - counted) <= 2:
                now = wall if begins else counted
            else:
                now = counted  # no two agree. It goes on counting, and says so
            now = max(now, log)
        known, log = now, now if rule != "the bucket's" and rule != "the machine's" else max(log, now)
        ahead = max(ahead, now - true)
    return ahead, abs(now - true)


print("\nA clock that is wrong for ten minutes by 30 s to 10 hours, and a new owner meanwhile: worst of 200, in s\n")
print("| | The machine's is wrong | The bucket's is wrong | The machine sleeps |\n|---|---|---|---|")
for rule in ("the machine's", "the machine's, and never below the log", "the bucket's", "two of three"):
    row = []
    for fault in ("wall", "bucket", "the machine sleeps"):
        got = [clocks(rule, fault, random.Random(i)) for i in range(200)]
        row.append(f"{max(g[0] for g in got):,.0f} ahead, {max(g[1] for g in got):,.0f} off at the end")
    print(f"| {rule} | " + " | ".join(row) + " |")


# --- silence ----------------------------------------------------------------


def silence(rule, what, r, servers=12, length=10.0):
    """How many logs are sealed of servers that live, and when that of the dead one is."""
    step, saved = 0.1, {s: [0.0] for s in range(servers)}
    sealed, when = set(), None
    for i in range(600):
        t = i * step
        bad = 20 <= t < 20 + length
        for s in range(servers):
            if s in sealed or (s == 0 and t >= 20 and what in ("killed", "silent")):
                continue
            if bad and (what == "the bucket stands still" or what == "cut off from the bucket" and s == 0):
                continue
            if r.random() < 0.5 if s or what != "two can't reach each other" else i % 10 == 0:
                saved[s].append(t)
        for judge in range(servers):
            if judge in sealed or judge == 0 and what in ("killed", "silent") and t >= 20:
                continue
            reaches = not (bad and (what == "the bucket stands still" or what == "cut off from the bucket" and judge == 0))
            if not reaches:
                continue  # it can't seal anything
            mine = saved[judge]
            # It has saved something in each of the last three seconds.
            fit = all(any(t - k - 1 < x <= t - k for x in mine[-60:]) for k in range(3))
            short = all(any(t - 0.5 * (k + 1) < x <= t - 0.5 * k for x in mine[-60:]) for k in range(2))
            for s in range(servers):
                if s == judge or s in sealed:
                    continue
                quiet = t - saved[s][-1]
                apart = bad and what == "two can't reach each other" and {judge, s} == {0, 1}
                refused = what == "killed" and s == 0 and t >= 20 or apart
                if rule.startswith("the same, and two"):
                    refused = refused and not apart  # the other one that is asked gets through
                if quiet > 3 and (fit or rule == "silence alone") or "refused" in rule and refused and short and quiet > 0.5:
                    sealed.add(s)
                    when = t - 20 if s == 0 and when is None else when
    alive = {s for s in sealed if s or what not in ("killed", "silent")}
    return len(alive), when


print("\nWho judges that a server of 12 is gone: living ones whose log is sealed, and after how long (mean of 8)\n")
print("| | One is killed | One is silent | One can't reach the bucket for 10 s | The bucket answers nobody for 10 s | Two can't reach each other for 10 s |\n|---|---|---|---|---|---|")
for rule in ("silence alone", "who has saved something all the while", "the same, and a refused connection is a hint", "the same, and two have to be refused"):
    row = []
    for what in ("killed", "silent", "cut off from the bucket", "the bucket stands still", "two can't reach each other"):
        got = [silence(rule, what, random.Random(i)) for i in range(8)]
        times = [g[1] for g in got if g[1] is not None]
        row.append(f"{sum(g[0] for g in got) / 8:.1f}" + (f", {sum(times) / len(times):.1f} s" if times and what in ("killed", "silent", "cut off from the bucket") else ""))
    print(f"| {rule} | " + " | ".join(row) + " |")
