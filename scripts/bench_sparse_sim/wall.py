"""Write every edge (BSim with top_k, plus FunctionID hash) of the local test copy in grouped commands."""

import os, sys, time, numpy as np, redis
from collections import defaultdict
from multiprocessing import get_context

D = os.environ["CLAUDE_JOB_DIR"] + "/tmp/sp/"
C = "RansomLookSamples"
TOP = 1000
z, e = np.load(D + "v.npz"), np.load(D + "e.npz")
F = [x.decode().split(":func:", 1)[1] for x in z["fids"]]
R = lambda: redis.Redis(
    host="localhost", port=6667, decode_responses=True, socket_timeout=300
)
grp, uniq = e["grp"], e["uniq"]
mem = defaultdict(list)
for q in np.flatnonzero(grp >= 0):
    mem[int(grp[q])].append(int(q))
nb = defaultdict(list)
for a, b, s in zip(
    e["i"].astype(int).tolist(), e["j"].astype(int).tolist(), e["s"].tolist()
):
    nb[a].append((-s, b))
    nb[b].append((-s, a))
SC = f"{C}:sim:score:weighted_cosine"
FP = f"{C}:sim:involves:file:"
SP = f"{C}:sim:weighted_cosine:"
top = {}
for g in mem:
    o = [(q, 1.0) for q in mem[g][: TOP + 1]]
    for s, h in sorted(nb.get(g, ())):
        if len(o) > TOP:
            break
        o += [(q, round(-s, 4)) for q in mem[h][: TOP + 1 - len(o)]]
    top[g] = o


def picks(f):
    return [x for x in top[int(grp[f])] if x[0] != f][:TOP]


tset = {g: {q: i for i, (q, _) in enumerate(o)} for g, o in top.items()}


def picked(c, f):  # does c pick f as well
    if uniq[c] < 10:
        return False
    t = tset[int(grp[c])]
    i = t.get(f)
    return i is not None and i - (1 if t.get(c, TOP + 9) < i else 0) < TOP


def flush(p, zs, fs):
    p.zadd(SC, zs)
    for k, v in fs.items():
        p.sadd(FP + k, *v)
    p.execute()


def run(w):
    r = R()
    p = r.pipeline(transaction=False)
    zs, fs, n = {}, defaultdict(list), 0

    def add(a, b, s):
        nonlocal n, zs, fs
        a, b = (F[a], F[b]) if F[a] > F[b] else (F[b], F[a])
        sid = f"{SP}{a}::{b}"
        zs[sid] = s
        n += 1
        fs[a[:32]].append(sid)
        if b[:32] != a[:32]:
            fs[b[:32]].append(sid)
        if len(zs) >= 10000:
            flush(p, zs, fs)
            zs, fs = {}, defaultdict(list)

    for g in W[w::PR]:
        for f in mem[g]:
            if uniq[f] < 10:
                continue
            for c, s in picks(f):
                if f > c or not picked(c, f):
                    add(f, c, s)
    if zs:
        flush(p, zs, fs)
    return n


def hash_edges():
    r = R()
    small = np.flatnonzero(uniq < 10).tolist()
    h = []
    at = {f: i for i, f in enumerate(F)}
    for i in range(0, len(small), 5000):
        h += r.mget([f"{C}:func:{F[q]}:funcid" for q in small[i : i + 5000]])
    hs = sorted({x for x in h if x})
    p = r.pipeline(transaction=False)
    [p.smembers(f"{C}:funcid:{x}") for x in hs]
    zs, fs, n = {}, defaultdict(list), 0
    ss = set(small)
    for m in p.execute():
        m = [at[x.split(":func:", 1)[1]] for x in m]
        for f in m:
            if f not in ss:
                continue
            for c in m:
                if F[c][:32] == F[f][:32] or (c in ss and c > f):
                    continue
                a, b = (F[f], F[c]) if F[f] > F[c] else (F[c], F[f])
                sid = f"{SP}{a}::{b}"
                zs[sid] = 1.0
                fs[a[:32]].append(sid)
                fs[b[:32]].append(sid)
                n += 1
        if len(zs) > 10000:
            flush(p, zs, fs)
            zs, fs = {}, defaultdict(list)
    if zs:
        flush(p, zs, fs)
    return n


PR = int(sys.argv[1])
W = sorted(mem, key=lambda g: -len(mem[g]))
# split the giant groups too: a group is one unit, so spread its functions instead
if __name__ == "__main__":
    r = R()
    t = time.time()
    n = hash_edges()
    d = time.time() - t
    print(f"hash edges {n} matched+written in {d:.1f}s = {n/d:,.0f}/s", flush=True)
    t = time.time()
    with get_context("fork").Pool(PR) as p:
        ns = p.map(run, range(PR), chunksize=1)
    d = time.time() - t
    print(
        f"BSim edges {sum(ns)} written in {d:.1f}s with {PR} processes = {sum(ns)/d:,.0f}/s; per process {ns}",
        flush=True,
    )
    print("score zset", r.zcard(SC), "expected", sum(ns) + n)
