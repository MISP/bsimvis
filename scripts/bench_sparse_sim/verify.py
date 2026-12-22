"""Sampled functions: real SimilarityService._discover vs the sparse result."""

import os, sys, time
import numpy as np, redis
from bsimvis.app.services.similarity_service import SimilarityService

src, edges, host, port, coll, n, seed = sys.argv[1:8]
z, e = np.load(src), np.load(edges)
fids = np.array([f.decode() for f in z["fids"]])
at = {f: i for i, f in enumerate(fids)}
grp, total, uniq = e["grp"], e["total"], e["uniq"]
members = {}
for f in np.flatnonzero(grp >= 0):
    members.setdefault(grp[f], []).append(f)
nb = {}
for a, b, s in zip(e["i"].astype(int), e["j"].astype(int), e["s"]):
    nb.setdefault(a, []).append((b, s))
    nb.setdefault(b, []).append((a, s))
r = redis.Redis(host=host, port=int(port), decode_responses=True, socket_timeout=60)
svc = SimilarityService(r)
rng = np.random.default_rng(int(seed))
elig = np.flatnonzero(uniq >= 10)
# half at random, half with at least one non-identical partner
hard = elig[np.isin(grp[elig], list(nb))]
pick = np.concatenate(
    [rng.choice(elig, int(n) // 2, False), rng.choice(hard, int(n) // 2, False)]
)
bad = pairs = capped = 0
tt = 0.0
dmax = 0.0
for f in pick:
    raw = r.zrange(f"{fids[f]}:vec:tf", 0, -1, withscores=True)
    _, args = svc.build_discovery_args(
        fids[f], coll, "weighted_cosine", 0.9, 1000000, 10, raw
    )
    t = time.time()
    res = svc._discover(args)
    tt += time.time() - t
    old = {at[res[k]]: float(res[k + 1]) for k in range(0, len(res), 3)}
    new = {q: 1.0 for q in members[grp[f]] if q != f}
    for g, s in nb.get(grp[f], []):
        new.update({q: s for q in members[g]})
    pairs += len(old)
    capped += len(old) > 1000
    d = max((abs(old[k] - new[k]) for k in old.keys() & new.keys()), default=0)
    dmax = max(dmax, d)
    diff = [
        k
        for k in old.keys() ^ new.keys()
        if abs((old.get(k) or new.get(k)) - 0.9) > 1e-9
    ]
    if diff or d > 1e-9:
        bad += 1
        print("DIFF", fids[f], "old", len(old), "new", len(new), diff[:3], d)
print(
    f"{len(pick)} functions, {pairs} pairs, {bad} with a difference, max score gap {dmax:.1e}, {capped} over top_k, old code {tt/len(pick):.2f} s/function"
)
