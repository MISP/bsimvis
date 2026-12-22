"""Today's real functions, one function per chunk as the worker does on a big collection."""

import os, time, numpy as np, redis
from bsimvis.app.services.similarity_service import SimilarityService

D = os.environ["CLAUDE_JOB_DIR"] + "/tmp/sp/"
C = "RansomLookSamples"
r = redis.Redis(host="localhost", port=6667, decode_responses=True, socket_timeout=300)
S = SimilarityService(r)
z, e = np.load(D + "v.npz"), np.load(D + "e.npz")
F = [x.decode() for x in z["fids"]]
rng = np.random.default_rng(2)
small = np.flatnonzero(np.diff(z["ptr"]) < 10)
a = rng.choice(small, 600, False)
t = time.time()
for q in a:
    S._hash_match_small(C, "weighted_cosine", [F[q]], "minimal")
d = time.time() - t
n0 = r.zcard(C + ":sim:score:weighted_cosine")
print(
    f"hash match, today: {len(a)/d:.0f} functions/s -> {len(small)*d/len(a):.0f}s for {len(small)} ({n0} edges)",
    flush=True,
)
mem = {}
for q in np.flatnonzero(e["grp"] >= 0):
    mem.setdefault(int(e["grp"][q]), []).append(int(q))
n = 0
t = time.time()
for q in rng.choice(np.flatnonzero(e["uniq"] >= 10), 3000, False):
    m = [x for x in mem[int(e["grp"][q])] if x != q][:1000]
    if m:
        n += S._persist_and_index_batch(
            C,
            "weighted_cosine",
            [
                (
                    F[q],
                    F[q].split(":")[2],
                    F[q].split(":")[3],
                    e["total"][q],
                    [{"id": F[x], "score": 1.0, "c_total": e["total"][x]} for x in m],
                )
            ],
            min_features=10,
            index_depth="minimal",
        )
    if n > 150000:
        break
d = time.time() - t
print(
    f"BSim write, today: {n} edges in {d:.1f}s = {n/d:,.0f} edges/s, one process",
    flush=True,
)
