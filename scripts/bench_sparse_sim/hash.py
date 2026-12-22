import os, time, numpy as np, redis
from collections import Counter

D = os.environ["CLAUDE_JOB_DIR"] + "/tmp/sp/"
c = "RansomLookSamples"
s = redis.Redis(host="10.1.0.143", port=6666, decode_responses=True, socket_timeout=60)
l = redis.Redis(host="localhost", port=6667, decode_responses=True, socket_timeout=60)
for k in (f"global:collection:{c}:meta", f"{c}:tags_metadata"):
    m = s.hgetall(k)
    l.hset(k, mapping=m) if m else None
    print(k, len(m))
from bsimvis.app.services.collection_config import (
    function_search_enabled,
    compact_storage_enabled,
)
from bsimvis.app.services.redis_client import get_redis

print("lite", not function_search_enabled(c), "compact", compact_storage_enabled(c))
z = np.load(D + "v.npz")
F = [x.decode() for x in z["fids"]]
u = np.diff(z["ptr"])
small = [F[i] for i in np.flatnonzero(u < 10)]
t = time.time()
h = []
for i in range(0, len(small), 5000):
    h += l.mget([f + ":funcid" for f in small[i : i + 5000]])
t1 = time.time() - t
hs = sorted({x for x in h if x})
b = {}
for i in range(0, len(hs), 1000):
    p = l.pipeline(transaction=False)
    [p.smembers(f"{c}:funcid:{x}") for x in hs[i : i + 1000]]
    b.update(zip(hs[i : i + 1000], p.execute()))
t2 = time.time() - t
edges = set_n = 0
per = []
for f, x in zip(small, h):
    pass
tot = 0
smallset = set(small)
nb = 0
for x, m in b.items():
    md = Counter(q.split(":")[2] for q in m)
    n = len(m)
    e = (n * n - sum(v * v for v in md.values())) // 2
    big = [q for q in m if q not in smallset]
    mb = Counter(q.split(":")[2] for q in big)
    nn = len(big)
    e -= (nn * nn - sum(v * v for v in mb.values())) // 2
    tot += e
    per.append((e, n))
print(
    f"small functions {len(small)}, with hash {sum(1 for x in h if x)}, buckets {len(hs)}"
)
print(
    f"in-memory grouping {time.time()-t:.1f}s (reads {t2:.1f}s); hash edges {tot}; biggest buckets {sorted(per)[::-1][:5]}"
)
