import os, sys, time, numpy as np, redis
from multiprocessing import get_context

D = os.environ["CLAUDE_JOB_DIR"] + "/tmp/sp/"
C = b"RansomLookSamples:"
S = lambda: redis.Redis(host="10.1.0.143", port=6666, socket_timeout=120)
L = lambda: redis.Redis(host="localhost", port=6667, socket_timeout=120)
z = np.load(D + "v.npz")
F = z["fids"]
ptr, h, tf = z["ptr"], z["h"], z["tf"]


def part(w):
    s, l = S(), L()
    hs = set()
    for k in range(w * 500, len(F), 4 * 500):
        ids = F[k : k + 500]
        keys = [f + x for f in ids for x in (b":meta", b":funcid")]
        v = s.mget(keys)
        p = l.pipeline(transaction=False)
        for a, b in zip(keys, v):
            if b is not None:
                p.set(a, b)
                if a.endswith(b":funcid"):
                    hs.add(b)
        for q, f in enumerate(ids, k):
            i, j = ptr[q], ptr[q + 1]
            if j > i:
                p.zadd(
                    f + b":vec:tf",
                    {f"{x:x}": y for x, y in zip(h[i:j].tolist(), tf[i:j].tolist())},
                )
        p.execute()
    return hs


def sets(keys):
    s, l = S(), L()
    for k in range(0, len(keys), 500):
        p = s.pipeline(transaction=False)
        [p.smembers(x) for x in keys[k : k + 500]]
        q = l.pipeline(transaction=False)
        for x, m in zip(keys[k : k + 500], p.execute()):
            if m:
                q.sadd(x, *m)
        q.execute()


if __name__ == "__main__":
    t = time.time()
    s, l = S(), L()
    with get_context("fork").Pool(4) as p:
        hs = set().union(*p.map(part, range(4)))
        print("functions", round(time.time() - t), "s", len(hs), "hashes", flush=True)
        ks = [C + b"funcid:" + x for x in hs]
        md = {f.split(b":")[-2] for f in F}
        ks += [C + b"idx:file:functions:" + m for m in md]
        p.map(sets, [ks[i::4] for i in range(4)])
    pl = s.zrange(C + b"idx:func:bsim_features_count", 0, -1, withscores=True)
    for i in range(0, len(pl), 5000):
        l.zadd(C + b"idx:func:bsim_features_count", dict(pl[i : i + 5000]))
    print(
        "done",
        round(time.time() - t),
        "s; meta doc keys",
        l.hgetall(b"global:collection:RansomLookSamples:meta"),
        l.sismember("global:collections", "RansomLookSamples"),
    )
