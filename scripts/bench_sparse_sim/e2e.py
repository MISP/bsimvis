"""Real build_batch, per-function path against sparse path, on a scratch Kvrocks (KVROCKS_PORT)."""

import sys, time, json, random, os, redis
from collections import defaultdict

SRC = "RansomLookSamples"
s = redis.Redis(host="localhost", port=6667, decode_responses=True, socket_timeout=300)
from bsimvis.app.services.redis_client import get_redis
from bsimvis.app.services.similarity_service import SimilarityService
from bsimvis.app.services.config_service import config_service as cfg

r = get_redis()
assert r.connection_pool.connection_kwargs["port"] == 7799
real = cfg.get
over = {}
cfg.get = lambda k, d=None: over[k] if k in over else real(k, d)
AL = os.environ.get("AL", "weighted_cosine")


def pipe(db, cmds, n=2000):
    out = []
    for i in range(0, len(cmds), n):
        p = db.pipeline(transaction=False)
        [getattr(p, c[0])(*c[1:], **k) for c, k in cmds[i : i + n]]
        out += p.execute()
    return out


files = defaultdict(list)
counts = dict(s.zscan_iter(f"{SRC}:idx:func:bsim_features_count", count=5000))
for f in counts:
    files[f.split(":")[2]].append(f)
random.seed(4)
ok = [m for m in sorted(files) if 100 < len(files[m]) < int(sys.argv[4])]
pick = random.sample(ok, int(sys.argv[1]))
F = [f for m in pick for f in files[m]]
vec = dict(
    zip(
        F,
        pipe(s, [(("zrange", f + ":vec:tf", 0, -1), {"withscores": True}) for f in F]),
    )
)
hid = dict(zip(F, pipe(s, [(("get", f + ":funcid"), {}) for f in F])))
meta = dict(zip(F, pipe(s, [(("get", f + ":meta"), {}) for f in F])))
print(len(pick), "files", len(F), "functions")


def seed(c, search, upto):
    q = lambda f: c + f[len(SRC) :]
    cm = []
    post = defaultdict(dict)
    r.hset(f"global:collection:{c}:meta", mapping={"function_search": search})
    for n, m in enumerate(pick[:upto]):
        for f in files[m]:
            cm.append(
                (("zadd", f"{c}:idx:func:bsim_features_count", {q(f): counts[f]}), {})
            )
            cm.append((("sadd", f"{c}:batch:b{n*2//len(pick)}:functions", q(f)), {}))
            if meta[f]:
                cm.append((("set", q(f) + ":meta", meta[f]), {}))
            if vec[f]:
                cm += [
                    (("zadd", q(f) + ":vec:tf", dict(vec[f])), {}),
                    (("sadd", f"{c}:indexed:functions", q(f)), {}),
                    (
                        (
                            "set",
                            q(f) + ":vec:norm",
                            sum(t * t for _, t in vec[f]) ** 0.5,
                        ),
                        {},
                    ),
                ]
                for h, t in vec[f]:
                    post[h][q(f)] = t
            if hid[f]:
                cm += [
                    (("set", q(f) + ":funcid", hid[f]), {}),
                    (("sadd", f"{c}:funcid:{hid[f]}", q(f)), {}),
                ]
    cm += [(("zadd", f"{c}:feature:{h}:functions", m), {}) for h, m in post.items()]
    pipe(r, cm)


def dump(c):
    z = {
        k[len(c) :]: v
        for k, v in r.zrange(f"{c}:sim:score:{AL}", 0, -1, withscores=True)
    }
    out = {
        "score": z,
        "built": {x[len(c) :] for x in r.smembers(f"{c}:built:functions:{AL}")},
    }
    for k in r.scan_iter(f"{c}:sim:*", count=5000):
        t = k[len(c) :]
        if t.startswith(f":sim:{AL}"):
            d = json.loads(r.get(k))
            d.pop("entry_date")
            out[t] = json.dumps(d, sort_keys=True).replace(c, "C")
        elif r.type(k) == "set":
            out[t] = {x.replace(c, "C") for x in r.smembers(k)}
        elif r.type(k) == "zset":
            out[t] = {
                a.replace(c, "C"): b for a, b in r.zrange(k, 0, -1, withscores=True)
            }
        else:
            out[t] = r.get(k)
    return out


kw = dict(algo=AL, top_k=100000, min_score=float(sys.argv[2]), min_features=10)
for search in sys.argv[3]:
    res = {}
    for name, spm in (("old", 0), ("new", 1)):
        c = f"TEST{AL[0]}_{name}{search}{sys.argv[2][2:]}"
        for k in r.scan_iter(f"{c}:*", count=5000):
            r.delete(k)
        r.delete(f"global:collection:{c}:meta")
        over["similarity.sparse_min_functions"] = spm
        S = SimilarityService(r)
        tt = 0
        for step, b in (
            (len(pick) // 2, "b0"),
            (len(pick), "b1"),
        ):  # second batch: new files against the first
            seed(c, search, step)
            t = time.time()
            assert S.build_batch(c, batch_uuid=b, index_depth="minimal", **kw)
            tt += time.time() - t
        res[name] = dump(c)
        print(
            f"search={search} {name}: {tt:.1f}s, {len(res[name]['score'])} edges",
            flush=True,
        )
    a, b = res["old"], res["new"]
    bad = [k for k in a.keys() | b.keys() if a.get(k) != b.get(k)]
    gap = max(
        (abs(a["score"][k] - b["score"].get(k, 9)) for k in a["score"]), default=0
    )
    print(
        f"search={search}: {len(a)} keys compared, {len(bad)} different {bad[:4]}, max score gap {gap}"
    )
