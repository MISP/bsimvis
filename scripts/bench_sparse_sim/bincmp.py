"""Real build_bin_sim on sampled pairs, writes captured not sent. argv: old|new n_pairs seed out [profile]"""

import sys, json, time, random, resource, redis, pickle, cProfile, pstats
from bsimvis.app.services import (
    bin_sim_service as B,
    sparse_sim,
    container_sim_service as CS,
)

WR = {"SET", "ZADD", "SADD", "DEL", "SREM", "ZREM", "HSET", "INCR", "EXPIRE"}
docs = {}
writes = 0


class P(redis.client.Pipeline):
    def execute_command(self, *a, **k):
        global writes
        if a[0] in WR:
            writes += 1
            if a[0] == "SET" and ":bin_sim:" in a[1]:
                docs[a[1]] = a[2]
            return self
        return super().execute_command(*a, **k)


class R(redis.Redis):
    def pipeline(self, transaction=True, shard_hint=None):
        return P(self.connection_pool, self.response_callbacks, transaction, shard_hint)

    def execute_command(self, *a, **k):
        assert a[0] not in WR, a[:2]
        return super().execute_command(*a, **k)


r = R(host="localhost", port=6667, decode_responses=True, socket_timeout=300)
mode, n, seed, out = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
if mode == "old":
    sparse_sim.applies = lambda *a: False
from bsimvis.app.services.config_service import config_service as cfg

g = cfg.get
cfg.get = lambda k, d=None: {
    "similarity.discovery": True,
    "similarity.discovery_min_score": 0.4,
    "similarity.discovery_max_df": 1.0,
    "similarity.unweighted_match": g(k, d),
}.get(k, g(k, d))
hub = B._hub_order
t0 = [0]


def pick(p):
    q = random.Random(seed).sample(sorted(p), min(n, len(p)))
    t0[0] = time.time()
    return hub(q)


B._hub_order = pick
CS.build_container_sims = lambda *a, **k: None
t = time.time()
pr = cProfile.Profile()
len(sys.argv) > 5 and pr.enable()
B.BinSimService(r).build_bin_sim("RansomLookSamples", algo="weighted_cosine")
pr.disable()
e = time.time()
print(
    mode,
    len(docs),
    f"pairs: setup {t0[0]-t:.1f}s, pairs {e-t0[0]:.1f}s = {(e-t0[0])/len(docs)*1000:.0f} ms/pair, peak {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss>>10} MB",
)
pickle.dump(docs, open(out, "wb"))
if len(sys.argv) > 5:
    pstats.Stats(pr).sort_stats("cumtime").print_stats(28)
