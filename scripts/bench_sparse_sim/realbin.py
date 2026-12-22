import os, sys, time, cProfile, pstats, numpy as np, redis
from collections import Counter

D = os.environ["CLAUDE_JOB_DIR"] + "/tmp/sp/"
C = "RansomLookSamples"
from bsimvis.app.services.bin_sim_service import (
    BinSimService,
    stored_discovery,
    stored_unweighted_match,
)

z = np.load(D + "v.npz")
cnt = Counter(f.split(b":")[-2].decode() for f in z["fids"])
o = [m for m, _ in cnt.most_common()]
k = int(sys.argv[1])
m = o[[5, 36, 60][k]]
B = BinSimService(
    redis.Redis(host="localhost", port=6667, decode_responses=True, socket_timeout=300)
)


class J:  # progress sink, prints pace
    t = time.time()
    r = B.r

    def add_log(s, *a):
        pass

    def update_progress(s, i, p, msg=""):
        pass


pr = cProfile.Profile()
t = time.time()
pr.enable()
B.build_bin_sim(C, algo="weighted_cosine", md5_a=m, job_service=None)
pr.disable()
d = time.time() - t
print(
    f"file with {cnt[m]} functions: 72 pairs in {d:.1f}s = {d/72:.2f}s/pair; discovery {stored_discovery()} unweighted {stored_unweighted_match()}"
)
st = pstats.Stats(pr).stats
for name in (
    "discover_edges",
    "_load",
    "score_pair",
    "greedy_match",
    "edge_docs",
    "sinter",
    "execute",
    "_index_bin_sim_pair",
    "build_container_sims",
    "dumps",
    "load_tag_meta",
):
    v = [(x[3], x[0]) for f, x in st.items() if f[2] == name]
    if v:
        print(
            f"   {name:22} {sum(a for a,_ in v):7.1f}s cumulative, {sum(b for _,b in v)} calls"
        )
