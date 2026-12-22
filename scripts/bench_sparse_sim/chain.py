"""How many (tree node, member) rows hierarchical clustering must write."""

import os, sys, time, numpy as np

D = os.environ["CLAUDE_JOB_DIR"] + "/tmp/sp/"
sys.setrecursionlimit(10**6)
import redis
from bsimvis.app.services import sim_edges
import inspect

r = redis.Redis(host="localhost", port=6667, decode_responses=True, socket_timeout=300)
e = np.load(D + "e.npz")
size = e["size"]
# every group of n identical vectors is n-1 merges at score 1.0; as a chain its nodes hold 2..n members
big = np.sort(size)[::-1]
print(
    "sum over identical groups if merged as chains: %.2e member rows; biggest group alone %.2e"
    % (
        sum(n * (n + 1) / 2 - 1 for n in big.tolist() if n > 1),
        big[0] * (big[0] + 1) / 2,
    )
)
k = [x for x in ("hier_state",)]
c = "RansomLookSamples:"
from collections import Counter

cnt = Counter()
n = 0
for x in r.scan_iter(c + "cluster:*", count=5000):
    cnt[
        (
            ":".join(x.split(":")[2:3] + x.split(":")[-1:])[:40]
            if not x.split(":")[-1].isdigit()
            else "id"
        )
    ] += 1
    n += 1
    if n > 300000:
        break
print(n, cnt.most_common(12))
