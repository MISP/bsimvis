"""No pruning: sampled rows against every row, must give the same pairs."""

import sys, os

sys.path.insert(0, os.path.dirname(__file__))
import numpy as np, build
from scipy import sparse

src, edges = sys.argv[1:3]


class Stop(Exception):
    pass


def fake(*a, **k):
    raise Stop


build.get_context = fake
try:
    build.main(src, "/dev/null")
except Stop:
    pass
X = build.G["X"]
e = np.load(edges)
m = X.shape[0]
pick = np.random.default_rng(1).choice(m, 3000, False)
inv = np.full(m, -1)
inv[pick] = 0
XT = X.T.tocsr()
got = set()
for s in range(0, 3000, 100):
    C = (X[pick[s : s + 100]] @ XT).tocoo()
    g = C.data >= 0.9 - 1e-9
    for a, b in zip(pick[s : s + 100][C.row[g]], C.col[g]):
        if a != b:
            got.add((min(a, b), max(a, b)))
have = {
    (int(a), int(b))
    for a, b in zip(e["i"], e["j"])
    if inv[int(a)] == 0 or inv[int(b)] == 0
}
print(
    f"brute force on 3000 rows: {len(got)} pairs, sparse build: {len(have)}, difference {len(got ^ have)}"
)
