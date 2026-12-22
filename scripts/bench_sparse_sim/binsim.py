"""File-pair discovery (threshold 0.4, greedy) for every file pair, from one shared matrix.
Checked against the real discover_edges(greedy=True) on sampled pairs."""

import os, sys, time, itertools
import numpy as np
from multiprocessing import get_context

sys.path.insert(0, os.path.dirname(__file__))
import build
from bsimvis.app.services.bin_sim_service import discover_edges

FLOOR = 0.4
G = {}


def pair(ab):
    a, b = ab
    (ga, ca, Xa, _), (gb, cb, _, XbT) = G["f"][a], G["f"][b]
    S = (Xa @ XbT).tocoo()
    k = S.data >= FLOOR
    i, j, s = S.row[k], S.col[k], np.minimum(S.data[k], 1.0)
    o = np.lexsort((j, i, -np.round(s, 12)))
    la, lb = ca.tolist(), cb.tolist()
    n = 0
    tot = 0.0
    for x, y, v in zip(i[o].tolist(), j[o].tolist(), s[o].tolist()):
        q = min(la[x], lb[y])
        if q:
            la[x] -= q
            lb[y] -= q
            n += q
            tot += q * v
    return n, tot, len(i)


def main(src, nchk):
    class Stop(Exception):
        pass

    def stop(*a, **k):
        raise Stop

    build.MIN_F = 1
    build.get_context = stop
    t = time.time()
    keep = {}
    real = np.savez
    try:
        build.main(src, "/dev/null")
    except Stop:
        pass
    X = build.G["X"]
    build.G.clear()
    z = np.load(src)
    ptr, h, tf = z["ptr"], z["h"], z["tf"]
    n = len(ptr) - 1
    seen, grp = {}, np.full(n, -1)
    for f in range(n):
        s = slice(ptr[f], ptr[f + 1])
        if s.start == s.stop:
            continue
        grp[f] = seen.setdefault(h[s].tobytes() + tf[s].tobytes(), len(seen))
    assert len(seen) == X.shape[0]
    md = np.array([f.split(b":")[-2] for f in z["fids"]])
    files = np.unique(md)
    G["f"] = []
    rows = []
    for m in files:
        r = np.flatnonzero((md == m) & (grp >= 0))
        rows.append(r)
        g, c = np.unique(grp[r], return_counts=True)
        x = X[g]
        G["f"].append((g, c, x, x.T.tocsr()))
    P = list(itertools.combinations(range(len(files)), 2))
    print(
        f"prepare {time.time()-t:.1f}s, {len(files)} files, {len(P)} pairs", flush=True
    )
    size = [len(r) for r in rows]
    P.sort(key=lambda p: -size[p[0]] * size[p[1]])
    t = time.time()
    with get_context("fork").Pool(6) as p:
        res = p.map(pair, P, chunksize=4)
    d = time.time() - t
    print(
        f"ALL PAIRS {d:.1f}s with 6 processes = {len(P)/d:.0f} pairs/s; candidates {sum(r[2] for r in res)}",
        flush=True,
    )
    got = dict(zip(P, res))
    rng = np.random.default_rng(5)
    old = new = 0.0
    bad = 0
    for q in rng.choice(len(P), nchk, False):
        a, b = P[q]
        ids = z["fids"]
        V = {
            ids[f].decode(): {
                f"{x:x}": v
                for x, v in zip(
                    h[ptr[f] : ptr[f + 1]].tolist(), tf[ptr[f] : ptr[f + 1]].tolist()
                )
            }
            for f in np.concatenate([rows[a], rows[b]])
        }
        fa, fb = ({ids[f].decode() for f in rows[k]} for k in (a, b))
        t = time.time()
        e = discover_edges(V, fa, fb, "weighted_cosine", FLOOR, greedy=True)
        old += time.time() - t
        t = time.time()
        pair((a, b))
        new += time.time() - t
        A, B = sum(x[2] for x in e), got[(a, b)][1]
        if abs(A - B) > 1e-6 * max(1, A):
            bad += 1
            print(
                f"  pair {size[a]}x{size[b]}: real {len(e)} matches sum {A:.4f}, shared {got[(a,b)][0]} sum {B:.4f}"
            )
    print(
        f"check on {nchk} pairs: {bad} differ; real {old/nchk*1000:.0f} ms/pair, shared matrix {new/nchk*1000:.0f} ms/pair"
    )


main(sys.argv[1], int(sys.argv[2]))
