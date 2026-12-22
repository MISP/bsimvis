"""Exact all-pairs weighted_cosine: identical vectors collapsed, prefix filter, then verify."""

import os, sys, time

os.environ.setdefault("OMP_NUM_THREADS", "1")
import numpy as np
from multiprocessing import get_context
from scipy import sparse
from bsimvis.app.services import bsim_profiles, bsim_weights

T, MIN_F, PROCS = float(os.environ.get("T", 0.9)), 10, int(os.environ.get("PROCS", 8))
G = {}


def layered(ptr, col, tf, idx, tfw):
    """Rows as unit vectors whose dot product is the weighted cosine (min-tf rule):
    sum_h c(h,min(a,b))^2 = sum_k [a>=k][b>=k] * (c(h,k)^2 - c(h,k-1)^2)."""
    n = len(ptr) - 1
    k = np.minimum(tf, 64).astype(np.int64)
    rows = np.repeat(np.repeat(np.arange(n), np.diff(ptr)), k)
    c = np.repeat(col, k)
    lay = np.arange(len(c)) - np.repeat(np.cumsum(k) - k, k)
    d = np.diff(np.concatenate([[0.0], tfw**2]))
    w = idx[c] ** 2 * d[lay]
    keep = w > 0
    rows, c, lay, w = rows[keep], c[keep], lay[keep], w[keep]
    _, dim = np.unique(c * 64 + lay, return_inverse=True)
    norm = np.sqrt(np.bincount(rows, w, n))
    return rows, dim, np.sqrt(w) / norm[rows], n


def work(b):
    P, PT, X = G["P"], G["PT"], G["X"]
    lo, hi = b
    C = (P[lo:hi] @ PT).tocoo()
    m = C.col > C.row + lo
    i, j = C.row[m].astype(np.int64) + lo, C.col[m].astype(np.int64)
    out = []
    for s in range(0, len(i), 100_000):
        a, z = i[s : s + 100_000], j[s : s + 100_000]
        sc = np.asarray(X[a].multiply(X[z]).sum(axis=1)).ravel()
        g = sc >= T - 1e-9
        out.append((a[g], z[g], sc[g]))
    n = len(i)
    return n, *(
        np.concatenate([o[q] for o in out]) if out else np.empty(0) for q in range(3)
    )


def main(src, dst):
    t0 = t = time.time()

    def lap(what):
        nonlocal t
        print(f"{time.time()-t:7.1f}s  {what}", flush=True)
        t = time.time()

    z = np.load(src)
    ptr, h, tf = z["ptr"], z["h"], z["tf"]
    n = len(ptr) - 1
    total = np.add.reduceat(tf, ptr[:-1]) * (np.diff(ptr) > 0)
    uniq = np.diff(ptr)
    # identical vectors -> one row (zrange order is by score then member, so equal vectors have equal bytes)
    seen, grp, first = {}, np.full(n, -1), []
    for f in np.flatnonzero(total >= MIN_F):
        s = slice(ptr[f], ptr[f + 1])
        key = h[s].tobytes() + tf[s].tobytes()
        if key not in seen:
            seen[key] = len(first)
            first.append(f)
        grp[f] = seen[key]
    first = np.array(first)
    m = len(first)
    lap(f"collapse: {(grp>=0).sum()} functions -> {m} distinct vectors")
    ln = uniq[first]
    take = np.repeat(
        ptr[first] - np.concatenate([[0], np.cumsum(ln)[:-1]]), ln
    ) + np.arange(ln.sum())
    feats, col = np.unique(h[take], return_inverse=True)
    tab = bsim_weights.load(bsim_profiles.get_profile(None).weights_path)
    idx = np.array([tab.idfweight[tab.lookup.get(int(x), 0)] for x in feats])
    rows, dim, val, _ = layered(
        np.concatenate([[0], np.cumsum(ln)]),
        col,
        tf[take],
        idx,
        np.array(tab.tfweight[:64]),
    )
    df = np.bincount(dim)
    rank = np.empty(len(df), np.int64)
    rank[np.argsort(df, kind="stable")] = np.arange(len(df))
    X = sparse.csr_matrix((val, (rows, rank[dim])), shape=(m, len(df)))
    X.sort_indices()
    # drop from the common end while the dropped part alone cannot reach T
    sq = X.data**2
    cum = np.cumsum(sq)
    row_end = cum[X.indptr[1:] - 1]
    suffix = np.repeat(row_end, np.diff(X.indptr)) - cum + sq
    keep = suffix >= (T - 1e-6) ** 2
    r = np.repeat(np.arange(m), np.diff(X.indptr))[keep]
    c = X.indices[keep]
    pdf = np.bincount(c, minlength=len(df))
    k2 = pdf[c] > 1
    P = sparse.csr_matrix(
        (np.ones(k2.sum(), np.int32), (r[k2], c[k2])), shape=(m, len(df))
    )
    cost = pdf.astype(float)
    row_cost = np.bincount(r[k2], cost[c[k2]], m)
    lap(
        f"matrix: {X.nnz} values, prefix keeps {P.nnz}, pair steps {np.sum(cost**2):.2e} (full {np.sum(df.astype(float)**2):.2e})"
    )
    G.update(P=P, PT=P.T.tocsr(), X=X)
    # blocks of similar cost
    cs = np.cumsum(row_cost + 50)
    cuts = np.searchsorted(cs, np.arange(1, 400) * cs[-1] / 400)
    cuts = np.unique(np.concatenate([[0], cuts, [m]]))
    with get_context("fork").Pool(PROCS) as p:
        res = p.map(work, list(zip(cuts[:-1], cuts[1:])), chunksize=1)
    i, j, s = (np.concatenate([x[q] for x in res]) for q in (1, 2, 3))
    lap(f"score: {sum(x[0] for x in res)} candidates -> {len(i)} distinct pairs >= {T}")
    size = np.bincount(grp[grp >= 0], minlength=m)
    edges = (size[i.astype(int)] * size[j.astype(int)]).sum() + (
        size * (size - 1) // 2
    ).sum()
    np.savez(dst, i=i, j=j, s=s, grp=grp, total=total, uniq=uniq, size=size)
    lap(f"save; function pairs before top_k: {edges:.0f}")
    print(f"TOTAL {time.time()-t0:.1f}s with {PROCS} processes")


if __name__ == "__main__":
    main(*sys.argv[1:])
