"""In-memory discovery for a large build, for the cosine algorithms.

`SimilarityService._discover` walks posting lists one target at a time. This
loads every vector once and scores blocks of targets with sparse matrices. The
scores are the same (weighted_table.compare), the work is not:

* identical vectors are one row, however many functions hold them;
* a pair scoring >= T shares a feature in the part of both vectors that is left
  after dropping common features until the dropped part cannot reach T, so only
  that part is used to find candidates.

`FileMatcher` uses the same rows for file pairs (bin_sim_service.build_bin_sim).

Self-check: `uv run python -I bsimvis/app/services/sparse_sim.py`.
"""

import hashlib
import math

import numpy as np
from scipy import sparse

from bsimvis.app.services import bsim_profiles, bsim_weights

BLOCK_STEPS = 5_000_000  # posting steps per block, bounds the candidate matrix
VERIFY_VALUES = 5_000_000  # vector values compared at once
FETCH = 1000


COSINES = ("weighted_cosine", "unweighted_cosine", "binary_cosine")


def applies(algo, min_score):
    return bsim_profiles.parse_algo(algo)[0] in COSINES and float(min_score) > 0


def weights_for(algo):
    """A weight table, or None (tf counts) / "binary" for the plain cosines."""
    base, profile = bsim_profiles.parse_algo(algo)
    if base != "weighted_cosine":
        return "binary" if base == "binary_cosine" else None
    return bsim_weights.load(bsim_profiles.get_profile(profile).weights_path)


def fetch_vectors(r, fids):
    """`(hashes, tfs)` arrays of each function's `:vec:tf`, in order."""
    for i in range(0, len(fids), FETCH):
        pipe = r.pipeline(transaction=False)
        for fid in fids[i : i + FETCH]:
            pipe.zrange(f"{fid}:vec:tf", 0, -1, withscores=True)
        for raw in pipe.execute():
            yield (
                np.fromiter((int(h, 16) for h, _ in raw), np.uint32, len(raw)),
                np.fromiter((tf for _, tf in raw), np.float64, len(raw)),
            )


class SparseIndex:
    """`fids[i]` has vector group `group[i]` (-1: no features) and `unique[i]` features."""

    def __init__(self, fids, vectors, table, min_score=None):
        """`table` is what `weights_for` returns. Without `min_score` only the
        vector rows `X` are built, not what `neighbours` needs."""
        self.min_score = min_score
        self.group = np.full(len(fids), -1, np.int64)
        self.unique = np.zeros(len(fids), np.int64)
        seen, hashes, tfs = {}, [], []
        for i, (h, tf) in enumerate(vectors):
            self.unique[i] = len(h)
            if not len(h):
                continue
            key = hashlib.blake2b(h.tobytes() + tf.tobytes(), digest_size=16).digest()
            gid = seen.get(key)
            if gid is None:
                gid = seen[key] = len(hashes)
                hashes.append(h)
                tfs.append(tf)
            self.group[i] = gid
        self.n = len(hashes)
        self._order = np.argsort(self.group, kind="stable")
        self._bounds = np.searchsorted(self.group[self._order], np.arange(self.n + 1))
        if self.n:
            self._matrices(hashes, tfs, table)

    def members(self, gid):
        """Positions of the functions holding one vector."""
        return self._order[self._bounds[gid] : self._bounds[gid + 1]]

    def _matrices(self, hashes, tfs, table):
        # One column per (feature, multiplicity k <= tf): the shared columns of two
        # vectors then sum to coeff(h, min(tf_a, tf_b))^2, the reference dot product.
        n = self.n
        lens = np.fromiter(map(len, hashes), np.int64, n)
        feats, col = np.unique(np.concatenate(hashes), return_inverse=True)
        tf = np.concatenate(tfs)
        hashes.clear()
        tfs.clear()
        if table is None or table == "binary":
            # plain cosine: one column per feature
            value = np.ones(len(tf)) if table == "binary" else tf
            tf = np.ones(len(tf), np.int64)
            weight, steps = value**2, np.ones(1)
        else:
            tf = np.clip(tf.astype(np.int64), 1, bsim_weights.TF_SIZE)
            idf = [table.idfweight[table.lookup.get(int(x), 0)] for x in feats]
            weight = np.array(idf)[col] ** 2
            steps = np.diff(np.concatenate([[0.0], np.square(table.tfweight[:64])]))
            if (steps < 0).any():
                raise ValueError("tf weights must not decrease")
        ends = np.cumsum(tf)
        layer = np.arange(ends[-1]) - np.repeat(ends - tf, tf)
        weight = np.repeat(weight, tf)
        weight *= steps[layer]
        # a feature takes as many columns as its largest multiplicity
        most = np.zeros(len(feats), np.int64)
        np.maximum.at(most, col, tf)
        layer += np.repeat((np.cumsum(most) - most)[col], tf)
        # columns ordered rare to common, so a row's tail is its common features
        freq = np.bincount(layer)
        rank = np.empty(len(freq), np.int32)
        rank[np.argsort(freq, kind="stable")] = np.arange(len(freq))
        dim = rank[layer]
        del layer, col, rank
        rows = np.repeat(np.repeat(np.arange(n, dtype=np.int32), lens), tf)
        norm = np.sqrt(np.bincount(rows, weight, n))
        starts = np.concatenate([[0], ends])[np.concatenate([[0], np.cumsum(lens)])]
        np.sqrt(weight, out=weight)
        weight /= norm[rows]
        del rows
        X = sparse.csr_matrix((weight, dim, starts), shape=(n, len(freq)))
        del weight, dim
        X.sort_indices()
        self.X = X
        if self.min_score is None:
            return

        # per row: values from each column to the end, dropped once below min_score
        floor = max(0.0, self.min_score - 1e-6) ** 2
        r, c = [], []
        cuts = np.flatnonzero(np.diff(X.indptr // VERIFY_VALUES)) + 1
        for lo, hi in zip([0, *cuts], [*cuts, n]):
            ptr = X.indptr[lo : hi + 1]
            at = slice(ptr[0], ptr[-1])
            size = np.diff(ptr)
            sq = X.data[at] ** 2
            cum = np.cumsum(sq)
            keep = np.repeat(cum[ptr[1:] - ptr[0] - 1], size) - cum + sq >= floor
            r.append(np.repeat(np.arange(lo, hi, dtype=np.int32), size)[keep])
            c.append(X.indices[at][keep])
        r, c = np.concatenate(r), np.concatenate(c)
        held = np.bincount(c, minlength=X.shape[1])
        multi = held[c] > 1
        r, c = r[multi], c[multi]
        P = sparse.csr_matrix((np.ones(len(r), np.int32), (r, c)), shape=X.shape)
        self.P, self.PT = P, P.T.tocsr()
        self._cost = np.bincount(r, held[c], n)

    def neighbours(self, gids):
        """Yield `(gid, [(other gid, score), ...])`, best score first, for each gid."""
        gids = np.asarray(gids, np.int64)
        if not len(gids):
            return
        block = (np.cumsum(self._cost[gids] + 50) // BLOCK_STEPS).astype(np.int64)
        for part in np.split(gids, np.flatnonzero(np.diff(block)) + 1):
            found = (self.P[part] @ self.PT).tocoo()
            other = found.col != part[found.row]
            row, b = found.row[other], found.col[other]
            near = {}
            size = np.diff(self.X.indptr).astype(np.int64)
            values = np.cumsum(size[part[row]] + size[b]) // VERIFY_VALUES
            cuts = np.flatnonzero(np.diff(values)) + 1
            for i, j in zip(np.split(row, cuts), np.split(b, cuts)):
                score = np.asarray(
                    self.X[part[i]].multiply(self.X[j]).sum(axis=1)
                ).ravel()
                ok = score >= self.min_score - 1e-12
                for a, o, v in zip(i[ok].tolist(), j[ok].tolist(), score[ok].tolist()):
                    near.setdefault(a, []).append((o, v))
            for a, gid in enumerate(part.tolist()):
                yield gid, sorted(near.get(a, ()), key=lambda x: (-x[1], x[0]))


def discover(index, targets, top_k):
    """Yield `(target, [(candidate, score), ...])` as positions in the index.

    `targets` is a boolean array. Each target takes its `top_k` best candidates.
    A pair is left out when the other function was a target before it in this run
    and kept all its candidates, so that one already returned the pair.
    """
    group = index.group
    sizes = np.diff(index._bounds)
    complete = np.zeros(index.n, bool)
    gids = np.unique(group[targets & (group >= 0)])
    for gid, near in index.neighbours(gids):
        own = index.members(gid).tolist()
        ranked = [(m, 1.0) for m in own[: top_k + 1]]
        for g, score in near:
            room = top_k + 1 - len(ranked)
            if room <= 0:
                break
            ranked += [(m, score) for m in index.members(g)[:room].tolist()]
        full = len(own) + sum(int(sizes[g]) for g, _ in near) - 1 <= top_k

        def returned(c, f):
            if not targets[c]:
                return False
            return complete[group[c]] or (full and group[c] == gid and c < f)

        for f in own:
            if targets[f]:
                picks = [x for x in ranked if x[0] != f][:top_k]
                yield f, [x for x in picks if not returned(x[0], f)]
        complete[gid] = full


class FileMatcher:
    """Greedy function matching between files, from one shared set of rows.

    `match` returns what `discover_edges(..., greedy=True)` returns: best score
    first, ties by (fid_a, fid_b). Scores are rounded to 12 digits first, so
    equal scores are real ties and not ordered by rounding noise.
    """

    BLOCK_ROWS = 1000

    def __init__(self, r, binary_fids, algo):
        self.files, fids = {}, []
        for md5, members in binary_fids.items():
            start = len(fids)
            fids += sorted(members)
            self.files[md5] = (start, len(fids))
        self.fids = fids
        self.index = SparseIndex(fids, fetch_vectors(r, fids), weights_for(algo))

    def _rows(self, md5, used):
        """Distinct vectors of a file's unused functions: `(X, [fids sorted])`."""
        start, end = self.files[md5]
        held = {}
        for fid, gid in zip(self.fids[start:end], self.index.group[start:end].tolist()):
            if gid >= 0 and fid not in used:
                held.setdefault(gid, []).append(fid)
        if not held:
            return None, []
        return self.index.X[list(held)], list(held.values())

    def match(self, md5_a, md5_b, used_a, used_b, min_score):
        A, left_a = self._rows(md5_a, used_a)
        B, left_b = self._rows(md5_b, used_b)
        if not left_a or not left_b:
            return []
        BT = B.T.tocsr()
        found = []
        for lo in range(0, A.shape[0], self.BLOCK_ROWS):
            S = (A[lo : lo + self.BLOCK_ROWS] @ BT).tocoo()
            score = np.round(S.data, 12)
            ok = (score >= min_score) & (score > 0)
            found.append((S.row[ok] + lo, S.col[ok], score[ok]))
        x, y, score = (np.concatenate(p) for p in zip(*found))
        order = np.argsort(-score, kind="stable")
        return _assign(x[order], y[order], score[order], left_a, left_b)


def _assign(xs, ys, scores, left_a, left_b):
    """Greedy one-to-one assignment over groups of identical vectors.

    `left_a[x]` / `left_b[y]` are the sorted functions a group still has. Groups
    of one score are settled together: each function of A, in id order, takes the
    lowest free function of B among its ties, as a function-level sort would.
    """
    out = []
    free = min(sum(map(len, left_a)), sum(map(len, left_b)))
    left_a = [m[::-1] for m in left_a]  # lowest id last, so taking it is a pop
    left_b = [m[::-1] for m in left_b]

    def settle(score, ties):
        partners = {}
        for x, y in ties:
            partners.setdefault(x, []).append(y)
        if len(partners) == 1 and len(ties) == 1:
            ((x, y),) = ties
            a, b = left_a[x], left_b[y]
            while a and b:
                out.append((a.pop(), b.pop(), score))
            return
        for fid, x in sorted((f, x) for x in partners for f in left_a[x]):
            ys_free = [y for y in partners[x] if left_b[y]]
            if ys_free:
                y = min(ys_free, key=lambda y: left_b[y][-1])
                left_a[x].remove(fid)
                out.append((fid, left_b[y].pop(), score))

    ties, current = [], None
    for lo in range(0, len(scores), 1 << 18):
        part = slice(lo, lo + (1 << 18))
        for x, y, s in zip(xs[part].tolist(), ys[part].tolist(), scores[part].tolist()):
            if s != current:
                if ties:
                    settle(current, ties)
                    ties = []
                    if len(out) == free:
                        return out
                current = s
            if left_a[x] and left_b[y]:
                ties.append((x, y))
    if ties:
        settle(current, ties)
    return out


def demo():
    """Against the reference formula, on random vectors with repeats and copies."""

    class Table:
        idfweight = [2.0 - i * 0.003 for i in range(512)]
        tfweight = [math.sqrt(1 + math.log(k)) for k in range(1, 65)]
        lookup = {h: h * 5 for h in range(1, 100)}
        coeff = bsim_weights.WeightTable.coeff
        stats = bsim_weights.WeightTable.stats

    table = Table()
    rng = np.random.default_rng(3)
    vecs = []
    for _ in range(220):
        if vecs and rng.random() < 0.7:
            v = dict(vecs[rng.integers(len(vecs))])
            for h in rng.integers(1, 120, rng.integers(0, 4)).tolist():
                v[h] = int(rng.choice([1, 2, 5, 70]))
        else:
            v = {int(h): int(rng.integers(1, 5)) for h in rng.integers(1, 120, 14)}
        vecs.append(v)

    def arrays(v):
        items = sorted(v.items(), key=lambda x: (x[1], x[0]))
        return np.array([h for h, _ in items], np.uint32), np.array(
            [float(t) for _, t in items]
        )

    def score(a, b):
        dot = sum(table.coeff(h, min(t, b[h])) ** 2 for h, t in a.items() if h in b)
        return dot / (table.stats(a)[0] * table.stats(b)[0])

    n = len(vecs)
    truth = {(i, j): score(vecs[i], vecs[j]) for i in range(n) for j in range(n)}
    some = rng.random(n) < 0.4
    for floor in (0.3, 0.7, 0.9):
        index = SparseIndex(range(n), map(arrays, vecs), table, floor)
        assert index.n < n
        for targets in (np.ones(n, bool), some):
            want = {
                (max(i, j), min(i, j))
                for (i, j), s in truth.items()
                if i != j and targets[i] and s >= floor
            }
            rows = [(f, c, s) for f, cs in discover(index, targets, n) for c, s in cs]
            pairs = [(max(f, c), min(f, c)) for f, c, _ in rows]
            assert len(pairs) == len(set(pairs)), "a pair was returned twice"
            assert set(pairs) == want, (floor, len(pairs), len(want))
            assert all(abs(truth[f, c] - s) < 1e-9 for f, c, s in rows)
        # with a cap, every target still gets its top_k best scores
        kept = {}
        for f, cs in discover(index, np.ones(n, bool), 5):
            for c, s in cs:
                kept.setdefault(f, {})[c] = s
                kept.setdefault(c, {})[f] = s
        for f in range(n):
            best = sorted(
                (truth[f, c] for c in range(n) if c != f and truth[f, c] >= floor),
                reverse=True,
            )[:5]
            have = sorted(kept.get(f, {}).values(), reverse=True)[: len(best)]
            assert np.allclose(best, have), f
    # file pairs, against the reference loop and greedy_match, for each cosine
    from bsimvis.app.services import bin_sim_service
    from bsimvis.app.services.bin_sim_tags import greedy_match

    named = {
        f"f{i:03d}": {f"{h:x}": float(t) for h, t in v.items()}
        for i, v in enumerate(vecs)
    }
    files = {"a": set(list(named)[::2]), "b": set(list(named)[1::2])}

    class Rows:
        def pipeline(self, transaction=False):
            self.out = []
            return self

        def zrange(self, key, *_, **__):
            v = named[key.removesuffix(":vec:tf")]
            self.out.append(sorted(v.items(), key=lambda x: (x[1], x[0])))

        def execute(self):
            return self.out

    for algo in COSINES:
        matcher = FileMatcher(Rows(), files, algo)
        for floor, used in ((0.2, set()), (0.6, set(list(named)[:40]))):
            edges = bin_sim_service._discover_edges_py(
                named, files["a"] - used, files["b"] - used, algo, 0.01
            )
            edges = [(a, b, round(s, 12)) for a, b, s in edges]
            want = greedy_match([e for e in edges if e[2] >= floor])[0]
            assert matcher.match("a", "b", used, used, floor) == want, (algo, floor)
    empty = SparseIndex([0], [arrays({})], table, 0.9)
    assert list(discover(empty, np.ones(1, bool), 5)) == []
    print("sparse_sim demo OK")


if __name__ == "__main__":
    demo()
