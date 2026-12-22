import time
import json
import logging
from bsimvis.app.services import sparse_sim
from bsimvis.app.services.redis_client import get_redis
from bsimvis.app.services import lineage_service
from bsimvis.app.services.collection_config import compact_storage_enabled
from bsimvis.app.services.bin_sim_tags import (
    greedy_match,
    AxisSplit,
    code_library_split,
    score_pair,
    merge_tag_fields,
    load_tag_meta,
    read_tags_rev,
    split_is_current,
)


def stored_unweighted_match():
    """Weighting the build writes into stored pair scores.

    `similarity.unweighted_match = true` makes a stored file score read as
    feature-weighted match coverage (every accepted match counts 1.0) instead
    of a similarity mean -- the same switch the runtime greedy view offers per
    request, applied to what the builders persist. Scores computed under the
    two settings are not comparable, so every doc records the one that produced
    it and every later reader (the resplit, the UI) follows the doc, not the
    config as it stands today.
    """
    from bsimvis.app.services.config_service import config_service

    return bool(config_service.get("similarity.unweighted_match", False))


def stored_discovery():
    """Discovery settings the builders apply on top of stored function edges.

    Stored function-sim docs only carry the pairs BSim proposed above
    `similarity.min_score` (0.9 by default), so two related-but-rewritten
    functions leave no edge and the file score never sees them. With
    `similarity.discovery = true` the builders re-match whatever the stored edges
    could not place, straight from the tf vectors the collection already holds.

    Returns `(min_score, max_df)` when enabled and None when off, so the caller
    reads one value and the config is parsed in one place.
    """
    from bsimvis.app.services.config_service import config_service

    if not bool(config_service.get("similarity.discovery", False)):
        return None
    max_df = float(config_service.get("similarity.discovery_max_df", 1.0))
    return discovery_floor(), max(0.0, min(1.0, max_df))


def discovery_floor():
    """Lowest score any discovery may reach: `similarity.discovery_min_score`.

    Also the floor of live function discovery (`/api/similarity/discover`),
    whether or not `similarity.discovery` is on.
    """
    from bsimvis.app.services.config_service import config_service

    min_score = float(config_service.get("similarity.discovery_min_score", 0.5))
    return max(0.0, min(1.0, min_score))


def load_vectors(r, fids):
    """Fetch `{fid}:vec:tf` for many functions in one round-trip."""
    fids = sorted(fids)
    pipe = r.pipeline(transaction=False)
    for fid in fids:
        pipe.zrange(f"{fid}:vec:tf", 0, -1, withscores=True)
    vectors = {}
    for fid, raw in zip(fids, pipe.execute()):
        if raw:
            vectors[fid] = {
                (h.decode() if isinstance(h, bytes) else h): float(value)
                for h, value in raw
            }
    return vectors


def _hub_order(pairs):
    """Pairs grouped around the binary with the most remaining pairs, so a
    batch binary stays cached while its partners stream past it."""
    from collections import defaultdict

    by_md5 = defaultdict(list)
    for p in pairs:
        by_md5[p[0]].append(p)
        by_md5[p[1]].append(p)
    done, out = set(), []
    for hub in sorted(by_md5, key=lambda m: (-len(by_md5[m]), m)):
        for p in by_md5[hub]:
            if p not in done:
                done.add(p)
                out.append(p)
    return out


class _FuncCache:
    """Function data of whole binaries, LRU-bounded by function count.

    Keeps only what scoring reads: tf vectors, `bsim_features_count` and the
    merged tags. A binary is fetched again if it was evicted, so results are
    exact whatever the budget.
    """

    FETCH_BATCH = 5000

    def __init__(self, r, binary_fids, with_vectors, budget=40000):
        from collections import OrderedDict

        self.r, self.binary_fids, self.with_vectors = r, binary_fids, with_vectors
        self.budget, self.size, self.loads = budget, 0, 0
        self.lru = OrderedDict()

    def get(self, md5):
        hit = self.lru.get(md5)
        if hit is not None:
            self.lru.move_to_end(md5)
            return hit
        data = self._load(sorted(self.binary_fids[md5]))
        self.loads += 1
        self.lru[md5] = data
        self.size += len(self.binary_fids[md5])
        # ponytail: never evict the two binaries of the current pair
        while self.size > self.budget and len(self.lru) > 2:
            old, _ = self.lru.popitem(last=False)
            self.size -= len(self.binary_fids[old])
        return data

    def _load(self, fids):
        vectors, feats, tags = {}, {}, {}
        for i in range(0, len(fids), self.FETCH_BATCH):
            part = fids[i : i + self.FETCH_BATCH]
            if self.with_vectors:
                vectors.update(load_vectors(self.r, part))
            pipe = self.r.pipeline(transaction=False)
            for fid in part:
                pipe.get(f"{fid}:meta")
            for fid, res in zip(part, pipe.execute()):
                if not res:
                    continue
                m = json.loads(res) if not isinstance(res, dict) else res
                if isinstance(m, str):
                    try:
                        m = json.loads(m)
                    except ValueError:
                        pass
                if not isinstance(m, dict):
                    continue
                if "bsim_features_count" in m:
                    feats[fid] = m["bsim_features_count"]
                t = merge_tag_fields(m)
                if t:
                    tags[fid] = t
        return vectors, feats, tags


def _discover_edges_py(
    vectors, fids_a, fids_b, algo, min_score, skip_pairs=(), max_df=1.0
):
    """Score every A/B function pair that shares a feature, from tf vectors.

    Same three formulas the comparison view uses, so a discovered score means
    what a stored one means and the two can be greedy-matched in one pass.

    Driven off a posting list over B's feature hashes rather than the dense
    |A|x|B| sweep the runtime view used: the work then scales with the features
    two functions actually share. A pair sharing no feature is never visited
    and would have scored 0 in the dense sweep, so the result is unchanged.

    `max_df` drops features carried by more than that share of B's functions.
    At 1.0 -- the default -- nothing is dropped and the output is exact.
    """
    fids_a = [fid for fid in sorted(fids_a) if vectors.get(fid)]
    fids_b = [fid for fid in sorted(fids_b) if vectors.get(fid)]
    if not fids_a or not fids_b:
        return []

    postings = {}
    for fid in fids_b:
        for h in vectors[fid]:
            postings.setdefault(h, []).append(fid)
    cap = len(fids_b) if max_df >= 1.0 else max(1, int(len(fids_b) * max_df))

    is_jaccard = algo == "jaccard"
    is_binary = algo == "binary_cosine"
    is_weighted = algo == "weighted_cosine" or algo.startswith("weighted_cosine:")
    if is_weighted:
        from bsimvis.app.services import bsim_profiles, bsim_weights

        _, profile_name = bsim_profiles.parse_algo(algo)
        weighted_table = bsim_weights.load(
            bsim_profiles.get_profile(profile_name).weights_path
        )
        weighted_stats = {
            fid: weighted_table.stats(vectors[fid]) for fid in fids_a + fids_b
        }
    if is_jaccard:
        totals = {fid: sum(vectors[fid].values()) for fid in fids_a + fids_b}
    elif not is_binary and not is_weighted:
        norms = {
            fid: sum(value * value for value in vectors[fid].values()) ** 0.5
            for fid in fids_a + fids_b
        }

    edges = []
    for fid_a in fids_a:
        vec_a = vectors[fid_a]
        shared_by_b = {}
        for h, value_a in vec_a.items():
            plist = postings.get(h)
            if not plist or len(plist) > cap:
                continue
            for fid_b in plist:
                if is_binary:
                    add = 1.0
                else:
                    value_b = vectors[fid_b][h]
                    add = min(value_a, value_b) if is_jaccard else value_a * value_b
                shared_by_b[fid_b] = shared_by_b.get(fid_b, 0.0) + add
        for fid_b, shared in shared_by_b.items():
            if skip_pairs and frozenset((fid_a, fid_b)) in skip_pairs:
                continue
            if is_jaccard:
                denominator = totals[fid_a] + totals[fid_b] - shared
            elif is_binary:
                denominator = (len(vec_a) * len(vectors[fid_b])) ** 0.5
            elif is_weighted:
                score = weighted_table.compare(
                    vec_a, vectors[fid_b], weighted_stats[fid_a], weighted_stats[fid_b]
                )[0]
                if score >= min_score and score > 0:
                    edges.append((fid_a, fid_b, score))
                continue
            else:
                denominator = norms[fid_a] * norms[fid_b]
            if denominator <= 0:
                continue
            score = shared / denominator
            if score >= min_score and score > 0:
                edges.append((fid_a, fid_b, score))
    return edges


_BLOCK_ROWS = 1000


def discover_edges(
    vectors, fids_a, fids_b, algo, min_score, skip_pairs=(), max_df=1.0, greedy=False
):
    """Sparse-matmul discovery; same contract and output as `_discover_edges_py`.

    Falls back to the pure-Python loop when numpy/scipy are missing or tf values
    are not positive integers (the layer identity below needs integers).

    `greedy=True` returns only what `greedy_match` would accept from the result.
    Exact for a caller that discovers over the functions its stored edges left
    unmatched and then greedy-matches stored + discovered: the two edge sets
    share no function, so the combined assignment is the union of both. Keeps
    the candidates in numpy instead of a tuple list -- one 15k x 15k DEX pair
    had 120M of them (13.5 GB) and OOM-killed the worker.
    """
    try:
        return _discover_edges_sparse(
            vectors, fids_a, fids_b, algo, min_score, skip_pairs, max_df, greedy
        )
    except (ImportError, _NotSparsable):
        edges = _discover_edges_py(
            vectors, fids_a, fids_b, algo, min_score, skip_pairs, max_df
        )
        if not greedy:
            return edges
        from bsimvis.app.services.bin_sim_tags import greedy_match

        return greedy_match(edges)[0]


def _greedy_arrays(fids_a, fids_b, rows, cols, scores, skip_pairs):
    """`greedy_match` over candidates held as arrays; same order, same result.

    fids_a and fids_b are sorted, so (row, col) index order is greedy_match's
    (fid_a, fid_b) tie-break.
    """
    import numpy as np

    order = np.lexsort((cols, rows, -scores))
    used_a = bytearray(len(fids_a))
    used_b = bytearray(len(fids_b))
    left = min(len(fids_a), len(fids_b))
    accepted = []
    for start in range(0, len(order), 1 << 20):
        o = order[start : start + (1 << 20)]
        for x, y, sc in zip(rows[o].tolist(), cols[o].tolist(), scores[o].tolist()):
            if used_a[x] or used_b[y]:
                continue
            fa, fb = fids_a[x], fids_b[y]
            if skip_pairs and frozenset((fa, fb)) in skip_pairs:
                continue
            used_a[x] = used_b[y] = 1
            accepted.append((fa, fb, sc))
            left -= 1
            if not left:
                return accepted
    return accepted


class _NotSparsable(Exception):
    pass


def _discover_edges_sparse(
    vectors, fids_a, fids_b, algo, min_score, skip_pairs, max_df, greedy=False
):
    import numpy as np
    from scipy import sparse

    fids_a = [fid for fid in sorted(fids_a) if vectors.get(fid)]
    fids_b = [fid for fid in sorted(fids_b) if vectors.get(fid)]
    if not fids_a or not fids_b:
        return []

    is_jaccard = algo == "jaccard"
    is_binary = algo == "binary_cosine"
    is_weighted = algo == "weighted_cosine" or algo.startswith("weighted_cosine:")
    layered = is_jaccard or is_weighted

    col = {}

    def build(fids):
        rows, cols, vals = [], [], []
        for i, fid in enumerate(fids):
            for h, x in vectors[fid].items():
                if layered and (x < 1 or x != int(x)):
                    raise _NotSparsable
                rows.append(i)
                cols.append(col.setdefault(h, len(col)))
                vals.append(x)
        return rows, cols, vals

    ra, ca, va = build(fids_a)
    rb, cb, vb = build(fids_b)
    shape = len(col)
    A = sparse.csr_matrix((va, (ra, ca)), shape=(len(fids_a), shape), dtype=np.float64)
    B = sparse.csr_matrix((vb, (rb, cb)), shape=(len(fids_b), shape), dtype=np.float64)

    def rows(M):
        return np.asarray(M.sum(axis=1)).ravel()

    def ones(M):
        M = M.copy()
        M.data[:] = 1.0
        return M

    if is_weighted:
        from bsimvis.app.services import bsim_profiles, bsim_weights

        _, profile_name = bsim_profiles.parse_algo(algo)
        table = bsim_weights.load(bsim_profiles.get_profile(profile_name).weights_path)
        len_a = np.array([table.stats(vectors[f])[0] for f in fids_a])
        len_b = np.array([table.stats(vectors[f])[0] for f in fids_b])
        hashes = [None] * shape
        for h, i in col.items():
            hashes[i] = h
        coeff_sq = {}

        def layer_weights(cols, k):
            # squared-coeff increment (k-1 -> k) for each column of this layer
            out = np.empty(len(cols))
            for j, c in enumerate(cols):
                key = (c, k)
                if key not in coeff_sq:
                    c1 = table.coeff(hashes[c], k)
                    c0 = table.coeff(hashes[c], k - 1) if k > 1 else 0.0
                    coeff_sq[key] = c1 * c1 - c0 * c0
                out[j] = coeff_sq[key]
            return out

    if is_jaccard:
        tot_a, tot_b = rows(A), rows(B)
    elif is_binary:
        A, B = ones(A), ones(B)
        norm_a, norm_b = rows(A), rows(B)
    elif not is_weighted:
        norm_a = np.sqrt(rows(A.multiply(A)))
        norm_b = np.sqrt(rows(B.multiply(B)))

    # norms above use the full vectors, as the Python loop does
    if max_df < 1.0:
        cap = max(1, int(len(fids_b) * max_df))
        df = np.bincount(B.indices, minlength=shape)
        B = (B @ sparse.diags((df <= cap).astype(np.float64))).tocsr()
        B.eliminate_zeros()

    top = int(min(A.max(), B.max())) if layered else 0
    b_layers = []
    if layered:
        Bk = B.copy()
        for k in range(1, top + 1):
            Bk.data[Bk.data < k] = 0
            Bk.eliminate_zeros()
            b_layers.append(ones(Bk).T.tocsr())

    edges = []
    found = []
    for start in range(0, len(fids_a), _BLOCK_ROWS):
        end = min(start + _BLOCK_ROWS, len(fids_a))
        Ablk = A[start:end]
        if layered:
            # sum_h f(min(a,b)) = sum_k [a>=k][b>=k] * (f(k) - f(k-1)), so each
            # layer is one sparse product; all layers are summed in one COO->CSR
            # (adding CSR layers one by one is quadratic in the accumulator).
            parts = []
            Ak = Ablk.copy()
            for k in range(1, top + 1):
                Ak.data[Ak.data < k] = 0
                Ak.eliminate_zeros()
                L = ones(Ak)
                if is_weighted:
                    L.data = layer_weights(L.indices, k)
                part = (L @ b_layers[k - 1]).tocoo()
                parts.append((part.row, part.col, part.data))
            if not parts:
                continue
            cat = [np.concatenate([p[i] for p in parts]) for i in range(3)]
            S = sparse.coo_matrix(
                (cat[2], (cat[0], cat[1])), shape=(end - start, len(fids_b))
            ).tocsr()
        else:
            S = (Ablk @ B.T).tocsr()
        S = S.tocoo()
        i, j, shared = S.row + start, S.col, S.data
        if is_jaccard:
            denom = tot_a[i] + tot_b[j] - shared
        elif is_weighted:
            denom = len_a[i] * len_b[j]
        elif is_binary:
            denom = np.sqrt(norm_a[i] * norm_b[j])
        else:
            denom = norm_a[i] * norm_b[j]
        ok = denom > 0
        score = np.divide(shared, denom, out=np.zeros_like(shared), where=ok)
        if is_weighted:
            score = np.minimum(score, 1.0)
        keep = ok & (score >= min_score) & (score > 0)
        if greedy:
            found.append(
                (i[keep].astype(np.int32), j[keep].astype(np.int32), score[keep])
            )
            continue
        for x, y, sc in zip(i[keep], j[keep], score[keep]):
            fa, fb = fids_a[x], fids_b[y]
            if skip_pairs and frozenset((fa, fb)) in skip_pairs:
                continue
            edges.append((fa, fb, float(sc)))
    if greedy:
        if not found:
            return []
        rows, cols, scores = (np.concatenate([f[k] for f in found]) for k in range(3))
        del found
        return _greedy_arrays(fids_a, fids_b, rows, cols, scores, skip_pairs)
    return edges


BIN_SIM_TAG_FIELDS = (
    "md5_a",
    "md5_b",
    "algo",
    "file_name_a",
    "file_tags_a",
    "file_user_tags_a",
    "architecture_a",
    "file_name_b",
    "file_tags_b",
    "file_user_tags_b",
    "architecture_b",
)

BIN_SIM_NUM_FIELDS = (
    "score",
    "score_code",
    "score_library",
    "score_content",
    "coverage_a",
    "coverage_b",
    "shared_clusters",
    "computed_at",
    "functions_count_a",
    "functions_count_b",
)


def _zadd_score_split(pipe, base, algo, sid, scores):
    """Write a pair's sort ZSETs. `base` is `{collection}:bin_sim` or
    `global:pool:{id}:bin_sim` -- the two builders and the resplit path share it
    so a new score type is added in one place.

    `score_library` is None when the pair carries no library mass at all --
    absence, not a zero score -- so it is removed rather than stored as 0,
    keeping "sort by Library" a list of pairs that actually have one.
    """
    pipe.zadd(f"{base}:score:{algo}", {sid: scores["score"]})
    pipe.zadd(f"{base}:score_code:{algo}", {sid: scores["score_code"]})
    if scores.get("score_library") is not None:
        pipe.zadd(f"{base}:score_library:{algo}", {sid: scores["score_library"]})
    else:
        pipe.zrem(f"{base}:score_library:{algo}", sid)
    if scores.get("score_content") is not None:
        pipe.zadd(f"{base}:score_content:{algo}", {sid: scores["score_content"]})
    else:
        pipe.zrem(f"{base}:score_content:{algo}", sid)


CLEAR_CHUNK = 200  # bin_sim docs read per round trip when clearing


def _decode_doc(raw):
    if not raw:
        return {}
    value = json.loads(raw) if not isinstance(raw, dict) else raw
    return json.loads(value) if isinstance(value, str) else value


def strip_unique(doc):
    """Compact doc (`compact_storage`): `unique_to_a/b` are the file's functions minus the
    matched ones, so they are not stored; `fill_unique` rebuilds them on read."""
    diff = doc.get("diff")
    if (
        isinstance(diff, dict)
        and "unique_to_a" in diff
        and not doc.get("is_container_pair")
    ):
        diff.pop("unique_to_a", None)
        diff.pop("unique_to_b", None)
        doc["unique_derived"] = True
    return doc


def fill_unique(r, collection, doc):
    """Inverse of `strip_unique`: the rows `score_pair` leaves over (`sorted(all - assigned)`,
    weight `bsim_features_count`, 1.0 when it is not above 0). Docs that still hold
    their rows pass through unchanged."""
    diff = doc.get("diff") if isinstance(doc, dict) else None
    if not doc.get("unique_derived") or not isinstance(diff, dict):
        return doc
    if "unique_to_a" in diff:
        return doc
    for side, key in (("a", "func_a"), ("b", "func_b")):
        coll = doc.get(f"coll_{side}") or collection
        raw_ids = r.smembers(f"{coll}:idx:file:functions:{doc[f'md5_{side}']}")
        allf = {
            (x.decode() if isinstance(x, bytes) else str(x)).replace(":meta", "")
            for x in raw_ids
        }
        rest = sorted(allf - {m[key] for m in diff.get("matched") or []})
        pipe = r.pipeline(transaction=False)
        for fid in rest:
            pipe.get(f"{fid}:meta")
        rows = []
        for fid, res in zip(rest, pipe.execute()):
            m = {}
            if res:
                m = json.loads(res.decode() if isinstance(res, bytes) else res)
                if isinstance(m, str):
                    m = json.loads(m)
            w = float(m.get("bsim_features_count", 1.0)) if isinstance(m, dict) else 1.0
            rows.append({"func_id": fid, "avg_features": w if w > 0 else 1.0})
        diff[f"unique_to_{side}"] = rows
    doc.pop("unique_derived", None)  # a filled doc looks like a legacy one
    return doc


def _matches_algo(doc, algo):
    return doc.get("algo", "unweighted_cosine") == algo


def bin_sim_rev_key(collection):
    return f"{collection}:bin_sim_rev"


def read_bin_sim_rev(r, collection):
    """Generation counter of a collection's bin_sim pair docs.

    Bumped by every pair-doc rewrite. /api/diff memoizes the hydrated doc and
    used to revalidate it against `tags_rev` alone -- which a rebuild never
    touches -- so after a bin-sim rebuild it kept serving the previous split
    while every other reader (`call_graph?retain=`, the container rollup, which
    all go through `load_pair`) already saw the new one.
    """
    try:
        raw = r.get(bin_sim_rev_key(collection))
    except Exception:
        return 0
    try:
        return int(raw.decode() if isinstance(raw, bytes) else raw)
    except (AttributeError, TypeError, ValueError):
        return 0


def _index_bin_sim_pair(pipe, collection, sid, doc, file_meta_a=None, file_meta_b=None):
    """Write secondary indexes for a bin_sim pair doc."""
    # Every pair-doc write in the codebase passes through here, so this is the
    # one place the generation above can be moved from. See read_bin_sim_rev.
    pipe.incr(bin_sim_rev_key(collection))

    def tag_index(field, value):
        if value is None:
            return
        values = value if isinstance(value, list) else [value]
        for v in values:
            if v is None or v == "":
                continue
            bucket_key = f"{collection}:idx:bin_sim:{field}:{str(v).lower()}"
            pipe.sadd(bucket_key, sid)
            registry_key = f"{collection}:reg:bin_sim:{field}"
            pipe.sadd(registry_key, bucket_key)

    def num_index(field, value):
        if value is None:
            return
        try:
            pipe.zadd(f"{collection}:idx:bin_sim:{field}", {sid: float(value)})
        except (ValueError, TypeError):
            pass

    # Tag indexes from doc
    tag_index("md5_a", doc.get("md5_a"))
    tag_index("md5_b", doc.get("md5_b"))
    tag_index("algo", doc.get("algo"))

    # Denormalized file metadata
    if file_meta_a:
        tag_index("file_name_a", file_meta_a.get("file_name"))
        tag_index("file_tags_a", file_meta_a.get("tags"))
        tag_index("file_user_tags_a", file_meta_a.get("user_tags"))
        tag_index("architecture_a", file_meta_a.get("language_id"))
    if file_meta_b:
        tag_index("file_name_b", file_meta_b.get("file_name"))
        tag_index("file_tags_b", file_meta_b.get("tags"))
        tag_index("file_user_tags_b", file_meta_b.get("user_tags"))
        tag_index("architecture_b", file_meta_b.get("language_id"))

    # Numeric indexes
    for field in BIN_SIM_NUM_FIELDS:
        num_index(field, doc.get(field))

    pipe.sadd(f"{collection}:all_bin_sims", sid)


def _unindex_bin_sim_pair(
    pipe, collection, sid, doc, file_meta_a=None, file_meta_b=None
):
    """Remove secondary indexes for a bin_sim pair doc."""

    def tag_unindex(field, value):
        if value is None:
            return
        values = value if isinstance(value, list) else [value]
        for v in values:
            if v is None or v == "":
                continue
            bucket_key = f"{collection}:idx:bin_sim:{field}:{str(v).lower()}"
            pipe.srem(bucket_key, sid)

    tag_unindex("md5_a", doc.get("md5_a"))
    tag_unindex("md5_b", doc.get("md5_b"))
    tag_unindex("algo", doc.get("algo"))
    if file_meta_a:
        tag_unindex("file_name_a", file_meta_a.get("file_name"))
        tag_unindex("file_tags_a", file_meta_a.get("tags"))
        tag_unindex("file_user_tags_a", file_meta_a.get("user_tags"))
        tag_unindex("architecture_a", file_meta_a.get("language_id"))
    if file_meta_b:
        tag_unindex("file_name_b", file_meta_b.get("file_name"))
        tag_unindex("file_tags_b", file_meta_b.get("tags"))
        tag_unindex("file_user_tags_b", file_meta_b.get("user_tags"))
        tag_unindex("architecture_b", file_meta_b.get("language_id"))

    for num_field in BIN_SIM_NUM_FIELDS:
        pipe.zrem(f"{collection}:idx:bin_sim:{num_field}", sid)

    pipe.srem(f"{collection}:all_bin_sims", sid)


def _origin_coll(collection):
    """Pool bin_sim keys are qualified by the origin collection name.

    A request carrying `pool` reaches the route with `collection` already
    rewritten to `global:pool:{id}:col:{name}` (app/__init__.py
    normalize_pool_params), so every pair lookup has to map it back or it
    builds `...:involves:global:pool:{id}:col:{name}:{md5}` and finds nothing.
    """
    return collection.split(":col:")[-1] if collection else collection


RESPLIT_SLICE_SIZE = 5000


class BinSimService:
    def __init__(self, r=None):
        self.r = r or get_redis()

    def find_pair_sid(
        self,
        collection,
        md5_a,
        md5_b,
        coll_b=None,
        pool_id=None,
        algo="unweighted_cosine",
    ):
        """Resolve one stored pair without hydrating its function rows."""
        coll_b = coll_b or collection
        if pool_id:
            coll_a, coll_b = _origin_coll(collection), _origin_coll(coll_b)
            pipe = self.r.pipeline(transaction=False)
            pipe.smembers(f"global:pool:{pool_id}:bin_sim:involves:{coll_a}:{md5_a}")
            pipe.smembers(f"global:pool:{pool_id}:bin_sim:involves:{coll_b}:{md5_b}")
            res_a, res_b = pipe.execute()
            a = {x.decode() if isinstance(x, bytes) else x for x in (res_a or set())}
            b = {x.decode() if isinstance(x, bytes) else x for x in (res_b or set())}
            return next(
                (sid for sid in a & b if f":bin_sim:{algo}:" in sid),
                None,
            )
        md5_a, md5_b = sorted((md5_a, md5_b))
        return f"{collection}:bin_sim:{algo}:{md5_a}::{md5_b}"

    def load_pair(
        self,
        collection,
        md5_a,
        md5_b,
        coll_b=None,
        pool_id=None,
        algo="unweighted_cosine",
    ):
        sid = self.find_pair_sid(collection, md5_a, md5_b, coll_b, pool_id, algo)
        raw = self.r.get(sid) if sid else None
        if not raw:
            return sid, None
        pair = json.loads(raw) if not isinstance(raw, dict) else raw
        if isinstance(pair, str):
            pair = json.loads(pair)
        return sid, fill_unique(self.r, collection, pair)

    def unique_functions_for_pair(
        self,
        collection,
        file_md5,
        reference_md5,
        reference_collection=None,
        pool_id=None,
        algo="unweighted_cosine",
    ):
        """Return the stored unique side for file_md5 in one exact pair."""
        reference_collection = reference_collection or collection
        sid, pair = self.load_pair(
            collection, file_md5, reference_md5, reference_collection, pool_id, algo
        )
        if not pair:
            return sid, None, None
        if pair.get("is_container_pair"):
            return sid, pair, None
        asked = (_origin_coll(collection), file_md5)
        stored_a = (pair.get("coll_a") or asked[0], pair.get("md5_a"))
        table = "unique_to_a" if stored_a == asked else "unique_to_b"
        return (
            sid,
            pair,
            {
                row.get("func_id")
                for row in (pair.get("diff") or {}).get(table, [])
                if row.get("func_id")
            },
        )

    def max_file_entrypoint(self, collection, md5):
        """Read the highest address from the file's function-ID index."""
        maximum = None
        for raw in self.r.smembers(f"{collection}:idx:file:functions:{md5}") or ():
            fid = raw.decode() if isinstance(raw, bytes) else raw
            try:
                address = int(fid.rsplit(":", 1)[-1], 16)
            except (AttributeError, ValueError):
                continue
            maximum = address if maximum is None else max(maximum, address)
        return maximum

    def on_demand_pair_sid(
        self, collection, md5_a, md5_b, algo, coll_b=None, pool_id=None
    ):
        if not pool_id:
            md5_a, md5_b = sorted((md5_a, md5_b))
            return f"{collection}:bin_sim:{algo}:{md5_a}::{md5_b}"
        endpoints = sorted(
            (
                (_origin_coll(collection), md5_a),
                (_origin_coll(coll_b or collection), md5_b),
            )
        )
        return (
            f"global:pool:{pool_id}:bin_sim:{algo}:"
            f"{endpoints[0][0]}:{endpoints[0][1]}::{endpoints[1][0]}:{endpoints[1][1]}"
        )

    def stored_sim_edges(
        self,
        collection,
        md5_a,
        md5_b,
        algo,
        coll_b=None,
        pool_id=None,
        min_score=0.0,
        fid_sets=None,
        vectors=None,
    ):
        """Edges of one pair from stored function-sim docs, plus discovery.

        -> `(edges, fids_a, fids_b)`, edges oriented a->b. `fid_sets`
        (`{(coll, md5): fids}`) and `vectors` let a caller reading many pairs
        load each file once.
        """
        coll_a = _origin_coll(collection) if pool_id else collection
        coll_b = _origin_coll(coll_b or collection) if pool_id else collection
        if not pool_id and md5_a > md5_b:
            md5_a, md5_b = md5_b, md5_a

        def file_fids(coll, md5):
            if fid_sets is not None and (coll, md5) in fid_sets:
                return fid_sets[(coll, md5)]
            return {
                (fid.decode() if isinstance(fid, bytes) else str(fid)).removesuffix(
                    ":meta"
                )
                for fid in self.r.smembers(f"{coll}:idx:file:functions:{md5}")
            }

        fids_a, fids_b = file_fids(coll_a, md5_a), file_fids(coll_b, md5_b)
        sim_prefix = (
            f"global:pool:{pool_id}:sim:involves:file:"
            if pool_id
            else f"{collection}:sim:involves:file:"
        )
        involves_a = (
            f"{sim_prefix}{coll_a}:{md5_a}" if pool_id else f"{sim_prefix}{md5_a}"
        )
        involves_b = (
            f"{sim_prefix}{coll_b}:{md5_b}" if pool_id else f"{sim_prefix}{md5_b}"
        )
        sim_keys = list(self.r.sinter(involves_a, involves_b))
        if pool_id:
            pipe = self.r.pipeline(transaction=False)
            for key in sim_keys:
                pipe.get(key)
            sim_docs = (_decode_doc(raw) for raw in pipe.execute())
        else:
            from bsimvis.app.services.sim_edges import edge_docs

            sim_docs = (d or {} for d in edge_docs(self.r, collection, sim_keys))

        edges = []
        seen_pairs = set()
        for doc in sim_docs:
            fid1, fid2 = doc.get("id1"), doc.get("id2")
            score = float(doc.get("score", 0.0))
            if not _matches_algo(doc, algo):
                continue
            if pool_id:
                endpoint_a = (doc.get("coll_1"), doc.get("md5_1"))
                endpoint_b = (doc.get("coll_2"), doc.get("md5_2"))
                if endpoint_a == (coll_a, md5_a) and endpoint_b == (coll_b, md5_b):
                    edge = (fid1, fid2, score)
                elif endpoint_b == (coll_a, md5_a) and endpoint_a == (coll_b, md5_b):
                    edge = (fid2, fid1, score)
                else:
                    continue
            elif fid1 in fids_a and fid2 in fids_b:
                edge = (fid1, fid2, score)
            elif fid1 in fids_b and fid2 in fids_a:
                edge = (fid2, fid1, score)
            else:
                continue
            seen_pairs.add(frozenset(edge[:2]))
            if score >= min_score:
                edges.append(edge)

        # Discovery over everything the stored docs did not already cover, so
        # the runtime view still answers "what else looks alike" and not only
        # "what did BSim propose above similarity.min_score".
        edges.extend(
            discover_edges(
                (
                    vectors
                    if vectors is not None
                    else load_vectors(self.r, fids_a | fids_b)
                ),
                fids_a,
                fids_b,
                algo,
                min_score,
                skip_pairs=seen_pairs,
            )
        )
        return edges, fids_a, fids_b

    def cached_pair_from_stored_sims(
        self,
        collection,
        md5_a,
        md5_b,
        algo,
        coll_b=None,
        pool_id=None,
        min_score=0.0,
        unweighted=None,
    ):
        """Build one transient file diff from stored function-sim docs."""
        if unweighted is None:
            unweighted = stored_unweighted_match()
        coll_a = _origin_coll(collection) if pool_id else collection
        coll_b = _origin_coll(coll_b or collection) if pool_id else collection
        if not pool_id and md5_a > md5_b:
            md5_a, md5_b = md5_b, md5_a
        edges, fids_a, fids_b = self.stored_sim_edges(
            collection, md5_a, md5_b, algo, coll_b, pool_id, min_score
        )
        fids = fids_a | fids_b
        pipe = self.r.pipeline(transaction=False)
        for fid in fids:
            pipe.get(f"{fid}:meta")
        pipe.get(f"{coll_a}:file:{md5_a}:meta")
        pipe.get(f"{coll_b}:file:{md5_b}:meta")
        results = pipe.execute()

        meta = {fid: _decode_doc(raw) for fid, raw in zip(fids, results[:-2])}
        raw_file_meta_a, raw_file_meta_b = results[-2:]
        if not raw_file_meta_a or not raw_file_meta_b:
            return None
        file_meta_a, file_meta_b = map(_decode_doc, (raw_file_meta_a, raw_file_meta_b))

        fid_tags = {
            fid: tags
            for fid, value in meta.items()
            if (tags := merge_tag_fields(value))
        }
        tag_scope = f"global:pool:{pool_id}" if pool_id else collection
        common = score_pair(
            edges,
            fids_a,
            fids_b,
            lambda fid: float(meta.get(fid, {}).get("bsim_features_count", 1.0)),
            fid_tags,
            load_tag_meta(self.r, tag_scope) if fid_tags else {},
            unweighted=unweighted,
        )
        return {
            "md5_a": md5_a,
            "md5_b": md5_b,
            "algo": algo,
            "architecture_a": file_meta_a.get("language_id", ""),
            "architecture_b": file_meta_b.get("language_id", ""),
            "functions_count_a": len(fids_a),
            "functions_count_b": len(fids_b),
            "computed_at": int(time.time() * 1000),
            "tags_rev": read_tags_rev(self.r, tag_scope),
            "unweighted_match": unweighted,
            **({"coll_a": coll_a, "coll_b": coll_b} if pool_id else {}),
            **common,
        }

    def build_bin_sim(
        self,
        collection,
        algo="unweighted_cosine",
        md5_a=None,
        md5_b=None,
        batch_uuid=None,
        pairs_key=None,
        offset=0,
        job_service=None,
        job_id=None,
    ):
        """
        Builds binary similarity diff docs and scores for pairs of binaries.
        Uses a cluster-first greedy sweep algorithm.
        """
        r = self.r
        start_time = time.time()
        unweighted = stored_unweighted_match()
        discovery = stored_discovery()
        compact = compact_storage_enabled(collection)

        if job_service and job_id:
            job_service.add_log(
                job_id,
                f"[*] Starting Binary Similarity Build for collection {collection} (algo: {algo})",
            )

        # 1. Fetch all files (binaries)
        file_keys = []
        if md5_a and md5_b:
            binaries = [md5_a, md5_b]
        else:
            all_files_key = f"{collection}:all_files"
            file_keys = [
                d.decode() if isinstance(d, bytes) else str(d)
                for d in r.smembers(all_files_key)
            ]
            binaries = []
            for k in file_keys:
                if k.endswith(":meta"):
                    continue
                parts = k.split(":")
                if len(parts) >= 3:
                    binaries.append(parts[2])
            binaries = list(set(binaries))

        containers = lineage_service.container_md5s(collection, r)
        if containers:
            binaries = [m for m in binaries if m not in containers]

        num_binaries = len(binaries)
        if num_binaries < 2:
            if job_service and job_id:
                job_service.add_log(job_id, "Not enough binaries to compare.")
                job_service.update_progress(job_id, 100)
            return True

        # Generate Pairs and Chunking
        CHUNK_SIZE = 10000
        if offset == 0:
            if md5_a and md5_b:
                if md5_a < md5_b:
                    pairs = [(md5_a, md5_b)]
                else:
                    pairs = [(md5_b, md5_a)]
            else:
                pairs = []
                if md5_a:
                    pairs = [
                        tuple(sorted((md5_a, other)))
                        for other in binaries
                        if other != md5_a
                    ]
                elif batch_uuid:
                    func_keys = r.smembers(f"{collection}:batch:{batch_uuid}:functions")
                    batch_binaries = set(
                        (k.decode() if isinstance(k, bytes) else k).split(":")[-2]
                        for k in func_keys
                        if len(k.split(":")) >= 3
                    )
                    batch_binaries = list(batch_binaries - set(containers))
                    # pairs between batch and all binaries
                    for b1 in batch_binaries:
                        for b2 in binaries:
                            if b1 == b2:
                                continue
                            if b1 < b2:
                                pairs.append((b1, b2))
                            else:
                                pairs.append((b2, b1))
                    pairs = list(set(pairs))
                else:
                    for i in range(len(binaries)):
                        for j in range(i + 1, len(binaries)):
                            b1, b2 = binaries[i], binaries[j]
                            if b1 < b2:
                                pairs.append((b1, b2))
                            else:
                                pairs.append((b2, b1))
                # Sort pairs for determinism
                pairs.sort()

            if len(pairs) > CHUNK_SIZE:
                pairs_key = f"{collection}:bin_sim_jobs:{job_id}:pairs"
                # Store all pairs as JSON
                r.set(pairs_key, json.dumps(pairs), ex=86400)
            else:
                pairs_key = None
        else:
            if not pairs_key:
                return True
            raw = r.get(pairs_key)
            if not raw:
                return True
            # JSON turns the (md5_a, md5_b) tuples into lists; pairs are dict keys below
            pairs = [tuple(p) for p in json.loads(raw)]

        total_pairs = len(pairs)
        if offset >= total_pairs:
            if pairs_key:
                r.delete(pairs_key)
            return True

        chunk_pairs = pairs[offset : offset + CHUNK_SIZE]

        # Splice next chunk if needed
        if offset + CHUNK_SIZE < total_pairs:
            from bsimvis.app.services.job_service import JobType

            next_payload = {
                "collection": collection,
                "algo": algo,
                "md5_a": md5_a,
                "md5_b": md5_b,
                "batch_uuid": batch_uuid,
                "pairs_key": pairs_key,
                "offset": offset + CHUNK_SIZE,
            }
            if job_service and job_id:
                # job:* hashes live on job_service's queue redis, not bin_sim_service's
                # data redis (self.r/`r` here) -- looking this up on `r` always misses,
                # parent_id silently falls back to job_id itself (a leaf task with no
                # task_ids), and splice_tasks no-ops. That's why chunked builds always
                # stopped after exactly one CHUNK_SIZE chunk.
                job_service.splice_tasks(
                    parent_id=job_service.r.hget(f"job:{job_id}", "parent_id")
                    or job_id,
                    after_id=job_id,
                    new_tids=[(JobType.BUILD_BIN_SIM.value, next_payload)],
                )
        elif pairs_key:
            r.delete(pairs_key)

        pairs = chunk_pairs

        # Re-derive binaries list so we only fetch metadata for binaries in this chunk
        chunk_binaries = set()
        for p in pairs:
            chunk_binaries.update(p)
        binaries = list(chunk_binaries)
        num_binaries = len(binaries)

        if job_service and job_id:
            job_service.add_log(
                job_id,
                f"[*] Computing similarities for pairs {offset} to {offset+len(pairs)} out of {total_pairs}...",
            )
        # 2. Load each binary's function IDs + counts (needed below for coverage,
        # bsim_features_count, and the diff doc's functions_count_a/b).
        binary_fids = {}
        binary_func_counts = {}
        for md5 in binaries:
            func_set_key = f"{collection}:idx:file:functions:{md5}"
            raw_ids = r.smembers(func_set_key)
            binary_func_counts[md5] = len(raw_ids)
            fids = [
                (
                    fid.decode().replace(":meta", "")
                    if isinstance(fid, bytes)
                    else str(fid).replace(":meta", "")
                )
                for fid in raw_ids
            ]
            binary_fids[md5] = set(fids)

        # 3. Per-binary function data (vectors, feature counts, tags), loaded on
        # first use and evicted LRU. Loading the whole chunk at once OOM-killed
        # 3 GB workers at 212k functions. Pairs are independent, so the hub order
        # below changes memory and read count, never a score.
        # Discovery runs on one matrix over the chunk when sparse_sim knows the
        # algorithm; the cache then holds no vectors and can keep every binary.
        matcher = None
        if discovery and discovery[1] >= 1.0 and sparse_sim.applies(algo, 1):
            matcher = sparse_sim.FileMatcher(r, binary_fids, algo)
        func_cache = _FuncCache(
            r,
            binary_fids,
            bool(discovery) and matcher is None,
            budget=200_000 if matcher else 40000,
        )
        pairs = _hub_order(pairs)

        tag_meta_cache = load_tag_meta(r, collection)
        tags_rev = read_tags_rev(r, collection)

        # 5. Process Pairs (Direct Similarity Matching with Bipartite Greedy Selection)
        processed = 0
        pipe = r.pipeline(transaction=False)
        pair_scores = {}

        # Pre-fetch file metadata for all binaries (for indexing)
        file_meta_cache = {}
        pipe_meta = r.pipeline(transaction=False)
        for md5 in binaries:
            pipe_meta.get(f"{collection}:file:{md5}:meta")
        meta_results = pipe_meta.execute()
        for md5, res in zip(binaries, meta_results):
            if res:
                m = json.loads(res) if not isinstance(res, dict) else res
                if isinstance(m, str):
                    m = json.loads(m)
                file_meta_cache[md5] = m if isinstance(m, dict) else {}
            else:
                file_meta_cache[md5] = {}

        # ponytail: Determine if this collection is a pool or a normal collection
        is_pool = collection.startswith("global:pool:") or collection.startswith(
            "pool:"
        )
        if is_pool:
            from bsimvis.app.services.index_service import get_pool_id

            pool_id = get_pool_id(collection)
            involves_file_prefix = f"global:pool:{pool_id}:sim:involves:file:"
        else:
            involves_file_prefix = f"{collection}:sim:involves:file:"

        for m_a, m_b in pairs:
            file_meta_a = file_meta_cache.get(m_a, {})
            file_meta_b = file_meta_cache.get(m_b, {})

            # ponytail: Use Kvrocks SINTER to fetch similarities involving both files without temporary keys
            involves_a = f"{involves_file_prefix}{m_a}"
            involves_b = f"{involves_file_prefix}{m_b}"
            sim_keys = [
                k.decode() if isinstance(k, bytes) else str(k)
                for k in r.sinter(involves_a, involves_b)
            ]

            # Fetch similarity documents in parallel (lite: rebuilt from the sid)
            from bsimvis.app.services.sim_edges import edge_docs

            sim_docs = (
                [d for d in edge_docs(r, collection, sim_keys) if d] if sim_keys else []
            )

            # Filter/extract edges
            edges = []
            for doc in sim_docs:
                if not _matches_algo(doc, algo):
                    continue
                fid1 = doc.get("id1")
                fid2 = doc.get("id2")
                score = doc.get("score", 0.0)
                if fid1 and fid2:
                    # ponytail: Extract exact MD5 out of function IDs (casing-insensitive)
                    parts1 = fid1.split(":")
                    parts2 = fid2.split(":")
                    if len(parts1) >= 2 and len(parts2) >= 2:
                        m1 = parts1[-2].lower()
                        m2 = parts2[-2].lower()
                        m_a_clean = m_a.lower()
                        m_b_clean = m_b.lower()
                        if m1 == m_a_clean and m2 == m_b_clean:
                            edges.append((fid1, fid2, score))
                        elif m1 == m_b_clean and m2 == m_a_clean:
                            edges.append((fid2, fid1, score))

            all_funcs_a_total = binary_fids[m_a]
            all_funcs_b_total = binary_fids[m_b]
            vec_a, feat_a, tags_a = func_cache.get(m_a)
            vec_b, feat_b, tags_b = func_cache.get(m_b)
            vectors = {**vec_a, **vec_b}
            feats = {**feat_a, **feat_b}
            fid_tags = {**tags_a, **tags_b}

            if discovery:
                # Stored edges first, exactly as they score below; only what that
                # greedy pass could not place goes to discovery. A function BSim
                # already matched needs no second candidate, and skipping it is
                # what keeps the sweep off the full |A|x|B|.
                discovery_min_score, discovery_max_df = discovery
                _, matched_a, matched_b = greedy_match(edges)
                edges.extend(
                    matcher.match(m_a, m_b, matched_a, matched_b, discovery_min_score)
                    if matcher
                    else discover_edges(
                        vectors,
                        all_funcs_a_total - matched_a,
                        all_funcs_b_total - matched_b,
                        algo,
                        discovery_min_score,
                        max_df=discovery_max_df,
                        greedy=True,
                    )
                )

            def _feat(fid):
                return float(feats.get(fid, 1.0))

            common = score_pair(
                edges,
                all_funcs_a_total,
                all_funcs_b_total,
                _feat,
                fid_tags,
                tag_meta_cache,
                unweighted=unweighted,
            )

            sid = f"{collection}:bin_sim:{algo}:{m_a}::{m_b}"
            pair_scores[(m_a, m_b)] = common["score"]

            doc = {
                "md5_a": m_a,
                "md5_b": m_b,
                "algo": algo,
                "architecture_a": file_meta_a.get("language_id", ""),
                "architecture_b": file_meta_b.get("language_id", ""),
                "functions_count_a": binary_func_counts.get(m_a, 0),
                "functions_count_b": binary_func_counts.get(m_b, 0),
                "computed_at": int(time.time() * 1000),
                # Bumped by every tag write, so a stored split can be told apart
                # from the tag state it was computed against without rebuilding.
                "tags_rev": tags_rev,
                # Which weighting produced `score`. Stored per doc, not read
                # from the config at read time: flipping the config must not
                # relabel pairs that were built under the other setting.
                "unweighted_match": unweighted,
                # Whether the unmatched-function discovery pass ran. Stored per
                # doc for the same reason as `unweighted_match`: a doc built
                # without it is not comparable to one built with it.
                "discovery": bool(discovery),
                # score / score_code / score_library / coverage / cluster counts /
                # tag summaries / diff -- shared with the pool builder.
                **common,
            }

            if compact:
                strip_unique(doc)
            pipe.set(sid, json.dumps(doc))
            # `algo` is a provenance tag (which function similarity the clusters came
            # from), not a choice of file score. The sort score is always the
            # unweighted cohesion mean so it means the same thing in every namespace
            # and matches the pool-level score. The other aggregates stay in `doc`.
            _zadd_score_split(pipe, f"{collection}:bin_sim", algo, sid, common)
            pipe.sadd(f"{collection}:bin_sim:involves:{m_a}", sid)
            pipe.sadd(f"{collection}:bin_sim:involves:{m_b}", sid)
            pipe.sadd(f"{collection}:bin_sim:built:{algo}", sid)

            # Secondary indexes
            _index_bin_sim_pair(pipe, collection, sid, doc, file_meta_a, file_meta_b)

            processed += 1

            if processed % 100 == 0:
                pipe.execute()
                if job_service and job_id:
                    pct = 10 + int(processed / len(pairs) * 80)
                    job_service.update_progress(
                        job_id, pct, f"Processed {processed}/{len(pairs)} pairs"
                    )

        pipe.execute()

        # Containers were kept out of the sweep above because they hold no code
        # of their own. Roll the child pairs it just wrote up the containment
        # edges, so an APK can be compared as a whole.
        from bsimvis.app.services import container_sim_service

        container_sim_service.build_container_sims(
            collection,
            algo,
            pair_scores,
            r,
            job_service=job_service,
            job_id=job_id,
        )

        if job_service and job_id:
            job_service.update_progress(
                job_id, 100, f"Completed binary similarity build for {processed} pairs."
            )

        return True

    def clear_bin_sim(
        self,
        collection,
        algo="unweighted_cosine",
        md5=None,
        job_service=None,
        job_id=None,
    ):
        """
        Clears binary similarity scores.
        If md5 is provided, clears only pairs involving that md5.
        """
        r = self.r
        from bsimvis.app.services.cluster_common import clear_hier_state

        clear_hier_state(r, f"{collection}:bin_cluster:hier:{algo}")
        clear_hier_state(r, f"{collection}:bin_cluster:hier:{algo}:container")
        if job_service and job_id:
            job_service.add_log(
                job_id, f"[*] Clearing binary similarities (md5: {md5 or 'ALL'})"
            )

        if md5:
            involves_key = f"{collection}:bin_sim:involves:{md5}"
            sids = [
                s.decode() if isinstance(s, bytes) else str(s)
                for s in (r.smembers(involves_key) or ())
            ]
            # Read the docs before deleting them: the secondary indexes are
            # keyed by the fields they denormalise, so a sid dropped without
            # its doc stays in every index bucket it was ever filed under.
            # Chunked: the docs carry their diff rows (MBs each).
            for i in range(0, len(sids), CLEAR_CHUNK):
                chunk = sids[i : i + CLEAR_CHUNK]
                raw_docs = r.mget(chunk)

                docs = []
                md5s = set()
                for raw in raw_docs:
                    try:
                        doc = json.loads(raw) if raw else {}
                    except (ValueError, TypeError):
                        doc = {}
                    docs.append(doc)
                    md5s.update(m for m in (doc.get("md5_a"), doc.get("md5_b")) if m)

                meta_reader = r.pipeline(transaction=False)
                for value in md5s:
                    meta_reader.get(f"{collection}:file:{value}:meta")
                meta_cache = {}
                for value, raw in zip(md5s, meta_reader.execute()):
                    try:
                        meta_cache[value] = json.loads(raw) if raw else {}
                    except (ValueError, TypeError):
                        meta_cache[value] = {}

                pipe = r.pipeline(transaction=False)
                for sid, doc in zip(chunk, docs):
                    pipe.delete(sid)
                    pipe.zrem(f"{collection}:bin_sim:score:{algo}", sid)
                    pipe.zrem(f"{collection}:bin_sim:score_code:{algo}", sid)
                    pipe.zrem(f"{collection}:bin_sim:score_library:{algo}", sid)
                    pipe.zrem(f"{collection}:bin_sim:score_content:{algo}", sid)
                    pipe.srem(f"{collection}:bin_sim:built:{algo}", sid)

                    m_a, m_b = doc.get("md5_a"), doc.get("md5_b")
                    if not (m_a and m_b):
                        tail = sid.split(f"{collection}:bin_sim:{algo}:")
                        if len(tail) == 2 and "::" in tail[1]:
                            m_a, m_b = tail[1].split("::", 1)
                    other_md5 = m_b if m_a == md5 else m_a
                    if other_md5:
                        pipe.srem(f"{collection}:bin_sim:involves:{other_md5}", sid)
                    if doc:
                        _unindex_bin_sim_pair(
                            pipe,
                            collection,
                            sid,
                            doc,
                            meta_cache.get(m_a, {}),
                            meta_cache.get(m_b, {}),
                        )

                pipe.execute()
            r.delete(involves_key)
        else:
            prefix = f"{collection}:bin_sim:{algo}:"
            sids = list(r.scan_iter(match=f"{prefix}*"))
            file_meta = {}
            # Docs carry their diff rows (MBs each): reading every one at once
            # OOM-killed the worker at 10 GB on AndroZooComAndroidSystem.
            for i in range(0, len(sids), CLEAR_CHUNK):
                chunk = sids[i : i + CLEAR_CHUNK]
                docs = []
                for raw in r.mget(chunk):
                    try:
                        doc = json.loads(raw) if raw else {}
                    except (ValueError, TypeError):
                        doc = {}
                    docs.append(doc)
                new_md5s = sorted(
                    {m for d in docs for m in (d.get("md5_a"), d.get("md5_b")) if m}
                    - file_meta.keys()
                )
                if new_md5s:
                    meta_pipe = r.pipeline(transaction=False)
                    for value in new_md5s:
                        meta_pipe.get(f"{collection}:file:{value}:meta")
                    for value, raw in zip(new_md5s, meta_pipe.execute()):
                        try:
                            file_meta[value] = json.loads(raw) if raw else {}
                        except (ValueError, TypeError):
                            file_meta[value] = {}

                pipe = r.pipeline(transaction=False)
                for sid, doc in zip(chunk, docs):
                    if not doc:
                        continue
                    pipe.delete(sid)
                    for axis in ("", "_code", "_library", "_content"):
                        pipe.zrem(f"{collection}:bin_sim:score{axis}:{algo}", sid)
                    pipe.srem(f"{collection}:bin_sim:built:{algo}", sid)
                    for md5 in (doc.get("md5_a"), doc.get("md5_b")):
                        if md5:
                            pipe.srem(f"{collection}:bin_sim:involves:{md5}", sid)
                    _unindex_bin_sim_pair(
                        pipe,
                        collection,
                        sid,
                        doc,
                        file_meta.get(doc.get("md5_a"), {}),
                        file_meta.get(doc.get("md5_b"), {}),
                    )
                pipe.execute()
                if job_service and job_id and (i // CLEAR_CHUNK) % 50 == 0:
                    job_service.update_progress(
                        job_id,
                        int((i + len(chunk)) / len(sids) * 99),
                        f"Cleared {i + len(chunk)}/{len(sids)} pairs",
                    )
            r.delete(f"{collection}:bin_sim:built:{algo}")

            # Drop empty tag buckets for this pair type; registries may also
            # point at buckets still used by another algorithm, so retain those.
            for field in BIN_SIM_TAG_FIELDS:
                reg_key = f"{collection}:reg:bin_sim:{field}"
                for bucket in r.smembers(reg_key):
                    bucket = bucket.decode() if isinstance(bucket, bytes) else bucket
                    if r.scard(bucket) == 0:
                        r.delete(bucket)
                        r.srem(reg_key, bucket)

        if job_service and job_id:
            job_service.update_progress(job_id, 100, "Cleared binary similarities.")

        return True

    def reindex_bin_sim(
        self, collection, algo="unweighted_cosine", job_service=None, job_id=None
    ):
        """
        Rebuilds secondary indexes for all existing bin_sim pairs in the collection.
        Use after deploy or when indexes are missing.
        """
        r = self.r
        if job_service and job_id:
            job_service.add_log(
                job_id, f"[*] Reindexing bin_sim pairs for collection {collection}"
            )

        built_key = f"{collection}:bin_sim:built:{algo}"
        sids = list(r.smembers(built_key))
        if not sids:
            if job_service and job_id:
                job_service.add_log(job_id, "No bin_sim docs found to reindex.")
                job_service.update_progress(job_id, 100)
            return True

        sids = [s.decode() if isinstance(s, bytes) else s for s in sids]
        total = len(sids)

        # Pre-fetch all file meta we might need
        md5s = set()
        for sid in sids:
            try:
                rest = sid.split(f"bin_sim:{algo}:")[1]
                m_a, m_b = rest.split("::")
                md5s.update([m_a, m_b])
            except Exception:
                pass

        file_meta_cache = {}
        md5_list = list(md5s)
        if md5_list:
            pipe_meta = r.pipeline(transaction=False)
            for md5 in md5_list:
                pipe_meta.get(f"{collection}:file:{md5}:meta")
            for md5, res in zip(md5_list, pipe_meta.execute()):
                if res:
                    m = json.loads(res) if not isinstance(res, dict) else res
                    if isinstance(m, str):
                        m = json.loads(m)
                    file_meta_cache[md5] = m if isinstance(m, dict) else {}
                else:
                    file_meta_cache[md5] = {}

        # Fetch all docs and reindex
        pipe = r.pipeline(transaction=False)
        for sid in sids:
            pipe.get(sid)
        docs = pipe.execute()

        pipe = r.pipeline(transaction=False)
        for i, (sid, res) in enumerate(zip(sids, docs)):
            if not res:
                continue
            doc = json.loads(res) if not isinstance(res, dict) else res
            if isinstance(doc, str):
                doc = json.loads(doc)
            m_a = doc.get("md5_a", "")
            m_b = doc.get("md5_b", "")
            _index_bin_sim_pair(
                pipe,
                collection,
                sid,
                doc,
                file_meta_cache.get(m_a),
                file_meta_cache.get(m_b),
            )
            if (i + 1) % 200 == 0:
                pipe.execute()
                pipe = r.pipeline(transaction=False)
                if job_service and job_id:
                    job_service.update_progress(job_id, int((i + 1) / total * 100))

        pipe.execute()

        if job_service and job_id:
            job_service.update_progress(
                job_id, 100, f"Reindexed {total} bin_sim pairs."
            )
        return True

    def resplit_bin_sim(
        self,
        collection,
        algo="unweighted_cosine",
        md5=None,
        sid=None,
        job_service=None,
        job_id=None,
        slice_key=None,
        offset=0,
    ):
        """Recompute the tag split of stored pairs from their persisted diff.

        Tags never enter the pair score -- only its split -- so re-tagging does
        not need the build pipeline (BSim queries, greedy matching, clustering)
        run again. Everything `AxisSplit` consumes is already in the doc: the
        matched edges, the leftovers, and the function ids to read tags from.
        This is what the "refresh split" button behind LLM tagging calls.
        """
        r = self.r
        built_key = f"{collection}:bin_sim:built:{algo}"
        sids = [
            s.decode() if isinstance(s, bytes) else s for s in r.smembers(built_key)
        ]
        # Tagging touches the functions of particular binaries, so only pairs
        # naming one of them can change; everything else would be rewritten to
        # an identical value. `md5` takes one or several -- the pair view sends
        # both of its sides. Omit it and the whole collection is resplit.
        if sid is not None:
            sids = [sid] if sid in set(sids) else []
        else:
            wanted = [md5] if isinstance(md5, str) else list(md5 or ())
            if wanted:
                sids = [s for s in sids if any(m and m in s for m in wanted)]
        if slice_key:
            raw = r.get(slice_key)
            if not raw:
                return True
            sids = json.loads(raw)[offset : offset + RESPLIT_SLICE_SIZE]
        total = len(sids)
        if not total:
            if job_service and job_id:
                job_service.update_progress(job_id, 100, "No bin_sim docs to resplit.")
            return True

        if job_service and job_id:
            job_service.add_log(job_id, f"[*] Resplitting {total} bin_sim pairs")

        if not slice_key and total > RESPLIT_SLICE_SIZE and job_service and job_id:
            parent = job_service.r.hget(f"job:{job_id}", "parent_id") or job_id
            # A standalone job has no task_ids to splice into: run it inline.
            if job_service.r.hget(f"job:{parent}", "task_ids"):
                from bsimvis.app.services.job_service import JobType

                sids.sort()
                slice_key = f"{collection}:bin_sim_jobs:{job_id}:resplit_sids"
                r.set(slice_key, json.dumps(sids), ex=86400)
                tasks = [
                    (
                        JobType.RESPLIT_BIN_SIM.value,
                        {
                            "collection": collection,
                            "algo": algo,
                            "slice_key": slice_key,
                            "offset": off,
                        },
                    )
                    for off in range(0, total, RESPLIT_SLICE_SIZE)
                ]
                group_id = job_service.create_group(
                    tasks, parent_id=parent, enqueue=False
                )
                job_service.splice_tasks(parent, job_id, [group_id])
                return True

        self._resplit_sids(sids, collection, algo, job_service, job_id)
        return True

    def _resplit_sids(self, sids, collection, algo, job_service, job_id):
        r = self.r
        total = len(sids)
        tag_meta = load_tag_meta(r, collection)
        rev = read_tags_rev(r, collection)
        # fid -> tags, kept across pairs: the same libc function shows up in
        # every pair of the collection and is worth reading once.
        fid_tags = {}
        feat = {}
        done = 0

        for start in range(0, total, 200):
            chunk = sids[start : start + 200]
            pipe = r.pipeline(transaction=False)
            for sid in chunk:
                pipe.get(sid)
            docs = []
            for sid, raw in zip(chunk, pipe.execute()):
                if not raw:
                    continue
                doc = json.loads(raw.decode() if isinstance(raw, bytes) else raw)
                if isinstance(doc, str):
                    doc = json.loads(doc)
                if isinstance(doc, dict):
                    docs.append((sid, doc))

            # A doc already split at this schema and this revision would be
            # rewritten to an identical value, and the metadata reads below are
            # what a resplit actually costs -- 178k function `:meta` GETs for
            # the 387 pairs naming one mirai sample, ~47s, against ~1.6s of
            # arithmetic. Skipping them is what makes a second resplit cheap.
            #
            # It matters most right after a SPLIT_SCHEMA bump, when every pair
            # in the collection is stale at once: the pair view resplits only
            # the two md5s it names, so opening pairs one after another used to
            # redo the overlap every time. Same predicate the read path uses, or
            # the badge it draws could never clear.
            docs = [(sid, d) for sid, d in docs if not split_is_current(d, rev)]
            derived = {sid for sid, d in docs if d.get("unique_derived")}
            for sid, d in docs:
                fill_unique(r, collection, d)

            wanted = set()
            for _, doc in docs:
                diff = doc.get("diff") or {}
                for m in diff.get("matched") or []:
                    wanted.add(m.get("func_a"))
                    wanted.add(m.get("func_b"))
                for u in (diff.get("unique_to_a") or []) + (
                    diff.get("unique_to_b") or []
                ):
                    wanted.add(u.get("func_id"))
            missing = [f for f in wanted if f and f not in feat]
            if missing:
                pipe = r.pipeline(transaction=False)
                for fid in missing:
                    pipe.get(f"{fid}:meta")
                for fid, res in zip(missing, pipe.execute()):
                    m = {}
                    if res:
                        m = json.loads(res.decode() if isinstance(res, bytes) else res)
                        if isinstance(m, str):
                            try:
                                m = json.loads(m)
                            except ValueError:
                                m = {}
                    m = m if isinstance(m, dict) else {}
                    try:
                        feat[fid] = float(m.get("bsim_features_count", 1.0) or 1.0)
                    except (TypeError, ValueError):
                        feat[fid] = 1.0
                    tags = merge_tag_fields(m)
                    if tags:
                        fid_tags[fid] = tags

            pipe = r.pipeline(transaction=False)
            for sid, doc in docs:
                diff = doc.get("diff") or {}
                doc_unweighted = bool(doc.get("unweighted_match"))
                doc_fids = {
                    m.get(k)
                    for m in diff.get("matched") or []
                    for k in ("func_a", "func_b")
                }
                doc_fids.update(
                    u.get("func_id")
                    for u in (diff.get("unique_to_a") or [])
                    + (diff.get("unique_to_b") or [])
                )
                split = AxisSplit(fid_tags, tag_meta, fids=doc_fids)
                total_a = total_b = 0.0
                for m in diff.get("matched") or []:
                    fa, fb = m.get("func_a"), m.get("func_b")
                    wa, wb = feat.get(fa, 1.0), feat.get(fb, 1.0)
                    sim = 1.0 if doc_unweighted else m.get("similarity", 0.0)
                    split.add_match(fa, fb, sim, wa, wb)
                    total_a += wa
                    total_b += wb
                for side, rows in (
                    ("a", diff.get("unique_to_a") or []),
                    ("b", diff.get("unique_to_b") or []),
                ):
                    for u in rows:
                        w = feat.get(u.get("func_id"), 1.0) or 1.0
                        split.add_unique(u.get("func_id"), w, side)
                        if side == "a":
                            total_a += w
                        else:
                            total_b += w
                doc.update(split.summaries(total_a, total_b, tag_meta))
                doc["tags_rev"] = rev
                matched = diff.get("matched") or []
                u_a = diff.get("unique_to_a") or []
                u_b = diff.get("unique_to_b") or []
                score_library, score_code = code_library_split(
                    matched, u_a, u_b, fid_tags, unweighted=doc_unweighted
                )
                doc["score_library"] = score_library
                doc["score_code"] = score_code
                if sid in derived:
                    strip_unique(doc)
                pipe.set(sid, json.dumps(doc))
                _zadd_score_split(pipe, f"{collection}:bin_sim", algo, sid, doc)
                # Search sorts off the `idx:` ZSETs, not the ones above, so a
                # resplit that skipped this left "sort by Code" on pre-resplit
                # values (or, for a pair that never had one, off the list).
                _index_bin_sim_pair(pipe, collection, sid, doc)
            pipe.execute()

            done += len(chunk)
            if job_service and job_id:
                job_service.update_progress(job_id, int(done / total * 100))

        if job_service and job_id:
            job_service.update_progress(job_id, 100, f"Resplit {total} bin_sim pairs.")


bin_sim_service = BinSimService()
