import json
import logging
import time

from flask import request
from bsimvis.app.services import lineage_service
from bsimvis.app.services.redis_client import get_redis
from bsimvis.app.services.config_service import config_service
from bsimvis.app.services.collection_config import resolve_collection_algo
from bsimvis.app.services.index_service import normalize_tags, enrich_pool_data
from bsimvis.app.services.bin_sim_tags import SUMMARY_FIELDS
from bsimvis.app.services.query_syntax import resolve_targets, union_buckets

DEFAULT_LIMIT = 50

# ?containers= values: both members / at least one / neither (plain files only).
CONTAINER_MODES = ("both", "any", "none")

# Collection sort field -> ZSET index suffix (None = no zset, must sort via docs).
# Mirrors the numeric indexes written by _index_bin_sim_pair.
SORT_ZSET_MAP = {
    "score": "score",
    "score_code": "score_code",
    "score_library": "score_library",
    "score_content": "score_content",
    "coverage": "coverage_a",
    "shared_clusters": "shared_clusters",
    "functions_count": "functions_count_a",
    "computed_at": "computed_at",
    "architecture": None,
}


def _dec(x):
    return x.decode() if isinstance(x, bytes) else str(x)


def _bucket_union(r, collection, fields, val):
    """SIDs whose bucket (in any of `fields`) contains `val` as a substring.
    Mirrors get_field_matches in search_similarity: SSCAN the registry for
    matching buckets, then SUNION their members."""
    val_l = val.lower()
    buckets = []
    for field in fields:
        reg = f"{collection}:reg:bin_sim:{field}"
        try:
            for b in r.sscan_iter(reg, match=f"*{val_l}*", count=1000):
                bs = _dec(b)
                if val_l in bs.lower():
                    buckets.append(bs)
        except Exception as e:
            logging.warning(f"bin_sim registry SSCAN failed for {reg}: {e}")
    out = set()
    if buckets:
        pipe = r.pipeline(transaction=False)
        for b in buckets:
            pipe.smembers(b)
        for res in pipe.execute():
            if res:
                out.update(_dec(x) for x in res)
    return out


def _tagged_files(r, collection, val, fields=("tags", "user_tags")):
    """(origin_collection, md5) pairs for files whose tag (in `fields`) matches
    `val` (substring). Shared by `_file_tag_union` (either-side pair search) and
    the anchor-relative exclusion in `_collection_page`, which needs to know
    which single side of a pair carries a tag rather than either.
    """
    val_l = val.lower()
    buckets = []
    for field in fields:
        reg = f"{collection}:reg:file:{field}"
        prefix = f"{collection}:idx:file:{field}:"
        try:
            for b in r.sscan_iter(reg, match=f"*{val_l}*", count=1000):
                bs = _dec(b)
                # bucket key is {ns}:idx:file:{field}:{tag} — match the tag only,
                # so a value colliding with the prefix can't drag in every bucket.
                # A tag itself carries colons (`packer:upx`), so this must strip
                # the known prefix rather than split on the last `:` -- that used
                # to chop `packer:upx` down to `upx` and lose the match entirely.
                if bs.startswith(prefix) and val_l in bs[len(prefix) :].lower():
                    buckets.append(bs)
        except Exception as e:
            logging.warning(f"file tag registry SSCAN failed for {reg}: {e}")
    if not buckets:
        return set()

    file_ids = set()
    pipe = r.pipeline(transaction=False)
    for b in buckets:
        pipe.smembers(b)
    for res in pipe.execute():
        if res:
            file_ids.update(_dec(x) for x in res)

    out = set()
    for fid in file_ids:
        parts = fid.split(":")
        if len(parts) < 3 or parts[1] != "file":
            continue
        out.add((parts[0], parts[2]))
    return out


def _file_tag_union(r, collection, val, fields=("tags", "user_tags"), is_pool=False):
    """SIDs whose A or B binary carries a file tag matching `val` (substring).

    The bin_sim file_tags_* buckets are a build-time snapshot of the file doc, so
    they go stale the moment a tag is added or removed. Tag filters therefore
    resolve through the file-level tag index — which the tag service keeps current
    in collections and mirrors into every pool — and map file -> pairs through
    bin_sim:involves. The denormalized fields stay, but for display only.
    """
    return _pairs_of(
        r, collection, _tagged_files(r, collection, val, fields=fields), is_pool
    )


def _files_at(r, collection, val, kind):
    """(origin_collection, md5) of the files at an archive folder (kind "exact")
    or whose archive path holds `val` (kind "substring")."""
    targets, _, _ = resolve_targets(
        r, collection, "file", "archive_paths", val, default_kind=kind
    )
    prefix = f"{collection}:idx:file:archive_paths:"
    ids = union_buckets(r, [prefix + t for t in targets])
    return {(i.split(":")[0], i.split(":")[-1]) for i in ids}


def _pairs_of(r, collection, files, is_pool=False):
    """SIDs of the pairs that have one of `files` on either side."""
    if not files:
        return set()

    pipe = r.pipeline(transaction=False)
    for f_coll, md5 in files:
        # Pool involves keys are qualified by origin collection; the same md5 can
        # appear in two member collections.
        pipe.smembers(
            f"{collection}:bin_sim:involves:{f_coll}:{md5}"
            if is_pool
            else f"{collection}:bin_sim:involves:{md5}"
        )
    out = set()
    for res in pipe.execute():
        if res:
            out.update(_dec(x) for x in res)
    return out


def _file_tag_intersection(
    r, collection, val, algo_marker, fields=("tags", "user_tags"), is_pool=False
):
    tagged = _tagged_files(r, collection, val, fields=fields)
    if not tagged:
        return set()

    pipe = r.pipeline(transaction=False)
    for f_coll, md5 in tagged:
        pipe.smembers(
            f"{collection}:bin_sim:involves:{f_coll}:{md5}"
            if is_pool
            else f"{collection}:bin_sim:involves:{md5}"
        )
    out = set()
    for res in pipe.execute():
        if res:
            for sid_b in res:
                sid = _dec(sid_b)
                parsed = _split_sid(sid, algo_marker, collection, is_pool)
                if parsed:
                    coll_a, m_a, coll_b, m_b = parsed
                    if (coll_a, m_a) in tagged and (coll_b, m_b) in tagged:
                        out.add(sid)
    return out


def _split_sid(sid, algo_marker, collection, is_pool=False):
    """Parse a pair SID into (coll_a, m_a, coll_b, m_b), or None if it isn't one.
    Collection: {coll}:bin_sim:{algo}:{m_a}::{m_b}
    Pool:       global:pool:{id}:bin_sim:{algo}:{coll_a}:{m_a}::{coll_b}:{m_b}"""
    try:
        rest = sid.split(algo_marker, 1)[1]
    except (IndexError, ValueError):
        return None
    parts = rest.split("::", 1)
    part_a = parts[0]
    part_b = parts[1] if len(parts) > 1 else ""
    if is_pool:
        coll_a, m_a = part_a.rsplit(":", 1) if ":" in part_a else ("", part_a)
        coll_b, m_b = part_b.rsplit(":", 1) if ":" in part_b else ("", part_b)
    else:
        coll_a = coll_b = collection
        m_a, m_b = part_a, part_b
    return coll_a, m_a, coll_b, m_b


def _container_pred(r, collection, algo_marker, mode, is_pool=False):
    """Predicate sid -> keep, for the container-membership filter. None if off.

    Reads the live `{coll}:lineage:containers` set rather than a bin_sim index,
    so marking a file as a container takes effect without rebuilding pairs.
    ponytail: one SMEMBERS per involved collection, cached for the request.
    """
    if mode not in CONTAINER_MODES:
        return None
    cache = {}

    def members(coll):
        if coll not in cache:
            cache[coll] = lineage_service.container_md5s(coll, r) if coll else set()
        return cache[coll]

    def keep(sid):
        parsed = _split_sid(sid, algo_marker, collection, is_pool)
        if not parsed:
            return False
        coll_a, m_a, coll_b, m_b = parsed
        a = m_a in members(coll_a)
        b = m_b in members(coll_b)
        if mode == "both":
            return a and b
        if mode == "any":
            return a or b
        return not a and not b

    return keep


def _same_dir_pred(r, collection, algo_marker, mode, is_pool=False):
    """Predicate sid -> keep: both files share an archive folder ("true"), or
    both came out of an archive and share none ("false"). None if off.

    ponytail: reads the lineage edges of every file of the collection once per
    request; index a folder id per pair if that gets slow."""
    if mode not in ("true", "false"):
        return None
    cache = {}

    def at(coll, md5):
        if coll not in cache:
            files = [
                (coll, _dec(x).split(":")[-1])
                for x in (r.smembers(f"{coll}:all_files") if coll else ())
            ]
            cache[coll] = lineage_service.folders(files, r)
        return cache[coll].get((coll, md5), set())

    def keep(sid):
        parsed = _split_sid(sid, algo_marker, collection, is_pool)
        if not parsed:
            return False
        a, b = at(*parsed[:2]), at(*parsed[2:])
        return bool(a and b) and bool(a & b) == (mode == "true")

    return keep


def _pair_pred(r, collection, algo_marker, f, is_pool=False):
    """Every per-pair predicate of the request as one, or None."""
    preds = [
        p
        for p in (
            _container_pred(r, collection, algo_marker, f["containers"], is_pool),
            _same_dir_pred(r, collection, algo_marker, f["same_dir"], is_pool),
        )
        if p
    ]
    return (lambda sid: all(p(sid) for p in preds)) if preds else None


def _znum(r, collection, field, lo, hi):
    """SIDs in the numeric ZSET index for `field` within [lo, hi] (None = open)."""
    key = f"{collection}:idx:bin_sim:{field}"
    return set(
        _dec(x)
        for x in r.zrangebyscore(
            key, lo if lo is not None else "-inf", hi if hi is not None else "+inf"
        )
    )


def _collection_page(r, collection, algo, f, is_pool=False):
    """Index-backed candidate resolution + server-side sort + pagination. Serves
    both collections and (once reindexed) pools; `collection` is the index-key
    prefix ({collection} or global:pool:{id}). Returns (paged_light, total). Only
    the returned page is enriched by the caller."""
    algo_marker = f":bin_sim:{algo}:"
    sort_zset_field = SORT_ZSET_MAP.get(f["sort_by"], "score")
    reverse = f["sort_order"] != "asc"

    candidates = None  # None == unconstrained (all sims for this algo)

    def restrict(s):
        nonlocal candidates
        candidates = s if candidates is None else (candidates & s)

    # --- Set-bucket (substring) filters, a/b unioned ---
    if f["file_name"]:
        restrict(
            _bucket_union(
                r,
                collection,
                [
                    "file_name_a",
                    "file_name_b",
                    "file_parent_file_name_a",
                    "file_parent_file_name_b",
                    "file_related_file_name_a",
                    "file_related_file_name_b",
                ],
                f["file_name"],
            )
        )
    for param, kind in (("dir", "exact"), ("path", "substring")):
        if f[param]:
            files = _files_at(r, collection, f[param], kind)
            restrict(_pairs_of(r, collection, files, is_pool))
    if f["arch"]:
        restrict(
            _bucket_union(
                r, collection, ["architecture_a", "architecture_b"], f["arch"]
            )
        )
    if f["md5"]:
        restrict(
            _bucket_union(
                r,
                collection,
                [
                    "md5_a",
                    "md5_b",
                    "file_parent_md5_a",
                    "file_parent_md5_b",
                    "file_related_md5_a",
                    "file_related_md5_b",
                ],
                f["md5"],
            )
        )
    if f["bin_cluster_uuid"]:
        # Pair docs carry no cluster field -- INDEX_CONFIG["bin_sim"] has none,
        # and adding one would mean a schema change plus a full reindex, for a
        # value that is per-axis and per-node-type (up to four uuids a side).
        # The file index already has bin_cluster_uuid and bin_sim:involves
        # already maps a file to its pairs, so resolve through those.
        # ponytail: one SMEMBERS per member file, pipelined -- cost is O(cluster
        # size), same shape as the tag filters below. Denormalize onto the pair
        # doc if a cluster ever gets big enough for that to hurt.
        restrict(
            _file_tag_intersection(
                r,
                collection,
                f["bin_cluster_uuid"],
                algo_marker,
                fields=("bin_cluster_uuid",),
                is_pool=is_pool,
            )
        )
    for tf in f["file_tag"]:
        restrict(_file_tag_union(r, collection, tf, is_pool=is_pool))
    for word in f["q"].split():
        if word:
            restrict(
                _bucket_union(
                    r,
                    collection,
                    ["file_name_a", "file_name_b", "md5_a", "md5_b"],
                    word,
                )
                | _file_tag_union(r, collection, word, is_pool=is_pool)
            )

    # --- Numeric range filters via ZSET indexes (a/b union semantics) ---
    if f["min_score"] is not None:
        restrict(_znum(r, collection, f["score_field"], f["min_score"], None))
    if f["max_score"] is not None:
        restrict(_znum(r, collection, f["score_field"], None, f["max_score"]))
    # coverage: min keeps if max(a,b)>=min (union); max keeps if min(a,b)<=max (union)
    if f["min_cov"] is not None:
        restrict(
            _znum(r, collection, "coverage_a", f["min_cov"], None)
            | _znum(r, collection, "coverage_b", f["min_cov"], None)
        )
    if f["max_cov"] is not None:
        restrict(
            _znum(r, collection, "coverage_a", None, f["max_cov"])
            | _znum(r, collection, "coverage_b", None, f["max_cov"])
        )
    if f["min_shared"] is not None:
        restrict(_znum(r, collection, "shared_clusters", f["min_shared"], None))
    if f["max_shared"] is not None:
        restrict(_znum(r, collection, "shared_clusters", None, f["max_shared"]))
    # functions_count: both sides must pass. A pair is only interesting when both
    # binaries carry enough functions — a union lets a 3-function stub ride along
    # with a big partner and swamp the page.
    if f["min_funcs"] is not None:
        restrict(
            _znum(r, collection, "functions_count_a", f["min_funcs"], None)
            & _znum(r, collection, "functions_count_b", f["min_funcs"], None)
        )
    if f["max_funcs"] is not None:
        restrict(
            _znum(r, collection, "functions_count_a", None, f["max_funcs"])
            & _znum(r, collection, "functions_count_b", None, f["max_funcs"])
        )

    # --- Exclusions (subtract) ---
    excl = []
    if f["exclude_file_tag"]:
        excl.append((("tags", "user_tags"), f["exclude_file_tag"]))
    if f["exclude_file_static_tag"]:
        excl.append((("tags",), f["exclude_file_static_tag"]))
    if f["exclude_file_user_tag"]:
        excl.append((("user_tags",), f["exclude_file_user_tag"]))
    if excl:
        if candidates is None:
            # exclusion-only query: base is the full built set (SIDs, not docs)
            # ponytail: O(N) SMEMBERS only when the sole filter is an exclusion; fine at this rarity.
            candidates = set(
                _dec(x) for x in r.smembers(f"{collection}:bin_sim:built:{algo}")
            )
        if f["md5"]:
            # The anchor file is one side of every candidate pair and may itself
            # legitimately carry the excluded tag (e.g. browsing a UPX-packed
            # file's own Similar tab with packer:upx excluded) -- an either-side
            # exclusion would drop every one of its pairs. Exclude only pairs
            # whose *other* side carries the tag.
            anchor = f["md5"]
            tagged_by_val = {
                (fields, v): _tagged_files(r, collection, v, fields=fields)
                for fields, vals in excl
                for v in vals
            }
            drop = set()
            for sid in candidates:
                parsed = _split_sid(sid, algo_marker, collection, is_pool)
                if not parsed:
                    continue
                coll_a, m_a, coll_b, m_b = parsed
                if m_a == anchor:
                    other = (coll_b, m_b)
                elif m_b == anchor:
                    other = (coll_a, m_a)
                else:
                    continue
                if any(other in tagged for tagged in tagged_by_val.values()):
                    drop.add(sid)
            candidates -= drop
        else:
            for fields, vals in excl:
                for v in vals:
                    candidates -= _file_tag_union(
                        r, collection, v, fields=fields, is_pool=is_pool
                    )

    # --- Sort + paginate. The sort ZSET already holds SIDs in sorted order, so we
    # never fetch per-candidate scores or sort in Python. ---
    # ponytail: assumes one bin_sim algo per collection (weighted variants are score
    # fields, not separate builds), so idx:bin_sim:{field} == this algo's members.
    zkey = f"{collection}:idx:bin_sim:{sort_zset_field}" if sort_zset_field else None
    offset, limit = f["offset"], f["limit"]

    # Container membership isn't indexed per pair; it's a predicate on the SID's
    # two md5s, so it rules out the count-only fast path below.
    keep = _pair_pred(r, collection, algo_marker, f, is_pool)

    if candidates is None and zkey and keep is None:
        # Fast path: page straight off the sorted ZSET (O(offset+limit)).
        total = r.zcard(zkey)
        page_raw = (
            (
                r.zrevrange(zkey, offset, offset + limit - 1)
                if reverse
                else r.zrange(zkey, offset, offset + limit - 1)
            )
            if limit > 0
            else []
        )
        page_sids = [_dec(s) for s in page_raw]
    elif zkey:
        # Filtered: walk the sorted ZSET once, keep only candidates. One ZRANGE +
        # in-memory intersect, no per-candidate round trips, no Python sort.
        # ponytail: fine for ~1e4 pairs; if bin_sim ever hits millions, push this
        # producer walk into a Lua script like search_similarity.lua.
        ordered = r.zrevrange(zkey, 0, -1) if reverse else r.zrange(zkey, 0, -1)
        total = 0
        page_sids = []
        for s in ordered:
            s = _dec(s)
            if candidates is not None and s not in candidates:
                continue
            if keep is not None and not keep(s):
                continue
            if offset <= total < offset + limit:
                page_sids.append(s)
            total += 1
    else:
        # architecture sort: no ZSET, rank candidate docs by architecture_a.
        if candidates is None:
            # ponytail: O(N) doc load only for the (rare) unfiltered non-numeric sort.
            candidates = set(
                _dec(x) for x in r.smembers(f"{collection}:bin_sim:built:{algo}")
            )
        cand = [s for s in candidates if algo_marker in s and (keep is None or keep(s))]
        total = len(cand)
        pipe = r.pipeline(transaction=False)
        for s in cand:
            pipe.get(s)
        arch = []
        for s, raw in zip(cand, pipe.execute()):
            a = ""
            if raw:
                try:
                    d = json.loads(raw) if not isinstance(raw, dict) else raw
                    if isinstance(d, str):
                        d = json.loads(d)
                    a = (d.get("architecture_a") or "").lower()
                except Exception:
                    pass
            arch.append((s, a))
        arch.sort(key=lambda x: x[1], reverse=reverse)
        page_sids = [s for s, _ in arch[offset : offset + limit]]

    # --- Build light docs for the page + fetch metadata for its md5s only ---
    paged_light, page_md5s = _light_from_sids(
        page_sids, algo_marker, collection, is_pool
    )
    file_meta_cache, file_funcs_count = _fetch_meta(r, page_md5s)
    return paged_light, total, file_meta_cache, file_funcs_count


def _light_from_sids(page_sids, algo_marker, collection, is_pool=False):
    """Parse SIDs into light docs."""
    paged_light = []
    page_md5s = set()
    for sid in page_sids:
        parsed = _split_sid(sid, algo_marker, collection, is_pool)
        if not parsed:
            continue
        coll_a, m_a, coll_b, m_b = parsed
        page_md5s.add((coll_a, m_a))
        page_md5s.add((coll_b, m_b))
        paged_light.append(
            {
                "sid": sid,
                "m_a": m_a,
                "m_b": m_b,
                "coll_a": coll_a,
                "coll_b": coll_b,
                "doc": None,
            }
        )
    return paged_light, page_md5s


def _fetch_meta(r, md5_pairs):
    """Batch fetch file meta + function count for a set of (collection, md5)."""
    file_meta_cache = {}
    file_funcs_count = {}
    md5_list = list(md5_pairs)
    if not md5_list:
        return file_meta_cache, file_funcs_count
    pipe = r.pipeline(transaction=False)
    for coll, md5 in md5_list:
        pipe.get(f"{coll}:file:{md5}:meta")
        pipe.scard(f"{coll}:idx:file:functions:{md5}")
    results = pipe.execute()
    for i, (coll, md5) in enumerate(md5_list):
        res = results[2 * i]
        func_count = results[2 * i + 1]
        if res:
            m = json.loads(res) if not isinstance(res, dict) else res
            if isinstance(m, str):
                m = json.loads(m)
            file_meta_cache[(coll, md5)] = m if isinstance(m, dict) else {}
        else:
            file_meta_cache[(coll, md5)] = {}
        file_funcs_count[(coll, md5)] = func_count or 0
    return file_meta_cache, file_funcs_count


def _pool_page(r, pool_id, algo, f):
    """Legacy in-memory path for pools (which have no ZSET indexes). Materializes
    all pair docs, then filters/sorts/paginates in Python.
    ponytail: O(N) by necessity — pools lack the secondary indexes collections have.
    If pool sizes grow into the tens of thousands, index them like collections."""
    if f["md5"]:
        cursor = 0
        matching = []
        while True:
            cursor, keys = r.scan(
                cursor=cursor,
                match=f"global:pool:{pool_id}:bin_sim:involves:*:{f['md5']}*",
                count=1000,
            )
            matching.extend(keys)
            if cursor == 0:
                break
        sids = set()
        if matching:
            pipe = r.pipeline(transaction=False)
            for k in matching:
                pipe.smembers(k)
            for res in pipe.execute():
                sids.update(res)
    else:
        sids = r.smembers(f"global:pool:{pool_id}:bin_sim:built:{algo}")

    candidates = [_dec(s) for s in sids]
    algo_marker = f":bin_sim:{algo}:"
    candidates = [s for s in candidates if algo_marker in s]
    if not candidates:
        return [], 0, {}, {}

    keep = _pair_pred(r, f"global:pool:{pool_id}", algo_marker, f, is_pool=True)
    at_path = [
        _files_at(r, f"global:pool:{pool_id}", f[param], kind)
        for param, kind in (("dir", "exact"), ("path", "substring"))
        if f[param]
    ]

    # Cluster membership resolves once, then the loop below is a set lookup.
    # None means "no cluster filter", which is not the same as "a cluster with
    # no members" -- that has to return nothing rather than everything.
    cluster_members = None
    if f["bin_cluster_uuid"]:
        cluster_members = _tagged_files(
            r,
            f"global:pool:{pool_id}",
            f["bin_cluster_uuid"],
            fields=("bin_cluster_uuid",),
        )

    light_docs = []
    unique_md5s = set()
    for sid in candidates:
        if keep is not None and not keep(sid):
            continue
        parsed = _split_sid(sid, algo_marker, "", is_pool=True)
        if not parsed:
            continue
        coll_a, m_a, coll_b, m_b = parsed
        if any((coll_a, m_a) not in s and (coll_b, m_b) not in s for s in at_path):
            continue
        unique_md5s.add((coll_a, m_a))
        unique_md5s.add((coll_b, m_b))
        light_docs.append(
            {
                "sid": sid,
                "m_a": m_a,
                "m_b": m_b,
                "coll_a": coll_a,
                "coll_b": coll_b,
                "score": 0.0,
                "coverage_a": 0.0,
                "coverage_b": 0.0,
                "shared_clusters": 0,
                "doc": None,
            }
        )

    file_meta_cache, file_funcs_count = _fetch_meta(r, unique_md5s)

    # Pools store metrics only in the doc — fetch them to sort/filter.
    pipe = r.pipeline(transaction=False)
    for ld in light_docs:
        pipe.get(ld["sid"])
    for ld, raw in zip(light_docs, pipe.execute()):
        if not raw:
            continue
        doc = json.loads(raw) if not isinstance(raw, dict) else raw
        if isinstance(doc, str):
            doc = json.loads(doc)
        ld["score"] = float(doc.get("score", 0.0))
        # None-valued fields (a pair with no library/content data) sort as 0,
        # same as the ZSET-backed collection path never adding an unset field.
        ld["score_code"] = float(doc.get("score_code") or 0.0)
        ld["score_library"] = float(doc.get("score_library") or 0.0)
        ld["score_content"] = float(doc.get("score_content") or 0.0)
        ld["coverage_a"] = float(doc.get("coverage_a", 0.0))
        ld["coverage_b"] = float(doc.get("coverage_b", 0.0))
        ld["shared_clusters"] = int(doc.get("shared_clusters", 0))
        ld["doc"] = doc

    filtered = []
    for ld in light_docs:
        coll_a, m_a = ld["coll_a"], ld["m_a"]
        coll_b, m_b = ld["coll_b"], ld["m_b"]
        meta_a = file_meta_cache.get((coll_a, m_a), {})
        meta_b = file_meta_cache.get((coll_b, m_b), {})
        enrich_pool_data(meta_a, pool_id)
        enrich_pool_data(meta_b, pool_id)
        enrich_pool_data(ld, pool_id)

        name_a = meta_a.get("file_name", m_a)
        name_b = meta_b.get("file_name", m_b)
        arch_a = meta_a.get("language_id", "")
        arch_b = meta_b.get("language_id", "")
        tags_a = meta_a.get("tags", []) + meta_a.get("user_tags", [])
        tags_b = meta_b.get("tags", []) + meta_b.get("user_tags", [])

        # Which side is a candidate for exclusion. When the anchor md5 sits on
        # exactly one side (browsing that file's own Similar tab), only the
        # *other* side's tags may exclude the pair -- the anchor may itself
        # legitimately carry the excluded tag (e.g. packer:upx). Ambiguous or
        # anchorless searches fall back to the old either-side behavior.
        anchor = f["md5"]
        a_is_anchor = bool(anchor) and anchor in m_a.lower()
        b_is_anchor = bool(anchor) and anchor in m_b.lower()
        if a_is_anchor != b_is_anchor:
            excl_tags = tags_b if a_is_anchor else tags_a
            excl_static = (
                meta_b.get("tags", []) if a_is_anchor else meta_a.get("tags", [])
            )
            excl_user = (
                meta_b.get("user_tags", [])
                if a_is_anchor
                else meta_a.get("user_tags", [])
            )
        else:
            excl_tags = tags_a + tags_b
            excl_static = meta_a.get("tags", []) + meta_b.get("tags", [])
            excl_user = meta_a.get("user_tags", []) + meta_b.get("user_tags", [])

        funcs_a = file_funcs_count.get((coll_a, m_a), 0)
        funcs_b = file_funcs_count.get((coll_b, m_b), 0)
        ld["functions_count_a"] = funcs_a
        ld["functions_count_b"] = funcs_b
        ld["architecture_a"] = arch_a

        if (
            f["file_name"]
            and f["file_name"] not in name_a.lower()
            and f["file_name"] not in name_b.lower()
        ):
            continue
        if f["md5"] and f["md5"] not in m_a.lower() and f["md5"] not in m_b.lower():
            continue
        if cluster_members is not None and not (
            (coll_a, m_a) in cluster_members and (coll_b, m_b) in cluster_members
        ):
            continue
        if f["q"]:
            hay = " ".join([name_a, name_b, m_a, m_b] + tags_a + tags_b).lower()
            if not all(w in hay for w in f["q"].split()):
                continue
        if f["min_score"] is not None and ld.get(f["score_field"], 0) < f["min_score"]:
            continue
        if f["max_score"] is not None and ld.get(f["score_field"], 0) > f["max_score"]:
            continue
        if (
            f["min_cov"] is not None
            and max(ld["coverage_a"], ld["coverage_b"]) < f["min_cov"]
        ):
            continue
        if (
            f["max_cov"] is not None
            and min(ld["coverage_a"], ld["coverage_b"]) > f["max_cov"]
        ):
            continue
        if f["min_shared"] is not None and ld["shared_clusters"] < f["min_shared"]:
            continue
        if f["max_shared"] is not None and ld["shared_clusters"] > f["max_shared"]:
            continue
        if (
            f["arch"]
            and f["arch"] not in arch_a.lower()
            and f["arch"] not in arch_b.lower()
        ):
            continue
        # both sides must pass, same as the indexed path
        if f["min_funcs"] is not None and min(funcs_a, funcs_b) < f["min_funcs"]:
            continue
        if f["max_funcs"] is not None and max(funcs_a, funcs_b) > f["max_funcs"]:
            continue
        if f["file_tag"]:
            combined = set(t.lower() for t in tags_a + tags_b)
            if not all(tf in combined for tf in f["file_tag"]):
                continue
        if f["exclude_file_tag"]:
            combined = set(t.lower() for t in excl_tags)
            if any(tf in combined for tf in f["exclude_file_tag"]):
                continue
        if f["exclude_file_static_tag"]:
            static = set(t.lower() for t in excl_static)
            if any(tf in static for tf in f["exclude_file_static_tag"]):
                continue
        if f["exclude_file_user_tag"]:
            usr = set(t.lower() for t in excl_user)
            if any(tf in usr for tf in f["exclude_file_user_tag"]):
                continue
        filtered.append(ld)

    total = len(filtered)
    sort_zset_field = SORT_ZSET_MAP.get(f["sort_by"], "score")

    def key(d):
        if sort_zset_field:
            return d.get(sort_zset_field, 0)
        if f["sort_by"] == "architecture":
            return d.get("architecture_a", "")
        if f["sort_by"] == "functions_count":
            return d.get("functions_count_a", 0)
        return 0

    filtered.sort(key=key, reverse=(f["sort_order"] != "asc"))
    paged = filtered[f["offset"] : f["offset"] + f["limit"]]
    return paged, total, file_meta_cache, file_funcs_count


def search_bin_sims():
    """Search binary similarity pairs. Collections use ZSET/bucket indexes to
    filter+sort+paginate server-side and enrich only the page; pools fall back to
    an in-memory scan (no indexes)."""
    try:
        t_start = time.perf_counter()
        r = get_redis()

        pool_id = request.args.get("pool")
        collection = request.args.get("collection")
        if not collection and not pool_id:
            return {"error": "No collection or pool specified"}, 400

        is_pool = pool_id is not None
        if is_pool:
            from bsimvis.app.services.pool_service import pool_service

            pool = pool_service.get_pool(pool_id)
            if not pool:
                return {"error": "Pool not found"}, 404
            algo = pool_service.similarity_algo(pool)
        else:
            algo = resolve_collection_algo(collection, request.args.get("algo"))

        try:
            offset = int(request.args.get("offset", 0))
            default_limit = (
                (pool.get("file_sim_params") or {}).get("top_k", 1000)
                if is_pool
                else DEFAULT_LIMIT
            )
            limit = int(request.args.get("limit", default_limit))
        except ValueError:
            return {"error": "offset and limit must be integers"}, 400

        def parse_float(v):
            try:
                return float(v) if v is not None and v.strip() != "" else None
            except (ValueError, AttributeError):
                return None

        def tags(name):
            return [t.strip().lower() for t in request.args.getlist(name) if t.strip()]

        f = {
            "offset": offset,
            "limit": limit,
            "sort_by": (
                request.args.get("sort_by") or request.args.get("sort") or "score"
            ).strip(),
            "sort_order": request.args.get("sort_order", "desc"),
            # active score type (lib/original/content) from the score-type
            # selector, used to filter min/max on the same field the UI sorts/shows.
            "score_field": SORT_ZSET_MAP.get(
                (request.args.get("sort") or "score").strip(), "score"
            )
            or "score",
            "min_score": (
                parse_float(request.args.get("min_score"))
                if request.args.get("min_score") is not None
                else (
                    (pool.get("file_sim_params") or {}).get("min_score", 0.0)
                    if is_pool
                    else None
                )
            ),
            "max_score": parse_float(request.args.get("max_score")),
            "min_cov": parse_float(request.args.get("min_coverage")),
            "max_cov": parse_float(request.args.get("max_coverage")),
            "min_shared": parse_float(request.args.get("min_shared")),
            "max_shared": parse_float(request.args.get("max_shared")),
            "min_funcs": parse_float(request.args.get("min_funcs")),
            "max_funcs": parse_float(request.args.get("max_funcs")),
            # `node_type` is the hard File/Container partition (no edge ever
            # crosses node types -- a container holds no code of its own, see
            # container_sim_service); it overrides the older `containers`
            # both/any/none filter rather than composing with it, so there is
            # no way back to a mixed page once a node_type is chosen.
            "containers": (
                {"file": "none", "container": "both"}.get(
                    request.args.get("node_type", "").strip().lower()
                )
                or request.args.get("containers", "").strip().lower()
                or "none"
            ),
            "arch": request.args.get("arch", "").strip().lower(),
            "md5": request.args.get("md5", "").strip().lower(),
            "file_name": request.args.get("file_name", "").strip().lower(),
            "dir": request.args.get("dir", "").strip(),
            "path": request.args.get("path", "").strip(),
            "same_dir": request.args.get("same_dir", "").strip().lower(),
            "bin_cluster_uuid": request.args.get("bin_cluster_uuid", "")
            .strip()
            .lower(),
            "q": request.args.get("q", "").strip().lower(),
            "file_tag": tags("file_tag"),
            "exclude_file_tag": tags("exclude_file_tag"),
            "exclude_file_static_tag": tags("exclude_file_static_tag"),
            "exclude_file_user_tag": tags("exclude_file_user_tag"),
        }

        # Similarity-level tag filters (not indexed for bin_sim; applied on the page)
        sim_tag_filters = tags("tag")
        exclude_sim_tag_filters = tags("exclude_tag")
        exclude_sim_static_tag_filters = tags("exclude_static_tag")
        exclude_sim_user_tag_filters = tags("exclude_user_tag")

        t0 = time.perf_counter()
        if is_pool:
            prefix = f"global:pool:{pool_id}"
            if r.exists(f"{prefix}:idx:bin_sim:score"):
                paged_light, total, file_meta_cache, file_funcs_count = (
                    _collection_page(r, prefix, algo, f, is_pool=True)
                )
            else:
                # Not reindexed yet -> legacy O(N) scan. Run reindex_pool_bin_sim to speed up.
                paged_light, total, file_meta_cache, file_funcs_count = _pool_page(
                    r, pool_id, algo, f
                )
        else:
            paged_light, total, file_meta_cache, file_funcs_count = _collection_page(
                r, collection, algo, f
            )
        t1 = time.perf_counter()

        # Batch-fetch sim docs for any page row that doesn't already carry one
        # (index-backed collection/pool paths defer the doc; legacy _pool_page preloads).
        missing = [ld for ld in paged_light if not ld.get("doc")]
        if missing:
            pipe = r.pipeline(transaction=False)
            for ld in missing:
                pipe.get(ld["sid"])
            for ld, raw in zip(missing, pipe.execute()):
                if raw:
                    d = json.loads(raw) if not isinstance(raw, dict) else raw
                    ld["doc"] = json.loads(d) if isinstance(d, str) else d

        # --- Enrich only the page ---
        final_docs = []
        for ld in paged_light:
            sid = ld["sid"]
            doc = ld["doc"]
            if not doc:
                continue

            doc["_id"] = sid
            doc.pop("diff", None)
            doc.pop("notes", None)
            # ponytail: the list view and the chord graph read only the
            # top-level summary rows -- the per-version tree hanging under them
            # is the detail view's, and it arrives there via /diff. One FID row
            # can carry >1200 version children, which is 2 MB of pair doc nobody
            # on this endpoint looks at (154.9 MB -> 4.58 MB for a page of 50 on
            # full_arbor2). Ceiling: the doc is still GET-ed and parsed in full
            # above; moving the summaries to their own key is the real fix.
            for _field in SUMMARY_FIELDS:
                for _row in doc.get(_field) or ():
                    if isinstance(_row, dict):
                        _row.pop("children", None)

            m_a = doc.get("md5_a") or ld["m_a"]
            m_b = doc.get("md5_b") or ld["m_b"]
            coll_a = ld["coll_a"]
            coll_b = ld["coll_b"]
            doc["md5_a"] = m_a
            doc["md5_b"] = m_b
            doc["coll_a"] = coll_a
            doc["coll_b"] = coll_b

            meta_a = file_meta_cache.get((coll_a, m_a), {})
            meta_b = file_meta_cache.get((coll_b, m_b), {})
            if pool_id:
                enrich_pool_data(meta_a, pool_id)
                enrich_pool_data(meta_b, pool_id)
                enrich_pool_data(doc, pool_id)

            doc["file_name_a"] = meta_a.get("file_name", m_a)
            doc["file_name_b"] = meta_b.get("file_name", m_b)
            doc["file_parent_file_name_a"] = meta_a.get("parent_file_name")
            doc["file_parent_file_name_b"] = meta_b.get("parent_file_name")
            doc["file_related_file_name_a"] = meta_a.get("related_file_name")
            doc["file_related_file_name_b"] = meta_b.get("related_file_name")
            doc["file_parent_md5_a"] = meta_a.get("parent_md5")
            doc["file_parent_md5_b"] = meta_b.get("parent_md5")
            doc["file_related_md5_a"] = meta_a.get("related_md5")
            doc["file_related_md5_b"] = meta_b.get("related_md5")
            doc["file_tags_a"] = meta_a.get("tags", [])
            doc["file_tags_b"] = meta_b.get("tags", [])
            doc["file_user_tags_a"] = meta_a.get("user_tags", [])
            doc["file_user_tags_b"] = meta_b.get("user_tags", [])
            doc["architecture_a"] = doc.get("architecture_a") or meta_a.get(
                "language_id", ""
            )
            doc["architecture_b"] = doc.get("architecture_b") or meta_b.get(
                "language_id", ""
            )
            doc["functions_count_a"] = doc.get(
                "functions_count_a"
            ) or file_funcs_count.get((coll_a, m_a), 0)
            doc["functions_count_b"] = doc.get(
                "functions_count_b"
            ) or file_funcs_count.get((coll_b, m_b), 0)
            doc["compiler_a"] = meta_a.get("compiler") or meta_a.get("compiler_id", "")
            doc["compiler_b"] = meta_b.get("compiler") or meta_b.get("compiler_id", "")
            doc["entry_date_a"] = meta_a.get("entry_date", 0)
            doc["entry_date_b"] = meta_b.get("entry_date", 0)

            normalize_tags(doc)
            normalize_tags(
                doc,
                tag_fields=[
                    "file_tags_a",
                    "file_user_tags_a",
                    "file_tags_b",
                    "file_user_tags_b",
                ],
            )

            # sim-level tag filters (page-local; adjusts total like the legacy path)
            if (
                sim_tag_filters
                or exclude_sim_tag_filters
                or exclude_sim_static_tag_filters
                or exclude_sim_user_tag_filters
            ):
                sim_tags = set(
                    t.lower() for t in doc.get("tags", []) + doc.get("user_tags", [])
                )
                sim_static = set(t.lower() for t in doc.get("tags", []))
                sim_user = set(t.lower() for t in doc.get("user_tags", []))
                if sim_tag_filters and not all(
                    tf in sim_tags for tf in sim_tag_filters
                ):
                    total -= 1
                    continue
                if any(tf in sim_tags for tf in exclude_sim_tag_filters):
                    total -= 1
                    continue
                if any(tf in sim_static for tf in exclude_sim_static_tag_filters):
                    total -= 1
                    continue
                if any(tf in sim_user for tf in exclude_sim_user_tag_filters):
                    total -= 1
                    continue

            final_docs.append(doc)

        logging.info(
            f"BIN_SIM SEARCH | {'pool' if is_pool else 'coll'} | query:{t1-t0:.3f}s "
            f"| enrich:{time.perf_counter()-t1:.3f}s | TOTAL:{time.perf_counter()-t_start:.3f}s "
            f"| total={total} sort={f['sort_by']}"
        )
        return {"total": total, "offset": offset, "limit": limit, "results": final_docs}
    except Exception as e:
        logging.error(f"Error in search_bin_sims: {e}", exc_info=True)
        return {"error": str(e)}, 500
