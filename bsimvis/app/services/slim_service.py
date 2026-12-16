"""SLIM_COLLECTION: convert an existing collection to compact storage in place.

Nothing is dropped that cannot be rebuilt exactly. Every rewrite is verified against the
original before it replaces it, and anything that does not round-trip is left untouched.
Phases (each chunked, idempotent, resumable by cursor):

  functions  per function: `:source` loses its token maps, `:vec:meta` is packed,
             `:vec:raw` is deleted (when it equals the item hashes)
  flip       `compact_storage=1` on the collection, so readers derive occurrences
  features   `feature:{h}:meta` HASHes are deleted (derived from `vec:meta`)
  bin_sim    optional: `unique_to_a/b` stripped from pair docs (`fill_unique` rebuilds them)
  edges      optional: `function_search` goes off, function edge docs are deleted (the sid
             and `sim:score` give them back, `sim_edges.edge_doc`), then `edges_tail`
             deletes the edge search indexes (`involves:func`, `idx:sim`, `min_features`...)

`dry_run` counts and measures without writing. Run it on an idle collection: a build
that rewrites a blob between the read and the write is detected and that function is skipped.
"""

import copy
import json
import logging

from bsimvis.app.services import blob_store, sim_edges
from bsimvis.app.services.bin_sim_service import (
    _decode_doc,
    fill_unique,
    strip_unique,
)

PHASES = ("functions", "flip", "features", "bin_sim", "edges", "edges_tail", "done")
OPTIONAL = {"bin_sim": "bin_sim", "edges": "edges", "edges_tail": "edges"}
CHUNK = {"functions": 100, "features": 500, "bin_sim": 20, "edges": 1000}
STAT_KEYS = (
    "converted",
    "already",
    "mismatch",
    "odd",
    "changed",
    "bytes_before",
    "bytes_after",
    "vec_raw_deleted",
    "feature_meta_deleted",
    "edge_docs_deleted",
    "edge_docs_kept",
    "edge_aux_keys",
    "bin_sim_stripped",
    "bin_sim_kept",
)


def _norm_src(src):
    s = dict(src)
    if "addr_to_line" in s:
        s["addr_to_line"] = {a: sorted(v) for a, v in s["addr_to_line"].items()}
    return s


def _norm_items(items):
    out = []
    for it in items:
        it = dict(it)
        for k in blob_store.IDX_FIELDS:
            if isinstance(it.get(k), list):
                it[k] = sorted(it[k])
        out.append(it)
    return out


def slim_function(src_raw, vec_raw, raw_raw=None):
    """-> (new_src_json, new_vec_json, drop_vec_raw, status).

    status: "converted" | "already" | "mismatch" | "odd". The first two are safe to write.
    """
    try:
        src = json.loads(src_raw)
        vec = json.loads(vec_raw)
    except (TypeError, ValueError):
        return None, None, False, "odd"
    if not isinstance(src, dict) or "c_tokens" not in src:
        return None, None, False, "odd"
    legacy_vec = isinstance(vec, list)
    if legacy_vec and len(vec) == 1 and isinstance(vec[0], list):
        vec = vec[0]  # wrapped list: the reader unwraps it, so does the packer
    if legacy_vec and not all(isinstance(i, dict) for i in vec):
        return None, None, False, "odd"
    items = vec if legacy_vec else (vec.get("items") if isinstance(vec, dict) else None)
    if items is None:
        return None, None, False, "odd"
    drop_raw = False
    if raw_raw is not None:
        try:
            drop_raw = json.loads(raw_raw) == blob_store.vec_hashes(items)
        except (TypeError, ValueError):
            pass
    if "addr_to_line" not in src and not legacy_vec:
        return None, None, drop_raw, "already"

    new_src = blob_store.src_compact(src)
    new_vec = blob_store.vec_pack(vec) if legacy_vec else vec
    full = blob_store.src_full(new_src)
    if _norm_src(full) != _norm_src(src if "addr_to_line" in src else full):
        return None, None, False, "mismatch"
    if legacy_vec:
        back = blob_store.vec_unpack(new_vec, full)
        if _norm_items(back) != _norm_items(vec):
            return None, None, False, "mismatch"
    return json.dumps(new_src), json.dumps(new_vec), drop_raw, "converted"


def _add(stats, key, n=1):
    stats[key] = stats.get(key, 0) + n


def slim_functions(r, collection, cursor, dry_run, stats):
    cursor, ids = r.sscan(
        f"{collection}:all_functions", cursor=int(cursor), count=CHUNK["functions"]
    )
    fids = [i.decode() if isinstance(i, bytes) else i for i in ids]
    pipe = r.pipeline(transaction=False)
    for fid in fids:
        pipe.get(f"{fid}:source")
        pipe.get(f"{fid}:vec:meta")
        pipe.get(f"{fid}:vec:raw")
    res = pipe.execute()
    todo = []
    for i, fid in enumerate(fids):
        s_raw, v_raw, raw_raw = res[i * 3 : i * 3 + 3]
        if not s_raw or not v_raw:
            _add(stats, "odd")
            continue
        new_s, new_v, drop_raw, status = slim_function(s_raw, v_raw, raw_raw)
        _add(stats, status if status != "converted" else "converted")
        if status == "converted":
            _add(stats, "bytes_before", len(s_raw) + len(v_raw))
            _add(stats, "bytes_after", len(new_s) + len(new_v))
        if status in ("converted", "already") and drop_raw:
            _add(stats, "vec_raw_deleted")
        if status == "converted" or (status == "already" and drop_raw):
            todo.append((fid, s_raw, v_raw, new_s, new_v, drop_raw))
    if todo and not dry_run:
        # Re-read just before writing: a rebuild that touched the blob wins.
        pipe = r.pipeline(transaction=False)
        for fid, *_ in todo:
            pipe.get(f"{fid}:source")
            pipe.get(f"{fid}:vec:meta")
        cur = pipe.execute()
        w = r.pipeline(transaction=False)
        for k, (fid, s_raw, v_raw, new_s, new_v, drop_raw) in enumerate(todo):
            if cur[k * 2] != s_raw or cur[k * 2 + 1] != v_raw:
                _add(stats, "changed")
                continue
            if new_s is not None:
                w.set(f"{fid}:source", new_s)
                w.set(f"{fid}:vec:meta", new_v)
            if drop_raw:
                w.delete(f"{fid}:vec:raw")
        w.execute()
    return str(cursor), len(fids)


def slim_features(r, collection, cursor, dry_run, stats):
    cursor, ids = r.sscan(
        f"{collection}:all_features", cursor=int(cursor), count=CHUNK["features"]
    )
    keys = [(i.decode() if isinstance(i, bytes) else i) + ":meta" for i in ids]
    pipe = r.pipeline(transaction=False)
    for k in keys:
        pipe.exists(k)
    have = [k for k, e in zip(keys, pipe.execute()) if e]
    _add(stats, "feature_meta_deleted", len(have))
    if have and not dry_run:
        r.delete(*have)
    return str(cursor), len(keys)


def slim_bin_sim(r, collection, cursor, dry_run, stats):
    cursor, ids = r.sscan(
        f"{collection}:all_bin_sims", cursor=int(cursor), count=CHUNK["bin_sim"]
    )
    sids = [i.decode() if isinstance(i, bytes) else i for i in ids]
    pipe = r.pipeline(transaction=False)
    for sid in sids:
        pipe.get(sid)
    for sid, raw in zip(sids, pipe.execute()):
        doc = _decode_doc(raw)
        diff = doc.get("diff") if isinstance(doc, dict) else None
        if (
            not isinstance(diff, dict)
            or "unique_to_a" not in diff
            or doc.get("unique_derived")
        ):
            continue
        stripped = strip_unique(copy.deepcopy(doc))
        if stripped.get("unique_derived") is not True:
            continue  # container pair: keeps its rows
        back = fill_unique(r, collection, copy.deepcopy(stripped))
        same = all(
            back["diff"].get(k) == diff.get(k) for k in ("unique_to_a", "unique_to_b")
        )
        if not same:
            _add(stats, "bin_sim_kept")
            continue
        _add(stats, "bin_sim_stripped")
        if not dry_run:
            r.set(sid, json.dumps(stripped))
    return str(cursor), len(sids)


def slim_edges(r, collection, cursor, dry_run, stats):
    algo = r.hget(f"global:collection:{collection}:meta", "algo") or "unweighted_cosine"
    algo = algo.decode() if isinstance(algo, bytes) else algo
    cursor, items = r.zscan(
        f"{collection}:sim:score:{algo}", cursor=int(cursor), count=CHUNK["edges"]
    )
    sids = [(i.decode() if isinstance(i, bytes) else i, sc) for i, sc in items]
    pipe = r.pipeline(transaction=False)
    for sid, _ in sids:
        pipe.get(sid)
    gone = []
    for (sid, score), raw in zip(sids, pipe.execute()):
        if raw is None:
            continue
        doc, exp = _decode_doc(raw), sim_edges.edge_doc(collection, sid)
        same = (
            isinstance(doc, dict)
            and exp
            and all(
                doc.get(k) == exp[k] for k in ("algo", "id1", "id2", "md5_1", "md5_2")
            )
            and not doc.get("user_tags")
            and round(doc.get("score", -1), 4) == round(float(score), 4)
        )
        if same:
            gone.append(sid)
        else:
            _add(stats, "edge_docs_kept")
    _add(stats, "edge_docs_deleted", len(gone))
    if gone and not dry_run:
        r.delete(*gone)
    return str(cursor), len(sids)


def slim_edges_tail(r, collection, dry_run, stats):
    """The edge search indexes a lite collection never writes."""
    fixed = [
        f"{collection}:sim:min_features",
        f"{collection}:sim:is_cross_binary:true",
        f"{collection}:sim:is_cross_binary:false",
        f"{collection}:sim:all",
    ]
    for pat in (
        f"{collection}:sim:score_axis*",
        f"{collection}:sim:score_axes_ready*",
        f"{collection}:sim:involves:func:*",
        f"{collection}:idx:sim:*",
        f"{collection}:reg:sim:*",
        f"{collection}:cache:search:sim*",
    ):
        cursor = 0
        while True:
            cursor, keys = r.scan(cursor=cursor, match=pat, count=1000)
            fixed += [k.decode() if isinstance(k, bytes) else k for k in keys]
            if cursor == 0:
                break
    fixed = [k for k in dict.fromkeys(fixed) if r.exists(k)]
    _add(stats, "edge_aux_keys", len(fixed))
    if not dry_run:
        for i in range(0, len(fixed), 500):
            r.delete(*fixed[i : i + 500])


def slim_step(r, collection, state):
    """Runs one chunk of `state` = {phase, cursor, dry_run, bin_sim, stats}; returns
    (state, done). The caller re-enqueues the returned state until done."""
    phase = state.setdefault("phase", state.get("start") or "functions")
    state.setdefault("cursor", "0")
    dry = bool(state.get("dry_run"))
    stats = state.setdefault("stats", {})
    if phase == "functions":
        state["cursor"], _ = slim_functions(
            r, collection, state.get("cursor", "0"), dry, stats
        )
    elif phase == "features":
        state["cursor"], _ = slim_features(
            r, collection, state.get("cursor", "0"), dry, stats
        )
    elif phase == "bin_sim":
        state["cursor"], _ = slim_bin_sim(
            r, collection, state.get("cursor", "0"), dry, stats
        )
    elif phase == "edges":
        if not dry and not state.get("edges_off"):
            r.hset(f"global:collection:{collection}:meta", "function_search", "0")
        state["edges_off"] = True
        state["cursor"], _ = slim_edges(
            r, collection, state.get("cursor", "0"), dry, stats
        )
    elif phase == "edges_tail":
        slim_edges_tail(r, collection, dry, stats)
        state["cursor"] = "0"
    elif phase == "flip":
        if not dry:
            r.hset(f"global:collection:{collection}:meta", "compact_storage", "1")
        state["cursor"] = "0"
    if phase != "done" and state.get("cursor", "0") == "0":
        nxt = PHASES[PHASES.index(phase) + 1]
        while nxt in OPTIONAL and not state.get(OPTIONAL[nxt]):
            nxt = PHASES[PHASES.index(nxt) + 1]
        state["phase"], state["cursor"] = nxt, "0"
    return state, state["phase"] == "done"


def summary(state):
    s = state.get("stats", {})
    saved = s.get("bytes_before", 0) - s.get("bytes_after", 0)
    return (
        f"{'DRY RUN ' if state.get('dry_run') else ''}functions converted "
        f"{s.get('converted', 0)}, already {s.get('already', 0)}, mismatch "
        f"{s.get('mismatch', 0)}, odd {s.get('odd', 0)}, changed {s.get('changed', 0)}; "
        f"blobs {saved / 1e6:.1f} MB smaller; vec:raw {s.get('vec_raw_deleted', 0)}; "
        f"feature meta {s.get('feature_meta_deleted', 0)}; bin_sim stripped "
        f"{s.get('bin_sim_stripped', 0)} kept {s.get('bin_sim_kept', 0)}; edge docs "
        f"{s.get('edge_docs_deleted', 0)} kept {s.get('edge_docs_kept', 0)}; "
        f"edge index keys {s.get('edge_aux_keys', 0)}"
    )


def busy_jobs(r, collection):
    """Ids of pending / running jobs of the collection (slim runs on an idle one)."""
    out = []
    for jid in r.lrange(f"jobs:collection:{collection}", 0, -1):
        jid = jid.decode() if isinstance(jid, bytes) else jid
        st = r.hget(f"job:{jid}", "status")
        st = st.decode() if isinstance(st, bytes) else st
        if st in ("pending", "running"):
            out.append(jid)
    return out
