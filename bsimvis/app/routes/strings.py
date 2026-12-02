"""Strings endpoints: a file's string table, per-function strings, the
string -> functions pivot, cross-file value search and analyst tagging.

Full-text search over function strings is the existing function search with
`strings=<text>` (index_config field `strings`); there is no second query path.
"""

import json

from flask import request

from bsimvis.app.services import string_service, tag_provenance
from bsimvis.app.services.redis_client import get_redis


def _collection():
    pool = request.args.get("pool")
    if pool:
        return f"global:pool:{pool}"
    return request.args.get("collection")


def _flag(name):
    """Tri-state boolean query arg: None when absent."""
    v = request.args.get(name)
    return None if v is None else v.lower() in ("1", "true", "yes")


def _with_rules(r, collection, rows):
    """Rule metadata for the YARA rules referenced by `rows`."""
    ids = [i for s in rows for i in s.get("rules") or []]
    return tag_provenance.rule_meta(ids, r) if ids else {}


def get_file_strings():
    collection, md5 = _collection(), request.args.get("md5")
    if not collection or not md5:
        return {"error": "collection and md5 are required"}, 400
    try:
        offset = max(0, int(request.args.get("offset", 0)))
        limit = max(1, min(int(request.args.get("limit", 100)), 5000))
        min_length = int(request.args.get("min_length", 0))
    except ValueError:
        return {"error": "Invalid numeric parameter"}, 400
    r = get_redis()
    page = string_service.file_strings(
        r,
        collection,
        md5,
        q=request.args.get("q"),
        encoding=request.args.get("encoding"),
        section=request.args.get("section"),
        tag=request.args.get("tag"),
        yara=_flag("yara"),
        referenced=_flag("referenced"),
        min_length=min_length,
        sort_by=request.args.get("sort_by", "addr"),
        sort_order=request.args.get("sort_order", "asc"),
        offset=offset,
        limit=limit,
    )
    page["rules"] = _with_rules(r, collection, page["strings"])
    return page


def get_function_strings():
    collection = _collection()
    md5, addr = request.args.get("md5"), request.args.get("addr")
    if not collection or not md5 or not addr:
        return {"error": "collection, md5 and addr are required"}, 400
    r = get_redis()
    rows = string_service.function_strings(r, collection, md5, addr)
    return {"strings": rows, "rules": _with_rules(r, collection, rows)}


def get_string_functions():
    """Functions that reference a string (value or id), with display fields."""
    collection, token = _collection(), request.args.get("value") or request.args.get(
        "id"
    )
    if not collection or not token:
        return {"error": "collection and value (or id) are required"}, 400
    try:
        offset = max(0, int(request.args.get("offset", 0)))
        limit = max(1, min(int(request.args.get("limit", 100)), 1000))
    except ValueError:
        return {"error": "Invalid numeric parameter"}, 400
    r = get_redis()
    everything = string_service.string_functions(r, collection, token, limit=0)
    ids = everything[offset : offset + limit]
    pipe = r.pipeline(transaction=False)
    for fid in ids:
        pipe.get(f"{fid}:meta")
    out = []
    for fid, raw in zip(ids, pipe.execute()):
        try:
            doc = json.loads(raw) if raw else {}
        except ValueError:
            doc = {}
        coll, _, rest = fid.partition(":func:")
        md5, _, addr = rest.partition(":")
        out.append(
            {
                "id": fid,
                "collection": coll,
                "file_md5": md5,
                "entrypoint_address": addr,
                "function_name": doc.get("function_name"),
                "file_name": doc.get("file_name"),
            }
        )
    return {
        "total": len(everything),
        "offset": offset,
        "limit": limit,
        "functions": out,
        "files": string_service.string_files(r, collection, token)[:200],
    }


def search_strings():
    """Distinct strings across the collection/pool: aggregated, paged, filtered
    and sorted server-side."""
    collection = _collection()
    if not collection:
        return {"error": "collection or pool is required"}, 400
    try:
        offset = max(0, int(request.args.get("offset", 0)))
        limit = max(1, min(int(request.args.get("limit", 100)), 5000))
        min_length = int(request.args.get("min_length", 0))
    except ValueError:
        return {"error": "Invalid numeric parameter"}, 400
    return string_service.list_strings(
        get_redis(),
        collection,
        q=request.args.get("q"),
        encoding=request.args.get("encoding"),
        section=request.args.get("section"),
        tag=request.args.get("tag"),
        yara=_flag("yara"),
        referenced=_flag("referenced"),
        min_length=min_length,
        sort_by=request.args.get("sort_by", "files"),
        sort_order=request.args.get("sort_order", "desc"),
        offset=offset,
        limit=limit,
    )


def _cluster_agg():
    """(aggregate, error) for the `kind` / `cluster_id` of the request."""
    from bsimvis.app.routes.bin_cluster import bin_cluster_algo
    from bsimvis.app.services import string_cluster
    from bsimvis.app.services.collection_config import resolve_collection_algo

    collection = request.args.get("collection", "main")
    kind, cid = request.args.get("kind", "file"), request.args.get("cluster_id")
    if kind not in ("file", "func"):
        return None, ({"error": "kind is file or func"}, 400)
    if not cid:
        return None, ({"error": "cluster_id is required"}, 400)
    if collection.startswith("global:pool:") or request.args.get("pool"):
        return None, ({"error": "pools are not supported yet"}, 400)
    r = get_redis()
    algo = resolve_collection_algo(collection, request.args.get("algo"))
    bin_algo = bin_cluster_algo(
        collection, request.args.get("algo"), request.args.get("axis", "overall")
    )
    members = string_cluster.members_of(r, collection, kind, bin_algo, algo, cid)
    if not members:
        return None, ({"error": "cluster not found or empty"}, 404)
    try:
        return string_cluster.aggregate(r, collection, kind, cid, members), None
    except string_cluster.TooBig as e:
        return None, (
            {"error": str(e), "needs_build": True, "members": e.n, "cap": e.cap},
            428,
        )


def get_cluster_strings():
    """Distinct strings held by a file or function cluster's members."""
    from bsimvis.app.services import string_cluster

    agg, err = _cluster_agg()
    if err:
        return err
    try:
        offset = max(0, int(request.args.get("offset", 0)))
        limit = max(1, min(int(request.args.get("limit", 100)), 1000))
        min_held = int(request.args.get("min_held", 0))
        max_held = int(request.args.get("max_held", 0))
        since = int(request.args.get("since", 0))
    except ValueError:
        return {"error": "Invalid numeric parameter"}, 400
    out = string_cluster.query(
        agg,
        q=request.args.get("q"),
        kind=request.args.get("string_kind"),
        band=request.args.get("band"),
        min_held=min_held,
        max_held=max_held,
        a=request.args.get("a"),
        b=request.args.get("b"),
        since=since,
        side=request.args.get("side"),
        sort_by=request.args.get("sort_by", "held"),
        sort_order=request.args.get("sort_order", "desc"),
        offset=offset,
        limit=limit,
    )
    tot = string_cluster.totals(
        get_redis(),
        request.args.get("collection", "main"),
        [x["id"] for x in out["strings"]],
    )
    for x in out["strings"]:
        x["funcs_total"], x["files_total"] = tot[x["id"]]
    if request.args.get("with_members") == "1":
        out["members"] = _member_labels(
            agg["members"],
            request.args.get("kind", "file"),
            request.args.get("collection", "main"),
        )
    return out


def _member_labels(ids, kind, collection):
    """[{id, file_md5, entrypoint_address, function_name, file_name}] for member ids."""
    func = kind == "func"
    if not func:
        ids = [m.rsplit(":", 1)[-1] for m in ids]
    pipe = get_redis().pipeline(transaction=False)
    for m in ids:
        pipe.get(f"{m}:meta" if func else f"{collection}:file:{m}:meta")
    out = []
    for m, raw in zip(ids, pipe.execute()):
        doc = json.loads(raw) if raw else {}
        out.append(
            {
                "id": m,
                "file_md5": m.split(":func:")[1].split(":")[0] if func else m,
                "entrypoint_address": m.rsplit(":", 1)[-1] if func else None,
                "function_name": doc.get("function_name"),
                "file_name": doc.get("file_name"),
            }
        )
    return out


def get_cluster_string_holders():
    """Members of the cluster that hold one string (`id`)."""
    from bsimvis.app.services import string_cluster

    sid = request.args.get("id")
    if not sid:
        return {"error": "id is required"}, 400
    agg, err = _cluster_agg()
    if err:
        return err
    collection = request.args.get("collection", "main")
    out = _member_labels(
        string_cluster.holders(agg, sid), request.args.get("kind", "file"), collection
    )
    return {"total": len(out), "holders": out}


def get_cluster_string_refs():
    """Functions or files that reference one string, in a cluster (`scope=cluster`)
    or in the whole collection (`scope=all`), paged. The AND of a string and a
    cluster that /api/function/search cannot do for a file cluster."""
    from bsimvis.app.routes.bin_cluster import bin_cluster_algo
    from bsimvis.app.services import string_cluster
    from bsimvis.app.services.collection_config import resolve_collection_algo

    collection = request.args.get("collection", "main")
    kind, cid = request.args.get("kind", "file"), request.args.get("cluster_id")
    sid = request.args.get("id")
    entity = request.args.get("entity", "functions")
    scope = request.args.get("scope", "cluster")
    if not sid:
        return {"error": "id is required"}, 400
    if kind not in ("file", "func") or entity not in ("functions", "files"):
        return {"error": "kind is file or func, entity functions or files"}, 400
    if scope not in ("cluster", "all"):
        return {"error": "scope is cluster or all"}, 400
    if collection.startswith("global:pool:") or request.args.get("pool"):
        return {"error": "pools are not supported yet"}, 400
    try:
        offset = max(0, int(request.args.get("offset", 0)))
        limit = max(1, min(int(request.args.get("limit", 100)), 500))
    except ValueError:
        return {"error": "Invalid numeric parameter"}, 400
    r = get_redis()
    algo = resolve_collection_algo(collection, request.args.get("algo"))
    members = None
    if scope == "cluster":
        if not cid:
            return {"error": "cluster_id is required for scope=cluster"}, 400
        bin_algo = bin_cluster_algo(
            collection, request.args.get("algo"), request.args.get("axis", "overall")
        )
        members = string_cluster.members_of(r, collection, kind, bin_algo, algo, cid)
        if not members:
            return {"error": "cluster not found or empty"}, 404
    ids = string_cluster.refs(
        r, collection, kind, algo, cid, sid, entity, scope, members
    )
    page = ids[offset : offset + limit]
    items = _member_labels(
        page, "func" if entity == "functions" else "file", collection
    )
    return {"total": len(ids), "offset": offset, "limit": limit, "items": items}
