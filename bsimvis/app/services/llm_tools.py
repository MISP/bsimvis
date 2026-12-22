"""Tool layer for LLM-driven analysis.

Thin, mostly read-only wrappers around existing services/routes, exposed as
Ollama-style function-call tools. Both the interactive chat agent
(`llm_chat_service`) and the context-aware batch orchestrator
(`analysis_orchestrator`) share this one implementation of "how do we look up
a function / its neighbours / its tags" instead of each re-deriving it.

Wrappers call the existing Flask view functions in-process via
`test_request_context` rather than re-implementing their filter/query logic
(the same trick `routes/llm.py:_resolve_filters_to_ids` already uses) -- so a
schema or filter-syntax change in those views does not have to be mirrored
here.

Two different callers, two different Flask situations: the chat agent always
runs inside a live HTTP request (an app context already exists), but the
batch orchestrator runs inside `worker.py` -- a plain Python process with no
Flask app at all. `current_app` only resolves inside an *already active*
context, so it works for the former and raises for the latter. `_context_app`
reuses the live app when there is one and lazily builds a standalone instance
(cached per worker process) when there is not.
"""

import json
import logging
from urllib.parse import parse_qs

from flask import current_app, has_app_context
from werkzeug.datastructures import MultiDict

from bsimvis.app.services import lineage_service
from bsimvis.app.services.cluster_utils import bin_cluster_ns, fetch_bin_cluster_meta
from bsimvis.app.services.function_service import fetch_function_data
from bsimvis.app.services.redis_client import get_redis

logger = logging.getLogger(__name__)


def _llm_tags(tags):
    from bsimvis.app.services.tag_taxonomy import tag_namespace

    return [tag for tag in tags or [] if tag_namespace(tag) != "ip"]


_standalone_app = None


def _context_app():
    """A Flask app to build a `test_request_context` on, whether or not one
    is already running this call (see module docstring)."""
    if has_app_context():
        return current_app._get_current_object()
    global _standalone_app
    if _standalone_app is None:
        from bsimvis.app import create_app

        _standalone_app = create_app()
    return _standalone_app


def parse_func_id(func_id):
    """(collection, md5, addr) from any of the id shapes used across the app."""
    fid = func_id
    if ":func:" in fid:
        prefix, rest = (fid[4:] if fid.startswith("idx:") else fid).split(":func:", 1)
        parts = rest.split(":")
        return prefix, parts[0], parts[1]
    if ":function:" in fid:
        prefix, rest = (fid[4:] if fid.startswith("idx:") else fid).split(
            ":function:", 1
        )
        parts = rest.split(":")
        return prefix, parts[0], parts[1]
    parts = fid.split(":")
    if len(parts) < 4:
        raise ValueError(f"Invalid function id: {func_id}")
    if parts[0] == "idx":
        return parts[1], parts[3], parts[4]
    return parts[0], parts[2], parts[3]


def get_function(func_id):
    """Full context for one function: decompiled code, name, tags, notes."""
    from bsimvis.app.routes.llm import get_code_for_llm
    from bsimvis.app.services.note_service import note_service

    code_res, err = get_code_for_llm(func_id)
    if err:
        return {"error": err}

    collection, md5, addr = parse_func_id(func_id)
    _, _, meta, _ = fetch_function_data(collection, md5, addr, meta_only=True)
    meta = meta or {}
    notes = note_service.get_notes(collection, func_id) or []

    return {
        "func_id": func_id,
        "func_name": code_res["func_name"],
        "code": code_res["code"],
        "namespace": meta.get("namespace"),
        "return_type": meta.get("return_type"),
        "language_id": meta.get("language_id"),
        "decompiler_id": meta.get("decompiler_id"),
        "file_name": meta.get("file_name"),
        "file_md5": md5,
        # `tags`: static/system findings written at ingest (capa:, yara:,
        # origin:lib:, ...). `user_tags`: human- and LLM-writable.
        "tags": _llm_tags(meta.get("tags")),
        "user_tags": meta.get("user_tags") or [],
        "notes": [n.get("text") for n in notes if n.get("text")],
    }


def get_call_graph(func_id):
    """Direct callers/callees of one function (names + ids only, no code)."""
    from bsimvis.app.routes.function_code import get_function_call_graph

    with _context_app().test_request_context(
        "/api/function/call_graph", query_string={"id": func_id}
    ):
        result = get_function_call_graph()
    if isinstance(result, tuple):
        return {"error": (result[0] or {}).get("detail", "call graph lookup failed")}
    return result


def get_function_relations(func_ids, collection, algo=None, min_score=0.85):
    """Call edges and similarity edges among an arbitrary set of function ids.

    The bulk equivalent of `get_call_graph` for a whole working set at once --
    what the orchestrator uses to discover which functions in a batch call
    each other.
    """
    from bsimvis.app.routes.function_code import get_function_relations as _relations
    from bsimvis.app.services.collection_config import resolve_collection_algo

    algo = resolve_collection_algo(collection, algo)
    qs = {
        "ids": ",".join(func_ids),
        "collection": collection,
        "algo": algo,
        "min_score": str(min_score),
        # Only orchestrator callers use this wrapper, and they only read
        # call_edges -- skip the O(ids^2) pairwise similarity pass entirely.
        "sim_edges": "0",
    }
    with _context_app().test_request_context(
        "/api/function/relations", query_string=qs
    ):
        result = _relations()
    if isinstance(result, tuple):
        return {"error": (result[0] or {}).get("detail", "relations lookup failed")}
    return result


def get_similar_functions(collection, md5, address, min_score=0.9, limit=10, pool=None):
    """Nearest neighbours of one function by BSim similarity score."""
    from bsimvis.app.routes.search_similarity import similarity_search

    qs = {
        "collection": collection,
        "md5": md5,
        "address": address,
        "min_score": str(min_score),
        "limit": str(limit),
    }
    if pool:
        qs["pool"] = pool
    with _context_app().test_request_context("/api/similarity/search", query_string=qs):
        result = similarity_search()
    if isinstance(result, tuple):
        return {"error": (result[0] or {}).get("error", "similarity search failed")}
    return {
        "pairs": result.get("pairs")
        or result.get("items")
        or result.get("results")
        or [],
        "total": result.get("total"),
    }


_TAG_FILTER_KEYS = (
    "tag",
    "static_tag",
    "user_tag",
    "func_tag",
    "func_static_tag",
    "func_user_tag",
)


def search_tags(collection, q="", limit=25):
    """Substring search over the tag vocabulary itself (not functions) --
    exact tag strings and how many entities carry each.

    A YARA/capa tag carries a rule-name detail tail the family-level id
    doesn't have, e.g. `yara:trojan:cristalloaders` is stored (and only
    matched by search_functions' `tag=` filter) as the full
    `yara:trojan:cristalloaders#Windows_Trojan_CristalLoaders_652f19ab`.
    Use this to find a tag's real stored form before filtering by it, rather
    than assuming a clean family-level guess will match.
    """
    from bsimvis.app.routes.tags import list_tags

    qs = {
        "collection": collection,
        "q": q,
        "sort_by": "total_count",
        "sort_order": "desc",
    }
    with _context_app().test_request_context("/api/tags/list", query_string=qs):
        result = list_tags()
    if isinstance(result, tuple):
        return {"error": (result[0] or {}).get("error", "tag search failed")}
    items = (result.get("items") if isinstance(result, dict) else None) or []
    return {
        "tags": [
            {
                "tag": i.get("tag"),
                "function_count": i.get("function_count"),
                "total_count": i.get("total_count"),
            }
            for i in items[:limit]
        ]
    }


def search_strings(collection, q="", limit=10, kind=None):
    """Functions whose referenced strings contain `q`, plus distinct matching
    string values with how many files carry each."""
    from bsimvis.app.routes.search_function import search_functions as route
    from bsimvis.app.services import string_service
    from bsimvis.app.services.redis_client import get_redis

    qs = {"collection": collection, "limit": limit}
    if q:
        qs["strings"] = q
    if kind:
        qs["string_kind"] = kind
    with _context_app().test_request_context("/api/function/search", query_string=qs):
        result = route()
    if isinstance(result, tuple):
        return {"error": (result[0] or {}).get("error", "string search failed")}
    return {
        "functions": [
            {
                "func_id": f"{collection}:func:{f.get('file_md5')}:{f.get('entrypoint_address')}",
                "function_name": f.get("function_name"),
                "file_name": f.get("file_name"),
            }
            for f in (result.get("functions") or [])[:limit]
        ],
        "strings": [
            {"value": x["value"], "files": x["files"], "functions": x["functions"]}
            for x in string_service.list_strings(
                get_redis(), collection, q=q, kind=kind, limit=limit
            )["items"]
        ],
    }


def _expand_tag_filter_values(collection, args):
    """For each tag-axis filter value with no exact vocabulary hit, swaps in
    every real tag it's a prefix of (see `search_tags` docstring for why this
    matters). Returns the swapped-in tags for reporting, or None if nothing
    changed."""
    from bsimvis.app.routes.tags import list_tags

    expanded = []
    for key in _TAG_FILTER_KEYS:
        values = args.getlist(key)
        if not values:
            continue
        resolved = []
        for v in values:
            with _context_app().test_request_context(
                "/api/tags/list", query_string={"collection": collection, "q": v}
            ):
                result = list_tags()
            items = (result.get("items") if isinstance(result, dict) else None) or []
            tag_names = [i.get("tag") for i in items]
            if v in tag_names:
                resolved.append(v)
                continue
            prefix_matches = [t for t in tag_names if t and t.startswith(v)]
            if prefix_matches:
                resolved.extend(prefix_matches)
                expanded.extend(prefix_matches)
            else:
                resolved.append(v)
        args.setlist(key, resolved)
    return expanded or None


def search_functions(collection, filters_qs="", limit=25):
    """Function search using the same filter query string the search UI sends
    (e.g. `tag=capa:crypto&name=decrypt`)."""
    from bsimvis.app.routes.search_function import search_functions as _search

    def _run(query_args):
        query_args.setlist("collection", [collection])
        query_args.setlist("limit", [str(limit)])
        query_args.setlist("offset", ["0"])
        with _context_app().test_request_context(
            "/api/function/search", query_string=query_args.to_dict(flat=False)
        ):
            return _search()

    args = MultiDict(parse_qs(filters_qs, keep_blank_values=True))
    result = _run(args)
    if isinstance(result, tuple):
        return {"error": (result[0] or {}).get("error", "search failed")}

    funcs = result.get("functions") or []
    note = None
    # Zero hits with a tag filter present is exactly the shape of the
    # exact-match-only gap described in search_tags -- retry once against
    # each filter value's real stored form before reporting a genuine miss.
    if not funcs and any(args.getlist(k) for k in _TAG_FILTER_KEYS):
        expanded = _expand_tag_filter_values(collection, args)
        if expanded:
            result = _run(args)
            if isinstance(result, tuple):
                return {"error": (result[0] or {}).get("error", "search failed")}
            funcs = result.get("functions") or []
            if funcs:
                note = (
                    "The requested tag filter had no exact match; expanded to "
                    f"stored tag(s) it's a prefix of: {', '.join(expanded)}"
                )

    out = {
        "total": result.get("total", len(funcs)),
        "functions": [
            {
                "func_id": f.get("function_id") or f.get("id"),
                "name": f.get("function_name") or f.get("name"),
                "tags": _llm_tags(f.get("tags")),
                "user_tags": f.get("user_tags") or [],
            }
            for f in funcs
        ],
    }
    if note:
        out["note"] = note
    return out


def get_file_info(collection, file_md5):
    """Binary-level metadata: filetype, tags (av:/yara:/ip:/capa: findings),
    and cluster memberships -- ingest-time findings, not a fresh scan."""
    r = get_redis()
    raw = r.get(f"{collection}:file:{file_md5}:meta")
    if not raw:
        return {"error": "File not found"}
    file_meta = json.loads(raw) if not isinstance(raw, dict) else raw
    if isinstance(file_meta, str):
        file_meta = json.loads(file_meta)

    from bsimvis.app.services.config_service import config_service
    from bsimvis.app.services.collection_config import resolve_collection_algo

    algo = resolve_collection_algo(collection)
    if (
        config_service.get("clustering.bin_engine", "hierarchical_snn")
        == "hierarchical_snn"
    ):
        algo = f"{algo}:snn"

    is_container = bool(file_meta.get("is_container"))
    meta_by_uuid, _ = fetch_bin_cluster_meta(
        r,
        collection,
        [
            (
                r.smembers(f"{collection}:file:{file_md5}:bin_clusters:{algo}"),
                is_container,
            )
        ],
    )
    # The raw labels are ambiguous on their own (see bin_cluster_ns), so the
    # cluster is named here rather than handed over as a bare id.
    clusters = [
        {
            "cluster_uuid": cm.get("cluster_uuid"),
            "cluster_id": str(cm.get("cluster_id") or "").lstrip("c"),
            "cluster_name": cm.get("cluster_name"),
            "cohesion_score": cm.get("cohesion_score"),
            "node_type": cm.get("node_type") or "file",
        }
        for cm in meta_by_uuid.values()
    ]

    return {
        "file_md5": file_md5,
        "file_name": file_meta.get("file_name"),
        "filetype": file_meta.get("filetype"),
        "tags": file_meta.get("tags"),
        "function_count": file_meta.get("function_count"),
        "archive_paths": lineage_service.archive_paths(collection, file_md5),
        "is_container": is_container,
        "clusters": clusters,
    }


def _cluster_ns(collection, algo, node_type, axis="overall"):
    from bsimvis.app.services.collection_config import resolve_collection_algo

    algo = resolve_collection_algo(collection, algo)
    algo = f"{algo}:{axis}" if axis != "overall" else algo
    return bin_cluster_ns(algo, node_type == "container")


def get_cluster_info(
    collection, cluster_id=None, algo=None, node_type="file", cluster_uuid=None
):
    """Metadata + member distribution for a binary cluster (name, cohesion,
    tag_distribution's family/yara/ioc axes, filename distribution, the
    analyst tags / bookmarks and notes on it).

    node_type must match the one get_file_info reported for the cluster:
    container clusters are numbered independently of file clusters. A
    `cluster_uuid` a rebuild retired answers its history and successors."""
    from bsimvis.app.services import cluster_history
    from bsimvis.app.services.cluster_utils import resolve_cluster_id_by_uuid

    r = get_redis()
    ns = _cluster_ns(collection, algo, node_type)
    if not cluster_id and cluster_uuid:
        cluster_id = resolve_cluster_id_by_uuid(
            r, collection, ns, cluster_uuid.lower(), meta_prefix="bin_cluster"
        )
        if not cluster_id:
            hist = cluster_history.find(
                r,
                collection,
                cluster_uuid.lower(),
                lambda axis, nt: _cluster_ns(collection, algo, nt, axis),
            )
            if hist:
                hist.update(
                    cluster_history.user_data(
                        r, collection, hist["algo"], cluster_uuid.lower()
                    )
                )
                return {"retired": True, **hist}
            return {"error": "Cluster not found"}
    raw = r.get(f"{collection}:bin_cluster:{ns}:{cluster_id}:meta")
    if not raw:
        return {"error": "Cluster not found"}
    meta = json.loads(raw) if not isinstance(raw, dict) else raw
    if isinstance(meta, str):
        meta = json.loads(meta)
    meta.update(cluster_history.user_data(r, collection, ns, meta.get("cluster_uuid")))
    meta["cluster_key"] = f"{collection}:bin_cluster:{ns}:{meta.get('cluster_uuid')}"
    return meta


def add_cluster_note(collection, cluster_uuid, text, algo=None, node_type="file"):
    """Write an analyst note on a live file cluster (overall axis)."""
    from bsimvis.app.services.note_service import note_service

    info = get_cluster_info(
        collection, algo=algo, node_type=node_type, cluster_uuid=cluster_uuid
    )
    if info.get("error") or info.get("retired"):
        return {"error": "No live cluster with that uuid", "info": info}
    note = note_service.add_cluster_note(info["cluster_key"], text, owner="llm")
    return {"status": "success", "note": note} if note else {"error": "Empty note"}


def scan_file(path, collections=None, pools=None, scan_all=False, limit=5, timeout=900):
    """Analyse a local file and compare it to existing collections, ingesting
    nothing. Blocks until the scan worker finishes or `timeout` runs out.

    The report is trimmed for a model to read: the top `limit` scored files per
    scope plus the cluster verdicts. The full function-level rows stay in the
    scan cache, reachable at /api/scan/{id}/diff.
    """
    import os
    import time

    from bsimvis.app.routes.scan import start_scan
    from bsimvis.app.services.scan_service import get_scan_service

    if not os.path.isfile(path):
        return {"error": f"Not a file: {path}"}
    with open(path, "rb") as f:
        raw = f.read()

    query = {"file_name": [os.path.basename(path)]}
    if collections:
        query["collection"] = list(collections)
    if pools:
        query["pool"] = list(pools)
    if scan_all:
        query["all"] = ["true"]
    if not (collections or pools or scan_all):
        return {"error": "Give at least one of collections, pools, or scan_all"}

    with _context_app().test_request_context(
        "/api/scan", method="POST", data=raw, query_string=query
    ):
        started = start_scan()
    if isinstance(started, tuple):
        return {"error": (started[0] or {}).get("error", "scan rejected")}

    scan_id = started["scan_id"]
    service = get_scan_service()
    deadline = time.time() + timeout
    doc = {}
    while time.time() < deadline:
        time.sleep(2)
        doc = service.get(scan_id) or {}
        if doc.get("status") in ("completed", "failed"):
            break
    if doc.get("status") != "completed":
        return {
            "scan_id": scan_id,
            "status": doc.get("status", "unknown"),
            "error": "Scan did not finish in time; poll /api/scan/" + scan_id,
        }

    return {
        "scan_id": scan_id,
        "file_md5": doc.get("file_md5"),
        "file_name": doc.get("file_name"),
        "function_count": doc.get("function_count", 0),
        "warnings": doc.get("warnings") or [],
        "already_present": doc.get("already_present") or [],
        # An archive is scanned as one scan per file inside it: the scopes
        # below are the roll-up, and each child holds its own report.
        "children": [
            {
                "scan_id": c["scan_id"],
                "file_name": c.get("file_name"),
                "file_md5": c.get("file_md5"),
            }
            for c in doc.get("children") or []
        ],
        "scopes": [
            {
                "collection": scope["collection"],
                "files_touched": scope.get("files_touched", 0),
                "matches": [
                    {
                        "file_md5": row["file_md5"],
                        "file_name": row.get("file_name", ""),
                        "score": row.get("score"),
                        "score_code": row.get("score_code"),
                        "score_library": row.get("score_library"),
                        "matched_functions": row.get("matched_functions", 0),
                    }
                    for row in (scope.get("files") or [])[:limit]
                ],
                "would_join_bin_clusters": {
                    axis: [
                        {
                            "cluster_id": c.get("cluster_id"),
                            "cluster_name": c.get("cluster_name"),
                            "member_count": c.get("member_count", 0),
                        }
                        for c in clusters
                    ]
                    for axis, clusters in (scope.get("bin_clusters") or {}).items()
                    if clusters
                },
            }
            for scope in doc.get("scanned") or []
        ],
    }


# --- tool schemas (Ollama / OpenAI function-calling format) ----------------

TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "get_function",
            "description": (
                "Fetch full context for one function by id: decompiled code, "
                "name, existing tags, and analyst notes. Use this before "
                "judging any single function."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "func_id": {
                        "type": "string",
                        "description": "Function id, e.g. 'main:func:<md5>:<addr>'",
                    }
                },
                "required": ["func_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_call_graph",
            "description": (
                "Direct callers and callees of one function (names/ids only, "
                "no code). Use to understand a function's role before or "
                "after reading it -- e.g. is this only ever called by a "
                "single suspicious wrapper."
            ),
            "parameters": {
                "type": "object",
                "properties": {"func_id": {"type": "string"}},
                "required": ["func_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_similar_functions",
            "description": (
                "BSim nearest neighbours of one function above a similarity "
                "threshold. Use to check whether a function is near-identical "
                "to known library/stdlib code (legitimate) versus unique to "
                "this binary (custom, worth closer inspection)."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "collection": {"type": "string"},
                    "md5": {"type": "string", "description": "File md5"},
                    "address": {
                        "type": "string",
                        "description": "Function entry address",
                    },
                    "min_score": {"type": "number", "default": 0.9},
                    "limit": {"type": "integer", "default": 10},
                },
                "required": ["collection", "md5", "address"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "search_functions",
            "description": (
                "Search functions in a collection by tag/name/namespace, e.g. "
                "to find every function tagged capa:crypto, or every function "
                "named like 'decrypt*'. filters_qs uses the same query-string "
                "syntax as the app's function search (tag=, name=, namespace=). "
                "A tag filter must match the tag's exact stored string -- a "
                "YARA tag in particular can carry a rule-name detail tail you "
                "won't guess (the real tag is "
                "'yara:trojan:cristalloaders#Windows_Trojan_CristalLoaders_652f19ab', "
                "not the clean 'yara:trojan:cristalloaders'). A zero-result "
                "tag filter here automatically retries once against any real "
                "tag it's a prefix of, but search_tags is the reliable way to "
                "find a tag's exact stored form up front rather than relying "
                "on that fallback."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "collection": {"type": "string"},
                    "filters_qs": {
                        "type": "string",
                        "description": "e.g. 'tag=capa:crypto&name=decrypt'",
                    },
                    "limit": {"type": "integer", "default": 25},
                },
                "required": ["collection"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "search_strings",
            "description": (
                "Find functions that reference a string (case-insensitive "
                "substring, `*` = glob) -- URLs, file paths, error messages, "
                "C2 hostnames -- and list the distinct matching string values "
                "with their file counts. Only analyses run after strings "
                "extraction was added have strings. `kind` (ip, url, path, domain, "
                "cmd, dropper, exploit; comma list) finds addresses and paths, "
                "also inside commands and payloads."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "collection": {"type": "string"},
                    "q": {
                        "type": "string",
                        "description": "e.g. 'http://' or 'cmd.exe'",
                    },
                    "kind": {"type": "string", "description": "e.g. 'ip' or 'ip,path'"},
                    "limit": {"type": "integer", "default": 10},
                },
                "required": ["collection"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "search_tags",
            "description": (
                "Substring search over the tag VOCABULARY itself (not "
                "functions) -- returns exact tag strings and how many "
                "entities carry each. Use this before search_functions'  "
                "tag filter whenever you're not certain of a tag's exact "
                "stored form (YARA rule tags especially -- they carry a "
                "'#RuleName' detail tail the family-level id doesn't have), "
                "or to check whether a tag/rule/family you're guessing at "
                "exists in this collection at all."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "collection": {"type": "string"},
                    "q": {
                        "type": "string",
                        "description": "Substring to match against tag names, e.g. 'cristalloaders'",
                    },
                    "limit": {"type": "integer", "default": 25},
                },
                "required": ["collection", "q"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_file_info",
            "description": (
                "Binary-level metadata for a file already in the collection: "
                "filetype, tags (av:/yara:/ip:/capa: findings), cluster "
                "memberships. Ingest-time findings, not a fresh scan."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "collection": {"type": "string"},
                    "file_md5": {"type": "string"},
                },
                "required": ["collection", "file_md5"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_cluster_info",
            "description": (
                "Metadata for a binary cluster: name, cohesion score, member "
                "count, and tag_distribution (family/yara/ioc tag axes) plus "
                "filename distribution across members. Use to interpret what "
                "a function's or file's cluster membership implies."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "collection": {"type": "string"},
                    "cluster_id": {"type": "string"},
                    "cluster_uuid": {
                        "type": "string",
                        "description": "Instead of cluster_id (the id in a cluster URL)",
                    },
                    "algo": {"type": "string"},
                    "node_type": {
                        "type": "string",
                        "enum": ["file", "container"],
                        "default": "file",
                        "description": (
                            "Node type the cluster belongs to, as reported by "
                            "get_file_info. Labels collide across the two."
                        ),
                    },
                },
                "required": ["collection"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "scan_file",
            "description": (
                "Analyse a binary on disk with Ghidra and compare it against "
                "existing collections WITHOUT ingesting it. Use to answer "
                "'does this sample look like anything we already have?' for a "
                "file that is not in any collection yet. Returns the canonical "
                "BSimVis file similarity score per matched file and the "
                "clusters the sample would join. Slow: it waits for a full "
                "Ghidra analysis."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Absolute path of the binary to scan",
                    },
                    "collections": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Collections to compare against",
                    },
                    "pools": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Pools to compare against (expanded to members)",
                    },
                    "scan_all": {
                        "type": "boolean",
                        "default": False,
                        "description": "Compare against every collection",
                    },
                    "limit": {
                        "type": "integer",
                        "default": 5,
                        "description": "Matched files to report per collection",
                    },
                },
                "required": ["path"],
            },
        },
    },
]

# Write tools: the MCP server exposes them, the in-app chat agent stays read-only.
WRITE_TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "add_cluster_note",
            "description": (
                "Write an analyst note (Markdown) on a file cluster, shown in "
                "the cluster page's Notes panel. Owner is recorded as llm."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "collection": {"type": "string"},
                    "cluster_uuid": {"type": "string"},
                    "text": {"type": "string"},
                    "algo": {"type": "string"},
                },
                "required": ["collection", "cluster_uuid", "text"],
            },
        },
    },
]

DISPATCH = {
    "get_function": lambda a: get_function(a["func_id"]),
    "get_call_graph": lambda a: get_call_graph(a["func_id"]),
    "get_similar_functions": lambda a: get_similar_functions(
        a["collection"],
        a["md5"],
        a["address"],
        min_score=a.get("min_score", 0.9),
        limit=a.get("limit", 10),
    ),
    "search_functions": lambda a: search_functions(
        a["collection"], a.get("filters_qs", ""), a.get("limit", 25)
    ),
    "search_tags": lambda a: search_tags(a["collection"], a["q"], a.get("limit", 25)),
    "search_strings": lambda a: search_strings(
        a["collection"], a.get("q", ""), a.get("limit", 10), a.get("kind")
    ),
    "get_file_info": lambda a: get_file_info(a["collection"], a["file_md5"]),
    "get_cluster_info": lambda a: get_cluster_info(
        a["collection"],
        a.get("cluster_id"),
        a.get("algo"),
        a.get("node_type", "file"),
        a.get("cluster_uuid"),
    ),
    "add_cluster_note": lambda a: add_cluster_note(
        a["collection"], a["cluster_uuid"], a["text"], a.get("algo")
    ),
    "scan_file": lambda a: scan_file(
        a["path"],
        collections=a.get("collections"),
        pools=a.get("pools"),
        scan_all=a.get("scan_all", False),
        limit=a.get("limit", 5),
    ),
}


def describe_api_call(name, args):
    """Best-effort mapping of a tool call to the real HTTP endpoint it
    corresponds to, so an analyst reading the chat trace can re-run it
    directly (e.g. via curl) instead of trusting the agent's summary.

    get_function and get_cluster_info don't hit an HTTP route internally
    (direct Redis / in-process reads) -- the endpoints below are each one
    piece of what those tools return (decompiled code; cluster meta via a
    single-cluster list filter), not a byte-for-byte replay, but close
    enough for an analyst to sanity-check the lookup."""
    if name == "get_function":
        return {
            "method": "GET",
            "path": "/api/function/code",
            "query": {"id": args.get("func_id")},
        }
    if name == "get_call_graph":
        return {
            "method": "GET",
            "path": "/api/function/call_graph",
            "query": {"id": args.get("func_id")},
        }
    if name == "get_similar_functions":
        return {
            "method": "GET",
            "path": "/api/similarity/search",
            "query": {
                "collection": args.get("collection"),
                "md5": args.get("md5"),
                "address": args.get("address"),
                "min_score": args.get("min_score", 0.9),
                "limit": args.get("limit", 10),
            },
        }
    if name == "search_functions":
        query = {
            k: v[0] if len(v) == 1 else v
            for k, v in parse_qs(
                args.get("filters_qs", ""), keep_blank_values=True
            ).items()
        }
        query["collection"] = args.get("collection")
        query["limit"] = args.get("limit", 25)
        query["offset"] = 0
        return {"method": "GET", "path": "/api/function/search", "query": query}
    if name == "search_tags":
        return {
            "method": "GET",
            "path": "/api/tags/list",
            "query": {
                "collection": args.get("collection"),
                "q": args.get("q", ""),
                "sort_by": "total_count",
                "sort_order": "desc",
            },
        }
    if name == "search_strings":
        return {
            "method": "GET",
            "path": "/api/function/search",
            "query": {
                "collection": args.get("collection"),
                "strings": args.get("q"),
                "limit": args.get("limit", 10),
            },
        }
    if name == "get_file_info":
        return {
            "method": "GET",
            "path": f"/api/file/details/{args.get('file_md5')}",
            "query": {"collection": args.get("collection")},
        }
    if name == "scan_file":
        return {
            "method": "POST",
            "path": "/api/scan",
            "query": {
                "collection": args.get("collections"),
                "pool": args.get("pools"),
                "all": args.get("scan_all", False),
            },
        }
    if name == "get_cluster_info":
        return {
            "method": "GET",
            "path": "/api/bin_cluster/list",
            "query": {
                "collection": args.get("collection"),
                "cluster_id": args.get("cluster_id"),
                "algo": args.get("algo"),
            },
        }
    return None


def call_tool(name, arguments):
    """Runs one tool call and returns a JSON-serialisable result.

    Never raises: a bad tool call (unknown name, missing arg, lookup miss) is
    fed back to the model as an error string so it can retry or explain
    instead of aborting the whole conversation.
    """
    fn = DISPATCH.get(name)
    if not fn:
        return {"error": f"Unknown tool: {name}"}
    # Tools reach routes through test_request_context or Redis directly, so the
    # request hook never sees them: check the caller's role here. MCP runs with
    # no request (user None = the trusted local operator).
    from bsimvis.app.services import access_service as acc

    user = acc.current_user()
    if not acc.is_admin(user):
        known = {acc._txt(c) for c in acc.get_redis().smembers("global:collections")}
        writes = {t["function"]["name"] for t in WRITE_TOOLS}
        need = "annotate" if name in writes else "read"
        scopes = acc.request_scopes(arguments or {}, None, None, known)
        for s in scopes or {"main"}:
            if not acc.can(user, s, need):
                return {"error": f"No {need} access to {s}"}
    try:
        return fn(arguments or {})
    except Exception as e:
        logger.warning(f"llm_tools: tool {name} failed: {e}")
        return {"error": str(e)}
