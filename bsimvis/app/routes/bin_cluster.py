import json
import logging
import time
from flask import request
from bsimvis.app.services.job_service import JobService, JobType
from bsimvis.app.services.redis_client import get_redis
from bsimvis.app.services.config_service import config_service
from bsimvis.app.services.collection_config import resolve_collection_algo
from bsimvis.app.services.index_service import get_pool_id
from bsimvis.app.services.query_syntax import parse_filter_value
from bsimvis.app.services.cluster_utils import (
    flatten_tag_distribution,
    function_count_stats,
    normalize_tag_distribution,
    cluster_tree_slice,
    cluster_children_page,
    get_tree_links,
    Tree,
    real_links,
    timeline_summary,
    name_fields,
    refresh_near_names,
    restore_default_name,
    near_chain,
)
from bsimvis.app.services.cluster_display import score as display_score
from bsimvis.app.services.index_service import parse_timestamp

job_service = JobService()


def _avg_function_count(c):
    """Sort key for the Avg Funcs column. Clusters built before the stat was
    stored have no spread, and sort as 0 rather than blocking the sort."""
    return (c.get("function_count_stats") or {}).get("avg") or 0


def _relevance(m):
    """The overview's Families rank (cluster_display.score), over the stored
    member count. Computed on read: the listing already loads every meta."""
    return round(
        display_score(m.get("member_count") or 0, m.get("cohesion_score") or 0), 4
    )


# Sorts over the timeline summary (cluster_utils.timeline_summary), on read.
# `active`: members added in the last `active_days`, then the latest addition.
_TIME_SORTS = {
    "active": lambda x: (
        (x.get("new_members") or 0, x.get("last_added"))
        if x.get("last_added")
        else None
    ),
    "last_added": lambda x: x.get("last_added"),
    "first_added": lambda x: x.get("first_added"),
    "first_seen": lambda x: x.get("first_seen"),
    "last_seen": lambda x: x.get("last_seen"),
}
# min_/max_ date filters: param suffix -> summary field.
_TIME_FILTERS = ("first_added", "last_added", "first_seen", "last_seen")


def _sort_rows(rows, sort_by, reverse):
    """Sort in place; a time sort puts clusters with no such date last, either order."""
    key = _TIME_SORTS.get(sort_by)
    if key is None:
        return False
    have = [x for x in rows if key(x) is not None]
    have.sort(key=key, reverse=reverse)
    rows[:] = have + [x for x in rows if key(x) is None]
    return True


def _pool_bin_cluster_namespace(pool, algo, axis, node_type="file"):
    """Return the writer's namespace and whether it uses collection-style keys."""
    algo = f"{algo}:{axis}" if axis != "overall" else algo
    engine = (pool.get("file_cluster_params") or {}).get(
        "cluster_algo"
    ) or config_service.get("clustering.bin_engine", "hierarchical_snn")
    if engine == "hierarchical_snn":
        algo = f"{algo}:snn"
    collection_style_keys = engine in ("hierarchical_uf", "hierarchical_snn")
    if collection_style_keys and node_type == "container":
        algo = f"{algo}:container"
    return algo, collection_style_keys


def build_bin_cluster():
    """Enqueues a binary clustering job."""
    data = request.json or {}
    collection = data.get("collection", "main")
    algo = resolve_collection_algo(collection, data.get("algo"))
    axis = data.get("axis", "overall")
    min_cluster_size = data.get(
        "min_cluster_size", config_service.get("clustering.min_cluster_size", 2)
    )

    payload = {
        "collection": collection,
        "algo": algo,
        "axis": axis,
        "min_cluster_size": min_cluster_size,
        "min_samples": data.get(
            "min_samples", config_service.get("clustering.min_samples", 1)
        ),
        "epsilon": data.get("epsilon", config_service.get("clustering.epsilon", 0.1)),
        "selection_method": data.get(
            "selection_method", config_service.get("clustering.selection_method", "eom")
        ),
        "min_sim": data.get("min_sim", config_service.get("clustering.min_sim", 0.0)),
        "min_cohesion": data.get(
            "min_cohesion", config_service.get("clustering.min_cohesion", 0.5)
        ),
    }

    job_id = job_service.create_job(JobType.CLUSTER_BINARIES, payload)
    return {"job_id": job_id, "status": "enqueued"}


def rebuild_bin_cluster():
    """Enqueues a clear + cluster pipeline for binaries."""
    data = request.json or {}
    collection = data.get("collection", "main")
    algo = resolve_collection_algo(collection, data.get("algo"))
    axis = data.get("axis", "overall")
    min_cluster_size = data.get(
        "min_cluster_size", config_service.get("clustering.min_cluster_size", 2)
    )

    tasks = [
        (
            JobType.CLEAR_BIN_CLUSTER,
            {
                "collection": collection,
                "algo": algo,
                "axis": axis,
            },
        ),
        (
            JobType.CLUSTER_BINARIES,
            {
                "collection": collection,
                "algo": algo,
                "axis": axis,
                "min_cluster_size": min_cluster_size,
                "min_samples": data.get(
                    "min_samples", config_service.get("clustering.min_samples", 1)
                ),
                "epsilon": data.get(
                    "epsilon", config_service.get("clustering.epsilon", 0.1)
                ),
                "selection_method": data.get(
                    "selection_method",
                    config_service.get("clustering.selection_method", "eom"),
                ),
                "min_sim": data.get(
                    "min_sim", config_service.get("clustering.min_sim", 0.0)
                ),
                "min_cohesion": data.get(
                    "min_cohesion", config_service.get("clustering.min_cohesion", 0.5)
                ),
            },
        ),
    ]

    pipeline_id = job_service.create_pipeline(tasks)
    return {"job_id": pipeline_id, "pipeline_id": pipeline_id, "status": "enqueued"}


def clear_bin_cluster():
    """Enqueues a binary cluster clear job."""
    data = request.json or {}
    collection = data.get("collection", "main")
    algo = resolve_collection_algo(collection, data.get("algo"))
    axis = data.get("axis", "overall")

    job_id = job_service.create_job(
        JobType.CLEAR_BIN_CLUSTER,
        {"collection": collection, "algo": algo, "axis": axis},
    )
    return {"job_id": job_id, "status": "enqueued"}


def _get_matching_ids(r, collection, level, field, val):
    # ponytail: if collection is a pool (global:pool:{pool_id}), query the registries of all collections in the pool instead.
    if collection.startswith("global:pool:"):
        pool_id = collection.split(":")[2]
        col_list = [
            c.decode() if isinstance(c, bytes) else str(c)
            for c in r.smembers(f"global:pool:{pool_id}:collections_list")
        ]
        matching_ids = set()
        for col in col_list:
            matching_ids.update(_get_matching_ids(r, col, level, field, val))
        return matching_ids

    reg_key = f"{collection}:reg:{level}:{field}"
    matching_ids = set()
    val_lower = val.lower().strip()
    if not val_lower:
        return matching_ids

    matching_buckets = []
    try:
        for bucket in r.sscan_iter(reg_key, match=f"*{val_lower}*", count=1000):
            bucket_str = bucket.decode() if isinstance(bucket, bytes) else str(bucket)
            if val_lower in bucket_str.lower():
                matching_buckets.append(bucket_str)
    except Exception as e:
        import logging

        logging.warning(f"SSCAN failed for registry {reg_key}: {e}")

    if matching_buckets:
        pipe = r.pipeline(transaction=False)
        for bucket in matching_buckets:
            # ponytail: registry already stores the full bucket_key
            pipe.smembers(bucket)
        results = pipe.execute()
        for res in results:
            if res:
                matching_ids.update(
                    m.decode() if isinstance(m, bytes) else str(m) for m in res
                )
    return matching_ids


def _shape_bin_cluster_result(m, parent, child_total):
    """meta blob -> the dict shape the UI expects (parent, has_children, distributions)."""
    return {
        "cluster_id": m.get("cluster_id"),
        "cluster_uuid": m.get("cluster_uuid"),
        "cluster_name": m.get("cluster_name"),
        "tag_id": m.get("tag_id", m.get("cluster_id")),
        "user_tags": m.get("user_tags", []),
        "note_count": m.get("note_count", 0),
        "note_owners": m.get("note_owners", []),
        "cluster_key": m.get("cluster_key"),
        **name_fields(m),
        "avg_stability": m.get("avg_stability", 0.0),
        "cohesion_score": m.get("cohesion_score", 0),
        "cohesion_axes": m.get("cohesion_axes", {}),
        "relevance": _relevance(m),
        "count": m.get("member_count"),
        "created_at": m.get("created_at"),
        "parent": parent,
        "snippet": m.get("snippet", ""),
        "sample_members": m.get("sample_members", []),
        "filename_distribution": m.get("filename_distribution", []),
        "md5_distribution": m.get("md5_distribution", []),
        "tag_distribution": normalize_tag_distribution(
            m.get("tag_distribution", {}),
            m.get("member_count") or 0,
            m.get("cohesion_score"),
        ),
        "architecture_distribution": m.get("architecture_distribution", []),
        "executable_format_distribution": m.get("executable_format_distribution", []),
        "batch_uuid_distribution": m.get("batch_uuid_distribution", []),
        "inferred_tags": m.get("inferred_tags", []),
        "function_count_stats": m.get("function_count_stats", {}),
        "timeline": m.get("timeline") or {},
        **timeline_summary(m.get("timeline")),
        "has_children": bool(child_total),
        "child_total": child_total,
        "medoid": m.get("medoid"),
        "centrality_exact": m.get("centrality_exact"),
    }


def _attach_user_tags(r, collection, algo, metas):
    """Tags and notes live in the `{collection}:cluster_tags` / `:cluster_notes`
    sidecars, keyed by uuid, so a rebuild's meta rewrite never drops them."""
    metas = list(metas)
    if not metas:
        return
    fields = [f"bin_cluster:{algo}:{m.get('cluster_uuid')}" for m in metas]
    tags = r.hmget(f"{collection}:cluster_tags", fields)
    notes = r.hmget(f"{collection}:cluster_notes", fields)
    for m, field, raw, raw_notes in zip(metas, fields, tags, notes):
        m["user_tags"] = json.loads(raw) if raw else []
        notes = json.loads(raw_notes) if raw_notes else []
        m["note_count"] = len(notes)
        m["note_owners"] = sorted({n.get("owner", "user") for n in notes})
        m["cluster_key"] = f"{collection}:{field}"


def _list_bin_clusters_slice(collection, algo, r):
    """The `slice` fast path for non-pool binary clusters -- see
    cluster.py's _list_clusters_slice / cluster_utils.cluster_tree_slice.

    ponytail: pool bin-clusters skip this (their meta key namespacing
    branches on collection_style_pool_keys, not a clean {collection}:{prefix}:
    {algo}:{cid}:meta shape); they keep the old full-scan path until a pool
    tree is reported slow too.
    """
    parent_q = request.args.get("parent", "").strip()
    if parent_q:
        width = request.args.get("width", 10, type=int)
        offset = request.args.get("offset", 0, type=int)
        tree = Tree(r, collection, algo, "bin_cluster")
        metas, total_children = cluster_children_page(
            r,
            collection,
            algo,
            parent_q,
            offset=offset,
            width=width,
            meta_prefix="bin_cluster",
            tree=tree,
        )
        _, counts = tree.info(metas)
        _attach_user_tags(r, collection, algo, metas.values())
        results = [
            _shape_bin_cluster_result(
                m, parent_q, counts.get(str(m.get("cluster_id")), 0)
            )
            for m in metas.values()
        ]
        results.sort(key=lambda x: x.get("count") or 0, reverse=True)
        return {
            "collection": collection,
            "algo": algo,
            "total": total_children,
            "results": results,
        }

    slice_uuid = request.args.get("slice", "").strip()
    up = request.args.get("up", 3, type=int)
    down = request.args.get("down", 3, type=int)
    width = request.args.get("width", 10, type=int)
    tree = Tree(r, collection, algo, "bin_cluster")
    metas, center, hidden_above = cluster_tree_slice(
        r,
        collection,
        algo,
        slice_uuid,
        up=up,
        down=down,
        width=width,
        meta_prefix="bin_cluster",
        tree=tree,
    )
    parents, counts = tree.info(metas)
    _attach_user_tags(r, collection, algo, metas.values())
    results = [
        _shape_bin_cluster_result(
            m,
            parents.get(str(m.get("cluster_id"))),
            counts.get(str(m.get("cluster_id")), 0),
        )
        for m in metas.values()
    ]
    return {
        "collection": collection,
        "algo": algo,
        "total": len(results),
        "center_cluster_id": center,
        "hidden_above": hidden_above,
        "results": results,
    }


def bin_cluster_algo(collection, requested=None, axis="overall", node_type="file"):
    """The key namespace a collection's binary clusters live under.

    Containers and files cluster in two separate graphs (a container holds no
    code of its own, so it can never share a similarity edge with a file) and
    persist under two namespaces -- see
    BinClusterService._persist_hierarchical_binary_clusters. A pool's
    namespace carries neither the engine nor the node-type suffix.
    """
    algo = resolve_collection_algo(collection, requested)
    algo = f"{algo}:{axis}" if axis != "overall" else algo
    if collection.startswith("global:pool:"):
        return algo
    if (
        config_service.get("clustering.bin_engine", "hierarchical_snn")
        == "hierarchical_snn"
    ):
        algo = f"{algo}:snn"
    return f"{algo}:container" if node_type == "container" else algo


def list_bin_clusters():
    """Lists discovered binary clusters with metadata, filtering, and sorting."""
    t_start = time.perf_counter()
    collection = request.args.get("collection", "main")
    axis = request.args.get("axis", "overall").strip().lower()
    node_type = request.args.get("node_type", "file").strip().lower()
    algo = bin_cluster_algo(collection, request.args.get("algo"), axis, node_type)
    is_pool = collection.startswith("global:pool:")

    # Filtering
    format_arg = request.args.get("format")
    q = request.args.get("q", "").lower().strip()
    tag_filters = [
        parse_filter_value("user_tags", value)
        for value in request.args.getlist("cluster_tag")
        if value.strip()
    ]
    exclude_tag_filters = [
        parse_filter_value("user_tags", value)
        for value in request.args.getlist("exclude_cluster_tag")
        if value.strip()
    ]
    inferred_filters = [
        parse_filter_value("user_tags", value)
        for value in request.args.getlist("inferred_tag")
        if value.strip()
    ]
    exclude_inferred_filters = [
        parse_filter_value("user_tags", value)
        for value in request.args.getlist("exclude_inferred_tag")
        if value.strip()
    ]
    cluster_id_q = request.args.get("cluster_id", "").lower()
    cluster_uuid_q = request.args.get("cluster_uuid", "").lower()
    cluster_name_q = request.args.get("cluster_name", "").lower()
    # Direct children of one cluster: what the detail view expands a tree node
    # with, instead of pulling every cluster in the collection to find them.
    parent_q = request.args.get("parent", "").strip()
    with_stats = request.args.get("with_stats", "false").lower() == "true"

    limit = request.args.get("limit", 100, type=int)
    offset = request.args.get("offset", 0, type=int)

    # Column-specific file member filters
    file_name_q = request.args.get("file_name", "").strip()
    file_md5_q = request.args.get("file_md5", "").strip()

    try:
        min_stability = float(request.args.get("min_stability") or 0)
        max_stability = float(request.args.get("max_stability") or 0)
        min_count = int(request.args.get("min_count") or 0)
        max_count = int(request.args.get("max_count") or 0)
        min_cohesion = float(request.args.get("min_cohesion") or 0)
        max_cohesion = float(request.args.get("max_cohesion") or 0)
        min_avg_funcs = float(request.args.get("min_avg_funcs") or 0)
        max_avg_funcs = float(request.args.get("max_avg_funcs") or 0)
        min_relevance = float(request.args.get("min_relevance") or 0)
        max_relevance = float(request.args.get("max_relevance") or 0)
        active_days = float(request.args.get("active_days") or 30)
        min_new = int(request.args.get("min_new") or 0)
        # ISO date or epoch; a bare day as max_ covers that whole day.
        time_bounds = []
        for field in _TIME_FILTERS:
            for side in ("min", "max"):
                raw = request.args.get(f"{side}_{field}")
                if not raw:
                    continue
                t = parse_timestamp(raw)
                if not t:
                    raise ValueError(raw)
                if side == "max" and len(raw.strip()) == 10 and "-" in raw:
                    t += 86_400_000 - 1
                time_bounds.append((field, side, t))
        show_parents = request.args.get("show_parents", "false").lower() == "true"
        show_children = request.args.get("show_children", "false").lower() == "true"
        show_members = request.args.get("show_members", "false").lower() == "true"
    except ValueError:
        return {"error": "Invalid numeric parameter"}, 400

    sort_by = request.args.get(
        "sort_by", "relevance"
    )  # relevance, count, stability, cohesion, functions, active, last_added, ...
    sort_order = request.args.get("sort_order", "desc").lower()

    r = get_redis()

    pool_id = request.args.get("pool") or get_pool_id(collection)
    is_pool = pool_id is not None

    if is_pool:
        from bsimvis.app.services.pool_service import pool_service

        pool = pool_service.get_pool(pool_id)
        if not pool:
            return {"error": "Pool not found"}, 404
        algo, collection_style_pool_keys = _pool_bin_cluster_namespace(
            pool, pool_service.similarity_algo(pool), axis, node_type
        )
        collection = f"global:pool:{pool_id}"
        cluster_list_key = f"global:pool:{pool_id}:bin_cluster:list:{algo}"
        meta_prefix = (
            f"global:pool:{pool_id}:bin_cluster:{algo}:"
            if collection_style_pool_keys
            else f"global:pool:{pool_id}:bin_cluster:"
        )
    else:
        if request.args.get("slice") or request.args.get("parent"):
            return _list_bin_clusters_slice(collection, algo, r)
        cluster_list_key = f"{collection}:bin_cluster:list:{algo}"
        meta_prefix = f"{collection}:bin_cluster:{algo}:"

    cids_raw = r.smembers(cluster_list_key)
    all_meta_keys = []

    if cids_raw:
        all_meta_keys = [
            f"{meta_prefix}{cid.decode() if isinstance(cid, bytes) else cid}:meta"
            for cid in cids_raw
        ]
    else:
        pattern = f"{meta_prefix}*:meta"
        cursor = 0
        while True:
            cursor, keys = r.scan(cursor=cursor, match=pattern, count=1000)
            all_meta_keys.extend(
                [k.decode() if isinstance(k, bytes) else k for k in keys]
            )
            if cursor == 0:
                break

        if all_meta_keys:
            cids_to_add = [k[len(meta_prefix) : -len(":meta")] for k in all_meta_keys]
            if cids_to_add:
                r.sadd(cluster_list_key, *cids_to_add)

    child_to_parent = {}
    parent_to_children = {}
    if is_pool:
        links_key = f"global:pool:{pool_id}:bin_cluster:tree_links:{algo}"
    else:
        links_key = f"{collection}:bin_cluster:tree_links:{algo}"

    links_raw = r.get(links_key)
    if links_raw:
        try:
            links = real_links(json.loads(links_raw))
            child_to_parent = {str(l["child"]): str(l["parent"]) for l in links}
            for l in links:
                p = str(l["parent"])
                if p not in parent_to_children:
                    parent_to_children[p] = []
                parent_to_children[p].append(str(l["child"]))
        except Exception:
            pass

    results = []
    total = 0
    if all_meta_keys:
        t_fetch = time.perf_counter()
        pipe = r.pipeline(transaction=False)
        for k in all_meta_keys:
            pipe.get(k)
        raw_metas = pipe.execute()
        logging.info(
            f"BIN_CLUSTERS | smembers+fetch {len(all_meta_keys)} metas: {time.perf_counter()-t_fetch:.3f}s"
        )

        # ponytail: stale UUID annotations are inert and sparse; prune them in
        # build finalization only if historical tagged-cluster churn grows.
        annotations = {
            key.decode() if isinstance(key, bytes) else key: value
            for key, value in (r.hgetall(f"{collection}:cluster_tags") or {}).items()
        }
        cluster_notes = {
            key.decode() if isinstance(key, bytes) else key: json.loads(value)
            for key, value in (r.hgetall(f"{collection}:cluster_notes") or {}).items()
        }
        meta_map = {}
        for meta_key, meta in zip(all_meta_keys, raw_metas):
            if not meta:
                continue
            m = json.loads(meta) if not isinstance(meta, dict) else meta
            if isinstance(m, str):
                m = json.loads(m)
            tag_field = f"bin_cluster:{algo}:{m.get('cluster_uuid')}"
            raw_tags = annotations.get(tag_field)
            m["user_tags"] = json.loads(raw_tags) if raw_tags else []
            notes = cluster_notes.get(tag_field) or []
            m["note_count"] = len(notes)
            m["note_owners"] = sorted({n.get("owner", "user") for n in notes})
            m["cluster_key"] = f"{collection}:{tag_field}"
            m["tag_id"] = meta_key[len(meta_prefix) : -len(":meta")]
            cid = str(m.get("cluster_id", ""))
            meta_map[cid] = m

        valid_nodes = set()
        now_ms = int(time.time() * 1000)
        for cid, m in meta_map.items():
            # Every meta, filtered or not: expanded parents/children show it too.
            m.update(timeline_summary(m.get("timeline"), now_ms, active_days))
            cuuid = str(m.get("cluster_uuid", ""))
            cname = str(m.get("cluster_name", ""))
            user_tags = [str(tag).lower() for tag in m.get("user_tags", [])]

            if q:
                keywords = [k for k in q.split() if k]
                match = True
                for kw in keywords:
                    yara_values = [
                        t.lower()
                        for t in flatten_tag_distribution(
                            m.get("tag_distribution") or {}, ("yara", "family")
                        )
                    ]
                    search_targets = [cid, cuuid, cname, *user_tags] + yara_values
                    if not any(kw in v.lower() for v in search_targets):
                        match = False
                        break
                if not match:
                    continue

            if any(
                not any(spec.matches(tag) for tag in user_tags) for spec in tag_filters
            ):
                continue
            if any(
                spec.matches(tag) for spec in exclude_tag_filters for tag in user_tags
            ):
                continue

            inferred = [
                str(t).lower()
                for t in (m.get("inferred_tags") or [])
                + (m.get("file_inferred_tags") or [])
            ]
            if any(
                not any(spec.matches(tag) for tag in inferred)
                for spec in inferred_filters
            ):
                continue
            if any(
                spec.matches(tag)
                for spec in exclude_inferred_filters
                for tag in inferred
            ):
                continue

            if cluster_id_q and cluster_id_q not in cid.lower():
                continue
            if parent_q and child_to_parent.get(cid) != parent_q:
                continue
            if cluster_uuid_q and cluster_uuid_q not in cuuid.lower():
                continue
            if cluster_name_q:
                yara_values = [
                    t.lower()
                    for t in flatten_tag_distribution(
                        m.get("tag_distribution") or {}, ("yara", "family")
                    )
                ]
                search_targets = [cname.lower(), (m.get("path_name") or "").lower()]
                search_targets += yara_values
                if not any(cluster_name_q in v for v in search_targets):
                    continue
            if min_stability > 0 and m.get("avg_stability", 0) < min_stability:
                continue
            if max_stability > 0 and m.get("avg_stability", 0) > max_stability:
                continue
            if min_count > 0 and m.get("member_count", 0) < min_count:
                continue
            if max_count > 0 and m.get("member_count", 0) > max_count:
                continue
            if min_cohesion > 0 and m.get("cohesion_score", 0) < min_cohesion:
                continue
            if max_cohesion > 0 and m.get("cohesion_score", 0) > max_cohesion:
                continue
            avg_funcs = _avg_function_count(m)
            if min_avg_funcs > 0 and avg_funcs < min_avg_funcs:
                continue
            if max_avg_funcs > 0 and avg_funcs > max_avg_funcs:
                continue
            if min_relevance > 0 or max_relevance > 0:
                rel = _relevance(m)
                if min_relevance > 0 and rel < min_relevance:
                    continue
                if max_relevance > 0 and rel > max_relevance:
                    continue
            if min_new > 0 and m["new_members"] < min_new:
                continue
            if any(
                m.get(field) is None
                or (m[field] < t if side == "min" else m[field] > t)
                for field, side, t in time_bounds
            ):
                continue

            valid_nodes.add(cid)

        # Filter valid_nodes by file member criteria if specified
        has_member_filters = bool(file_name_q or file_md5_q)
        if has_member_filters and valid_nodes:
            matched_fids = None
            first_filter = True

            if file_name_q:
                fids = _get_matching_ids(
                    r, collection, "file", "file_name", file_name_q
                )
                if first_filter:
                    matched_fids = fids
                    first_filter = False
                else:
                    matched_fids.intersection_update(fids)

            if file_md5_q:
                fids = _get_matching_ids(r, collection, "file", "file_md5", file_md5_q)
                if first_filter:
                    matched_fids = fids
                    first_filter = False
                else:
                    matched_fids.intersection_update(fids)

            if not matched_fids:
                valid_nodes = set()
            else:
                # ponytail: use the inverse index (file -> clusters) to avoid overfetching
                # A file's stored labels belong to its own node-type namespace,
                # and the two namespaces reuse the same numbers, so a file's
                # label would otherwise match an unrelated container cluster.
                from bsimvis.app.services import lineage_service

                containers = lineage_service.container_md5s(collection, r)
                c_pipe = r.pipeline(transaction=False)
                matched_fids_list = [
                    fid
                    for fid in matched_fids
                    if (fid.split(":")[-1] in containers) == (node_type == "container")
                ]
                for fid in matched_fids_list:
                    parts = fid.split(":")
                    md5 = parts[-1]
                    if is_pool:
                        c_pipe.smembers(
                            f"pool:{pool_id}:file:{md5}:bin_clusters:{algo}"
                        )
                    else:
                        c_pipe.smembers(f"{fid}:bin_clusters:{algo}")
                associated_clusters_raw = c_pipe.execute()

                associated_clusters = set()
                for cluster_res in associated_clusters_raw:
                    if cluster_res:
                        associated_clusters.update(
                            c.decode() if isinstance(c, bytes) else str(c)
                            for c in cluster_res
                        )
                # ponytail: pools store UUIDs in associated_clusters, while collections store raw labels. Check both.
                valid_nodes = {
                    cid
                    for cid in valid_nodes
                    if cid in associated_clusters
                    or meta_map.get(cid, {}).get("cluster_uuid") in associated_clusters
                }

        # Paginate matched nodes BEFORE expanding
        matched_results = []
        for cid in valid_nodes:
            m = meta_map.get(cid)
            if not m:
                m = {"cluster_id": cid}
            matched_results.append(m)

        reverse = sort_order == "desc"
        if _sort_rows(matched_results, sort_by, reverse):
            pass
        elif sort_by == "stability":
            matched_results.sort(
                key=lambda x: x.get("avg_stability", 0.0), reverse=reverse
            )
        elif sort_by == "count":
            matched_results.sort(
                key=lambda x: x.get("member_count", 0), reverse=reverse
            )
        elif sort_by == "cohesion":
            matched_results.sort(
                key=lambda x: x.get("cohesion_score", 0), reverse=reverse
            )
        elif sort_by == "functions":
            matched_results.sort(key=_avg_function_count, reverse=reverse)
        elif sort_by == "relevance":
            matched_results.sort(key=_relevance, reverse=reverse)
        else:
            matched_results.sort(
                key=lambda x: str(x.get("cluster_id", "")), reverse=reverse
            )

        total = len(matched_results)
        page_metas = matched_results[offset : offset + limit]

        page_nodes = set(str(m.get("cluster_id")) for m in page_metas)
        expanded_nodes = set(page_nodes)

        # Expand parents if requested
        if show_parents:
            for node in page_nodes:
                curr = node
                while curr in child_to_parent:
                    curr = child_to_parent[curr]
                    expanded_nodes.add(curr)

        # Expand children if requested
        if show_children:
            queue = list(page_nodes)
            while queue:
                curr = queue.pop(0)
                children = parent_to_children.get(curr, [])
                for child in children:
                    if child not in expanded_nodes:
                        expanded_nodes.add(child)
                        queue.append(child)

        for cid in expanded_nodes:
            m = meta_map.get(cid)
            if not m:
                m = {"cluster_id": cid}
            cluster_result = {
                "cluster_id": m.get("cluster_id"),
                "cluster_uuid": m.get("cluster_uuid"),
                "cluster_name": m.get("cluster_name"),
                "tag_id": m.get("tag_id", m.get("cluster_id")),
                "user_tags": m.get("user_tags", []),
                "note_count": m.get("note_count", 0),
                "note_owners": m.get("note_owners", []),
                "cluster_key": m.get("cluster_key"),
                **name_fields(m),
                "avg_stability": m.get("avg_stability", 0.0),
                "cohesion_score": m.get("cohesion_score", 0),
                "cohesion_axes": m.get("cohesion_axes", {}),
                "relevance": _relevance(m),
                "count": m.get("member_count"),
                "created_at": m.get("created_at"),
                "parent": child_to_parent.get(str(m.get("cluster_id"))),
                "snippet": m.get("snippet", ""),
                "sample_members": m.get("sample_members", []),
                "filename_distribution": m.get("filename_distribution", []),
                "md5_distribution": m.get("md5_distribution", []),
                "tag_distribution": normalize_tag_distribution(
                    m.get("tag_distribution", {}),
                    m.get("member_count") or 0,
                    m.get("cohesion_score"),
                ),
                "architecture_distribution": m.get("architecture_distribution", []),
                "executable_format_distribution": m.get(
                    "executable_format_distribution", []
                ),
                "batch_uuid_distribution": m.get("batch_uuid_distribution", []),
                "inferred_tags": m.get("inferred_tags", []),
                "function_count_stats": m.get("function_count_stats", {}),
                "timeline": m.get("timeline") or {},
                **{k: m.get(k) for k in ("new_members",) + _TIME_FILTERS},
                "has_children": bool(parent_to_children.get(str(m.get("cluster_id")))),
                # null until the cluster is rebuilt with centrality
                "medoid": m.get("medoid"),
                "centrality_exact": m.get("centrality_exact"),
            }
            results.append(cluster_result)

    # Sorting expanded results
    reverse = sort_order == "desc"
    if _sort_rows(results, sort_by, reverse):
        pass
    elif sort_by == "stability":
        results.sort(key=lambda x: x.get("avg_stability", 0.0), reverse=reverse)
    elif sort_by == "count":
        results.sort(key=lambda x: x.get("count") or 0, reverse=reverse)
    elif sort_by == "cohesion":
        results.sort(key=lambda x: x.get("cohesion_score", 0), reverse=reverse)
    elif sort_by == "functions":
        results.sort(key=_avg_function_count, reverse=reverse)
    elif sort_by == "relevance":
        results.sort(key=lambda x: x.get("relevance", 0), reverse=reverse)
    else:
        results.sort(key=lambda x: str(x.get("cluster_id", "")), reverse=reverse)

    page = results

    # Fetch direct members for ONLY the clusters in the current page
    if show_members and page:
        p_pipe = r.pipeline(transaction=False)
        for c in page:
            if is_pool:
                cuuid = str(c["cluster_uuid"])
                p_pipe.smembers(f"global:pool:{pool_id}:bin_cluster:{cuuid}:members")
            else:
                cid = str(c["cluster_id"])
                p_pipe.smembers(f"{collection}:bin_cluster:{algo}:{cid}:direct_members")
        direct_members_ids_list = p_pipe.execute()
        c_pipe = r.pipeline(transaction=False)
        for c in page:
            ckey = (
                f"global:pool:{pool_id}:bin_cluster:{c['cluster_uuid']}:centrality"
                if is_pool
                else f"{collection}:bin_cluster:{algo}:{c['cluster_id']}:centrality"
            )
            c_pipe.hgetall(ckey)
        centrality_list = [
            {
                (k.decode() if isinstance(k, bytes) else k): float(v)
                for k, v in (h or {}).items()
            }
            for h in c_pipe.execute()
        ]

        all_member_ids = set()
        cluster_to_member_ids = {}
        page_cids = [str(c["cluster_id"]) for c in page]
        for cid, ids_raw in zip(page_cids, direct_members_ids_list):
            if ids_raw:
                ids = [x.decode() if isinstance(x, bytes) else x for x in ids_raw]
                cluster_to_member_ids[cid] = ids
                all_member_ids.update(ids)

        member_meta_map = {}
        if all_member_ids:
            all_member_ids_list = list(all_member_ids)
            m_pipe = r.pipeline(transaction=False)
            for mid in all_member_ids_list:
                m_pipe.get(f"{mid}:meta")
                parts = mid.split(":")
                md5 = parts[-1] if len(parts) >= 3 else ""
                actual_col = parts[0]
                m_pipe.scard(f"{actual_col}:idx:file:functions:{md5}")
            raw_results = m_pipe.execute()
            for idx, mid in enumerate(all_member_ids_list):
                meta = raw_results[2 * idx]
                func_count = raw_results[2 * idx + 1]
                m = (
                    json.loads(meta)
                    if meta and not isinstance(meta, dict)
                    else (meta or {})
                )
                if isinstance(m, str):
                    try:
                        m = json.loads(m)
                    except Exception:
                        m = {}
                m["function_count"] = func_count
                member_meta_map[mid] = m

        for cluster_res, centrality in zip(page, centrality_list):
            cid = str(cluster_res["cluster_id"])
            mids = cluster_to_member_ids.get(cid, [])
            cluster_res["direct_members"] = [
                {
                    "id": mid,
                    "name": member_meta_map.get(mid, {}).get("file_name", "Unknown"),
                    "file_md5": member_meta_map.get(mid, {}).get("file_md5", ""),
                    "language_id": member_meta_map.get(mid, {}).get(
                        "language_id", "Unknown"
                    ),
                    "function_count": member_meta_map.get(mid, {}).get(
                        "function_count", 0
                    ),
                    "tags": member_meta_map.get(mid, {}).get("tags", []),
                    "user_tags": member_meta_map.get(mid, {}).get("user_tags", []),
                    "filetype": member_meta_map.get(mid, {}).get("filetype", []),
                    "centrality": centrality.get(mid),
                    **{
                        k: member_meta_map.get(mid, {}).get(k)
                        for k in ("entry_date", "first_seen", "last_seen")
                    },
                }
                for mid in mids
            ]

    # Function-count spread for clusters built before it was stored. Only the
    # cluster detail view asks (with_stats=true, one cluster), so the members
    # walk this costs stays off the listing and tooltip paths.
    if with_stats:
        for c in page:
            if c.get("function_count_stats"):
                continue
            # show_parents pulls a cluster's whole ancestor chain into the page,
            # and a root's members set is the collection. Only the cluster that
            # was asked for gets walked.
            if cluster_uuid_q and not str(c.get("cluster_uuid", "")).lower().startswith(
                cluster_uuid_q
            ):
                continue
            if is_pool:
                members_key = (
                    f"global:pool:{pool_id}:bin_cluster:{c['cluster_uuid']}:members"
                )
            else:
                members_key = (
                    f"{collection}:bin_cluster:{algo}:{c['cluster_id']}:members"
                )
            member_ids = [
                x.decode() if isinstance(x, bytes) else x
                for x in (r.smembers(members_key) or [])
            ]
            if not member_ids:
                continue
            s_pipe = r.pipeline(transaction=False)
            for mid in member_ids:
                parts = mid.split(":")
                s_pipe.scard(f"{parts[0]}:idx:file:functions:{parts[-1]}")
            c["function_count_stats"] = function_count_stats(
                [{"function_count": n} for n in s_pipe.execute()]
            )

    logging.info(
        f"BIN_CLUSTERS | total={total} | TOTAL: {time.perf_counter()-t_start:.3f}s"
    )
    response_data = {
        "collection": collection,
        "algo": algo,
        "total": total,
        "offset": offset,
        "limit": limit,
        "results": page,
    }
    if format_arg == "csv":
        from bsimvis.app.services.export_service import export_to_csv

        return export_to_csv(page, "bin_clusters")
    elif format_arg == "json":
        from bsimvis.app.services.export_service import export_to_json

        return export_to_json(response_data, "bin_clusters")
    else:
        return response_data


def get_bin_cluster_tree():
    """Returns the condensed tree for binary clustering."""
    collection = request.args.get("collection", "main")
    algo = resolve_collection_algo(collection, request.args.get("algo"))
    axis = request.args.get("axis", "overall").strip().lower()
    node_type = request.args.get("node_type", "file").strip().lower()
    algo = f"{algo}:{axis}" if axis != "overall" else algo
    pool_id = request.args.get("pool") or get_pool_id(collection)
    is_pool = pool_id is not None
    if is_pool:
        from bsimvis.app.services.pool_service import pool_service

        pool = pool_service.get_pool(pool_id)
        if not pool:
            return {"error": "Pool not found"}, 404
        algo, _ = _pool_bin_cluster_namespace(
            pool, pool_service.similarity_algo(pool), axis, node_type
        )
    if not is_pool:
        if (
            config_service.get("clustering.bin_engine", "hierarchical_snn")
            == "hierarchical_snn"
        ):
            algo = f"{algo}:snn"
        algo = f"{algo}:container" if node_type == "container" else algo

    r = get_redis()
    if is_pool:
        tree_key = f"global:pool:{pool_id}:bin_cluster:tree:{algo}"
    else:
        tree_key = f"{collection}:bin_cluster:tree:{algo}"
    tree_data = r.get(tree_key)

    if not tree_data:
        return {"error": "No tree found"}, 404

    return json.loads(tree_data)


def update_bin_cluster_meta():
    """Updates metadata for a binary cluster (e.g. rename)."""
    data = request.json or {}
    collection = data.get("collection", "main")
    algo = resolve_collection_algo(collection, data.get("algo"))
    axis = data.get("axis", "overall").strip().lower()
    node_type = (data.get("node_type") or "file").strip().lower()
    algo = f"{algo}:{axis}" if axis != "overall" else algo
    pool_id = data.get("pool") or get_pool_id(collection)
    is_pool = pool_id is not None
    if not is_pool:
        if (
            config_service.get("clustering.bin_engine", "hierarchical_snn")
            == "hierarchical_snn"
        ):
            algo = f"{algo}:snn"
        algo = f"{algo}:container" if node_type == "container" else algo
    cluster_id = data.get("cluster_id")
    cluster_name = (data.get("cluster_name") or "").strip()

    r = get_redis()
    if not cluster_id and data.get("cluster_uuid"):
        if is_pool:  # pool bin clusters are keyed by their uuid
            cluster_id = data["cluster_uuid"]
        else:
            from bsimvis.app.services.cluster_utils import resolve_cluster_id_by_uuid

            cluster_id = resolve_cluster_id_by_uuid(
                r, collection, algo, data["cluster_uuid"], meta_prefix="bin_cluster"
            )
    if not cluster_id:
        return {"error": "cluster_id or cluster_uuid required"}, 400

    if is_pool:
        meta_key = f"global:pool:{pool_id}:bin_cluster:{cluster_id}:meta"
        collection_for_tags = f"global:pool:{pool_id}"
    else:
        meta_key = f"{collection}:bin_cluster:{algo}:{cluster_id}:meta"
        collection_for_tags = collection

    meta_val = r.get(meta_key)
    if not meta_val:
        return {"error": "Cluster meta not found"}, 404

    # Empty name = back to the name the build gave it.
    meta_doc = json.loads(meta_val)
    prev_custom = (
        meta_doc.get("cluster_name") if meta_doc.get("is_custom_name") else None
    )
    if not cluster_name:
        restore_default_name(meta_doc, f"Binary Cluster {cluster_id}")
        cluster_name = meta_doc["cluster_name"]
    else:
        if "auto_name" not in meta_doc:  # legacy meta: its name was the build's
            meta_doc["auto_name"] = meta_doc.get("cluster_name")
        meta_doc.pop("name_ref", None)
        meta_doc.update(
            cluster_name=cluster_name,
            is_custom_name=True,
            name_source="analyst",
            name_basis=[],
        )
    r.set(meta_key, json.dumps(meta_doc))

    # Propagate name to all member files for filtering
    from bsimvis.app.services.index_service import _index_tag, _unindex_tag

    if is_pool:
        members_key = f"global:pool:{pool_id}:bin_cluster:{cluster_id}:members"
    else:
        members_key = f"{collection}:bin_cluster:{algo}:{cluster_id}:members"
    members = r.smembers(members_key)
    from bsimvis.app.services.cluster_utils import save_cluster_name

    save_cluster_name(
        r,
        collection_for_tags,
        "bin",
        algo,
        [m.decode() if isinstance(m, bytes) else str(m) for m in members],
        cluster_name if meta_doc["is_custom_name"] else "",
        replaces=prev_custom,
        label=cluster_id,
    )

    old_meta = json.loads(meta_val) if meta_val else {}
    old_name = old_meta.get("cluster_name")
    if old_meta.get("name_source") == "near":  # never indexed: the build's name is
        old_name = (old_meta.get("name_default") or {}).get("name") or old_meta.get(
            "auto_name"
        )

    # Fetch all members' metadata
    mid_list = [m.decode() if isinstance(m, bytes) else str(m) for m in members]
    m_pipe = r.pipeline(transaction=False)
    for mid_str in mid_list:
        m_pipe.get(f"{mid_str}:meta")
    member_metas = m_pipe.execute()

    pipe = r.pipeline(transaction=False)
    for mid_str, raw_m in zip(mid_list, member_metas):
        m = json.loads(raw_m) if raw_m else {}
        if old_name:
            _unindex_tag(
                pipe, collection_for_tags, "file", "bin_cluster_name", old_name, mid_str
            )
        _index_tag(
            pipe, collection_for_tags, "file", "bin_cluster_name", cluster_name, mid_str
        )
        m["bin_cluster_name"] = cluster_name
        pipe.set(f"{mid_str}:meta", json.dumps(m))
    pipe.execute()

    if not is_pool:  # near-identical neighbours follow the name at once
        named_key = f"{collection}:bin_cluster:named:{algo}"
        if meta_doc["is_custom_name"]:
            r.sadd(named_key, str(cluster_id))
        else:
            r.srem(named_key, str(cluster_id))
        refresh_near_names(r, collection, algo)
        from bsimvis.app.routes.home import drop_cluster_names

        drop_cluster_names(collection)

    return {"status": "success", "cluster_name": cluster_name, **name_fields(meta_doc)}


def get_bin_cluster_chain():
    """The near-identical chain around a file cluster (the near-name rule, named
    nodes included), largest first, so a rename can pick the right level."""
    from bsimvis.app.services.cluster_display import load_display_tree
    from bsimvis.app.services.cluster_utils import (
        get_cluster_metas,
        resolve_cluster_id_by_uuid,
    )
    from bsimvis.app.services.redis_client import get_queue_redis

    collection = request.args.get("collection")
    if not collection:
        return {"error": "No collection specified"}, 400
    if get_pool_id(collection):
        return {"error": "Chains are not available for pools"}, 400
    axis = request.args.get("axis", "overall").strip().lower()
    node_type = request.args.get("node_type", "file").strip().lower()
    algo = bin_cluster_algo(collection, request.args.get("algo"), axis, node_type)
    r = get_redis()
    cid = request.args.get("cluster_id")
    if not cid and request.args.get("cluster_uuid"):
        cid = resolve_cluster_id_by_uuid(
            r, collection, algo, request.args["cluster_uuid"], "bin_cluster"
        )
    if not cid:
        return {"error": "cluster_id or cluster_uuid required"}, 400

    raw = r.get(f"{collection}:bin_cluster:tree_links:{algo}")
    ch = near_chain(json.loads(raw), cid) if raw else None
    if not ch:
        return {"error": "Cluster not in the tree"}, 404
    ends = [c for c in [ch["above"], *ch["below"]] if c]
    metas = get_cluster_metas(r, collection, algo, ch["chain"] + ends, "bin_cluster")
    shown = load_display_tree(r, collection, algo, get_queue_redis())
    base = int((metas.get(str(cid)) or {}).get("member_count") or 0)

    def brief(c):
        m = metas.get(c) or {}
        return {
            "cluster_id": c,
            "cluster_uuid": m.get("cluster_uuid"),
            "member_count": int(m.get("member_count") or 0),
            "cluster_name": m.get("cluster_name"),
        }

    def row(c):
        m = metas.get(c) or {}
        b = brief(c)
        return {
            **b,
            "delta": b["member_count"] - base,
            "cohesion_score": m.get("cohesion_score"),
            "name_source": name_fields(m)["name_source"],
            "name_ref": m.get("name_ref"),
            "shown": c in shown,
            "clicked": c == str(cid),
        }

    return {
        "cluster_id": str(cid),
        "algo": algo,
        "chain": [row(c) for c in ch["chain"]],
        "above": brief(ch["above"]) if ch["above"] else None,
        "below": [brief(c) for c in ch["below"]],
    }


def list_bin_cluster_members():
    """Lists all file IDs in a specific binary cluster."""
    collection = request.args.get("collection", "main")
    algo = resolve_collection_algo(collection, request.args.get("algo"))
    axis = request.args.get("axis", "overall").strip().lower()
    node_type = request.args.get("node_type", "file").strip().lower()
    algo = f"{algo}:{axis}" if axis != "overall" else algo
    pool_id = request.args.get("pool") or get_pool_id(collection)
    is_pool = pool_id is not None
    if not is_pool:
        if (
            config_service.get("clustering.bin_engine", "hierarchical_snn")
            == "hierarchical_snn"
        ):
            algo = f"{algo}:snn"
        algo = f"{algo}:container" if node_type == "container" else algo
    cluster_id = request.args.get("cluster_id")
    limit = request.args.get("limit", 100, type=int)
    offset = request.args.get("offset", 0, type=int)

    if not cluster_id:
        return {"error": "cluster_id required"}, 400

    r = get_redis()

    if is_pool:
        cluster_set_key = f"global:pool:{pool_id}:bin_cluster:{cluster_id}:members"
    else:
        cluster_set_key = f"{collection}:bin_cluster:{algo}:{cluster_id}:members"

    total = r.scard(cluster_set_key)
    members_raw = r.smembers(cluster_set_key)
    members = [m.decode() if isinstance(m, bytes) else m for m in members_raw]
    members.sort()

    # Written at cluster build; empty on a cluster built before centrality.
    centrality = {
        (k.decode() if isinstance(k, bytes) else k): float(v)
        for k, v in r.hgetall(
            cluster_set_key[: -len(":members")] + ":centrality"
        ).items()
    }
    if request.args.get("sort") == "centrality":
        members.sort(key=lambda m: -centrality.get(m, -1.0))

    page = members[offset : offset + limit]

    results = []
    pipe = r.pipeline(transaction=False)
    for mid in page:
        # If it's a pool, the members are formatted as {coll}:{md5}
        if is_pool and ":" in mid:
            parts = mid.split(":")
            coll, md5 = parts[0], parts[1]
            pipe.get(f"{coll}:file:{md5}:meta")
        else:
            pipe.get(f"{collection}:file:{mid}:meta")
    raw_metas = pipe.execute()

    for i, meta in enumerate(raw_metas):
        m = json.loads(meta) if meta and not isinstance(meta, dict) else (meta or {})
        results.append(
            {"id": page[i], "meta": m, "centrality": centrality.get(page[i])}
        )

    medoid = None
    if centrality:
        medoid = min(centrality, key=lambda m: (-centrality[m], m))

    return {
        "cluster_id": cluster_id,
        "medoid": medoid,
        "total": total,
        "offset": offset,
        "limit": limit,
        "results": results,
    }


def get_bin_cluster_files():
    """Returns a quick sample of file metadata for a given binary cluster_uuid."""
    collection = request.args.get("collection")
    cluster_uuid = request.args.get("cluster_uuid")
    algo = resolve_collection_algo(collection, request.args.get("algo"))
    axis = request.args.get("axis", "overall").strip().lower()
    # The primary lookup below (idx:file:bin_cluster_uuid:*) needs no
    # node_type at all -- uuids are random and never collide between the
    # file and container namespaces. Only the fallback meta-scan, keyed by
    # algo, needs it.
    node_type = request.args.get("node_type", "file").strip().lower()
    algo = f"{algo}:{axis}" if axis != "overall" else algo
    pool_id = request.args.get("pool") or get_pool_id(collection)
    is_pool = pool_id is not None
    if not is_pool:
        if (
            config_service.get("clustering.bin_engine", "hierarchical_snn")
            == "hierarchical_snn"
        ):
            algo = f"{algo}:snn"
        algo = f"{algo}:container" if node_type == "container" else algo

    if not collection and not pool_id:
        return {"error": "collection or pool required"}, 400
    if not cluster_uuid:
        return {"error": "cluster_uuid required"}, 400

    if is_pool:
        collection = f"global:pool:{pool_id}"

    limit = request.args.get("limit", 100, type=int)
    offset = request.args.get("offset", 0, type=int)

    r = get_redis()
    fids_raw = None

    if is_pool:
        cluster_set_key = f"global:pool:{pool_id}:bin_cluster:{cluster_uuid}:members"
        fids_raw = r.smembers(cluster_set_key)
    else:
        bucket_key = f"{collection}:idx:file:bin_cluster_uuid:{cluster_uuid.lower()}"
        fids_raw = r.smembers(bucket_key)

        if not fids_raw:
            pattern = f"{collection}:bin_cluster:{algo}:*:meta"
            cursor = 0
            matching_cluster_id = None
            while True:
                cursor, keys = r.scan(cursor=cursor, match=pattern, count=1000)
                if keys:
                    pipe = r.pipeline(transaction=False)
                    for k in keys:
                        pipe.get(k)
                    uuids = pipe.execute()
                    for k, u_res in zip(keys, uuids):
                        u = ""
                        if u_res:
                            try:
                                u_doc = json.loads(u_res)
                                u = u_doc.get("cluster_uuid", "")
                            except:
                                u = ""
                        if isinstance(u, bytes):
                            u = u.decode()
                        if u == cluster_uuid:
                            k_str = k.decode() if isinstance(k, bytes) else k
                            parts = k_str.split(":")
                            if len(parts) >= 4:
                                matching_cluster_id = parts[-2]
                                break
                if matching_cluster_id or cursor == 0:
                    break

            if matching_cluster_id:
                cluster_set_key = (
                    f"{collection}:bin_cluster:{algo}:{matching_cluster_id}:members"
                )
                fids_raw = r.smembers(cluster_set_key)

    if not fids_raw:
        return {"files": [], "total": 0}

    fids = [fid.decode() if isinstance(fid, bytes) else fid for fid in fids_raw]
    fids.sort()

    total = len(fids)
    page = fids[offset : offset + limit]

    pipe = r.pipeline(transaction=False)
    for fid in page:
        pipe.get(f"{fid}:meta")
        parts = fid.split(":")
        md5 = parts[-1] if len(parts) >= 3 else ""
        actual_col = parts[0]
        pipe.scard(f"{actual_col}:idx:file:functions:{md5}")
    raw_metas = pipe.execute()

    files = []
    for idx, fid in enumerate(page):
        meta = raw_metas[2 * idx]
        func_count = raw_metas[2 * idx + 1]
        m = json.loads(meta) if meta and not isinstance(meta, dict) else (meta or {})
        if isinstance(m, str):
            try:
                m = json.loads(m)
            except Exception:
                m = {}
        if not m:
            m = {}

        files.append(
            {
                "file_id": m.get("file_id") or fid,
                "file_name": m.get("file_name", "Unknown"),
                "file_md5": m.get("file_md5", ""),
                "language_id": m.get("language_id", ""),
                "architecture": m.get("architecture", ""),
                "function_count": func_count,
                "filetype": m.get("filetype", []),
                "first_seen": m.get("first_seen", []),
                "tags": m.get("tags", []),
                "user_tags": m.get("user_tags", []),
            }
        )

    return {
        "files": files,
        "total": total,
        "offset": offset,
        "limit": limit,
        "collection": collection,
        "cluster_uuid": cluster_uuid,
    }


def backfill_bin_cluster_timeline():
    """Enqueues the chunked timeline backfill over a collection's stored clusters."""
    data = request.json or {}
    collection = data.get("collection") or request.args.get("collection")
    if not collection:
        return {"error": "No collection specified"}, 400
    job_id = job_service.create_job(
        JobType.BACKFILL_CLUSTER_TIMELINE, {"collection": collection}
    )
    return {"status": "processing", "job_id": job_id}


def _history_scope(args):
    """(key collection, algo_for(axis, node_type)) of a cluster history call."""
    collection = args.get("collection", "main")
    pool_id = args.get("pool") or get_pool_id(collection)
    if pool_id:
        from bsimvis.app.services.pool_service import pool_service

        pool = pool_service.get_pool(pool_id) or {}
        algo = pool_service.similarity_algo(pool)
        return f"global:pool:{pool_id}", lambda axis, node_type: (
            _pool_bin_cluster_namespace(pool, algo, axis, node_type)[0]
        )
    return collection, lambda axis, node_type: bin_cluster_algo(
        collection, args.get("algo"), axis, node_type
    )


def get_bin_cluster_history():
    """What became of a file cluster uuid, and what a live one may inherit.

    A dead uuid answers `history`: its kind (reshaped / merged / split /
    dissolved), its live successors and the tags / notes it still holds.
    A live uuid answers `inherited`: retired clusters with analyst data whose
    best successor it is, for the "copy their tags and notes here" proposal, and
    `predecessors`: every retired cluster it descends from (the History list)."""
    from bsimvis.app.services import cluster_history

    c_uuid = (request.args.get("uuid") or "").strip().lower()
    if not c_uuid:
        return {"error": "uuid required"}, 400
    r = get_redis()
    coll, algo_for = _history_scope(request.args)
    hist = cluster_history.find(r, coll, c_uuid, algo_for)
    if hist:
        hist.update(cluster_history.user_data(r, coll, hist["algo"], c_uuid))
        hist["cluster_key"] = f"{coll}:bin_cluster:{hist['algo']}:{c_uuid}"
    axis = request.args.get("axis", "overall").strip().lower()
    node_type = request.args.get("node_type", "file").strip().lower()
    inherited = cluster_history.inherited(r, coll, algo_for(axis, node_type), c_uuid)
    return {
        "uuid": c_uuid,
        "history": hist,
        "inherited": inherited,
        "predecessors": cluster_history.predecessors(
            r, coll, algo_for(axis, node_type), c_uuid
        ),
    }


def carry_bin_cluster_history():
    """Copy a retired cluster's tags / notes onto a live one, or dismiss the
    proposal. Payload: collection, pool, axis, node_type, from_uuid, to_uuid,
    tags (default true), notes (default true), dismiss (default false)."""
    from bsimvis.app.services import cluster_history

    data = request.json or {}
    src = (data.get("from_uuid") or "").strip().lower()
    dst = (data.get("to_uuid") or "").strip().lower()
    if not (src and dst) or src == dst:
        return {"error": "from_uuid and to_uuid required"}, 400
    r = get_redis()
    coll, algo_for = _history_scope(data)
    algo_ns = algo_for(
        (data.get("axis") or "overall").strip().lower(),
        (data.get("node_type") or "file").strip().lower(),
    )
    if data.get("dismiss"):
        cluster_history.dismiss(r, coll, algo_ns, src, dst)
        return {"status": "success", "added": {"tags": 0, "notes": 0}}
    added = cluster_history.carry_data(
        r, coll, algo_ns, src, dst, data.get("tags", True), data.get("notes", True)
    )
    return {"status": "success", "added": added}
