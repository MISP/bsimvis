import json
import logging
import redis
import hashlib
import time
import uuid
from flask import request
from bsimvis.app.services.redis_client import get_redis
from bsimvis.app.services.index_service import (
    parse_timestamp,
    normalize_tags,
    enrich_pool_data,
    get_pool_id,
)
from bsimvis.app.services.lua_manager import lua_manager
from bsimvis.app.services.query_syntax import resolve_targets
from bsimvis.app.services.config_service import config_service
from bsimvis.app.services.collection_config import resolve_collection_algo
from bsimvis.app.services.cluster_utils import resolve_cluster_id_by_uuid
from bsimvis.app.services.tag_taxonomy import NAMESPACE_POLICY, USER_POLICY, tag_policy
from bsimvis.app.services.index_config import RETIRED_FILTER_PARAMS
from bsimvis.app.services.bin_sim_tags import LIBRARY_ORIGIN_PREFIXES, is_library_tag

DEFAULT_LIMIT = 100
DEFAULT_POOL_LIMIT = 1000000
MAX_POOL_LIMIT = 1000000

# "at least N" filters: request arg -> the numeric field's ZSET at func level.
MIN_FILTERS = {
    "min_features": "bsim_features_count",
    "min_callers": "caller_count",
    "min_callees": "callee_count",
}


def _id_sorted_page(r, key, offset, limit):
    """Id-sorted page of an unordered set, matching the Lua tiebreak.

    Same shape as the unfiltered paths in search_file/search_feature: load the
    set, sort in Python, slice. SSCAN can't replace this — it gives no stable
    ordering, so paging off it makes pages overlap and skip.

    ponytail: O(N) full-set load only on the unfiltered path, as in the sibling
    routes. all_functions is the biggest of the three sets, so if any of them
    needs a maintained id index, this one goes first.
    """
    doc_ids = sorted(
        d.decode() if isinstance(d, bytes) else str(d) for d in r.smembers(key)
    )
    return doc_ids[offset : offset + limit]


def _cluster_members_key(r, col, algo, field, val):
    """`:members` key of a cluster that has no idx:func bucket.

    hierarchical_uf only indexes each function under its cohesion-cut
    primary cluster, so lower-cohesion ancestors have a :meta and a full
    :members set but no cluster_uuid/cluster_id bucket.
    """
    base = f"{col}:cluster:{algo}"
    cid = (
        val if field == "cluster_id" else resolve_cluster_id_by_uuid(r, col, algo, val)
    )
    key = f"{base}:{cid}:members"
    return key if cid and r.exists(key) else None


def filter_ids_by_groups(r, col, groups, ids):
    """The ids, in order, that pass `groups` -- search_function.lua's filter loop
    run over a fixed id list instead of a producer scan.

    For a caller that already holds its candidates (live similarity discovery):
    the groups come from the same request parsing, so the filters mean exactly
    what they mean in /api/function/search. Read-only, no EVAL.
    """
    keep = list(ids)
    for g in groups:
        if not keep:
            break
        if g["type"] == "numeric_range":
            lo, hi = g.get("min", float("-inf")), g.get("max", float("inf"))
            scores = r.zmscore(g["key"], keep)
            keep = [i for i, s in zip(keep, scores) if lo <= float(s or 0) <= hi]
            continue
        if g["type"] != "metadata":
            continue

        hit = set()
        pipe = r.pipeline(transaction=False)
        keys = []
        file_keys = []
        subs = g.get("sub_groups") or [
            {
                "level": g.get("level"),
                "targets": g.get("targets"),
                "field": g.get("field"),
            }
        ]
        for sub in subs:
            if sub.get("keys"):
                keys.extend(sub["keys"])
            elif sub.get("level") == "file":
                file_keys.extend(
                    f"{col}:idx:file:{sub['field']}:{t}"
                    for t in sub.get("targets") or []
                )
            elif sub.get("level") == "func":
                keys.extend(
                    f"{col}:idx:func:{sub['field']}:{t}"
                    for t in sub.get("targets") or []
                )
        for key in keys:
            pipe.smismember(key, keep)
        for key in file_keys:
            pipe.smembers(key)
        out = pipe.execute() if keys or file_keys else []
        for flags in out[: len(keys)]:
            hit.update(i for i, f in zip(keep, flags) if f)
        # Lua joins a file match to its functions through idx:file:functions:{md5},
        # which is keyed by md5 alone -- so an md5 match is the same test.
        md5s = set()
        for members in out[len(keys) :]:
            for f_id in members:
                f_id = f_id.decode() if isinstance(f_id, bytes) else f_id
                if ":file:" in f_id:
                    md5s.add(f_id.split(":file:", 1)[1].split(":", 1)[0])
        if md5s:
            hit.update(i for i in keep if i.split(":")[-2] in md5s)

        keep = [i for i in keep if (i in hit) != bool(g.get("exclude"))]
    return keep


def search_functions():
    try:
        t_req_start = time.perf_counter()
        pool_id = request.args.get("pool")
        col = request.args.get("collection")
        if not col and not pool_id:
            return {"error": "No collection or pool specified"}, 400

        if pool_id:
            col = f"global:pool:{pool_id}"
        else:
            pool_id = get_pool_id(col)

        retired = [p for p in ("avtype", "yara", "cc_ip") if request.args.get(p)]
        if retired:
            return {
                "error": f"Retired filter param(s): {', '.join(retired)}. Use "
                + ", ".join(f"{p}={RETIRED_FILTER_PARAMS[p]}" for p in retired)
            }, 400

        session_id = str(uuid.uuid4())[:8]

        try:
            offset = int(request.args.get("offset", 0))
            limit = int(request.args.get("limit", DEFAULT_LIMIT))
            pool_limit = int(request.args.get("pool_limit", DEFAULT_POOL_LIMIT))
            min_cohesion = float(
                request.args.get(
                    "min_cohesion", config_service.get("clustering.min_cohesion", 0.5)
                )
            )
        except ValueError:
            return {"error": "Invalid numeric parameter"}, 400

        pool_limit = max(1, min(pool_limit, MAX_POOL_LIMIT))

        format_arg = request.args.get("format")
        if format_arg in ("csv", "json"):
            offset = 0
            limit = 100000

        # Search parameters
        from bsimvis.app.services.query_syntax import expand_q_args, split_q

        # `field:value` terms in q become their URL params (no second filter path).
        request.args = expand_q_args(request.args, "func")
        search_q = request.args.get("q", "").lower().strip()

        tag_filters = request.args.getlist("tag")
        static_tag_filters = request.args.getlist("static_tag")
        user_tag_filters = request.args.getlist("user_tag")

        # Exclusion filters (list)
        ex_tag_filters = request.args.getlist("exclude_tag")
        ex_static_tag_filters = request.args.getlist("exclude_static_tag")
        ex_user_tag_filters = request.args.getlist("exclude_user_tag")

        func_tag_filters = request.args.getlist("func_tag")
        func_static_tag_filters = request.args.getlist("func_static_tag")
        func_user_tag_filters = request.args.getlist("func_user_tag")

        file_tag_filters = request.args.getlist("file_tag")
        file_static_tag_filters = request.args.getlist("file_static_tag")
        file_user_tag_filters = request.args.getlist("file_user_tag")

        ex_func_tag_filters = request.args.getlist("exclude_func_tag")
        ex_func_static_tag_filters = request.args.getlist("exclude_func_static_tag")
        ex_func_user_tag_filters = request.args.getlist("exclude_func_user_tag")

        ex_file_tag_filters = request.args.getlist("exclude_file_tag")
        ex_file_static_tag_filters = request.args.getlist("exclude_file_static_tag")
        ex_file_user_tag_filters = request.args.getlist("exclude_file_user_tag")

        score_axis = request.args.get("score_axis", "overall").strip().lower()
        if score_axis not in {"overall", "code", "library", "content"}:
            return {"error": "Unknown score axis: " + score_axis}, 400

        tag_axes = {
            axis.strip().lower()
            for axis in request.args.getlist("tag_axis")
            if axis.strip()
        }
        known_tag_axes = {policy.axis for policy in NAMESPACE_POLICY.values()} | {
            USER_POLICY.axis
        }
        unknown_tag_axes = tag_axes - known_tag_axes
        if unknown_tag_axes:
            return {
                "error": "Unknown tag axis: " + ", ".join(sorted(unknown_tag_axes))
            }, 400

        min_filters = {}
        for _param, _field in MIN_FILTERS.items():
            try:
                _val = int(request.args.get(_param, 0))
            except (ValueError, TypeError):
                _val = 0
            if _val > 0:
                min_filters[_field] = _val

        sort_by = request.args.get("sort_by", "id")
        sort_order = request.args.get("sort_order", "desc").lower()

        r = get_redis()

        # Match mode chosen per filter value, echoed in the response so a query
        # that resolved differently than the user expected is visible instead of
        # silently returning the wrong set.
        filter_modes = []
        filter_truncated = [False]

        def get_group_targets(lvl, val, allowed_fields=None, default_kind="exact"):
            from bsimvis.app.services.index_config import BARE_Q_FIELDS, INDEX_CONFIG

            bare = not allowed_fields
            if bare:
                # Dynamically discover all fields allowed at this level from config
                allowed_fields = []
                for src_lvl, fields in INDEX_CONFIG.items():
                    for field, targets in fields.items():
                        # Bare `q` searches identity fields only (BARE_Q_FIELDS),
                        # and only the function's own: a file name copied onto
                        # every function would return all of that file's functions,
                        # and a cluster name onto every member, however loose.
                        if (
                            lvl in targets
                            and src_lvl in (lvl, "func")
                            and field in BARE_Q_FIELDS.get(src_lvl, ())
                        ):
                            from bsimvis.app.services.index_config import (
                                resolve_target_field,
                            )

                            allowed_fields.append(
                                resolve_target_field(src_lvl, lvl, field)
                            )
                # Deduplicate
                allowed_fields = list(set(allowed_fields))

            matches = []
            for field in allowed_fields:
                targets, truncated, spec = resolve_targets(
                    r, col, lvl, field, val, default_kind=default_kind
                )
                if truncated:
                    filter_truncated[0] = True
                if targets:
                    entry = spec.as_dict()
                    entry.update({"level": lvl, "field": field})
                    filter_modes.append(entry)
                    matches.append((lvl, targets, field))
            return matches

        groups_raw = []

        def add_group(sub_matches, field_name="q", exclude=False):
            if not sub_matches:
                return

            normalized_subs = []
            total_weight = 0

            for lvl, targets, field in sub_matches:
                # Estimate weight: one pipelined round trip, not one per target
                # (a broad strings= term expands to thousands of buckets).
                prefix = f"{col}:idx:{lvl}:{field}:"
                weight = 0
                try:
                    pipe = r.pipeline(transaction=False)
                    for t in targets:
                        pipe.scard(f"{prefix}{t}")
                    weight = sum(n or 0 for n in pipe.execute())
                except Exception:
                    pass

                total_weight += weight
                # No slice here. Capping the bucket list silently dropped
                # documents out of both filters and exclusions; the bound now
                # lives in query_syntax.resolve_targets, which reports when it
                # is hit. The Lua side already chunks SUNION at 5000 keys.
                normalized_subs.append(
                    {
                        "level": lvl,
                        "targets": targets,
                        "field": field,
                    }
                )

            groups_raw.append(
                {
                    "type": "metadata",
                    "field": field_name,
                    "sub_groups": normalized_subs,
                    "weight": total_weight if not exclude else 99999999,
                    "exclude": exclude,
                }
            )

        # Core Filters — config-driven
        from bsimvis.app.services.index_config import (
            get_search_paths_for_field,
            INDEX_CONFIG,
            resolve_target_field,
        )

        def _paths(field):
            return get_search_paths_for_field(field, "func")

        def _paths_for_source(source_lvl, field):
            targets = INDEX_CONFIG.get(source_lvl, {}).get(field, [])
            # ponytail: func-level tag filters must not fall back to a file-level
            # join — that returns every function in a matching file, not just the
            # one(s) actually carrying the tag.
            levels = (
                ["func"]
                if source_lvl == "func" and field in ("tags", "user_tags")
                else ["func", "file"]
            )
            path = []
            for lvl in levels:
                if lvl in targets:
                    path.append((lvl, resolve_target_field(source_lvl, lvl, field)))
            return [path] if path else []

        if score_axis == "content":
            return {
                "total": 0,
                "functions": [],
                "offset": offset,
                "limit": limit,
                "score_axis": score_axis,
                "message": "Content score applies to non-code container assets, not functions.",
            }

        if score_axis in {"code", "library"}:
            library_matches = []
            for field in ("tags", "user_tags"):
                registry = f"{col}:reg:func:{field}"
                for namespace in LIBRARY_ORIGIN_PREFIXES:
                    target = namespace[:-1]
                    bucket = f"{col}:idx:func:{field}:{target}"
                    if is_library_tag(namespace) and r.sismember(registry, bucket):
                        library_matches.append(("func", [target], field))
            if score_axis == "library":
                if not library_matches:
                    return {
                        "total": 0,
                        "functions": [],
                        "offset": offset,
                        "limit": limit,
                        "score_axis": score_axis,
                    }
                add_group(library_matches, field_name="score_axis:library")
            elif library_matches:
                add_group(library_matches, field_name="score_axis:code", exclude=True)

        if tag_axes:
            axis_matches = []
            for field in ("tags", "user_tags"):
                targets, truncated, _ = resolve_targets(r, col, "func", field, "*")
                if truncated:
                    filter_truncated[0] = True
                matching_targets = [
                    target for target in targets if tag_policy(target).axis in tag_axes
                ]
                if matching_targets:
                    axis_matches.append(("func", matching_targets, field))
            if not axis_matches:
                return {
                    "total": 0,
                    "functions": [],
                    "offset": offset,
                    "limit": limit,
                    "tag_axes": sorted(tag_axes),
                }
            add_group(axis_matches, field_name="tag_axis:" + ",".join(sorted(tag_axes)))

        # Core Filters — fully config-driven
        filter_configs = []

        # 1. Native/Propagated fields from INDEX_CONFIG
        # We want to iterate over all fields that could end up at the 'func' level
        for src_lvl, fields in INDEX_CONFIG.items():
            for field, targets in fields.items():
                if "func" in targets:
                    target_field = resolve_target_field(src_lvl, "func", field)
                    # Check if this field is in request args
                    # We handle both the target name (e.g. file_tags) and common aliases (md5 -> file_md5)
                    val = request.args.get(target_field)

                    if target_field in [
                        "file_md5",
                        "parent_md5",
                        "related_md5",
                        "file_name",
                        "parent_file_name",
                        "related_file_name",
                    ]:
                        continue

                    # Alias handling (for backward compat or convenience)
                    if not val:
                        aliases = {
                            "entrypoint_address": ["address"],
                            "function_name": ["name"],
                            "language_id": ["language"],
                            "return_type": ["ret_type"],
                            "note_owners": ["note_owner"],
                        }
                        if target_field in aliases:
                            for alias in aliases[target_field]:
                                val = request.args.get(alias)
                                if val:
                                    break

                    if val:
                        paths = _paths_for_source(src_lvl, field)
                        if paths and target_field == "function_name":
                            # analyst names are searchable by the same box
                            paths = paths + _paths_for_source("func", "user_name")
                        if paths:
                            filter_configs.append((val, target_field, paths))

        # 2. Tag-specific logic (already handled above if they are in INDEX_CONFIG, but sometimes we want union)
        # The existing code had some manual additions for unions, keeping them for now if not redundant.
        # Actually, the logic below handles tag lists which are distinct from single request.args.get()
        md5_val = request.args.get("md5") or request.args.get("file_md5")
        md5_configs = []
        if md5_val:
            md5_paths = (
                _paths_for_source("file", "file_md5")
                + _paths_for_source("file", "parent_md5")
                + _paths_for_source("file", "related_md5")
            )
            md5_configs = [([md5_val], "any_md5", md5_paths)]

        file_name_val = request.args.get("file_name")
        file_name_configs = []
        if file_name_val:
            file_name_paths = (
                _paths_for_source("file", "file_name")
                + _paths_for_source("file", "parent_file_name")
                + _paths_for_source("file", "related_file_name")
            )
            file_name_configs = [([file_name_val], "any_file_name", file_name_paths)]

        tag_filter_configs = (
            md5_configs
            + file_name_configs
            + [
                (tag_filters, "tag", _paths("tags") + _paths("user_tags")),
                (static_tag_filters, "static_tag", _paths("tags")),
                (user_tag_filters, "user_tag", _paths("user_tags")),
                (
                    func_tag_filters,
                    "func_tag",
                    _paths_for_source("func", "tags")
                    + _paths_for_source("func", "user_tags"),
                ),
                (
                    func_static_tag_filters,
                    "func_static_tag",
                    _paths_for_source("func", "tags"),
                ),
                (
                    func_user_tag_filters,
                    "func_user_tag",
                    _paths_for_source("func", "user_tags"),
                ),
                (
                    file_tag_filters,
                    "file_tag",
                    _paths_for_source("file", "tags")
                    + _paths_for_source("file", "user_tags"),
                ),
                (
                    file_static_tag_filters,
                    "file_static_tag",
                    _paths_for_source("file", "tags"),
                ),
                (
                    file_user_tag_filters,
                    "file_user_tag",
                    _paths_for_source("file", "user_tags"),
                ),
            ]
        )
        for tfc in tag_filter_configs:
            if tfc[0]:
                filter_configs.append(tfc)

        # Functions of the files of one file cluster (a file-level join, like md5).
        bin_uuid = request.args.get("bin_cluster_uuid")
        if bin_uuid:
            filter_configs.append(
                (
                    bin_uuid,
                    "bin_cluster_uuid",
                    _paths_for_source("file", "bin_cluster_uuid"),
                )
            )

        # Folder, or any text of the path, the file had in its archive.
        for param in ("dir", "path"):
            if request.args.get(param):
                filter_configs.append(
                    (
                        request.args[param],
                        param,
                        _paths_for_source("file", "archive_paths"),
                    )
                )

        for f_v, label, paths in filter_configs:
            if not f_v:
                continue
            vals = f_v if isinstance(f_v, list) else [f_v]
            for val in vals:
                if not val:
                    continue
                all_matches = []
                for path in paths:
                    for i, (lvl, physical_field) in enumerate(path):
                        matches = get_group_targets(
                            lvl,
                            val,
                            allowed_fields=[physical_field],
                            default_kind=("substring" if label == "path" else "exact"),
                        )
                        if matches:
                            if i > 0:
                                logging.info(
                                    f"FUNC SEARCH | {session_id} | Fallback triggered! '{physical_field}={val}' wasn't found natively at '{path[0][0]}', successfully joined via '{lvl}'."
                                )
                            all_matches.extend(matches)
                            break  # stop at first level that returns results

                if not all_matches and label in ("cluster_uuid", "cluster_id"):
                    members_key = _cluster_members_key(
                        r,
                        col,
                        resolve_collection_algo(col, request.args.get("algo")),
                        label,
                        val,
                    )
                    if members_key:
                        groups_raw.append(
                            {
                                "type": "metadata",
                                "field": f"{label}:{val}",
                                "sub_groups": [
                                    {"level": "func", "keys": [members_key]}
                                ],
                                "weight": r.scard(members_key),
                                "exclude": False,
                            }
                        )
                        continue

                if not all_matches:
                    logging.info(
                        f"FUNC SEARCH | {session_id} | Filter '{label}={val}' matched 0."
                    )
                    return {
                        "total": 0,
                        "functions": [],
                        "offset": offset,
                        "limit": limit,
                    }

                add_group(all_matches, field_name=f"{label}:{val}")

        # One exact string: the functions that reference it (`strings=` matches
        # bucket text, which lowercases and cuts long values).
        string_id = request.args.get("string_id")
        if string_id:
            skey = f"{col}:idx:string:value:{string_id}"
            n = r.scard(skey)
            if not n:
                return {"total": 0, "functions": [], "offset": offset, "limit": limit}
            groups_raw.append(
                {
                    "type": "metadata",
                    "field": f"string_id:{string_id}",
                    "sub_groups": [{"level": "func", "keys": [skey]}],
                    "weight": n,
                    "exclude": False,
                }
            )

        # Strings of a kind (ip, path, ...): functions referencing any of them.
        string_kind = request.args.get("string_kind")
        if string_kind:
            from bsimvis.app.services.string_service import kind_sids

            keys = [
                f"{col}:idx:string:value:{sid}"
                for sid in kind_sids(r, col, string_kind)
            ]
            pipe = r.pipeline(transaction=False)
            for k in keys:
                pipe.scard(k)
            n = sum(pipe.execute())
            if not n:
                return {"total": 0, "functions": [], "offset": offset, "limit": limit}
            groups_raw.append(
                {
                    "type": "metadata",
                    "field": f"string_kind:{string_kind}",
                    "sub_groups": [{"level": "func", "keys": keys}],
                    "weight": n,
                    "exclude": False,
                }
            )

        # Exclusions — config-driven
        exclude_configs = [
            (ex_tag_filters, "ex_tag", _paths("tags") + _paths("user_tags")),
            (ex_static_tag_filters, "ex_static_tag", _paths("tags")),
            (ex_user_tag_filters, "ex_user_tag", _paths("user_tags")),
            (
                ex_func_tag_filters,
                "ex_func_tag",
                _paths_for_source("func", "tags")
                + _paths_for_source("func", "user_tags"),
            ),
            (
                ex_func_static_tag_filters,
                "ex_func_static_tag",
                _paths_for_source("func", "tags"),
            ),
            (
                ex_func_user_tag_filters,
                "ex_func_user_tag",
                _paths_for_source("func", "user_tags"),
            ),
            (
                ex_file_tag_filters,
                "ex_file_tag",
                _paths_for_source("file", "tags")
                + _paths_for_source("file", "user_tags"),
            ),
            (
                ex_file_static_tag_filters,
                "ex_file_static_tag",
                _paths_for_source("file", "tags"),
            ),
            (
                ex_file_user_tag_filters,
                "ex_file_user_tag",
                _paths_for_source("file", "user_tags"),
            ),
        ]

        for ex_v, label, paths in exclude_configs:
            if not ex_v:
                continue
            vals = ex_v if isinstance(ex_v, list) else [ex_v]
            for val in vals:
                if not val:
                    continue
                all_matches = []
                for path in paths:
                    for i, (lvl, physical_field) in enumerate(path):
                        matches = get_group_targets(
                            lvl, val, allowed_fields=[physical_field]
                        )
                        if matches:
                            if i > 0:
                                logging.info(
                                    f"FUNC SEARCH | {session_id} | Fallback triggered (Exclude)! '{physical_field}={val}' wasn't found natively at '{path[0][0]}', successfully joined via '{lvl}'."
                                )
                            all_matches.extend(matches)
                            break
                if all_matches:
                    add_group(all_matches, field_name=f"{label}:{val}", exclude=True)

        # Global search q
        if search_q:
            from bsimvis.app.services.index_config import INDEX_CONFIG

            all_levels = list(INDEX_CONFIG.keys())

            for word in split_q(search_q)[0]:
                all_matches = []
                for lvl in all_levels:
                    # Free-text box: a bare word stays a substring search.
                    matches = get_group_targets(lvl, word, default_kind="substring")
                    if matches:
                        all_matches.extend(matches)

                if not all_matches:
                    return {
                        "total": 0,
                        "functions": [],
                        "offset": offset,
                        "limit": limit,
                        "q": search_q,
                    }

                add_group(all_matches, field_name=f"q({word})")

        # Numeric range filters
        for field, min_val in min_filters.items():
            num_key = f"{col}:idx:func:{field}"
            weight = r.zcount(num_key, min_val, "+inf") or 1000
            groups_raw.append(
                {
                    "type": "numeric_range",
                    "key": num_key,
                    "min": min_val,
                    "weight": weight,
                }
            )

        restrict_ids = request.args.getlist("ids")
        if restrict_ids:
            return {"ids": filter_ids_by_groups(r, col, groups_raw, restrict_ids)}

        if not groups_raw:
            all_key = f"{col}:all_functions"
            total = r.scard(all_key)
            pool_truncated = False

            if sort_by != "id":
                sort_key = f"{col}:idx:func:{sort_by}"
                sorted_total = r.zcard(sort_key)
                if sorted_total:
                    total = sorted_total
                    doc_ids = (
                        r.zrevrange(sort_key, offset, offset + limit - 1)
                        if sort_order == "desc"
                        else r.zrange(sort_key, offset, offset + limit - 1)
                    )
                else:
                    doc_ids = _id_sorted_page(r, all_key, offset, limit)
            else:
                doc_ids = _id_sorted_page(r, all_key, offset, limit)
        else:
            # Lua Exec
            search_script = lua_manager.get_script("search_function")
            if not search_script:
                # Fallback to manual reload if script not found (first time)
                lua_manager.register_all()
                search_script = lua_manager.get_script("search_function")

            lua_config = {
                "collection": col,
                "pool_limit": pool_limit,
                "groups": sorted(groups_raw, key=lambda x: x["weight"]),
                "offset": offset,
                "limit": limit,
                "sort_by": sort_by,
                "sort_order": sort_order,
            }

            try:
                res = search_script(keys=[], args=[json.dumps(lua_config)])
                total = res[0]
                pool_truncated = bool(res[1])
                doc_ids = res[2]
            except Exception as e:
                logging.error(f"FUNC LUA SEARCH CRASH: {e}")
                return {"error": str(e)}, 500

        # --- ENRICHMENT (Optimized & Deduplicated) ---
        t_enrich_start = time.perf_counter()

        # Phase 1: Fetch Function Metadata & Cluster Scores (Bulk)
        f_pipe = r.pipeline(transaction=False)
        for doc_id in doc_ids:
            f_pipe.get(f"{doc_id}:meta")
            if col.startswith("global:pool:"):
                f_pipe.hgetall(f"{col}:{doc_id}:cluster_scores")
            else:
                f_pipe.hgetall(f"{doc_id}:cluster_scores")

        f_results_raw = f_pipe.execute()

        f_meta_list = []  # List of {doc_id, meta, scores}
        unique_md5s = set()
        unique_cluster_ids = set()

        for i, doc_id in enumerate(doc_ids):
            m_json = f_results_raw[i * 2]
            scores_raw = f_results_raw[i * 2 + 1] or {}

            meta = (
                json.loads(m_json)
                if m_json and not isinstance(m_json, dict)
                else (m_json or {})
            )
            if isinstance(meta, str):
                meta = json.loads(meta)

            scores = {}
            for k, v in scores_raw.items():
                k_str = k.decode() if isinstance(k, bytes) else k
                scores[k_str] = float(v)
                unique_cluster_ids.add(k_str)

            f_meta_list.append({"doc_id": doc_id, "meta": meta, "scores": scores})
            if meta.get("file_md5"):
                # File docs live in the origin collection; a pool owns none, so
                # key the map by (collection, md5) taken from the function id.
                unique_md5s.add((doc_id.split(":")[0], meta["file_md5"]))

        # Phase 2: Fetch File Metadata (DEDUPLICATED)
        file_meta_map = {}
        if unique_md5s:
            file_pipe = r.pipeline(transaction=False)
            md5_list = list(unique_md5s)
            for f_coll, md5 in md5_list:
                file_pipe.get(f"{f_coll}:file:{md5}:meta")
            file_results = file_pipe.execute()
            for (f_coll, md5), res in zip(md5_list, file_results):
                fm = (
                    json.loads(res)
                    if res and not isinstance(res, dict)
                    else (res or {})
                )
                if isinstance(fm, str):
                    fm = json.loads(fm)
                file_meta_map[f"{f_coll}:{md5}"] = fm

        # Phase 3: Fetch Cluster Metadata (DEDUPLICATED), filtered by min_cohesion
        cluster_meta_map = {}
        algo = resolve_collection_algo(col, request.args.get("algo"))
        if unique_cluster_ids:
            c_pipe = r.pipeline(transaction=False)
            c_list = list(unique_cluster_ids)
            for cid in c_list:
                c_pipe.get(f"{col}:cluster:{algo}:{cid}:meta")
            c_results = c_pipe.execute()
            for cid, res in zip(c_list, c_results):
                cm = (
                    json.loads(res)
                    if res and not isinstance(res, dict)
                    else (res or {})
                )
                if isinstance(cm, str):
                    cm = json.loads(cm)
                # Apply cohesion threshold server-side
                if (cm.get("cohesion_score") or 0) >= min_cohesion:
                    for k in list(cm.keys()):
                        if k.endswith("_distribution"):
                            del cm[k]
                    cluster_meta_map[cid] = cm

        # Phase 4: Final Assembly
        functions_list = []
        for f_data in f_meta_list:
            doc_id = f_data["doc_id"]
            meta = f_data["meta"]
            scores = f_data["scores"]

            if not meta:
                continue

            # File tags enrichment
            md5 = meta.get("file_md5")
            file_meta = file_meta_map.get(f"{doc_id.split(':')[0]}:{md5}", {})
            if pool_id:
                enrich_pool_data(file_meta, pool_id)
            meta["file_tags"] = file_meta.get("tags", [])
            meta["file_user_tags"] = file_meta.get("user_tags", [])

            # ID construction
            addr = meta.get("entrypoint_address")
            b_uuid = meta.get("batch_uuid")
            if md5 and addr and "function_id" not in meta:
                meta["function_id"] = f"{col}:func:{md5}:{addr}"
            if md5 and "file_id" not in meta:
                meta["file_id"] = f"{col}:file:{md5}"
            if b_uuid and "batch_id" not in meta:
                meta["batch_id"] = f"{col}:batch:{b_uuid}"

            normalize_tags(meta)
            normalize_tags(meta, tag_fields=["file_tags", "file_user_tags"])

            if pool_id:
                enrich_pool_data(meta, pool_id)

            # Enforce Unix timestamps
            for field in ["entry_date", "file_date"]:
                if field in meta:
                    meta[field] = parse_timestamp(meta[field])

            # Cluster references — plain list of UUIDs (metadata is in top-level map)
            clusters = [cid for cid in scores if cid in cluster_meta_map]
            meta["clusters"] = clusters

            # Cleanup
            for field in [
                "cluster_id",
                "cluster_name",
                "cluster_uuid",
                "cluster_stability",
            ]:
                meta.pop(field, None)

            functions_list.append(meta)

        total_time = time.perf_counter() - t_req_start
        logging.info(
            f"FUNC SEARCH | {session_id} | Total: {total} | Enrich: {time.perf_counter()-t_enrich_start:.3f}s | Time: {total_time:.3f}s"
        )

        # Build the top-level cluster metadata map (keyed by UUID)
        clusters_response = {
            cid: {
                "cluster_id": cm.get("cluster_id"),
                "cluster_uuid": cm.get("cluster_uuid"),
                "cluster_name": cm.get("cluster_name"),
                "cohesion_score": cm.get("cohesion_score", 0),
                "member_count": cm.get("member_count", 0),
                "cluster_stability": cm.get("cluster_stability", 0.0),
                "avg_features": cm.get("avg_features", 0),
            }
            for cid, cm in cluster_meta_map.items()
        }

        response_data = {
            "total": total,
            "offset": offset,
            "limit": limit,
            "pool_truncated": pool_truncated,
            "filter_truncated": filter_truncated[0],
            "filters": filter_modes,
            "tag_axes": sorted(tag_axes),
            "clusters": clusters_response,
            "functions": functions_list,
            "collection": col,
            "q": search_q,
            "sort_by": sort_by,
            "sort_order": sort_order,
        }
        if format_arg == "csv":
            from bsimvis.app.services.export_service import export_to_csv

            return export_to_csv(functions_list, "functions")
        elif format_arg == "json":
            from bsimvis.app.services.export_service import export_to_json

            return export_to_json(response_data, "functions")
        else:
            return response_data
    except Exception as e:
        logging.error(f"Error in search_functions: {e}", exc_info=True)
        return {"error": str(e)}, 500
