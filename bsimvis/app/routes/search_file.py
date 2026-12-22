import json
import logging
import re
import time

from flask import request
from bsimvis.app.services import lineage_service
from bsimvis.app.services.redis_client import get_redis
from bsimvis.app.services.query_syntax import resolve_targets, union_buckets
from bsimvis.app.services.cluster_utils import (
    fetch_bin_cluster_meta,
    fetch_bin_cluster_meta_all_axes,
    normalize_tag_distribution,
    resolve_cluster_id_by_uuid,
)
from bsimvis.app.services.config_service import config_service
from bsimvis.app.services.index_config import (
    HIERARCHY_SEPARATORS,
    RETIRED_FILTER_PARAMS,
    tag_ancestors,
)
from bsimvis.app.services.index_service import (
    query_ids,
    parse_timestamp,
    normalize_tags,
    enrich_pool_data,
    get_pool_id,
)

DEFAULT_LIMIT = 100

# Plan D5a: minted into av:/yara:/ip: tags (Decision 1). Still stored on the
# file meta (Decision 10 -- import_tags reads them for provenance), but the
# API stops handing them back now that the tags cover the same ground.
# filetype is NOT here -- Decision 5 keeps it a plain returned field.
_LEGACY_RAW_FIELDS = ("avtype", "yara", "cc_ip")
_HEAVY_CLUSTER_FIELDS = {
    "tag_distribution",
    "md5_distribution",
    "filename_distribution",
    "architecture_distribution",
    "batch_uuid_distribution",
    "executable_format_distribution",
    "function_count_stats",
    "sample_members",
    "sample_files",
}


def search_files():
    try:
        t_start = time.perf_counter()
        pool_id = request.args.get("pool")
        col = request.args.get("collection")
        if not col and not pool_id:
            return {"error": "No collection or pool specified"}, 400

        if request.args.get("inferred_filetype"):
            return {
                "error": "Retired filter param: inferred_filetype. Use "
                f"{RETIRED_FILTER_PARAMS['inferred_filetype']}"
            }, 400

        if pool_id:
            col = f"global:pool:{pool_id}"
        else:
            pool_id = get_pool_id(col)

        r = get_redis()
        offset = int(request.args.get("offset", 0))
        limit = int(request.args.get("limit", DEFAULT_LIMIT))
        format_arg = request.args.get("format")

        if format_arg in ("csv", "json"):
            offset = 0
            limit = 100000

        filters = filters_from_args()

        sort_by = request.args.get("sort_by", "file_name")
        sort_order = request.args.get("sort_order", "asc").lower()

        # 1. Fetch filtered IDs
        t0 = time.perf_counter()
        doc_ids = query_files_advanced(r, col, filters)
        t1 = time.perf_counter()

        # 2. Sort — walk the pre-built numeric ZSET keeping only candidates
        # (same idiom as search_bin_sim) for global order across pages.
        total = len(doc_ids)
        ordered_ids = sort_doc_ids(
            r, col, doc_ids, sort_by, sort_order, slice_end=offset + limit
        )

        # 3. Paginate
        paged_ids = ordered_ids[offset : offset + limit]

        try:
            files_list, cluster_meta_map, t2, t3 = hydrate_files(
                r, col, pool_id, paged_ids
            )
        except LookupError as e:
            return {"error": str(e)}, 404

        response_data = {
            "total": total,
            "offset": offset,
            "limit": limit,
            "files": files_list,
            "bin_cluster_map": cluster_meta_map,
            "collection": col,
            "total_files_in_collection": get_true_total_files(r, col),
        }

        if format_arg == "csv":
            from bsimvis.app.services.export_service import export_to_csv

            return export_to_csv(files_list, "files")
        elif format_arg == "json":
            from bsimvis.app.services.export_service import export_to_json

            return export_to_json(response_data, "files")
        else:
            logging.info(
                f"FILE SEARCH | filter:{t1-t0:.3f}s | meta_fetch:{t2-t1:.3f}s | cluster_fetch:{t3-t2:.3f}s | TOTAL:{time.perf_counter()-t_start:.3f}s | count={total}"
            )
            return response_data
    except Exception as e:
        logging.error(f"Error in search_files: {e}", exc_info=True)
        return {"error": str(e)}, 500


def filters_from_args():
    """The file search filters named in the query string."""
    from bsimvis.app.services.query_syntax import expand_q_args

    # `field:value` terms in q become their URL params (no second filter path).
    request.args = expand_q_args(request.args, "file")
    # Filtering parameters
    filters = {
        "fields": {},
        "tags": {
            "include": [],
            "exclude": [],
            "static": [],
            "exclude_static": [],
            "user": [],
            "exclude_user": [],
        },
    }

    for arg, field in [
        ("q", "q"),
        ("language_id", "language_id"),
        ("language", "language_id"),
        ("status", "status"),
        ("batch_uuid", "batch_uuid"),
        ("bin_cluster_uuid", "bin_cluster_uuid"),
        ("bin_cluster_name", "bin_cluster_name"),
        ("first_seen", "first_seen"),
        ("last_seen", "last_seen"),
        ("filetype", "filetype"),
        ("avtype", "avtype"),
        ("yara", "yara"),
        ("cc_ip", "cc_ip"),
        ("file_names", "file_names"),
        ("inferred_yara", "inferred_yara"),
        ("inferred_avtype", "inferred_avtype"),
        ("inferred_ccip", "inferred_ccip"),
        ("inferred_filename", "inferred_filename"),
        ("inferred_md5", "inferred_md5"),
        ("inferred_tags", "inferred_tags"),
        ("note_owner", "note_owners"),
        ("note_owners", "note_owners"),
        # Every file extracted out of one upload, at any depth.
        ("root_md5", "root_md5"),
        # One file by its own md5 only; `md5` also matches its children.
        ("exact_md5", "file_md5"),
        ("sha256", "sha256"),
        ("only_md5", "file_md5"),
        ("strings", "strings"),
        # Exact string (its id, not a bucket text) and function cluster scope.
        ("string_id", "string_id"),
        ("string_kind", "string_kind"),
        ("func_cluster_uuid", "func_cluster_uuid"),
        # Where the file sat in its archive: a folder, or any text of the path.
        ("dir", "archive_dir"),
        ("path", "archive_path"),
    ]:
        val = request.args.get(arg)
        if val:
            filters["fields"][field] = val.strip()

    md5_val = request.args.get("md5") or request.args.get("file_md5")
    if md5_val:
        filters["fields"]["_any_md5"] = md5_val.strip()

    file_name_val = request.args.get("file_name")
    if file_name_val:
        filters["fields"]["_any_file_name"] = file_name_val.strip()

    # Range fields
    for arg, field in [
        ("min_function_count", "function_count"),
        ("max_function_count", "function_count"),
        ("min_bsim_features", "bsim_features_count"),
        ("max_bsim_features", "bsim_features_count"),
        ("min_cohesion", "cohesion_score"),
        ("max_cohesion", "cohesion_score"),
        ("min_entry_date", "entry_date"),
        ("max_entry_date", "entry_date"),
        ("min_first_seen", "first_seen"),
        ("max_first_seen", "first_seen"),
        ("min_last_seen", "last_seen"),
        ("max_last_seen", "last_seen"),
    ]:
        val = request.args.get(arg)
        if val:
            filters["fields"][arg] = val.strip()

    # Tags
    filters["tags"]["include"] = [
        t.strip()
        for t in request.args.getlist("tag") + request.args.getlist("file_tag")
        if t.strip()
    ]
    filters["tags"]["static"] = [
        t.strip()
        for t in request.args.getlist("static_tag")
        + request.args.getlist("file_static_tag")
        if t.strip()
    ]
    filters["tags"]["user"] = [
        t.strip()
        for t in request.args.getlist("user_tag")
        + request.args.getlist("file_user_tag")
        if t.strip()
    ]
    filters["tags"]["exclude"] = [
        t.strip()
        for t in request.args.getlist("exclude_tag")
        + request.args.getlist("exclude_file_tag")
        if t.strip()
    ]
    filters["tags"]["exclude_static"] = [
        t.strip()
        for t in request.args.getlist("exclude_static_tag")
        + request.args.getlist("exclude_file_static_tag")
        if t.strip()
    ]
    filters["tags"]["exclude_user"] = [
        t.strip()
        for t in request.args.getlist("exclude_user_tag")
        + request.args.getlist("exclude_file_user_tag")
        if t.strip()
    ]
    return filters


def hydrate_files(r, col, pool_id, paged_ids):
    """File docs, function counts and cluster assignments for one page of ids.

    Returns (files, bin_cluster_map, t_meta, t_cluster); LookupError on a bad pool."""
    # 4. Fetch full JSON, function counts, and cluster assignments for the page
    # We fetch all 4 axes at once so the UI can show per-axis badges.
    _AXES = ["overall", "code", "library", "content"]
    if pool_id:
        from bsimvis.app.services.pool_service import pool_service

        pool = pool_service.get_pool(pool_id)
        if not pool:
            raise LookupError("Pool not found")
        algo_p = pool_service.similarity_algo(pool)
    else:
        from bsimvis.app.services.collection_config import resolve_collection_algo

        algo_p = resolve_collection_algo(col, request.args.get("algo"))
    pipe = r.pipeline(transaction=False)
    for doc_id in paged_ids:
        pipe.get(f"{doc_id}:meta")
        actual_col = doc_id.split(":")[0]
        md5 = doc_id.split(":")[-1]
        pipe.scard(f"{actual_col}:idx:file:functions:{md5}")
        for axis in _AXES:
            axis_algo_ns = f"{algo_p}:{axis}" if axis != "overall" else algo_p
            if pool_id:
                pipe.smembers(f"pool:{pool_id}:file:{md5}:bin_clusters:{axis_algo_ns}")
            else:
                if (
                    config_service.get("clustering.bin_engine", "hierarchical_snn")
                    == "hierarchical_snn"
                ):
                    axis_algo_ns = f"{axis_algo_ns}:snn"
                pipe.smembers(f"{doc_id}:bin_clusters:{axis_algo_ns}")
        # Whether this row can be expanded into a lineage subtree.
        pipe.smembers(f"{actual_col}:lineage:children:{md5}")

    results = pipe.execute()
    t2 = time.perf_counter()
    files_list = []

    # First pass: collect results and unique cluster IDs
    # Each file: meta, func_count, <4 axis smembers>, children = 7 results
    _STRIDE = 2 + len(_AXES) + 1
    raw_files_data = []
    for i, doc_id in enumerate(paged_ids):
        base = _STRIDE * i
        res = results[base]
        func_count = results[base + 1]
        axis_cluster_raws = results[base + 2 : base + 2 + len(_AXES)]
        child_raw = results[base + 2 + len(_AXES)]
        child_count = lineage_service.count_members(child_raw)

        if not res:
            continue

        data = json.loads(res) if not isinstance(res, dict) else res
        if isinstance(data, str):
            data = json.loads(data)

        if not data.get("is_container"):
            data["function_count"] = func_count
        data["child_count"] = child_count or 0
        data["file_id"] = doc_id
        # Store as {axis: [cids]} dict
        data["bin_clusters"] = {
            axis: list(raw) if isinstance(raw, (list, set)) else []
            for axis, raw in zip(_AXES, axis_cluster_raws)
        }

        raw_files_data.append(data)

    # Second pass: fetch cluster metadata for all 4 axes
    cluster_meta_map = {}

    min_cohesion = float(
        request.args.get(
            "min_cohesion", config_service.get("clustering.min_cohesion", 0.5)
        )
    )
    t3 = t2
    # bin_clusters=false: rows without cluster badges (the overview's file
    # cards), which skips the meta of every cluster each file sits in.
    if request.args.get("bin_clusters") == "false":
        for d in raw_files_data:
            d["bin_clusters"] = []
    elif any(any(v for v in d["bin_clusters"].values()) for d in raw_files_data):
        meta_by_uuid, uuids_per_file_by_axis = fetch_bin_cluster_meta_all_axes(
            r,
            col,
            [(d["bin_clusters"], d.get("is_container")) for d in raw_files_data],
            algo=algo_p,
            pool_id=pool_id,
        )
        t3 = time.perf_counter()
        cluster_meta_map = {}
        for u, cm in meta_by_uuid.items():
            if (cm.get("cohesion_score") or 0) >= min_cohesion:
                # Strip huge inferred metadata distributions to keep payload tiny
                for dist_key in (
                    "filename_distribution",
                    "md5_distribution",
                    "tag_distribution",
                    "architecture_distribution",
                    "executable_format_distribution",
                    "batch_uuid_distribution",
                ):
                    cm.pop(dist_key, None)
                cluster_meta_map[u] = cm
        # Flatten to a list of uuids (axis is encoded in meta["axis"])
        for data, uuids_by_axis in zip(raw_files_data, uuids_per_file_by_axis):
            data["bin_clusters"] = [
                u
                for uuids in uuids_by_axis.values()
                for u in uuids
                if u in cluster_meta_map
            ]

    # Third pass: finalize files list
    for data in raw_files_data:
        # Map IDs to metadata
        # We don't map it here anymore, we send the map separately
        normalize_tags(data)
        for f in _LEGACY_RAW_FIELDS:
            data.pop(f, None)

        if pool_id:
            enrich_pool_data(data, pool_id)
        # Ensure dates are Unix timestamps
        for date_field in ["entry_date", "file_date", "first_seen", "last_seen"]:
            if date_field in data:
                data[date_field] = parse_timestamp(data[date_field])

        files_list.append(data)
    return files_list, cluster_meta_map, t2, t3


def get_true_total_files(r, collection):
    total = r.hget(f"global:collection:{collection}:meta", "total_files")
    return int(total) if total else 0


# Numeric file fields with a pre-built ZSET `{col}:idx:file:{field}` keyed by doc_id.
SORTABLE_ZSET_FIELDS = {
    "function_count",
    "bsim_features_count",
    "cohesion_score",
    "entry_date",
    "file_date",
}


# Text file fields ordered via the `{col}:idx:file:{field}:{value}` tag buckets,
# whose registry already holds every distinct value.
SORTABLE_TAG_FIELDS = {
    "file_name",
    "parent_file_name",
    "related_file_name",
    "language_id",
    "filetype",
    "avtype",
    "archive_paths",
}


def _sort_by_tag_index(r, collection, doc_ids, sort_by, desc, slice_end=None):
    """Order candidates by a text field, reading the value out of its bucket key.

    The bucket name IS the (lowercased) value, so the registry gives every value
    without touching a single file doc — sorting by name costs one SSCAN plus a
    pipelined SMEMBERS, not an N-document metadata fetch.
    """
    registry_key = f"{collection}:reg:file:{sort_by}"
    prefix = f"{collection}:idx:file:{sort_by}:"
    buckets = []
    try:
        for b in r.sscan_iter(registry_key, count=1000):
            b = b.decode() if isinstance(b, bytes) else str(b)
            if b.startswith(prefix):
                buckets.append((b[len(prefix) :], b))
    except Exception as e:
        logging.warning(f"file sort registry SSCAN failed for {registry_key}: {e}")
        return list(doc_ids)
    if not buckets:
        return list(doc_ids)
    # A folder's bucket holds every file below it, so it orders nothing.
    if sort_by in HIERARCHY_SEPARATORS:
        above = {a for v, _ in buckets for a in tag_ancestors(sort_by, v)}
        buckets = [b for b in buckets if b[0] not in above]

    buckets.sort(key=lambda x: x[0], reverse=desc)

    candidates = set(doc_ids)
    ordered, seen = [], set()

    BATCH_SIZE = 500
    for i in range(0, len(buckets), BATCH_SIZE):
        batch = buckets[i : i + BATCH_SIZE]
        pipe = r.pipeline(transaction=False)
        for _, key in batch:
            pipe.smembers(key)

        for members in pipe.execute():
            for m in members or []:
                m = m.decode() if isinstance(m, bytes) else str(m)
                if m in candidates and m not in seen:
                    seen.add(m)
                    ordered.append(m)

        if slice_end and len(ordered) >= slice_end:
            break

    if not slice_end or len(ordered) < slice_end:
        ordered.extend(candidates - seen)
    return ordered


def sort_doc_ids(r, collection, doc_ids, sort_by, sort_order, slice_end=None):
    """Order a candidate set, keeping only candidates.

    Numeric fields rank off their ZSET; text fields rank off their tag-bucket
    registry. Anything else has no index to order by and falls back to arbitrary
    set order. With `slice_end`, both walks stop once the first `slice_end` are
    ordered and the rest is left out. ponytail: a sparse candidate set still walks
    most of the index; switch to per-id pipelined ZSCORE if that gets slow.
    """
    desc = sort_order == "desc"
    if sort_by == "path":
        sort_by = "archive_paths"

    if sort_by in SORTABLE_TAG_FIELDS:
        return _sort_by_tag_index(r, collection, doc_ids, sort_by, desc, slice_end)

    if sort_by not in SORTABLE_ZSET_FIELDS:
        return list(doc_ids)

    zset_key = f"{collection}:idx:file:{sort_by}"
    candidates = set(doc_ids)
    ordered, seen = [], set()
    # Growing pages instead of one ZRANGE 0 -1: the full read was ~2.3 s of a 3 s
    # "8 newest files" request on a live 1.2k-file collection during a build.
    start, step = 0, (max(256, 4 * slice_end) if slice_end else -1)
    while True:
        chunk = r.zrange(
            zset_key, start, start + step - 1 if step > 0 else -1, desc=desc
        )
        for d in chunk:
            d = d.decode() if isinstance(d, bytes) else str(d)
            if d in candidates and d not in seen:
                seen.add(d)
                ordered.append(d)
        if step < 0 or len(chunk) < step or len(ordered) >= slice_end:
            break
        start, step = start + step, step * 2
    if slice_end and len(ordered) >= slice_end:
        return ordered
    # Candidates missing from the ZSET (no score) go last, arbitrary order.
    ordered.extend(candidates - seen)
    return ordered


RANGE_FIELD_MAP = {
    "min_function_count": "function_count",
    "max_function_count": "function_count",
    "min_bsim_features": "bsim_features_count",
    "max_bsim_features": "bsim_features_count",
    "min_entry_date": "entry_date",
    "max_entry_date": "entry_date",
    "min_first_seen": "first_seen",
    "max_first_seen": "first_seen",
    "min_last_seen": "last_seen",
    "max_last_seen": "last_seen",
}


# Plan D4, Decision 7: the old CSV-import and inferred-* filter params keep
# resolving by also matching the tag family D1/PR-E now mints from the same
# fields -- unioned with the legacy field's own match (never replacing it),
# so an old permalink or saved search never loses a result the field used to
# return, and a file only PR D1/PR E has touched starts showing up too.
_TAG_FILTER_ALIASES = {
    "avtype": ("tags", "av:"),
    "yara": ("tags", "yara:"),
    "cc_ip": ("tags", "ip:"),
    "inferred_avtype": ("inferred_tags", "av:"),
    "inferred_yara": ("inferred_tags", "yara:"),
    "inferred_ccip": ("inferred_tags", "ip:"),
}


def query_files_advanced(r, collection, filters):
    fields = filters.get("fields", {})

    # Seed candidates from a numeric range ZSET when a range filter is present,
    # avoiding the full all_files load. The range filters below still intersect
    # (harmless: seeding from one bound, they refine the rest).
    # ponytail: O(N) full-set load only on the unfiltered path; add more indexes
    # or a Lua path if broad queries get slow.
    seed_field = next((f for f in fields if f in RANGE_FIELD_MAP), None)
    if seed_field:
        zset_key = f"{collection}:idx:file:{RANGE_FIELD_MAP[seed_field]}"
        is_min = seed_field.startswith("min_")
        lo, hi = (
            (fields[seed_field], "+inf") if is_min else ("-inf", fields[seed_field])
        )
        candidates = {
            d.decode() if isinstance(d, bytes) else str(d)
            for d in r.zrange(zset_key, lo, hi, byscore=True)
        }
    else:
        candidates = {
            d.decode() if isinstance(d, bytes) else str(d)
            for d in r.smembers(f"{collection}:all_files")
        }

    # Helper: Get all doc IDs matching one filter value in a field registry.
    # Match mode (exact / wildcard / substring) comes from query_syntax so this
    # route resolves a value identically to the function and similarity routes.
    def get_field_matches(
        field_name, search_val, field_level="file", default_kind="exact"
    ):
        bucket_values, _truncated, _spec = resolve_targets(
            r,
            collection,
            field_level,
            field_name,
            search_val,
            default_kind=default_kind,
        )
        if not bucket_values:
            return set()
        prefix = f"{collection}:idx:{field_level}:{field_name}:"
        return union_buckets(r, [prefix + v for v in bucket_values])

    # Apply Metadata Filters
    for field, val in fields.items():
        if field == "q":
            q_matches = set()
            # Search across all indexed file fields
            from bsimvis.app.services.index_config import BARE_Q_FIELDS

            for f_name in BARE_Q_FIELDS["file"]:
                # Free-text box: a bare word stays a substring search.
                q_matches.update(
                    get_field_matches(f_name, val, default_kind="substring")
                )
            candidates &= q_matches
        elif field == "_any_md5":
            candidates &= (
                get_field_matches("file_md5", val)
                | get_field_matches("parent_md5", val)
                | get_field_matches("related_md5", val)
            )
        elif field == "_any_file_name":
            candidates &= (
                get_field_matches("file_name", val)
                | get_field_matches("parent_file_name", val)
                | get_field_matches("related_file_name", val)
            )
        elif field in _TAG_FILTER_ALIASES:
            tag_field, ns_prefix = _TAG_FILTER_ALIASES[field]
            glob_val = f"{ns_prefix}*{val}*"
            candidates &= get_field_matches(tag_field, glob_val) | get_field_matches(
                field, val
            )
        elif field in [
            "language_id",
            "status",
            "batch_uuid",
            "bin_cluster_name",
            "bin_cluster_uuid",
            "first_seen",
            "last_seen",
            "filetype",
            "file_names",
            "inferred_filename",
            "inferred_md5",
            "inferred_tags",
            "note_owners",
            "root_md5",
            "file_md5",
            "sha256",
        ]:
            if field in ("root_md5", "file_md5") and "," in val:
                # A list of md5s: any of them. The file tree loads every
                # upload behind a page in one request this way.
                matches = set()
                for v in val.split(","):
                    if v.strip():
                        matches |= get_field_matches(field, v.strip())
                candidates &= matches
            else:
                candidates &= get_field_matches(field, val)
        elif field == "strings":
            candidates &= get_field_matches(field, val, default_kind="substring")
        elif field == "archive_dir":
            candidates &= get_field_matches("archive_paths", val)
        elif field == "archive_path":
            candidates &= get_field_matches(
                "archive_paths", val, default_kind="substring"
            )
        elif field == "string_id":
            candidates &= {
                d.decode() if isinstance(d, bytes) else str(d)
                for d in r.smembers(f"{collection}:idx:string:file:{val}")
            }
        elif field == "string_kind":
            from bsimvis.app.services.string_service import kind_sids

            pipe = r.pipeline(transaction=False)
            for sid in kind_sids(r, collection, val):
                pipe.smembers(f"{collection}:idx:string:file:{sid}")
            candidates &= {
                d.decode() if isinstance(d, bytes) else str(d)
                for ids in pipe.execute()
                for d in ids
            }
        elif field == "func_cluster_uuid":
            # files holding a member function of that function cluster
            from bsimvis.app.services.collection_config import resolve_collection_algo

            algo = resolve_collection_algo(collection, request.args.get("algo"))
            cid = resolve_cluster_id_by_uuid(r, collection, algo, val)
            members = (
                r.smembers(f"{collection}:cluster:{algo}:{cid}:members") if cid else ()
            )
            candidates &= {
                f"{collection}:file:{(m.decode() if isinstance(m, bytes) else m).split(':func:', 1)[1].split(':', 1)[0]}"
                for m in members
            }

    # Apply Numeric Range Filters
    for field, val in fields.items():
        if field.startswith("min_") or field.startswith("max_"):
            try:
                zset_field = RANGE_FIELD_MAP.get(field)
                if not zset_field:
                    continue

                zset_key = f"{collection}:idx:file:{zset_field}"
                is_min = field.startswith("min_")

                # We need to find the intersection of current candidates and the range
                # Redis doesn't have a direct "ZSET range intersect SET" but we can fetch the IDs
                if is_min:
                    range_ids = {
                        d.decode() if isinstance(d, bytes) else str(d)
                        for d in r.zrange(zset_key, val, "+inf", byscore=True)
                    }
                else:
                    range_ids = {
                        d.decode() if isinstance(d, bytes) else str(d)
                        for d in r.zrange(zset_key, "-inf", val, byscore=True)
                    }
                candidates &= range_ids
            except Exception as e:
                logging.warning(f"Range filter failed for {field}={val}: {e}")

    # Apply Tag Filters
    tags = filters.get("tags", {})
    for t in tags.get("include", []):
        candidates &= get_field_matches("tags", t) | get_field_matches("user_tags", t)
    for t in tags.get("static", []):
        candidates &= get_field_matches("tags", t)
    for t in tags.get("user", []):
        candidates &= get_field_matches("user_tags", t)

    for t in tags.get("exclude", []):
        candidates -= get_field_matches("tags", t) | get_field_matches("user_tags", t)
    for t in tags.get("exclude_static", []):
        candidates -= get_field_matches("tags", t)
    for t in tags.get("exclude_user", []):
        candidates -= get_field_matches("user_tags", t)

    return candidates


def get_file_details(collection, file_md5):
    try:
        pool_id = request.args.get("pool") or get_pool_id(collection)
        sub_collection = collection
        if collection:
            if collection.startswith("global:pool:"):
                parts = collection.split(":")
                if len(parts) >= 5 and parts[3] == "col":
                    sub_collection = parts[4]
                elif len(parts) >= 3:
                    sub_collection = parts[2]
            elif collection.startswith("pool:"):
                parts = collection.split(":")
                if len(parts) >= 4 and parts[2] == "col":
                    sub_collection = parts[3]
                elif len(parts) >= 2:
                    sub_collection = parts[1]

        r = get_redis()
        file_id = f"{sub_collection}:file:{file_md5}"

        if pool_id:
            from bsimvis.app.services.pool_service import pool_service

            pool = pool_service.get_pool(pool_id)
            if not pool:
                return {"error": "Pool not found"}, 404
            algo_p = pool_service.similarity_algo(pool)
        else:
            from bsimvis.app.services.collection_config import resolve_collection_algo

            algo_p = resolve_collection_algo(collection, request.args.get("algo"))
        _AXES = ["overall", "code", "library", "content"]

        # 1. Fetch full JSON, function counts, and cluster assignments
        pipe = r.pipeline(transaction=False)
        pipe.get(f"{file_id}:meta")
        pipe.scard(f"{sub_collection}:idx:file:functions:{file_md5}")
        for axis in _AXES:
            axis_algo_ns = f"{algo_p}:{axis}" if axis != "overall" else algo_p
            if pool_id:
                pipe.smembers(
                    f"pool:{pool_id}:file:{file_md5}:bin_clusters:{axis_algo_ns}"
                )
            else:
                if (
                    config_service.get("clustering.bin_engine", "hierarchical_snn")
                    == "hierarchical_snn"
                ):
                    axis_algo_ns = f"{axis_algo_ns}:snn"
                pipe.smembers(
                    f"{collection}:file:{file_md5}:bin_clusters:{axis_algo_ns}"
                )
        pipe.smembers(f"{sub_collection}:lineage:children:{file_md5}")
        results = pipe.execute()

        res = results[0]
        func_count = results[1]
        axis_cluster_raws = results[2:6]
        child_raw = results[6]
        child_count = lineage_service.count_members(child_raw)

        if not res:
            return {"error": "File not found"}, 404

        data = json.loads(res) if not isinstance(res, dict) else res
        if isinstance(data, str):
            data = json.loads(data)

        # See search_files(): a container's own count is the subtree roll-up.
        if not data.get("is_container"):
            data["function_count"] = func_count
        data["child_count"] = child_count or 0
        data["file_id"] = f"{collection}:file:{file_md5}"

        data["bin_clusters"] = {
            axis: list(raw) if isinstance(raw, (list, set)) else []
            for axis, raw in zip(_AXES, axis_cluster_raws)
        }

        if pool_id:
            enrich_pool_data(data, pool_id)

        # 2. Fetch cluster metadata. The stored labels only mean something in
        # the namespace their node type was clustered in, so the client gets
        # the uuids back instead.
        cluster_meta_map, uuids_per_file_by_axis = fetch_bin_cluster_meta_all_axes(
            r,
            collection,
            [(data["bin_clusters"], data.get("is_container"))],
            algo=algo_p,
            pool_id=pool_id,
        )
        data["bin_clusters"] = {
            axis: uuids for axis, uuids in uuids_per_file_by_axis[0].items()
        }

        # 3. Compute inferred metadata (server-side)

        min_cohesion = float(
            request.args.get(
                "min_cohesion", config_service.get("clustering.min_cohesion", 0.5)
            )
        )

        inferred_fields = [
            "filename",
            "tags",
            "md5",
            "architecture",
            "executable_format",
            "batch_uuid",
        ]
        inferred_meta = {
            axis: {field: {} for field in inferred_fields} for axis in _AXES
        }

        # Collect existing values to exclude
        def to_list(v):
            if not v:
                return []
            if isinstance(v, list):
                return v
            return [v]

        existing = {
            "filename": set(
                to_list(data.get("file_names")) + to_list(data.get("file_name"))
            ),
            "md5": set(to_list(data.get("file_md5"))),
            "architecture": set(to_list(data.get("language_id"))),
            "executable_format": set(
                to_list((data.get("file_format") or {}).get("Executable Format"))
            ),
            "batch_uuid": set(to_list(data.get("batch_uuid"))),
        }

        for cid, cm in cluster_meta_map.items():
            axis = cm.get("axis", "overall")
            axis_meta = inferred_meta.get(axis, inferred_meta["overall"])
            cohesion_score = cm.get("cohesion_score") or 0
            if cohesion_score >= min_cohesion:
                cohesion_pct = round(cohesion_score * 100)
                mapping = {
                    "filename_distribution": "filename",
                    "md5_distribution": "md5",
                    "architecture_distribution": "architecture",
                    "executable_format_distribution": "executable_format",
                    "batch_uuid_distribution": "batch_uuid",
                }
                for dist_key, meta_key in mapping.items():
                    dist = cm.get(dist_key) or []
                    for item in dist:
                        val = item.get("value")
                        if not val:
                            continue

                        # Exclude if already in binary's own metadata
                        if val in existing[meta_key]:
                            continue

                        if (
                            val not in axis_meta[meta_key]
                            or axis_meta[meta_key][val]["percent"] < cohesion_pct
                        ):
                            axis_meta[meta_key][val] = {
                                "percent": cohesion_pct,
                                "cluster_uuid": cm.get("cluster_uuid"),
                            }

                tag_distribution = normalize_tag_distribution(
                    cm.get("tag_distribution") or {},
                    cm.get("member_count") or 0,
                    cohesion_score,
                )
                for axis, dist in tag_distribution.items():
                    axis_tags = axis_meta["tags"].setdefault(axis, {})
                    pending = list(dist)
                    while pending:
                        item = pending.pop()
                        pending.extend(item.get("children") or [])
                        value = item.get("tag_id")
                        if not value:
                            continue
                        if (
                            value not in axis_tags
                            or axis_tags[value]["percent"] < cohesion_pct
                        ):
                            axis_tags[value] = {
                                "percent": cohesion_pct,
                                "cluster_uuid": cm.get("cluster_uuid"),
                            }

        normalize_tags(data)
        for f in _LEGACY_RAW_FIELDS:
            data.pop(f, None)
        for date_field in ["entry_date", "file_date", "first_seen", "last_seen"]:
            if date_field in data:
                data[date_field] = parse_timestamp(data[date_field])

        # The file view only draws cluster cards; the distributions were just
        # folded into inferred_meta, so they would be ~10MB of dead weight.
        slim_clusters = {
            cid: {k: v for k, v in cm.items() if k not in _HEAVY_CLUSTER_FIELDS}
            for cid, cm in cluster_meta_map.items()
        }

        return {
            "file": data,
            "bin_cluster_map": slim_clusters,
            "inferred_meta": inferred_meta,
            "collection": collection,
        }
    except Exception as e:
        logging.error(f"Error in get_file_details: {e}", exc_info=True)
        return {"error": str(e)}, 500
