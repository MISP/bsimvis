import json
import logging
from bsimvis.app.services.redis_client import get_redis
from bsimvis.app.services.index_config import (
    INDEX_CONFIG,
    NUM_FIELDS,
    propagated_tag_values,
    resolve_target_field,
)
from bsimvis.similarity import registry
from bsimvis.app.services.index_service import (
    _index_tag,
    _unindex_tag,
    _index_num,
    _unindex_num,
    normalize_timestamp,
    normalize_timestamp_fields,
    save_file,
    file_sha256,
    save_function,
    save_similarity,
    delete_similarity,
)
from bsimvis.app.services.bin_sim_service import (
    _index_bin_sim_pair,
    _unindex_bin_sim_pair,
)
from bsimvis.app.services.config_service import config_service
from bsimvis.app.services.cluster_utils import (
    default_bin_cluster_name,
    bin_cluster_ns,
    cluster_summary,
    function_count_stats,
    timeline_stats,
)
from bsimvis.app.services import tag_taxonomy

# `upload --metadata` matches CSV rows by md5, but unpacking only happens on the
# server: the md5 of an archive member or a UPX-unpacked payload does not exist
# until after the upload. So the whole map is staged once per batch and each blob
# looks itself up as it is ingested, instead of the client guessing which rows
# will be needed. Expires on its own -- a batch that never finishes must not leave
# the CSV sitting in the datastore forever.
STAGED_METADATA_TTL = 7 * 24 * 3600


def _staged_key(batch_uuid):
    return f"metadata_staged:{batch_uuid}"


def stage_metadata(batch_uuid, updates, r=None):
    """Store a batch's md5 -> metadata map for the ingest path to resolve."""
    r = r or get_redis()
    if not batch_uuid or not updates:
        return 0
    r.hset(
        _staged_key(batch_uuid),
        mapping={str(k): json.dumps(v) for k, v in updates.items()},
    )
    r.expire(_staged_key(batch_uuid), STAGED_METADATA_TTL)
    return len(updates)


def staged_metadata(batch_uuid, file_md5, r=None):
    """This blob's own staged CSV row, or None."""
    if not batch_uuid or not file_md5:
        return None
    r = r or get_redis()
    raw = r.hget(_staged_key(batch_uuid), str(file_md5))
    if not raw:
        return None
    try:
        return json.loads(raw.decode() if isinstance(raw, bytes) else raw)
    except ValueError:
        return None


def normalize_collection_timestamps(collection, r=None):
    """Rewrite one collection from legacy time values to UTC epoch milliseconds."""
    r = r or get_redis()
    changed = {"files": 0, "functions": 0, "batches": 0}
    for raw_file_id in r.sscan_iter(f"{collection}:all_files", count=500):
        file_id = (
            raw_file_id.decode() if isinstance(raw_file_id, bytes) else raw_file_id
        )
        md5 = file_id.rsplit(":", 1)[-1]
        raw_meta = r.get(f"{file_id}:meta")
        if not raw_meta:
            continue
        file_meta = json.loads(raw_meta)
        before = dict(file_meta)
        normalize_timestamp_fields(file_meta)
        pipe = r.pipeline(transaction=False)
        if file_meta != before:
            for field in ("first_seen", "last_seen"):
                if field in before:
                    _unindex_tag(
                        pipe, collection, "file", field, before[field], file_id
                    )
            pipe.set(f"{file_id}:meta", json.dumps(file_meta))
            save_file(pipe, collection, md5, file_meta)
            changed["files"] += 1
        for raw_func_id in r.sscan_iter(
            f"{collection}:idx:file:functions:{md5}", count=500
        ):
            func_id = (
                raw_func_id.decode() if isinstance(raw_func_id, bytes) else raw_func_id
            )
            raw_func_meta = r.get(f"{func_id}:meta")
            if not raw_func_meta:
                continue
            func_meta = json.loads(raw_func_meta)
            func_before = dict(func_meta)
            normalize_timestamp_fields(func_meta)
            for field in ("first_seen", "last_seen"):
                if field in func_meta:
                    _unindex_tag(
                        pipe, collection, "func", field, func_meta.pop(field), func_id
                    )
            if func_meta != func_before:
                addr = func_id.rsplit(":", 1)[-1]
                pipe.set(f"{func_id}:meta", json.dumps(func_meta))
                save_function(pipe, collection, md5, addr, func_meta)
                changed["functions"] += 1
        pipe.execute()
    collection_meta_key = f"global:collection:{collection}:meta"
    last_updated = r.hget(collection_meta_key, "last_updated")
    normalized = normalize_timestamp(last_updated)
    if normalized and str(normalized) != str(
        last_updated.decode() if isinstance(last_updated, bytes) else last_updated
    ):
        r.hset(collection_meta_key, "last_updated", normalized)
    for raw_batch_uuid in r.sscan_iter(f"{collection}:all_batches", count=500):
        batch_uuid = (
            raw_batch_uuid.decode()
            if isinstance(raw_batch_uuid, bytes)
            else raw_batch_uuid
        )
        key = f"{collection}:batch:{batch_uuid}"
        raw_batch = r.get(key)
        if not raw_batch:
            continue
        batch = json.loads(raw_batch)
        before = dict(batch)
        normalize_timestamp_fields(batch)
        if batch != before:
            r.set(key, json.dumps(batch))
            changed["batches"] += 1
    return changed


class MetadataService:
    def __init__(self, r=None):
        self.r = r or get_redis()

    def propagate_metadata(self, collection, updates, job_service=None, job_id=None):
        r = self.r
        if not updates:
            logging.info("No updates passed to propagate_metadata.")
            return True

        total_files = len(updates)
        logging.info(
            f"[*] Starting metadata propagation for {total_files} files in collection '{collection}'..."
        )

        # Check active algorithms directly using exists (O(1) operations) to avoid scanning millions of keys
        algos = set()
        for candidate_algo in registry.names(buildable=True):
            if r.exists(f"{collection}:bin_cluster:list:{candidate_algo}"):
                algos.add(candidate_algo)

        if not algos:
            algos.add(registry.DEFAULT_ALGO)

        affected_clusters_to_recalculate = set()

        for idx_file, (md5, file_updates) in enumerate(updates.items()):
            if job_service and job_id:
                pct = int((idx_file) / total_files * 100)
                job_service.update_progress(
                    job_id,
                    pct,
                    f"Propagating metadata for file {md5} ({idx_file+1}/{total_files})",
                )

            file_base_id = f"{collection}:file:{md5}"
            file_meta_key = f"{file_base_id}:meta"

            # 1. Fetch current file metadata
            old_meta_raw = r.get(file_meta_key)
            if not old_meta_raw:
                logging.warning(
                    f"[-] File metadata not found for {md5} in collection '{collection}'"
                )
                continue

            old_meta = json.loads(old_meta_raw) if old_meta_raw else None
            if isinstance(old_meta, str):
                old_meta = json.loads(old_meta)

            old_meta_copy = dict(old_meta)

            # 2. Merge updates
            list_fields = [
                "tags",
                "user_tags",
                "filetype",
                "avtype",
                "yara",
                "cc_ip",
                "file_names",
            ]
            new_meta = dict(old_meta)
            changed_fields = []

            for field, val in file_updates.items():
                if field in list_fields:
                    if val is None or val == "" or val == "-":
                        cleaned_val = []
                    elif isinstance(val, str):
                        cleaned_val = [v.strip() for v in val.split(",") if v.strip()]
                    elif isinstance(val, list):
                        cleaned_val = [
                            str(v).strip()
                            for v in val
                            if str(v).strip() and str(v).strip() != "-"
                        ]
                    else:
                        cleaned_val = [str(val).strip()]
                else:
                    cleaned_val = val

                if field in ("first_seen", "last_seen"):
                    cleaned_val = normalize_timestamp(
                        cleaned_val, min if field == "first_seen" else max
                    )

                old_val = old_meta.get(field)
                if old_val != cleaned_val:
                    new_meta[field] = cleaned_val
                    changed_fields.append(field)

            # Plan D1, Decision 2: mint av:/yara:/ip: tags from the fields just
            # merged and UNION them into `tags` -- never send them as a `tags`
            # key here, which would hit the list_fields replace above and wipe
            # every FID/capa/YARA-scan tag already on the file.
            import_ids = tag_taxonomy.import_tags(new_meta)
            if import_ids:
                old_tags = sorted(set(new_meta.get("tags") or []))
                merged_tags = sorted(set(old_tags) | set(import_ids))
                if merged_tags != old_tags:
                    new_meta["tags"] = merged_tags
                    if "tags" not in changed_fields:
                        changed_fields.append("tags")

            if not changed_fields:
                logging.info(f"[*] No changes detected for file {md5}")
                continue

            if "file_names" in changed_fields:
                names = new_meta.get("file_names", [])
                if names:
                    new_meta["file_name"] = names[0]
                    changed_fields.append("file_name")

            # 3. Store merged file meta
            r.set(file_meta_key, json.dumps(new_meta))

            # 4. Update file-level secondary indexes
            pipe = r.pipeline(transaction=False)
            file_config = INDEX_CONFIG.get("file", {})
            for field in changed_fields:
                if field not in file_config:
                    continue
                old_val = old_meta_copy.get(field)
                new_val = new_meta.get(field)

                if field in NUM_FIELDS:
                    _unindex_num(pipe, collection, "file", field, file_base_id)
                    _index_num(pipe, collection, "file", field, new_val, file_base_id)
                else:
                    _unindex_tag(pipe, collection, "file", field, old_val, file_base_id)
                    _index_tag(pipe, collection, "file", field, new_val, file_base_id)

            pipe.execute()

            # 5. Propagate copied fields to all functions of the file
            funcs_key = f"{collection}:idx:file:functions:{md5}"
            func_ids = [
                fid.decode() if isinstance(fid, bytes) else str(fid)
                for fid in r.smembers(funcs_key)
            ]

            # File tags/user_tags are `file_tags`/`file_user_tags` at func level,
            # joined at read time: copying them into the function's own `tags`
            # wiped its FID hits and made every function of the file "library".
            fields_to_propagate = [
                f
                for f in changed_fields
                if f in file_config
                and "func" in file_config[f]
                and resolve_target_field("file", "func", f) == f
            ]

            if func_ids and fields_to_propagate:
                logging.info(
                    f"[*] Propagating {fields_to_propagate} to {len(func_ids)} functions of {md5}"
                )
                chunk_size = 500
                for i in range(0, len(func_ids), chunk_size):
                    chunk = func_ids[i : i + chunk_size]
                    get_pipe = r.pipeline(transaction=False)
                    for func_id in chunk:
                        get_pipe.get(f"{func_id}:meta")
                    meta_results = get_pipe.execute()

                    write_pipe = r.pipeline(transaction=False)
                    any_changes = False

                    for func_id, fmeta_raw in zip(chunk, meta_results):
                        if not fmeta_raw:
                            continue
                        old_fmeta = json.loads(fmeta_raw) if fmeta_raw else None
                        if isinstance(old_fmeta, str):
                            old_fmeta = json.loads(old_fmeta)

                        new_fmeta = dict(old_fmeta)
                        f_changed = []
                        for f in fields_to_propagate:
                            new_fmeta[f] = propagated_tag_values(f, new_meta.get(f))
                            old_val = old_fmeta.get(f)
                            new_val = new_meta.get(f)
                            if old_val != new_val:
                                f_changed.append(f)
                                if f in NUM_FIELDS:
                                    _unindex_num(
                                        write_pipe, collection, "func", f, func_id
                                    )
                                    _index_num(
                                        write_pipe,
                                        collection,
                                        "func",
                                        f,
                                        new_val,
                                        func_id,
                                    )
                                else:
                                    _unindex_tag(
                                        write_pipe,
                                        collection,
                                        "func",
                                        f,
                                        old_val,
                                        func_id,
                                    )
                                    _index_tag(
                                        write_pipe,
                                        collection,
                                        "func",
                                        f,
                                        new_val,
                                        func_id,
                                    )

                        if f_changed:
                            write_pipe.set(f"{func_id}:meta", json.dumps(new_fmeta))
                            any_changes = True

                    if any_changes:
                        write_pipe.execute()

            # 6 & 7. Propagation to function and binary similarity records bypassed for performance
            pass

            # 8. Track affected binary clusters for recalculation at the end
            for algo in algos:
                ns = bin_cluster_ns(algo, new_meta.get("is_container"))
                base_algo_ns = ns.replace(":container", "")
                bin_clusters_key = f"{file_base_id}:bin_clusters:{base_algo_ns}"
                affected_clusters = [
                    cid.decode() if isinstance(cid, bytes) else str(cid)
                    for cid in r.smembers(bin_clusters_key)
                ]
                for cid in affected_clusters:
                    affected_clusters_to_recalculate.add((ns, cid))

        # 9. Recalculate affected binary clusters exactly once per cluster
        if affected_clusters_to_recalculate:
            logging.info(
                f"[*] Recalculating statistics for {len(affected_clusters_to_recalculate)} affected binary clusters..."
            )
            for ns, cid in affected_clusters_to_recalculate:
                meta_key = f"{collection}:bin_cluster:{ns}:{cid}:meta"
                if not r.exists(meta_key):
                    continue

                old_cluster_meta_raw = r.get(meta_key)
                if not old_cluster_meta_raw:
                    continue
                old_cm = (
                    json.loads(old_cluster_meta_raw) if old_cluster_meta_raw else None
                )
                if isinstance(old_cm, str):
                    old_cm = json.loads(old_cm)

                members_key = f"{collection}:bin_cluster:{ns}:{cid}:members"
                members = [
                    m.decode() if isinstance(m, bytes) else str(m)
                    for m in r.smembers(members_key)
                ]

                if not members:
                    continue

                c_meta_pipe = r.pipeline(transaction=False)
                for mid in members:
                    c_meta_pipe.get(f"{mid}:meta")
                c_meta_results = c_meta_pipe.execute()

                names = []
                decoded_metas = []
                member_metas = {}

                for mid, res in zip(members, c_meta_results):
                    if not res:
                        continue
                    m = json.loads(res) if res else {}
                    member_metas[mid] = m
                    if isinstance(m, str):
                        m = json.loads(m)
                    decoded_metas.append(m)
                    if m.get("file_name"):
                        names.append(m["file_name"])

                summary = cluster_summary(decoded_metas, len(members))

                cohesion_score = old_cm.get("cohesion_score", 1.0)
                snippet = names[0] if names else "unknown"
                new_default_name = default_bin_cluster_name(
                    names,
                    [],
                    [],
                    f"Binary Cluster {cid}",
                    tag_distribution=summary.get("tag_distribution"),
                )

                new_cm = dict(old_cm)
                new_cm["snippet"] = snippet
                new_cm["tag_distribution"] = summary["tag_distribution"]
                # An empty result means this collection's file metas carry no
                # function_count yet, not that the cluster has no functions --
                # keep whatever the build wrote rather than blanking it.
                fc_stats = function_count_stats(decoded_metas)
                if fc_stats:
                    new_cm["function_count_stats"] = fc_stats
                # first_seen / last_seen arrive through this path (API uploads).
                new_cm["timeline"] = timeline_stats(decoded_metas)

                is_custom = old_cm.get("is_custom_name", False)
                old_name = old_cm.get("cluster_name")
                name_changed = False

                if not is_custom and old_name != new_default_name:
                    new_cm["cluster_name"] = new_default_name
                    name_changed = True

                r.set(meta_key, json.dumps(new_cm))

                if name_changed:
                    prop_pipe = r.pipeline(transaction=False)
                    for mid in members:
                        if old_name:
                            _unindex_tag(
                                prop_pipe,
                                collection,
                                "file",
                                "bin_cluster_name",
                                old_name,
                                mid,
                            )
                        _index_tag(
                            prop_pipe,
                            collection,
                            "file",
                            "bin_cluster_name",
                            new_default_name,
                            mid,
                        )
                        mid_meta = member_metas.get(mid, {})
                        mid_meta["bin_cluster_name"] = new_default_name
                        prop_pipe.set(f"{mid}:meta", json.dumps(mid_meta))
                    prop_pipe.execute()

        logging.info(f"[+] Propagation complete for {total_files} files.")
        return True

    def backfill_import_tags(self, collection, cursor="0", chunk_size=500):
        """Plan D2: mint av:/yara:/ip: tags for files that predate D1.

        One chunk per call, walked via `SSCAN` over the `{collection}:all_files`
        registry (never `KEYS`/`keys`) so a collection with millions of files
        never blocks. The worker re-enqueues a continuation with the returned
        cursor until it comes back `"0"`. Idempotent -- a file whose `tags`
        already carries the minted ids is left untouched -- and it deletes
        nothing, matching Decision 3's dual write.

        Returns `(next_cursor, files_seen, files_changed)`.
        """
        r = self.r
        new_cursor, raw_ids = r.sscan(
            f"{collection}:all_files", cursor=int(cursor), count=chunk_size
        )
        file_ids = [fid.decode() if isinstance(fid, bytes) else fid for fid in raw_ids]

        pipe = r.pipeline(transaction=False)
        changed = 0
        for file_base_id in file_ids:
            raw_meta = r.get(f"{file_base_id}:meta")
            if not raw_meta:
                continue
            meta = json.loads(raw_meta)
            new_ids = tag_taxonomy.import_tags(meta)
            if not new_ids:
                continue
            old_tags = sorted(set(meta.get("tags") or []))
            merged = sorted(set(old_tags) | set(new_ids))
            if merged == old_tags:
                continue
            meta["tags"] = merged
            pipe.set(f"{file_base_id}:meta", json.dumps(meta))
            _unindex_tag(pipe, collection, "file", "tags", old_tags, file_base_id)
            _index_tag(pipe, collection, "file", "tags", merged, file_base_id)
            changed += 1
        pipe.execute()
        return str(new_cursor), len(file_ids), changed

    def backfill_archive_paths(self, collection, cursor="0", chunk_size=200):
        """Store and index `archive_paths` from the lineage edges of older files.

        Returns `(next_cursor, files_seen, files_changed)`.
        """
        from bsimvis.app.services import lineage_service

        new_cursor, raw_ids = self.r.sscan(
            f"{collection}:all_files", cursor=int(cursor), count=chunk_size
        )
        md5s = [
            (f.decode() if isinstance(f, bytes) else f).split(":")[-1] for f in raw_ids
        ]
        changed = sum(lineage_service.sync_paths(collection, m, self.r) for m in md5s)
        return str(new_cursor), len(md5s), changed

    def backfill_sha256(self, r_raw, collection, cursor="0", chunk_size=200):
        """Store and index `sha256` on files analysed before it was a field.

        Takes Ghidra's "Executable SHA256" off the meta, else hashes the stored
        raw bytes. A container (its bytes are not kept) without it stays empty.
        Returns `(next_cursor, files_seen, files_changed)`.
        """
        r = self.r
        new_cursor, raw_ids = r.sscan(
            f"{collection}:all_files", cursor=int(cursor), count=chunk_size
        )
        file_ids = [fid.decode() if isinstance(fid, bytes) else fid for fid in raw_ids]
        pipe = r.pipeline(transaction=False)
        changed = 0
        for file_base_id in file_ids:
            raw_meta = r.get(f"{file_base_id}:meta")
            if not raw_meta:
                continue
            meta = json.loads(raw_meta)
            if meta.get("sha256"):
                continue
            sha = file_sha256(meta)
            if not sha:
                sha = file_sha256(meta, r_raw.get(f"{file_base_id}:raw"))
            if not sha:
                continue
            meta["sha256"] = sha
            pipe.set(f"{file_base_id}:meta", json.dumps(meta))
            _index_tag(pipe, collection, "file", "sha256", sha, file_base_id)
            changed += 1
        pipe.execute()
        return str(new_cursor), len(file_ids), changed
