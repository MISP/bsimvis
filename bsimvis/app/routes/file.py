from flask import current_app, request
import json
import hashlib
import time
from bsimvis.app.services import (
    archive_service,
    lineage_service,
    unpack_service,
    tag_taxonomy,
)
from bsimvis.app.services.index_service import normalize_tags, now_ms, save_file
from bsimvis.app.services.redis_client import get_redis
from bsimvis.app.services.job_service import JobService, JobType
from bsimvis.app.services.milvus_service import milvus_service
from bsimvis.app.services.metadata_service import stage_metadata, staged_metadata
from bsimvis.app.services.processing_service import ProcessingService
from bsimvis.app.services.config_service import config_service
from bsimvis.app.services import blob_store
import logging
import uuid
import re

job_service = JobService()


def upload_file_data():
    """
    Receives JSON data from local Ghidra analysis.
    Stores it in Kvrocks and triggers the processing pipeline.
    """
    try:
        # Get raw bytes to avoid double parsing/serialization
        raw_bytes = request.get_data()
        if not raw_bytes:
            return {"error": "No data provided"}, 400

        # Parse once to get meta info
        # Note: For very huge files, this still holds the dict in memory,
        # but we avoid multiple json.dumps() later.
        data = json.loads(raw_bytes)
        collection = data.get("collection", "main")
        file_md5 = data.get("file_md5")

        if not file_md5:
            file_meta = data.get("file_metadata", {})
            file_md5 = file_meta.get("file_md5")

        if not file_md5:
            # Efficient MD5 from raw bytes instead of re-serializing the dict
            file_md5 = hashlib.md5(raw_bytes).hexdigest()

        # 1. Store in Kvrocks (JSON.SET)
        r_data = get_redis()

        # Check if file is already in the collection
        if r_data.sismember(f"{collection}:all_files", f"{collection}:file:{file_md5}"):
            return {
                "error": f"File with MD5 {file_md5} already exists in collection '{collection}'"
            }, 400

        file_id = f"{collection}:file:{file_md5}:data"

        # Store as a standard string (SET) instead of a JSON object.
        # This is much faster and avoids server-side parsing of large files.
        r_data.set(file_id, raw_bytes)

        from bsimvis.app.services.config_service import config_service

        from bsimvis.app.services.collection_config import resolve_collection_algo

        algo = resolve_collection_algo(collection, data.get("algo"))

        top_k = data.get("top_k")
        if top_k is None:
            top_k = config_service.get("similarity.top_k", 1000)

        min_score = data.get("min_score")
        if min_score is None:
            min_score = config_service.get("similarity.min_score", 0.9)

        min_features = data.get("min_features")
        if min_features is None:
            min_features = config_service.get("similarity.min_features", 0)

        build_sim_payload = {
            "collection": collection,
            "file_id": file_id,
            "md5": file_md5,
            "algo": algo,
            "top_k": top_k,
            "min_score": min_score,
            "min_features": min_features,
            "skip_write": data.get("skip_write", False),  # ponytail
        }

        if (
            build_sim_payload.get("algo") == "milvus_sparse"
            and not milvus_service.enabled
        ):
            return {
                "error": "Milvus is disabled. Cannot use milvus_sparse algorithm."
            }, 400

        skip_sim = data.get("skip_sim", False)

        enqueue_val = request.args.get("enqueue")
        batch_uuid = data.get("batch_uuid") or (data.get("file_metadata") or {}).get(
            "batch_uuid"
        )
        if enqueue_val is not None:
            enqueue = enqueue_val.lower() == "true"
        else:
            default_enqueue = False if batch_uuid else True
            enqueue = data.get("enqueue", default_enqueue)
            if isinstance(enqueue, str):
                enqueue = enqueue.lower() == "true"

        # 2. Trigger Pipeline
        # Steps: Meta indexing, Function indexing, Feature indexing, Sim bake
        pipeline_tasks = [
            (
                JobType.INDEX_META,
                {"collection": collection, "file_id": file_id, "md5": file_md5},
            ),
            (
                JobType.INDEX_FUNCTIONS,
                {"collection": collection, "file_id": file_id, "md5": file_md5},
            ),
            (
                JobType.INDEX_FEATURES,
                {"collection": collection, "file_id": file_id, "md5": file_md5},
            ),
        ]

        if not skip_sim:
            if (
                milvus_service.enabled
                and build_sim_payload.get("algo") == "milvus_sparse"
            ):
                pipeline_tasks.append((JobType.SYNC_MILVUS, {"collection": collection}))
            pipeline_tasks.append((JobType.BUILD_SIM, build_sim_payload))
            if not data.get("skip_write", False):
                pipeline_tasks.append(
                    (
                        JobType.INDEX_SIM,
                        {
                            "collection": collection,
                            "md5": file_md5,
                            "algo": build_sim_payload.get("algo"),
                        },
                    )
                )

        if enqueue:
            pipeline_tasks.append((JobType.ENRICH_FEATURES, {"collection": collection}))

        if enqueue:
            pipeline_id = job_service.submit_to_lane(collection, pipeline_tasks)
        else:
            pipeline_id = job_service.create_pipeline(pipeline_tasks, enqueue=False)

        return {
            "status": "processing" if enqueue else "queued",
            "file_id": file_id,
            "pipeline_id": pipeline_id,
            "message": (
                "Data stored. Processing pipeline started."
                if enqueue
                else "Data stored. Pipeline queued."
            ),
        }
    except Exception as e:
        import traceback

        logging.error(f"Upload failed: {str(e)}")
        logging.error(traceback.format_exc())
        return {"error": str(e), "detail": traceback.format_exc()}, 500


def _batch_file_md5s(r, collection, batch_uuid):
    """Return a batch's files, including batches created before its file set."""
    files = r.smembers(f"{collection}:batch:{batch_uuid}:files")
    if files:
        return {
            value.decode() if isinstance(value, bytes) else value for value in files
        }

    # ponytail: legacy batches lack a file set; scan their collection registry
    # once. New ingests populate the set, so this remains a compatibility path.
    md5s = set()

    def flush(chunk):
        pipe = r.pipeline(transaction=False)
        for md5 in chunk:
            pipe.get(f"{collection}:file:{md5}:meta")
        for md5, raw in zip(chunk, pipe.execute()):
            if raw and json.loads(raw).get("batch_uuid") == batch_uuid:
                md5s.add(md5)

    chunk = []
    for file_id in r.sscan_iter(f"{collection}:all_files", count=1000):
        file_id = file_id.decode() if isinstance(file_id, bytes) else file_id
        chunk.append(file_id.rsplit(":", 1)[-1])
        if len(chunk) >= 1000:
            flush(chunk)
            chunk = []
    flush(chunk)
    return md5s


def _requested_md5s(value):
    """Extract MD5s from pasted text, quotes, colons, or a JSON list."""
    if isinstance(value, list):
        value = " ".join(map(str, value))
    return {
        md5.lower()
        for md5 in re.findall(
            r"(?i)(?<![0-9a-f])[0-9a-f]{32}(?![0-9a-f])", str(value or "")
        )
    }


def _resolve_transfer_sources(r, source, md5s):
    if source:
        return [(source, md5) for md5 in sorted(md5s)]

    # ponytail: one pipelined membership probe per (md5, collection); a global
    # MD5 index is unnecessary until the collection count grows.
    collections = sorted(
        value.decode() if isinstance(value, bytes) else value
        for value in r.smembers("global:collections")
    )
    pairs = [(c, md5) for md5 in sorted(md5s) for c in collections]
    pipe = r.pipeline(transaction=False)
    for collection, md5 in pairs:
        pipe.sismember(f"{collection}:all_files", f"{collection}:file:{md5}")
    resolved, seen = [], set()
    for (collection, md5), hit in zip(pairs, pipe.execute()):
        if hit and md5 not in seen:
            seen.add(md5)
            resolved.append((collection, md5))
    return resolved


def _resolve_transfer_batch_sources(r, source, batch_uuid):
    collections = (
        [source]
        if source
        else sorted(
            value.decode() if isinstance(value, bytes) else value
            for value in r.smembers("global:collections")
        )
    )
    resolved = []
    for collection in collections:
        resolved.extend(
            (collection, md5) for md5 in _batch_file_md5s(r, collection, batch_uuid)
        )
    return resolved


def _load_analyzed_data(r, collection, md5):
    """Load the upload blob, or rebuild it from durable indexed records."""
    raw = r.get(f"{collection}:file:{md5}:data")
    if raw:
        return raw
    meta_raw = r.get(f"{collection}:file:{md5}:meta")
    function_ids = r.smembers(f"{collection}:idx:file:functions:{md5}")
    if not meta_raw:
        return None

    function_ids = [
        value.decode() if isinstance(value, bytes) else value for value in function_ids
    ]
    pipe = r.pipeline(transaction=False)
    for function_id in function_ids:
        pipe.get(f"{function_id}:meta")
        pipe.get(f"{function_id}:source")
        pipe.get(f"{function_id}:vec:meta")
        pipe.get(f"{function_id}:vec:raw")
        pipe.zrange(f"{function_id}:vec:tf", 0, -1, withscores=True)
    values = pipe.execute()
    functions = []
    for offset in range(0, len(values), 5):
        function_meta_raw, source_raw, vec_meta_raw, vec_raw_raw, tf_values = values[
            offset : offset + 5
        ]
        if not function_meta_raw:
            continue
        function_meta = json.loads(function_meta_raw)
        # Compact blobs (blob_store) go out in the full layout, so a transfer or export
        # reads the same whatever the source collection stores.
        full_source = blob_store.src_full(json.loads(source_raw)) if source_raw else {}
        vec_items = (
            blob_store.vec_unpack(vec_meta_raw, full_source or None)
            if vec_meta_raw
            else []
        )
        functions.append(
            {
                "function_metadata": function_meta,
                "function_source": full_source,
                "function_features": {
                    "bsim_features_meta": vec_items,
                    "bsim_features_raw": (
                        json.loads(vec_raw_raw)
                        if vec_raw_raw
                        else blob_store.vec_hashes(vec_items)
                    ),
                    "bsim_features_tf": [
                        {
                            "hash": key.decode() if isinstance(key, bytes) else key,
                            "tf": score,
                        }
                        for key, score in (tf_values or [])
                    ],
                },
            }
        )
    return json.dumps(
        {
            "collection": collection,
            "file_md5": md5,
            "file_metadata": json.loads(meta_raw),
            "functions": functions,
        }
    ).encode()


def _transfer_candidates(r, destination, sources):
    # Existence checks only: _load_analyzed_data can rebuild the whole blob
    # from function records, but it returns None exactly when :meta is missing.
    pipe = r.pipeline(transaction=False)
    for source, md5 in sources:
        pipe.exists(f"{source}:file:{md5}:data")
        pipe.get(f"{source}:file:{md5}:meta")
        pipe.sismember(f"{destination}:all_files", f"{destination}:file:{md5}")
    values = pipe.execute()
    files = []
    for i, (source, md5) in enumerate(sources):
        has_data, meta_raw, exists = values[i * 3 : i * 3 + 3]
        meta = json.loads(meta_raw) if meta_raw else {}
        status = "ready"
        if not (has_data or meta_raw):
            status = "unavailable"
        elif exists:
            status = "already_exists"
        files.append(
            {
                "collection": source,
                "md5": md5,
                "file_name": meta.get("file_name", md5),
                "status": status,
            }
        )
    return files


def transfer_analyzed_files():
    """Re-ingest completed analysis in another collection without Ghidra."""
    data = request.json or {}
    source = data.get("source_collection")
    destination = data.get("collection")
    source_batch = data.get("batch_uuid")
    requested = data.get("md5s") or data.get("md5")
    if not destination or (source and source == destination):
        return {"error": "Choose different source and destination collections"}, 400
    if not requested and not source_batch:
        return {"error": "Provide one or more MD5s or a batch UUID"}, 400

    r_data = get_redis()
    md5s = _requested_md5s(requested)
    sources = (
        _resolve_transfer_batch_sources(r_data, source, source_batch)
        if source_batch
        else []
    )
    md5s.update(md5 for _, md5 in sources)
    if not md5s:
        return {
            "error": (
                "No MD5s found in pasted text"
                if requested
                else "No files found for the requested batch"
            )
        }, 404

    known = {md5 for _, md5 in sources}
    sources.extend(_resolve_transfer_sources(r_data, source, md5s - known))
    sources = list(dict.fromkeys(sources))
    if not sources:
        return {"error": "No analyzed files found for the requested MD5s"}, 404
    candidates = _transfer_candidates(r_data, destination, sources)
    if data.get("preview"):
        return {
            "files": candidates,
            "ready": sum(f["status"] == "ready" for f in candidates),
        }

    batch_uuid = uuid.uuid4().hex
    batch_name = (
        data.get("batch_name") or f"Transfer from {source or 'existing collections'}"
    )
    pipelines, errors = [], []
    for source, md5 in sources:
        raw = _load_analyzed_data(r_data, source, md5)
        if not raw:
            errors.append({"md5": md5, "error": "Analyzed data is unavailable"})
            continue
        try:
            analyzed = json.loads(raw)
            meta = dict(analyzed.get("file_metadata") or {})
            meta.update(
                {"file_md5": md5, "batch_uuid": batch_uuid, "batch_name": batch_name}
            )
            analyzed.update(
                {
                    "collection": destination,
                    "file_md5": md5,
                    "batch_uuid": batch_uuid,
                    "file_metadata": meta,
                }
            )
            # Reuse upload_file_data so duplicate handling and every ingestion
            # stage remain exactly the same as a normal analyzed upload.
            with current_app.test_request_context(
                "/api/file/upload_file_data?enqueue=false",
                method="POST",
                data=json.dumps(analyzed),
                content_type="application/json",
            ):
                result = upload_file_data()
            if isinstance(result, tuple):
                errors.append(
                    {"md5": md5, "error": result[0].get("error", "Transfer failed")}
                )
            else:
                pipelines.append(result["pipeline_id"])
        except (TypeError, ValueError) as exc:
            errors.append({"md5": md5, "error": str(exc)})

    if not pipelines:
        return {"error": "No files could be transferred", "errors": errors}, 400
    from bsimvis.app.services.collection_config import resolve_collection_algo

    master_id = job_service.seal_wave(
        destination,
        extra_members=pipelines,
        options={
            "algo": resolve_collection_algo(destination, data.get("algo")),
            "batch_uuid": batch_uuid,
            "enrich": True,
        },
    )
    return {
        "status": "queued",
        "collection": destination,
        "batch_uuid": batch_uuid,
        "master_pipeline_id": master_id,
        "transferred": len(pipelines),
        "errors": errors,
    }


def upload_chunk():
    """
    Receives a chunk of function data.
    Stores chunks in Redis and, on the final chunk, builds a single sequential pipeline:
    INDEX_META -> INDEX_FUNCTIONS (per chunk) -> INDEX_FEATURES -> BUILD_SIM -> INDEX_SIM.
    This guarantees BUILD_SIM never runs before all indexing is complete.
    """
    try:
        data = request.json
        if not data:
            return {"error": "No chunk data provided"}, 400

        collection = data.get("collection", "main")
        file_md5 = data.get("file_md5")
        chunk_index = data.get("chunk_index", 0)
        is_final = data.get("is_final", False)
        skip_sim = data.get("skip_sim", False)
        file_metadata = data.get("file_metadata")
        functions = data.get("functions", [])
        if not file_md5:
            return {"error": "Missing file_md5 in chunk"}, 400

        r_data = get_redis()
        meta_store_key = f"{collection}:file:{file_md5}:chunk_meta"
        chunk_jobs_key = f"{collection}:file:{file_md5}:chunk_jobs"
        features_counter_key = f"{collection}:file:{file_md5}:total_features"
        functions_counter_key = f"{collection}:file:{file_md5}:total_functions"

        # 1. Save file metadata once (chunk 0)
        stored_meta = None
        if chunk_index == 0 and file_metadata:
            r_data.set(meta_store_key, json.dumps(file_metadata))
            stored_meta = file_metadata
        else:
            stored_meta_raw = r_data.get(meta_store_key)
            stored_meta = json.loads(stored_meta_raw) if stored_meta_raw else {}

        # 2. Immediately index functions for this chunk
        if functions:
            batch_uuid = stored_meta.get("batch_uuid") if stored_meta else None
            # ponytail: Offload heavy functions list to Kvrocks. Save job RAM.
            chunk_id = f"{collection}:file:{file_md5}:chunk_data:{chunk_index}"
            r_data.set(chunk_id, json.dumps(functions))

            job_payload = {
                "collection": collection,
                "chunk_id": chunk_id,
                "file_meta": stored_meta,
                "file_md5": file_md5,
                "batch_uuid": batch_uuid,
            }
            # enqueue=False defers enqueueing so we can push as a continuation.
            chunk_job_id = job_service.create_job(
                JobType.INDEX_FUNCTIONS, job_payload, enqueue=False
            )
            job_service.enqueue_job(chunk_job_id, is_continuation=True)

            r_data.sadd(chunk_jobs_key, chunk_job_id)

            # Update feature/function counters
            chunk_features_count = sum(
                f.get("function_metadata", {}).get("bsim_features_count", 0)
                for f in functions
            )
            r_data.incrby(features_counter_key, chunk_features_count)
            r_data.incrby(functions_counter_key, len(functions))

        # 3. On final chunk, collect jobs and build pipeline
        if is_final:
            stored_meta_raw = r_data.get(meta_store_key)
            stored_meta = (
                json.loads(stored_meta_raw) if stored_meta_raw else file_metadata or {}
            )
            batch_uuid = stored_meta.get("batch_uuid")

            # Collect child job IDs
            chunk_jobs_bytes = r_data.smembers(chunk_jobs_key)
            chunk_jobs = [
                jid.decode() if isinstance(jid, bytes) else jid
                for jid in chunk_jobs_bytes
            ]

            total_features = int(r_data.get(features_counter_key) or 0)
            num_functions = int(r_data.get(functions_counter_key) or 0)

            # Clean up Redis keys
            r_data.delete(
                chunk_jobs_key,
                meta_store_key,
                features_counter_key,
                functions_counter_key,
            )

            from bsimvis.app.services.config_service import config_service

            from bsimvis.app.services.collection_config import resolve_collection_algo

            algo = resolve_collection_algo(collection, data.get("algo"))
            top_k = data.get("top_k") or config_service.get("similarity.top_k", 1000)
            min_score = data.get("min_score") or config_service.get(
                "similarity.min_score", 0.9
            )
            min_features = data.get("min_features") or config_service.get(
                "similarity.min_features", 0
            )

            # Build strictly ordered pipeline
            pipeline_tasks = [
                (
                    JobType.INDEX_META,
                    {
                        "collection": collection,
                        "file_id": None,
                        "file_meta": stored_meta,
                        "num_functions": num_functions,
                        "total_features": total_features,
                    },
                )
            ]

            if chunk_jobs:
                # Group wraps existing jobs (enqueue=False since already active)
                group_id = job_service.create_group(chunk_jobs, enqueue=False)
                pipeline_tasks.append(group_id)

            pipeline_tasks.append(
                (JobType.INDEX_FEATURES, {"collection": collection, "md5": file_md5})
            )

            if not skip_sim:
                build_sim_payload = {
                    "collection": collection,
                    "file_id": None,
                    "md5": file_md5,
                    "algo": algo,
                    "top_k": top_k,
                    "min_score": min_score,
                    "min_features": min_features,
                    "skip_write": data.get("skip_write", False),  # ponytail
                }
                if algo == "milvus_sparse" and milvus_service.enabled:
                    pipeline_tasks.append(
                        (JobType.SYNC_MILVUS, {"collection": collection})
                    )
                pipeline_tasks.append((JobType.BUILD_SIM, build_sim_payload))
                if not data.get("skip_write", False):
                    pipeline_tasks.append(
                        (
                            JobType.INDEX_SIM,
                            {"collection": collection, "md5": file_md5, "algo": algo},
                        )
                    )

            pipeline_id = job_service.submit_to_lane(collection, pipeline_tasks)
            return {
                "status": "success",
                "chunk_index": chunk_index,
                "pipeline_id": pipeline_id,
            }

        return {"status": "success", "chunk_index": chunk_index}
    except Exception as e:
        import traceback

        logging.error(f"Chunk upload failed: {str(e)}")
        return {"error": str(e), "detail": traceback.format_exc()}, 500


def _ingest_raw_binary(
    raw_bytes,
    file_name,
    collection,
    batch_uuid,
    batch_name,
    parent_md5=None,
    parent_file_name=None,
    root_md5=None,
    extra_tags=(),
    path_in_parent="",
):
    """Stores one binary and queues its analysis job.

    Returns the per-file result dict, or ({"error": ...}, status) on failure.
    Shared by plain uploads and by every binary unpacking produced.
    """
    # Compute MD5
    file_md5 = hashlib.md5(raw_bytes).hexdigest()

    # Check if file is already in the collection
    r_data = get_redis()
    if r_data.sismember(f"{collection}:all_files", f"{collection}:file:{file_md5}"):
        return {
            "error": f"File with MD5 {file_md5} already exists in collection '{collection}'"
        }, 400

    # Store raw binary in Kvrocks
    raw_file_id = f"{collection}:file:{file_md5}:raw"
    r_data.set(raw_file_id, raw_bytes)

    # Default enqueue to true unless explicitly disabled. Computed early: an
    # enqueue=false upload (used for unpacked container members that never
    # reach a worker) must NOT get a document registered here either, or it
    # stops being distinguishable from an actually-processed file -- see the
    # lineage "child with no document yet" test.
    enqueue_arg = request.args.get("enqueue")
    if enqueue_arg is not None:
        enqueue = enqueue_arg.lower() == "true"
    else:
        enqueue = True
    debounce = request.args.get("debounce", "false").lower() in ("true", "1")

    # Register a pending stub immediately so the file shows up (with a status)
    # in searches/listings right away, instead of only after the whole
    # analysis+indexing pipeline finishes. index_metadata overwrites this with
    # the full record once GHIDRA_ANALYZE completes. Skipped when enqueue is
    # false: those files (unpacked container members) never reach a worker,
    # so they must stay invisible/non-existent, same as before this stub
    # existed.
    if enqueue:
        file_base_id = f"{collection}:file:{file_md5}"
        stub_meta = {
            "file_md5": file_md5,
            "file_name": file_name,
            "batch_uuid": batch_uuid,
            "batch_name": batch_name,
            "collection": collection,
            "type": "file",
            "file_id": file_base_id,
            "status": "pending",
            "function_count": 0,
            "bsim_features_count": 0,
            "entry_date": now_ms(),
        }
        stub_pipe = r_data.pipeline(transaction=False)
        stub_pipe.set(f"{file_base_id}:meta", json.dumps(stub_meta))
        save_file(stub_pipe, collection, file_md5, stub_meta)
        stub_pipe.hset(f"global:collection:{collection}:meta", "last_updated", now_ms())
        stub_pipe.execute()

        # Same idea for the batch: register it (if new) so it shows up in
        # /api/batch/search right away. Per-item state doesn't apply here --
        # the existing job-status badge covers "is something running for
        # this batch".
        global_batch_key = f"global:batch:{batch_uuid}"
        if not r_data.exists(global_batch_key):
            timestamp = now_ms()
            r_data.sadd("global:batches", batch_uuid)
            r_data.set(
                global_batch_key,
                json.dumps(
                    {
                        "name": batch_name,
                        "batch_uuid": batch_uuid,
                        "batch_id": global_batch_key,
                        "created_at": timestamp,
                        "last_updated": timestamp,
                        "collections": {collection: True},
                    }
                ),
            )
        batch_key = f"{collection}:batch:{batch_uuid}"
        if not r_data.exists(batch_key):
            timestamp = now_ms()
            r_data.sadd(f"{collection}:all_batches", batch_uuid)
            r_data.set(
                batch_key,
                json.dumps(
                    {
                        "name": batch_name,
                        "batch_uuid": batch_uuid,
                        "batch_id": batch_key,
                        "created_at": timestamp,
                        "last_updated": timestamp,
                        "total_files": 0,
                        "total_functions": 0,
                        "collection": collection,
                    }
                ),
            )

    # Build analysis payload
    analysis_payload = {
        "collection": collection,
        "raw_file_id": raw_file_id,
        "file_md5": file_md5,
        "file_name": file_name,
        "batch_uuid": batch_uuid,
        "batch_name": batch_name,
        "tags": tag_taxonomy.filter_tags(
            request.args.getlist("tags") + list(extra_tags), "analysis"
        ),
        "related_md5": request.args.getlist("related_md5"),
        "profile": request.args.get("profile", "fast"),
        "min_func_len": int(request.args.get("min_func_len", 10)),
    }

    # Mirror compiler/processor options if provided
    for opt in ["processor", "cspec", "algo"]:
        if opt in request.args:
            analysis_payload[opt] = request.args.get(opt)

    if "top_k" in request.args:
        analysis_payload["top_k"] = int(request.args.get("top_k"))
    if "min_score" in request.args:
        analysis_payload["min_score"] = float(request.args.get("min_score"))
    if "min_features" in request.args:
        analysis_payload["min_features"] = int(request.args.get("min_features"))
    if "skip_sim" in request.args:
        val = request.args.get("skip_sim")
        analysis_payload["skip_sim"] = (
            val.lower() in ("true", "1") if isinstance(val, str) else bool(val)
        )

    # Analysis modules default to `[analysis_modules].enabled` in the instance
    # config (doc/bench-fid-cost.md has the per-module cost that motivated
    # making them opt-in in the first place). A request can widen or narrow
    # that default per-upload via `enable`/`disable` without touching the
    # config. The worker still speaks `skip_*`, so the inversion happens here
    # and nowhere else.
    from bsimvis.app.services.config_service import config_service

    enabled = set(config_service.get("analysis_modules.enabled", []))
    enabled |= set(request.args.getlist("enable"))
    enabled -= set(request.args.getlist("disable"))
    analysis_payload["skip_function_id"] = "FunctionID" not in enabled
    analysis_payload["skip_capa"] = "capa" not in enabled
    analysis_payload["skip_yara"] = "yara" not in enabled
    analysis_payload["skip_rulezet"] = "rulezet" not in enabled
    analysis_payload["skip_boilerplate"] = "boilerplate" not in enabled

    extra_meta = {}
    if "file_metadata_extra" in request.args:
        extra_meta = json.loads(request.args.get("file_metadata_extra"))
        if parent_md5:
            # `upload --metadata` matched that CSV row against the md5 of the
            # *upload*, so on an unpacked child it is inherited, not matched.
            # Its facts still describe the sample; its name does not -- without
            # this every member of an archive is stored under the container's
            # name and they become indistinguishable.
            extra_meta.pop("file_name", None)

    # When the sample was seen in the wild (ISO date or epoch), optional.
    for field in ("first_seen", "last_seen"):
        if request.args.get(field):
            extra_meta[field] = request.args.get(field)

    # This blob's own CSV row, if the batch staged one. Unpacking happens here,
    # so a member's md5 is only knowable now -- an exact match beats whatever
    # was inherited from the container, name included, because it was matched
    # against this file rather than the thing it arrived in.
    own_meta = staged_metadata(batch_uuid, file_md5)
    if own_meta:
        extra_meta.update(own_meta)
        if "file_name" in own_meta:
            file_name = own_meta["file_name"]
            analysis_payload["file_name"] = file_name

    # parent_md5 / parent_file_name are already declared index fields at the
    # file, func and sim levels, so lineage rides the existing metadata merge
    # in ghidra_job._index_streamed_program -- no schema change needed.
    if parent_md5:
        extra_meta["parent_md5"] = parent_md5
        extra_meta["parent_file_name"] = parent_file_name
        extra_meta["path_in_parent"] = path_in_parent or file_name
    if root_md5:
        extra_meta["root_md5"] = root_md5
    if extra_meta:
        analysis_payload["file_metadata_extra"] = extra_meta

    priority = request.args.get("priority", "").lower() == "high"
    if priority:
        analysis_payload["priority"] = "high"

    job_id = job_service.create_job(
        JobType.GHIDRA_ANALYZE, analysis_payload, enqueue=False
    )
    pipeline_id = job_id
    if enqueue:
        if debounce:
            job_service.open_or_extend_wave(
                collection,
                job_id,
                config_service.get("clustering.idle_debounce_seconds", 30),
            )
            job_service.enqueue_job(job_id)
        else:
            job_service.mark_tail_pending(job_id)
            pipeline_id = job_service.seal_wave(
                collection,
                extra_members=[job_id],
                options={
                    "algo": analysis_payload.get("algo"),
                    "batch_uuid": batch_uuid,
                    "skip_sim": analysis_payload.get("skip_sim", False),
                    "priority": priority,
                    "enrich": True,
                },
            )
    else:
        # The upload page and the CLI both upload with enqueue=false and then
        # call batch_finalize, so these jobs run from that finalize's group and
        # its tail builds their similarities. Without this they built them
        # in-line as well and the tail's build_sim had nothing left to do.
        job_service.mark_tail_pending(job_id)

    return {
        "status": "processing" if enqueue else "queued",
        "file_md5": file_md5,
        "file_name": file_name,
        "pipeline_id": pipeline_id,
        "batch_uuid": batch_uuid,
        "message": "Binary uploaded. Analysis started.",
    }


def _ingest_container(
    file_md5,
    raw_bytes,
    file_name,
    collection,
    batch_uuid,
    batch_name,
    handler,
    tags,
    parent_md5,
    parent_file_name,
    root_md5,
    path_in_parent="",
):
    """Give a container an identity-only file document (issue #32 section 2).

    An APK or a zip is not code: it gets a document holding what it is, so the
    lineage links its children carry resolve to something and it can be found
    by name, but no functions and no similarity document. Its function count is
    the rolled-up count of everything below it, restated by lineage_service as
    each child finishes indexing.
    """
    r_data = get_redis()
    if r_data.sismember(f"{collection}:all_files", f"{collection}:file:{file_md5}"):
        lineage_service.mark_container(collection, file_md5, r_data)
        return  # re-uploaded container: the edges below are refreshed regardless

    now_unix = now_ms()
    file_meta = {
        "entry_date": now_unix,
        "file_date": now_unix,
        "file_md5": file_md5,
        "file_name": file_name,
        "batch_uuid": batch_uuid,
        "batch_name": batch_name,
        "tags": list(tags),
        "filetype": handler.name,
        "file_size": len(raw_bytes),
        "sha256": hashlib.sha256(raw_bytes).hexdigest(),
        "is_container": True,
        "language_id": "",
    }
    if parent_md5:
        file_meta["parent_md5"] = parent_md5
        file_meta["parent_file_name"] = parent_file_name
        file_meta["path_in_parent"] = path_in_parent or file_name
    if root_md5:
        file_meta["root_md5"] = root_md5

    # ponytail: the container's own bytes are not stored. Nothing reads them --
    # its children are already extracted -- and keeping them doubles the corpus
    # on disk. Store them here if re-extraction without a re-upload is wanted.
    ProcessingService().index_metadata(
        collection, None, file_meta=file_meta, num_functions=0, total_features=0
    )
    lineage_service.mark_container(collection, file_md5, r_data)


def _ingest_tree(
    raw_bytes,
    file_name,
    collection,
    batch_uuid,
    batch_name,
    parent_md5=None,
    parent_file_name=None,
    path_in_parent="",
    root_md5=None,
    inherited_tags=(),
    depth=0,
):
    """Ingest one upload plus everything unpacking it produces.

    Returns (results, errors). Which files get analyzed is decided by the
    handler that matched (see unpack_service): a packed executable is analyzed
    both packed and unpacked, a container only through its children.
    """
    options = {
        "password": request.args.get(
            "archive_password", archive_service.DEFAULT_PASSWORD
        )
    }

    handler, children = None, []
    if (
        request.args.get("unpack", "true").lower() != "false"
        and depth < unpack_service.MAX_DEPTH
    ):
        try:
            handler, children = unpack_service.unpack(raw_bytes, file_name, options)
        except unpack_service.UnpackError as e:
            handler = unpack_service.find_handler(raw_bytes, file_name)
            if handler is None or not handler.parent_is_code:
                # A container that will not open yields nothing at all.
                return [], [
                    {"file_name": file_name, "error": f"Could not extract: {e}"}
                ]
            # A packed binary that will not unpack is still a real sample, and
            # the detector is a heuristic that may simply have been wrong.
            logging.warning(f"[-] {file_name}: {handler.name} unpack failed: {e}")
            handler, children = None, []

    tags = list(inherited_tags) + ([handler.tag] if handler else [])
    self_md5 = hashlib.md5(raw_bytes).hexdigest()

    # A declared parent is an edge too, even when we unpacked nothing ourselves:
    # it is how out-of-band unpacking gets its lineage in.
    if parent_md5:
        lineage_service.record(
            collection, parent_md5, self_md5, path_in_parent or file_name
        )
        # Already known file, new folder: its document must list both.
        lineage_service.sync_paths(collection, self_md5)

    results, errors = [], []
    if handler is None or handler.parent_is_code:
        outcome = _ingest_raw_binary(
            raw_bytes,
            file_name,
            collection,
            batch_uuid,
            batch_name,
            parent_md5=parent_md5,
            parent_file_name=parent_file_name,
            root_md5=root_md5,
            extra_tags=tags,
            path_in_parent=path_in_parent,
        )
        if isinstance(outcome, tuple):
            errors.append({"file_name": file_name, **outcome[0]})
        else:
            results.append(outcome)
    else:
        _ingest_container(
            self_md5,
            raw_bytes,
            file_name,
            collection,
            batch_uuid,
            batch_name,
            handler,
            tags,
            parent_md5,
            parent_file_name,
            root_md5,
            path_in_parent,
        )

    for child_name, child_bytes in children:
        sub_results, sub_errors = _ingest_tree(
            child_bytes,
            child_name,
            collection,
            batch_uuid,
            batch_name,
            parent_md5=self_md5,
            parent_file_name=file_name,
            path_in_parent=child_name,
            # The root is the upload itself, so every descendant answers
            # "everything under this upload" with one indexed field.
            root_md5=root_md5 or self_md5,
            inherited_tags=tags,
            depth=depth + 1,
        )
        results.extend(sub_results)
        errors.extend(sub_errors)

    return results, errors


def upload_raw_binary():
    """
    Receives a raw binary file, an archive (zip/tar/APK) of binaries, or a
    packed executable. Stores each resulting binary in Kvrocks and triggers its
    Ghidra analysis job.
    """
    try:
        logging.info(f"[*] Raw upload request received. Args: {request.args}")
        raw_bytes = request.get_data()
        if not raw_bytes:
            logging.warning("[-] No data provided in raw upload request")
            return {"error": "No data provided"}, 400

        logging.info(f"[*] Received {len(raw_bytes)} bytes for raw upload")

        # Reject a bad language/cspec pair here: otherwise it only fails deep
        # inside the Ghidra import, after the job has been queued.
        from bsimvis.app.services.ghidra_lang_service import validate as validate_lang

        lang_error = validate_lang(
            request.args.get("processor"), request.args.get("cspec")
        )
        if lang_error:
            return {"error": lang_error}, 400

        # Get metadata from headers or query params
        collection = request.args.get("collection", "main")
        file_name = request.args.get("file_name", "unknown")
        batch_uuid = request.args.get("batch_uuid")
        # If client did not provide a batch UUID, generate one server‑side so that all files uploaded in this request share the same identifier
        if not batch_uuid:
            batch_uuid = uuid.uuid4().hex
        batch_name = request.args.get("batch_name", "Ghidra Batch")

        # A declared parent (issue #32: users who unpack out-of-band with their
        # own tooling) is honoured whether or not we unpack anything ourselves.
        results, errors = _ingest_tree(
            raw_bytes,
            file_name,
            collection,
            batch_uuid,
            batch_name,
            parent_md5=request.args.get("parent_md5"),
            parent_file_name=request.args.get("parent_file_name"),
            path_in_parent=request.args.get("path_in_parent", ""),
        )

        # A plain binary keeps the flat single-file response it always had.
        # Keyed on the md5, not the name: a staged CSV row may rename the
        # upload, and that must not turn it into an archive response.
        if (
            len(results) == 1
            and not errors
            and results[0]["file_md5"] == hashlib.md5(raw_bytes).hexdigest()
        ):
            return results[0]

        if not results:
            if len(errors) == 1:
                return {"error": errors[0]["error"]}, 400
            return {
                "error": "No file in this upload could be queued",
                "errors": errors,
            }, 400

        return {
            "status": results[0]["status"],
            "archive": file_name,
            "batch_uuid": batch_uuid,
            "file_count": len(results),
            "files": results,
            "errors": errors,
            "pipeline_id": results[0]["pipeline_id"],
            "pipeline_ids": [r["pipeline_id"] for r in results],
            "message": f"Unpacked: {len(results)} binaries queued"
            + (f", {len(errors)} skipped" if errors else ""),
        }

    except Exception as e:
        import traceback

        logging.error(f"Raw upload failed: {str(e)}")
        return {"error": str(e), "detail": traceback.format_exc()}, 500


def finalize_batch_upload():
    """
    Finalizes a batch upload: seals the collection's upload wave now instead of
    waiting out its debounce, with these pipelines folded in.

    Before, this built its own group + build_sim + cluster + bin_sim tail while
    seal_wave built a near-identical one for the same files, so a CLI batch
    upload clustered and bin-simmed the whole collection twice. The wave is the
    single owner of that tail; finalize only says "now".
    """
    data = request.json
    if not data:
        return {"error": "Missing JSON payload"}, 400

    pipeline_ids = data.get("pipeline_ids", [])
    batch_uuid = data.get("batch_uuid")
    collection = data.get("collection", "main")

    if not pipeline_ids:
        return {"error": "No pipelines provided"}, 400

    from bsimvis.app.services.collection_config import resolve_collection_algo

    options = {
        "algo": resolve_collection_algo(collection, data.get("algo")),
        "batch_uuid": batch_uuid,
        "skip_sim": data.get("skip_sim", False),
        "priority": str(data.get("priority", "")).lower() == "high",
        "enrich": True,
    }
    if data.get("min_cohesion") is not None:
        options["min_cohesion"] = data["min_cohesion"]

    # The wave may have sealed on its own while the client was still uploading
    # (fixed 30s debounce). Everything already covered by that tail needs no
    # second one - re-running it would rebuild bin-sim and re-cluster the whole
    # collection again.
    unsealed, sealed_into = job_service.split_sealed(pipeline_ids)
    if not unsealed and sealed_into:
        master_id = sealed_into
    else:
        master_id = job_service.seal_wave(
            collection, extra_members=unsealed, options=options
        )

    return {
        "status": "queued",
        "master_pipeline_id": master_id,
        "batch_uuid": batch_uuid,
    }


def _lineage_nodes(collection, edges, r):
    """Resolve lineage edges into displayable nodes.

    `exists` is what lets the UI stay honest about a container it was told
    about but never given -- a declared parent, or anything ingested before
    containers got documents of their own.
    """
    if not edges:
        return []
    pipe = r.pipeline(transaction=False)
    for edge in edges:
        pipe.get(f"{collection}:file:{edge['md5']}:meta")
        # Lets a tree row know whether it expands without a round trip per node.
        # SMEMBERS, not SCARD: the set holds more than one spelling per edge.
        pipe.smembers(f"{collection}:lineage:children:{edge['md5']}")
    containers = lineage_service.container_md5s(collection, r)

    results = pipe.execute()
    nodes = []
    for i, edge in enumerate(edges):
        raw = results[2 * i]
        child_count = lineage_service.count_members(results[2 * i + 1])
        meta = {}
        if raw:
            try:
                meta = json.loads(raw)
            except (ValueError, TypeError):
                meta = {}
        # The whole stored document, not a hand-picked subset: a lineage row is
        # rendered by the same row renderer as a search hit, so it needs the
        # same fields (language, yara/avtype/filetype, batch, dates, tags...).
        # ponytail: bin_clusters live in their own set and are left out — the
        # cluster cell stays empty on lineage rows until someone needs it.
        node = dict(meta)
        node.update(
            {
                "file_md5": edge["md5"],
                "file_id": f"{collection}:file:{edge['md5']}",
                "collection": collection,
                "path_in_parent": edge["path"],
                # Falling back to the path keeps a dangling node labelled with
                # something a human recognises instead of a bare hash.
                "file_name": meta.get("file_name") or edge["path"] or edge["md5"],
                "exists": bool(raw),
                "is_container": edge["md5"] in containers,
                "child_count": child_count or 0,
                "function_count": meta.get("function_count", 0),
                "filetype": meta.get("filetype", ""),
            }
        )
        # `tags` is a comma-separated string on older documents; the tag
        # renderer only understands lists.
        normalize_tags(node)
        nodes.append(node)
    return nodes


def get_file_lineage(file_md5):
    """Returns the containment lineage of one file: ancestors and children.

    `ancestors` is ordered nearest-first, so a breadcrumb is that list reversed
    plus the file itself.
    """
    try:
        collection = request.args.get("collection", "main")
        r = get_redis()

        raw = r.get(f"{collection}:file:{file_md5}:meta")
        meta = json.loads(raw) if raw else {}

        children_nodes = _lineage_nodes(
            collection, lineage_service.children(collection, file_md5, r), r
        )
        descendants = lineage_service.descendants(collection, file_md5, r)

        return {
            "collection": collection,
            "file": {
                "file_md5": file_md5,
                "file_name": meta.get("file_name", ""),
                "exists": bool(raw),
                "is_container": lineage_service.is_container(collection, file_md5, r),
                "function_count": meta.get("function_count", 0),
                "root_md5": meta.get("root_md5", ""),
            },
            "parents": _lineage_nodes(
                collection, lineage_service.parents(collection, file_md5, r), r
            ),
            "ancestors": _lineage_nodes(
                collection, lineage_service.ancestors(collection, file_md5, r), r
            ),
            "children": children_nodes,
            "child_count": len(children_nodes),
            "descendant_count": len(descendants),
        }

    except Exception as e:
        logging.error(f"Failed to fetch lineage for {file_md5}: {e}")
        return {"error": str(e)}, 500


def update_file_metadata(file_md5):
    """
    Partially updates metadata for a single file and enqueues propagation.
    """
    try:
        data = request.json or {}
        collection = data.get("collection", "main")
        metadata = data.get("metadata", {})

        if not metadata:
            return {"error": "Missing metadata to update"}, 400

        payload = {"collection": collection, "updates": {file_md5: metadata}}

        job_id = job_service.create_job(JobType.PROPAGATE_METADATA, payload)

        return {
            "status": "processing",
            "job_id": job_id,
            "message": "Metadata propagation job enqueued.",
        }

    except Exception as e:
        logging.error(f"Failed to update file metadata: {e}")
        return {"error": str(e)}, 500


def stage_batch_metadata():
    """
    Stages a batch's md5 -> metadata map so the ingest path can resolve each
    binary -- including ones that only exist after server-side unpacking -- by
    its own hash rather than the uploaded container's.
    """
    try:
        data = request.json or {}
        batch_uuid = data.get("batch_uuid")
        updates = data.get("updates", {})

        if not batch_uuid:
            return {"error": "Missing batch_uuid"}, 400
        if not isinstance(updates, dict) or not updates:
            return {"error": "Missing updates mapping"}, 400

        count = stage_metadata(batch_uuid, updates)
        return {
            "status": "ok",
            "batch_uuid": batch_uuid,
            "staged": count,
            "message": f"Staged metadata for {count} hashes.",
        }

    except Exception as e:
        logging.error(f"Failed to stage batch metadata: {e}")
        return {"error": str(e)}, 500


def bulk_propagate_metadata():
    """
    Updates metadata for multiple files in bulk and enqueues propagation.
    """
    try:
        data = request.json or {}
        collection = data.get("collection", "main")
        updates = data.get("updates", {})

        if not updates:
            return {"error": "Missing updates mapping"}, 400

        payload = {"collection": collection, "updates": updates}

        job_id = job_service.create_job(JobType.PROPAGATE_METADATA, payload)

        return {
            "status": "processing",
            "job_id": job_id,
            "message": "Bulk metadata propagation job enqueued.",
        }

    except Exception as e:
        logging.error(f"Failed bulk metadata propagation: {e}")
        return {"error": str(e)}, 500


def backfill_entrypoints():
    """Enqueues the collection-wide `entry:process` backfill (BACKFILL_ENTRYPOINTS)."""
    try:
        collection = (request.json or {}).get("collection", "main")
        job_id = job_service.create_job(
            JobType.BACKFILL_ENTRYPOINTS, {"collection": collection}
        )
        return {
            "status": "processing",
            "job_id": job_id,
            "message": "Entry-point backfill job enqueued.",
        }
    except Exception as e:
        logging.error(f"Failed to enqueue entry-point backfill: {e}")
        return {"error": str(e)}, 500


def backfill_sha256():
    """Enqueues the collection-wide `sha256` field backfill (BACKFILL_SHA256)."""
    collection = (request.json or {}).get("collection", "main")
    job_id = job_service.create_job(JobType.BACKFILL_SHA256, {"collection": collection})
    return {"status": "processing", "job_id": job_id}


def backfill_archive_paths():
    """Enqueues the collection-wide `archive_paths` backfill (BACKFILL_ARCHIVE_PATHS)."""
    collection = (request.json or {}).get("collection", "main")
    job_id = job_service.create_job(
        JobType.BACKFILL_ARCHIVE_PATHS, {"collection": collection}
    )
    return {"status": "processing", "job_id": job_id}


def backfill_import_tags():
    """Plan D2: enqueues the collection-wide av:/yara:/ip: tag backfill.

    One `BACKFILL_IMPORT_TAGS` job walks one chunk of `{collection}:all_files`
    and re-enqueues itself as a continuation until the whole collection is
    covered; see `MetadataService.backfill_import_tags`.
    """
    try:
        data = request.json or {}
        collection = data.get("collection", "main")

        job_id = job_service.create_job(
            JobType.BACKFILL_IMPORT_TAGS, {"collection": collection}
        )

        return {
            "status": "processing",
            "job_id": job_id,
            "message": "Import-tag backfill job enqueued.",
        }

    except Exception as e:
        logging.error(f"Failed to enqueue import-tag backfill: {e}")
        return {"error": str(e)}, 500


def download_file(file_md5):
    """Sends a stored sample as a zip encrypted with "infected"."""
    import io
    import os
    from flask import send_file
    from bsimvis.app.services.redis_client import get_raw_redis

    collection = request.args.get("collection", "main")
    data = get_raw_redis().get(f"{collection}:file:{file_md5}:raw")
    if data is None:
        # containers keep no bytes of their own (see _ingest_container)
        return {"error": "No stored bytes for this file"}, 404

    raw_meta = get_redis().get(f"{collection}:file:{file_md5}:meta")
    meta = json.loads(raw_meta) if raw_meta else {}
    name = os.path.basename(meta.get("file_name") or "") or file_md5
    zipped = archive_service.protected_zip(data, name)
    return send_file(
        io.BytesIO(zipped),
        mimetype="application/zip",
        as_attachment=True,
        download_name=(
            name if zipped is data and name.endswith(".zip") else name + ".zip"
        ),
    )


def _ext_file(file_md5, collection):
    """(meta, sha256) of a stored file, or None."""
    from bsimvis.app.services.index_service import file_sha256

    raw = get_redis().get(f"{collection}:file:{file_md5}:meta")
    if not raw:
        return None
    meta = json.loads(raw)
    return meta, file_sha256(meta)


def ext_intel(file_md5):
    """Cached MalwareBazaar / MWDB cards of one file. Never calls out."""
    from bsimvis.app.services import ext_intel_service as ext

    collection = request.args.get("collection", "main")
    if not _ext_file(file_md5, collection):
        return {"error": "File not found"}, 404
    return {
        "configured": ext.configured(),
        "mwdb_url": ext.mwdb_base(),
        "kunai_url": ext.kunai_base(),
        "misp": ext.misp_info(),
        "cards": ext.cached(get_redis(), collection, file_md5),
    }


def ext_intel_lookup(file_md5):
    """Explicit lookup: sends this file's hash to one source, caches the card."""
    from bsimvis.app.services import ext_intel_service as ext

    data = request.json or {}
    collection = data.get("collection", "main")
    source = data.get("source")
    if source not in ext.sources():
        return {"error": f"source must be one of {list(ext.sources())}"}, 400
    found = _ext_file(file_md5, collection)
    if not found:
        return {"error": "File not found"}, 404
    try:
        card = ext.lookup(
            get_redis(),
            collection,
            file_md5,
            source,
            found[1],
            confirmed=bool(data.get("confirm_tlp")),
        )
    except PermissionError as e:
        return {"error": str(e)}, 403
    except RuntimeError as e:
        return {"error": str(e)}, 400
    return {"card": card}


def ext_intel_import(file_md5):
    """Writes a cached card's tags on the file as mb:<tag> / mwdb:<tag>. No network."""
    from bsimvis.app.services import ext_intel_service as ext
    from bsimvis.app.services.tag_service import tag_service

    data = request.json or {}
    collection = data.get("collection", "main")
    source = data.get("source")
    card = ext.cached(get_redis(), collection, file_md5).get(source)
    if not card:
        return {"error": "No lookup cached for this source: look it up first"}, 400
    pick = data.get("tags")
    if isinstance(pick, list):
        card = {**card, "tags": [t for t in card.get("tags") or [] if t in pick]}
    return {"added": ext.import_tags(collection, file_md5, source, card, tag_service)}


def ext_intel_bulk():
    """Queues an explicit lookup of many files (EXT_LOOKUP). Sends their hashes out."""
    from bsimvis.app.services import ext_intel_service as ext

    data = request.json or {}
    collection = data.get("collection", "main")
    asked = data.get("sources") or []
    if "misp" in asked:  # every configured MISP instance
        asked = [*asked, *(s for s in ext.sources() if s.startswith("misp:"))]
    sources = [
        s
        for s in dict.fromkeys(asked)
        if s in ("mb", "mwdb", "vt") or (s in ext.sources() and s.startswith("misp:"))
    ]
    md5s = [m for m in data.get("md5s") or [] if isinstance(m, str)]
    if not sources or not md5s:
        return {"error": "sources and md5s are required"}, 400
    # Same per-source gate as a single lookup: key set, TLP, trusted MISP.
    ok, err = [], (400, "No requested source is configured on the server")
    for s in sources:
        try:
            ext.gate(get_redis(), collection, s, bool(data.get("confirm_tlp")))
            ok.append(s)
        except PermissionError as e:
            err = (403, str(e))
        except RuntimeError as e:
            err = err if err[0] == 403 else (400, str(e))
    if not ok:
        return {"error": err[1]}, err[0]
    sources = ok
    job_id = job_service.create_job(
        JobType.EXT_LOOKUP,
        {
            "collection": collection,
            "md5s": md5s,
            "sources": sources,
            "import_tags": bool(data.get("import_tags")),
            "confirm_tlp": bool(data.get("confirm_tlp")),
        },
    )
    return {"status": "processing", "job_id": job_id, "sources": sources}


def ext_intel_submit(file_md5):
    """Queues an upload of the stored file to a sandbox (EXT_SUBMIT). Sends the file out."""
    from bsimvis.app.services import ext_intel_service as ext
    from bsimvis.app.services.redis_client import get_raw_redis

    data = request.json or {}
    collection = data.get("collection", "main")
    source = data.get("source")
    if source not in ext.SUBMIT:
        return {"error": f"source must be one of {list(ext.SUBMIT)}"}, 400
    if not _ext_file(file_md5, collection):
        return {"error": "File not found"}, 404
    if not get_raw_redis().exists(f"{collection}:file:{file_md5}:raw"):
        return {"error": "No stored bytes for this file"}, 400
    try:
        ext.gate(
            get_redis(), collection, source, bool(data.get("confirm_tlp")), upload=True
        )
    except PermissionError as e:
        return {"error": str(e)}, 403
    except RuntimeError as e:
        return {"error": str(e)}, 400
    card = ext._store(
        get_redis(),
        collection,
        file_md5,
        source,
        {
            "source": source,
            "found": False,
            "pending": True,
            "status": "uploading",
            "tags": [],
            "fetched_at": int(time.time() * 1000),
        },
    )
    job_id = job_service.create_job(
        JobType.EXT_SUBMIT,
        {"collection": collection, "sample_md5": file_md5, "source": source},
    )
    return {"status": "processing", "job_id": job_id, "card": card}


def ext_intel_refresh(file_md5):
    """Advances a pending sandbox card. Sends only the analysis id."""
    from bsimvis.app.services import ext_intel_service as ext

    data = request.json or {}
    collection = data.get("collection", "main")
    source = data.get("source")
    if source not in ext.SUBMIT:
        return {"error": f"source must be one of {list(ext.SUBMIT)}"}, 400
    found = _ext_file(file_md5, collection)
    if not found:
        return {"error": "File not found"}, 404
    try:
        card = ext.refresh(get_redis(), collection, file_md5, source, found[1])
    except PermissionError as e:
        return {"error": str(e)}, 403
    except RuntimeError as e:
        return {"error": str(e)}, 400
    return {"card": card}
