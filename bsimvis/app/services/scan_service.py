"""Fast scan mode: analyse a file, compare it, write nothing to Kvrocks.

A scan answers "does this binary look like anything we already have?" without
ingesting the sample. It runs the same Ghidra analysis every upload runs, keeps
the result in Redis under a TTL, and computes the match by *reading* an existing
collection's indexes.

Nothing here writes a Kvrocks key. That is possible because discovery is already
vector-in: `SimilarityService.build_discovery_args` turns an in-memory feature
vector into the whole target side of `_discover`, which reads only the
collection's posting lists. The scan's functions get synthetic ids
(`scan:{id}:func:{md5}:{addr}`) that collide with nothing, so self-matches
survive when the same md5 is already in scope -- a 1.0 row is a useful check
that the scan reproduces the stored analysis.

The file score is the canonical one: the same `greedy_match` + `score_pair` the
bin_sim builder persists, so a scan row and a stored bin_sim doc are the same
number.
"""

import json
import random
import time
import uuid

import redis

from bsimvis.app.services.bin_sim_service import (
    discover_edges,
    load_vectors,
    stored_discovery,
    stored_unweighted_match,
)
from bsimvis.app.services.bin_sim_tags import (
    greedy_match,
    load_tag_meta,
    merge_tag_fields,
    normalize_tags,
    read_tags_rev,
    score_pair,
)
from bsimvis.app.services import access_service, container_sim_service, lineage_service
from bsimvis.app.services.cluster_utils import (
    bin_cluster_ns,
    fetch_bin_cluster_meta_all_axes,
    normalize_tag_distribution,
    pick_best_cluster,
)
from bsimvis.app.services.collection_config import (
    assert_signature_settings_match,
    get_collection_params,
)
from bsimvis.app.services.config_service import config_service
from bsimvis.app.services.redis_client import (
    get_queue_redis,
    get_raw_queue_redis,
    get_raw_redis,
    get_redis,
)
from bsimvis.app.services.similarity_service import SimilarityService
from bsimvis.similarity import registry

BIN_AXES = ("overall", "code", "library", "content")

# `scans:recent` is an index, not storage: the docs it points at carry their own
# TTL, so it is trimmed to the window anything ever reads back.
RECENT_MAX = 1000
RECENT_DEFAULT = 20

# What a listing shows. The rest of a finished document is the report itself.
LIST_FIELDS = (
    "scan_id",
    "status",
    "file_name",
    "file_md5",
    "size",
    "created_at",
    "job_id",
    "children",
    "container",
    "scopes",
    "function_count",
    "parent_scan",
    "user",
)


def _top_match(doc):
    """The best scored pair across every scope, so a listing can show it."""
    best_scope, best_file = None, None
    for scope in doc.get("scanned") or []:
        for row in scope.get("files") or []:
            if best_file is None or (row.get("score") or 0) > (
                best_file.get("score") or 0
            ):
                best_scope, best_file = scope.get("collection"), row
    if not best_file:
        return {}
    return {
        "top_collection": best_scope,
        "top_file": best_file.get("file_name") or best_file.get("file_md5"),
        "top_score": best_file.get("score"),
    }


def cache_ttl():
    return int(config_service.get("scan.cache_ttl", 86400))


def max_cached_bytes():
    return int(config_service.get("scan.max_cached_bytes", 268435456))


def default_top_files():
    return int(config_service.get("scan.top_files", 20))


def default_modules():
    """Extra tagging modules a scan runs, from `scan.modules`."""
    mods = config_service.get("scan.modules", [])
    return list(mods) if isinstance(mods, (list, tuple)) else []


def scan_modules(enable=(), disable=()):
    """Scan taggers, with FunctionID matching the upload default."""
    upload = config_service.get("analysis_modules.enabled", []) or []
    mods = set(default_modules()) | (set(upload) & {"FunctionID"}) | set(enable)
    return sorted(mods - set(disable))


def _decode(raw):
    if not raw:
        return {}
    value = json.loads(raw) if not isinstance(raw, dict) else raw
    return json.loads(value) if isinstance(value, str) else value


def _s(v):
    return v.decode() if isinstance(v, bytes) else str(v)


class ScanService:
    """Owns the `scan:{id}:*` cache and the read-only matching pass."""

    def __init__(self):
        self.r = get_redis()  # Kvrocks: read only, always
        self.q = get_queue_redis()  # the scan cache
        self.q_raw = get_raw_queue_redis()  # the sample's bytes
        self.sim = SimilarityService(self.r)

    # ------------------------------------------------------------------ cache

    def key(self, scan_id, *parts):
        return ":".join(["scan", scan_id, *parts])

    def create(self, raw_bytes, file_name, file_md5, scopes, params):
        """Park the sample and its request, return the new scan id."""
        scan_id = uuid.uuid4().hex[:12]
        ttl = cache_ttl()
        doc = {
            "scan_id": scan_id,
            "status": "pending",
            "file_name": file_name,
            "file_md5": file_md5,
            "size": len(raw_bytes),
            "scopes": scopes,
            "params": params,
            "created_at": int(time.time() * 1000),
            "warnings": [],
            "user": access_service.current_user(),
        }
        self.q_raw.setex(self.key(scan_id, "raw"), ttl, raw_bytes)
        self.q.setex(self.key(scan_id, "doc"), ttl, json.dumps(doc))
        self.q.zadd("scans:recent", {scan_id: doc["created_at"]})
        # The docs expire on their own; without this the index keeps every id
        # ever scanned, since only the newest RECENT_MAX are ever read back.
        self.q.zremrangebyrank("scans:recent", 0, -(RECENT_MAX + 1))
        return scan_id

    def get(self, scan_id):
        return _decode(self.q.get(self.key(scan_id, "doc"))) or None

    def update(self, scan_id, **fields):
        """Merge fields into the scan document.

        Read-modify-write under WATCH: the submitting request and the worker
        that claimed the scan write different fields of the same doc at the
        same moment, and a plain overwrite loses whichever landed first -- a
        worker already reporting `analyzing` clobbered back to `queued`.
        """
        key = self.key(scan_id, "doc")
        for _ in range(8):
            with self.q.pipeline(transaction=True) as pipe:
                try:
                    pipe.watch(key)
                    doc = _decode(pipe.get(key)) or None
                    if not doc:
                        return None
                    doc.update(fields)
                    pipe.multi()
                    pipe.setex(key, cache_ttl(), json.dumps(doc))
                    pipe.execute()
                    return doc
                except redis.WatchError:
                    continue
        return None

    def raw(self, scan_id):
        return self.q_raw.get(self.key(scan_id, "raw"))

    def list_scans(self, limit=RECENT_DEFAULT):
        """The newest scans, projected down to what a listing shows.

        A finished scan document carries the whole report -- every scored file
        and its cluster distributions -- so the list returns the summary
        fields only, and a bounded number of them.
        """
        limit = max(1, min(int(limit or RECENT_DEFAULT), RECENT_MAX))
        scan_ids = [_s(sid) for sid in self.q.zrevrange("scans:recent", 0, limit - 1)]
        if not scan_ids:
            return []

        pipe = self.q.pipeline(transaction=False)
        for sid in scan_ids:
            pipe.get(self.key(sid, "doc"))

        docs, dead_ids = [], []
        for sid, raw in zip(scan_ids, pipe.execute()):
            parsed = _decode(raw) if raw else None
            if not parsed:
                dead_ids.append(sid)
                continue
            docs.append(
                {**{f: parsed.get(f) for f in LIST_FIELDS}, **_top_match(parsed)}
            )

        if dead_ids:
            self.q.zrem("scans:recent", *dead_ids)

        return docs

    def delete(self, scan_id):
        """Drop one scan's cache. Every key carries the scan id, so this is a
        bounded DEL list built from the doc, never a scan of the keyspace."""
        doc = self.get(scan_id)
        keys = [
            self.key(scan_id, "raw"),
            self.key(scan_id, "doc"),
            self.key(scan_id, "meta"),
            self.key(scan_id, "strings"),
        ]
        keys += [
            self.key(scan_id, "chunk", str(i))
            for i in range(int((doc or {}).get("chunk_count", 0)))
        ]
        for scope in (doc or {}).get("scanned", []):
            for row in scope.get("files", []):
                keys.append(
                    self.key(scan_id, "rows", scope["collection"], row["file_md5"])
                )
        if keys:
            self.q.delete(*keys)
        self.q.zrem("scans:recent", scan_id)
        for child in (doc or {}).get("children") or []:
            self.delete(child["scan_id"])
        return bool(doc)

    def store_meta(self, scan_id, file_meta, modules):
        # The string table is cached under its own key, like a chunk.
        file_meta = dict(file_meta)
        strings = file_meta.pop("strings", None)
        if strings is not None:
            self.q.setex(self.key(scan_id, "strings"), cache_ttl(), json.dumps(strings))
        self.q.setex(
            self.key(scan_id, "meta"),
            cache_ttl(),
            json.dumps({"file_meta": file_meta, "modules": modules}),
        )

    def store_chunk(self, scan_id, index, functions):
        self.q.setex(
            self.key(scan_id, "chunk", str(index)), cache_ttl(), json.dumps(functions)
        )

    def load_functions(self, scan_id):
        """Every cached function of a scan, in chunk order."""
        doc = self.get(scan_id) or {}
        out = []
        for i in range(int(doc.get("chunk_count", 0))):
            out.extend(_decode(self.q.get(self.key(scan_id, "chunk", str(i)))) or [])
        return out

    # ----------------------------------------------------------------- commit

    def commit(self, scan_id, collection, batch_name=None, skip_sim=False, topup=True):
        """Promote a cached scan into a real collection without re-running Ghidra.

        A cached chunk is byte-identical to what `upload_chunk` writes, so this
        copies the chunks into Kvrocks and hands them to the same
        INDEX_META -> INDEX_FUNCTIONS -> INDEX_FEATURES -> BUILD_SIM pipeline the
        upload path builds. The analysis itself is never repeated.

        Ghidra does run once more when the scan ran lean and modules the
        instance normally enables are missing: a JVM-free tag pass is not
        possible (YARA offset mapping needs the live program). That top-up is a
        plain GHIDRA_ANALYZE with `skip_sim`, queued behind the commit on the
        same lane, so the file is queryable long before it lands.

        A collection that does not exist yet is created by the ingest, exactly
        as an upload into a new collection creates it.
        """
        from bsimvis.app.routes.cluster import build_rebuild_all_tasks
        from bsimvis.app.services.job_service import JobService, JobType

        doc = self.get(scan_id)
        if not doc:
            return {"error": "Scan not found or expired"}, 404
        if doc.get("container"):
            # The container was never analysed -- there is no chunk of its own
            # to replay. Its children each hold one and commit on their own.
            return {
                "error": f"Scan {scan_id} is a container; commit its children",
                "children": [c["scan_id"] for c in doc.get("children") or []],
            }, 409
        if not doc.get("chunk_count"):
            return {"error": f"Scan {scan_id} has no cached analysis to commit"}, 409
        md5 = doc.get("file_md5")
        if self.r.sismember(f"{collection}:all_files", f"{collection}:file:{md5}"):
            return {"error": f"File {md5} is already in '{collection}'"}, 409

        raw = self.raw(scan_id)
        if raw is None:
            return {"error": "The scanned bytes expired from the cache"}, 410

        cached = _decode(self.q.get(self.key(scan_id, "meta")))
        file_meta = dict(cached.get("file_meta") or {})
        batch_uuid = str(uuid.uuid4())
        file_meta.update(
            {
                "file_md5": md5,
                "file_name": doc.get("file_name") or file_meta.get("file_name", ""),
                "batch_uuid": batch_uuid,
                "batch_name": batch_name or f"scan {scan_id}",
                "collection": collection,
            }
        )

        # Cached strings travel in the file meta; INDEX_META writes them like
        # it does for a freshly analysed file.
        strings = _decode(self.q.get(self.key(scan_id, "strings")))

        get_raw_redis().set(f"{collection}:file:{md5}:raw", raw)

        job_service = JobService()
        chunk_jobs, num_functions, total_features = [], 0, 0
        for index in range(int(doc["chunk_count"])):
            functions = _decode(self.q.get(self.key(scan_id, "chunk", str(index))))
            if not functions:
                continue
            chunk_id = f"{collection}:file:{md5}:chunk_data:{index}"
            self.r.set(chunk_id, json.dumps(functions))
            job_id = job_service.create_job(
                JobType.INDEX_FUNCTIONS,
                {
                    "collection": collection,
                    "chunk_id": chunk_id,
                    "file_meta": file_meta,
                    "file_md5": md5,
                    "batch_uuid": batch_uuid,
                },
                enqueue=False,
            )
            # Same continuation push upload_chunk uses: batches from different
            # jobs interleave instead of one commit starving the fleet.
            job_service.enqueue_job(job_id, is_continuation=True)
            chunk_jobs.append(job_id)
            num_functions += len(functions)
            total_features += sum(
                f.get("function_metadata", {}).get("bsim_features_count", 0)
                for f in functions
            )

        params = self._params_for(collection, doc.get("params") or {})
        tasks = [
            (
                JobType.INDEX_META,
                {
                    "collection": collection,
                    "file_id": None,
                    "file_meta": (
                        {**file_meta, "strings": strings} if strings else file_meta
                    ),
                    "num_functions": num_functions,
                    "total_features": total_features,
                },
            )
        ]
        if chunk_jobs:
            tasks.append(job_service.create_group(chunk_jobs, enqueue=False))
        tasks.append((JobType.INDEX_FEATURES, {"collection": collection, "md5": md5}))
        if not skip_sim:
            tasks.append(
                (
                    JobType.BUILD_SIM,
                    {
                        "collection": collection,
                        "file_id": None,
                        "md5": md5,
                        "algo": params["algo"],
                        "top_k": params["top_k"],
                        "min_score": params["min_score"],
                        "min_features": params["min_features"],
                    },
                )
            )
            tasks.append(
                (
                    JobType.INDEX_SIM,
                    {"collection": collection, "md5": md5, "algo": params["algo"]},
                )
            )
        tasks += build_rebuild_all_tasks(
            collection,
            params["algo"],
            skip_sim=skip_sim,
            data={"batch_uuid": batch_uuid},
        )
        pipeline_id = job_service.submit_to_lane(collection, tasks)

        topup_job = None
        missing = sorted(
            set(config_service.get("analysis_modules.enabled", []))
            - set(cached.get("modules") or [])
        )
        if topup and missing:
            topup_job = job_service.submit_to_lane(
                collection,
                job_service.create_job(
                    JobType.GHIDRA_ANALYZE,
                    {
                        "collection": collection,
                        "raw_file_id": f"{collection}:file:{md5}:raw",
                        "file_md5": md5,
                        "file_name": file_meta["file_name"],
                        "batch_uuid": batch_uuid,
                        "batch_name": file_meta["batch_name"],
                        "profile": (doc.get("params") or {}).get("profile", "fast"),
                        "skip_sim": True,
                        "skip_function_id": "FunctionID" not in missing,
                        "skip_capa": "capa" not in missing,
                        "skip_yara": "yara" not in missing,
                        "skip_rulezet": "rulezet" not in missing,
                        "skip_boilerplate": "boilerplate" not in missing,
                    },
                    enqueue=False,
                ),
            )

        self.update(
            scan_id,
            committed={
                "collection": collection,
                "batch_uuid": batch_uuid,
                "pipeline_id": pipeline_id,
                "topup_job": topup_job,
                "topup_modules": missing if topup_job else [],
                "at": int(time.time() * 1000),
            },
        )
        return {
            "status": "committed",
            "scan_id": scan_id,
            "collection": collection,
            "file_md5": md5,
            "batch_uuid": batch_uuid,
            "batch_name": file_meta["batch_name"],
            "pipeline_id": pipeline_id,
            "chunks": len(chunk_jobs),
            "function_count": num_functions,
            "topup_job": topup_job,
            "topup_modules": missing if topup_job else [],
        }

    # ----------------------------------------------------------------- scopes

    def resolve_scopes(self, collections=None, pools=None, use_all=False):
        """`([collection, ...], [warning, ...])` for one scan request.

        A pool is a named union of collections and its posting lists live in its
        members, so a pool scope expands to its members rather than reaching for
        the pool's own similarity namespace.
        """
        warnings = []
        out = []
        if use_all:
            out.extend(
                access_service.readable(
                    access_service.current_user(),
                    sorted(_s(c) for c in self.r.smembers("global:collections")),
                    self.r,
                )
            )
        for coll in collections or []:
            if self.r.exists(f"global:collection:{coll}:meta"):
                out.append(coll)
            else:
                warnings.append(f"Unknown collection '{coll}', skipped.")
        for pool_id in pools or []:
            from bsimvis.app.services.pool_service import PoolService

            pool = PoolService(self.r).get_pool(pool_id)
            if not pool:
                warnings.append(f"Unknown pool '{pool_id}', skipped.")
                continue
            out.extend(pool.get("collections") or [])
        seen, deduped = set(), []
        for coll in out:
            if coll not in seen:
                seen.add(coll)
                deduped.append(coll)
        return deduped, warnings

    def _params_for(self, collection, params):
        """Locked collection params, unless the caller supplied their own.

        `min_features` / `min_score` are sticky per collection, so a scan that
        takes them from the collection reports a score comparable with what that
        collection's own UI shows. A caller-supplied value wins everywhere.
        """
        locked = get_collection_params(collection)
        from bsimvis.app.services.collection_config import resolve_collection_algo

        return {
            "algo": resolve_collection_algo(collection, params.get("algo")),
            "min_score": (
                params["min_score"]
                if params.get("min_score") is not None
                else locked["min_score"]["value"]
            ),
            "min_features": (
                params["min_features"]
                if params.get("min_features") is not None
                else locked["min_features"]["value"]
            ),
            "top_k": params.get("top_k")
            or config_service.get("similarity.top_k", 1000),
        }

    # --------------------------------------------------------------- matching

    def _targets(self, scan_id, functions, scan_md5):
        """Cached functions -> the shape discovery and scoring both need."""
        targets = []
        for func in functions:
            meta = func.get("function_metadata", {}) or {}
            feats = func.get("function_features", {}) or {}
            addr = meta.get("entrypoint_address")
            if not addr:
                continue
            tf = [
                (item.get("hash"), item.get("tf", 1))
                for item in (feats.get("bsim_features_tf") or [])
                if item.get("hash")
            ]
            targets.append(
                {
                    "fid": f"scan:{scan_id}:func:{scan_md5}:{addr}",
                    "addr": addr,
                    "name": meta.get("function_name", ""),
                    "features": tf,
                    "feat_count": float(
                        feats.get("bsim_features_count")
                        or meta.get("bsim_features_count")
                        or len(tf)
                    ),
                    "funcid": meta.get("function_id_hash"),
                    "tags": merge_tag_fields(meta),
                }
            )
        return targets

    def _hash_match(self, collection, targets_small):
        """Exact FunctionID-hash matches for functions under `min_features`.

        BSim is false-positive-prone on tiny functions, so the build path gives
        them a deterministic 1.0 from their exact Ghidra FunctionID hash instead.
        `SimilarityService._hash_match_small` does the same thing but parses a
        collection fid out of its input, which a scan fid is not, so the read
        half is repeated here. It writes nothing either way.
        """
        by_hash = {}
        for target in targets_small:
            if target["funcid"]:
                by_hash.setdefault(target["funcid"], []).append(target)
        if not by_hash:
            return {}

        hashes = list(by_hash)
        pipe = self.r.pipeline(transaction=False)
        for fid_hash in hashes:
            pipe.smembers(f"{collection}:funcid:{fid_hash}")
        out = {}
        for fid_hash, mates in zip(hashes, pipe.execute()):
            mate_ids = [_s(m) for m in (mates or set())]
            if not mate_ids:
                continue
            for target in by_hash[fid_hash]:
                out[target["fid"]] = [
                    {"id": m, "score": 1.0, "c_total": 0.0} for m in mate_ids
                ]
        return out

    def _discover_scope(self, collection, targets, params):
        """`{scan fid: [candidate, ...]}` for one collection. Read-only."""
        algo = params["algo"]
        min_features = float(params["min_features"] or 0)
        results = {}
        small = []

        for target in targets:
            if not target["features"] or len(target["features"]) < min_features:
                small.append(target)
                continue
            _total, args = self.sim.build_discovery_args(
                target["fid"],
                collection,
                algo,
                params["min_score"],
                params["top_k"],
                min_features,
                target["features"],
            )
            raw = self.sim._discover(args)
            candidates = []
            for k in range(0, len(raw or []), 3):
                candidates.append(
                    {
                        "id": _s(raw[k]),
                        "score": float(raw[k + 1]),
                        "c_total": float(raw[k + 2]),
                    }
                )
            if candidates:
                results[target["fid"]] = candidates

        results.update(self._hash_match(collection, small))
        return results

    def _rank_files(self, candidates_by_fid, targets_by_fid, top_files):
        """Candidate files ranked by matched feature mass.

        The mass is the scan side's own feature count, which is free -- weighing
        it against the candidate's would need a second read per candidate, and
        this only decides which files get the exact score.
        """
        mass, hits = {}, {}
        for fid, candidates in candidates_by_fid.items():
            weight = targets_by_fid[fid]["feat_count"] or 1.0
            for cand in candidates:
                parts = cand["id"].split(":")
                if len(parts) < 4:
                    continue
                md5 = parts[-2]
                mass[md5] = mass.get(md5, 0.0) + cand["score"] * weight
                # Scan functions, not candidate edges: one function can have
                # many candidates in the same file.
                hits.setdefault(md5, set()).add(fid)
        ranked = sorted(mass.items(), key=lambda kv: (-kv[1], kv[0]))
        return ranked[:top_files], len(ranked), {k: len(v) for k, v in hits.items()}

    def _score_file(
        self, collection, md5, targets, candidates_by_fid, params, enrich_clusters=True
    ):
        """The canonical BSimVis file score for one candidate file.

        Same greedy assignment and `score_pair` settings the bin_sim builder
        persists, so this number and a stored bin_sim doc's are the same.
        """
        fids_b = {
            _s(f).removesuffix(":meta")
            for f in self.r.smembers(f"{collection}:idx:file:functions:{md5}")
        }
        if not fids_b:
            return None

        fid_list = list(fids_b)
        pipe = self.r.pipeline(transaction=False)
        for fid in fid_list:
            pipe.get(f"{fid}:meta")
        pipe.get(f"{collection}:file:{md5}:meta")
        results = pipe.execute()
        meta_b = {fid: _decode(raw) for fid, raw in zip(fid_list, results[:-1])}
        file_meta_b = _decode(results[-1])

        edges = []
        for target in targets:
            for cand in candidates_by_fid.get(target["fid"], []):
                if cand["id"] in fids_b:
                    edges.append((target["fid"], cand["id"], cand["score"]))

        fids_a = {t["fid"] for t in targets}
        feat_a = {t["fid"]: t["feat_count"] for t in targets}

        discovery = stored_discovery()
        if discovery:
            edges.extend(
                self._discover_leftovers(
                    targets, fids_b, edges, params["algo"], discovery
                )
            )
        unweighted = stored_unweighted_match()

        def feat(fid):
            if fid in feat_a:
                return float(feat_a[fid] or 1.0)
            return float(meta_b.get(fid, {}).get("bsim_features_count", 1.0))

        fid_tags = {
            t["fid"]: normalize_tags(tags) for t in targets if (tags := t["tags"])
        }
        fid_tags.update(
            {
                fid: tags
                for fid, value in meta_b.items()
                if (tags := normalize_tags(merge_tag_fields(value)))
            }
        )
        common = score_pair(
            edges,
            fids_a,
            fids_b,
            feat,
            fid_tags,
            load_tag_meta(self.r, collection) if fid_tags else {},
            unweighted=unweighted,
        )
        if enrich_clusters:
            self._enrich_clusters(
                collection,
                common["diff"],
                meta_b,
                params,
                {t["fid"]: t["name"] for t in targets},
            )
        return {
            "collection": collection,
            "file_md5": md5,
            "file_name": file_meta_b.get("file_name", ""),
            "architecture": file_meta_b.get("language_id", ""),
            "functions_count": len(fids_b),
            "algo": params["algo"],
            # Same provenance a stored bin_sim doc carries: a score built under
            # the other setting is not comparable with this one.
            "unweighted_match": unweighted,
            "discovery": bool(discovery),
            "tags_rev": read_tags_rev(self.r, collection),
            **common,
        }

    def _discover_leftovers(self, targets, fids_b, edges, algo, discovery):
        """Re-match functions the initial greedy pass did not place."""
        min_score, max_df = discovery
        _, matched_a, matched_b = greedy_match(edges)
        left_a = {t["fid"] for t in targets} - matched_a
        left_b = set(fids_b) - matched_b
        if not left_a or not left_b:
            return []
        vectors = {
            t["fid"]: {h: float(tf) for h, tf in t["features"]}
            for t in targets
            if t["fid"] in left_a and t["features"]
        }
        vectors.update(load_vectors(self.r, left_b))
        return discover_edges(
            vectors, left_a, left_b, algo, min_score, max_df=max_df, greedy=True
        )

    def _enrich_clusters(self, collection, diff, meta_b, params, names_a):
        """Attach, per matched row, the cluster the scan function would land in.

        The nearest cluster is the collection-side partner's best cluster; a
        real build would only actually merge the two at `clustering.uf_threshold`,
        so the row reports both. `_enrich_diff_clusters` in routes/bin_sim.py
        cannot be reused as-is: it keys matched rows off the cluster the two
        functions *share*, and a scan function is in no cluster at all.
        """
        threshold = float(config_service.get("clustering.uf_threshold", 0.98))
        matched = diff.get("matched", [])
        if not matched:
            return

        fids = [row["func_b"] for row in matched]
        pipe = self.r.pipeline(transaction=False)
        for fid in fids:
            pipe.smembers(f"{fid}:clusters")
        fid_labels, all_labels = {}, set()
        for fid, res in zip(fids, pipe.execute()):
            labels = {_s(c) for c in (res or set())}
            fid_labels[fid] = labels
            all_labels |= labels

        cluster_meta = {}
        if all_labels:
            labels = list(all_labels)
            pipe = self.r.pipeline(transaction=False)
            for label in labels:
                pipe.get(f"{collection}:cluster:{params['algo']}:{label}:meta")
            for label, res in zip(labels, pipe.execute()):
                meta = _decode(res)
                if isinstance(meta, dict) and meta:
                    cluster_meta[label] = meta

        for row in matched:
            best = pick_best_cluster(fid_labels.get(row["func_b"], set()), cluster_meta)
            row["cluster_id"] = best.get("cluster_id", "") if best else ""
            row["cluster_uuid"] = best.get("cluster_uuid", "") if best else ""
            row["cluster_name"] = best.get("cluster_name", "") if best else ""
            row["cohesion"] = float(best.get("cohesion_score", 0.0)) if best else 0.0
            row["cluster_member_count"] = (
                int(best.get("member_count", 0)) if best else 0
            )
            row["is_clustered"] = best is not None
            # Nearest is not membership: a real build unions the two only above
            # the same threshold clustering itself uses.
            row["would_join"] = bool(best) and row["similarity"] >= threshold
            row["function_name_a"] = names_a.get(row["func_a"], "")
            row["function_name_b"] = meta_b.get(row["func_b"], {}).get(
                "function_name", ""
            )

    def _bin_clusters(
        self, collection, scored, params, targets, candidates_by_fid, scan_md5
    ):
        """Rank candidate clusters by member affinity and stored cohesion.

        Large clusters use a deterministic sample of 16 unscored members.
        ponytail: bounded sampling keeps scan cost predictable; increase the
        sample size if ranking variance matters in real reports.
        """
        threshold = float(config_service.get("clustering.bin_uf_threshold", 0.1))
        score_fields = {
            "overall": "score",
            "code": "score_code",
            "library": "score_library",
        }
        joiners = {
            axis: [
                (row, float(row[field]))
                for row in scored
                if row.get(field) is not None and float(row[field]) >= threshold
            ]
            for axis, field in score_fields.items()
        }
        if not any(joiners.values()):
            return {axis: [] for axis in BIN_AXES}

        pipe = self.r.pipeline(transaction=False)
        lookups = []
        for axis, rows in joiners.items():
            for row, score in rows:
                axis_algo = (
                    params["algo"] if axis == "overall" else f"{params['algo']}:{axis}"
                )
                pipe.smembers(
                    f"{collection}:file:{row['file_md5']}:bin_clusters:"
                    f"{bin_cluster_ns(axis_algo, False)}"
                )
                lookups.append((axis, row, score))
        raws = pipe.execute()

        entries = [
            ({axis: [_s(c) for c in (raw or set())]}, False)
            for (axis, _, _), raw in zip(lookups, raws)
        ]
        meta_by_uuid, uuids_by_axis = fetch_bin_cluster_meta_all_axes(
            self.r, collection, entries, algo=params["algo"]
        )
        out = {axis: {} for axis in BIN_AXES}
        axis_meta = {}
        scored_by_md5 = {row["file_md5"]: row for row in scored}
        for (axis, row, score), per_axis in zip(lookups, uuids_by_axis):
            for found_axis, uuids in per_axis.items():
                if found_axis not in out:
                    continue
                for cluster_uuid in uuids:
                    meta = meta_by_uuid.get(cluster_uuid) or {}
                    entry = out[found_axis].setdefault(
                        cluster_uuid,
                        {
                            "cluster_uuid": cluster_uuid,
                            "cluster_id": meta.get("cluster_id", ""),
                            "cluster_name": meta.get("cluster_name", ""),
                            "cohesion_score": meta.get("cohesion_score", 0.0),
                            "member_count": meta.get("member_count", 0),
                            "max_similarity": score,
                            "function_count_stats": meta.get(
                                "function_count_stats", {}
                            ),
                            "filename_distribution": meta.get(
                                "filename_distribution", []
                            ),
                            "md5_distribution": meta.get("md5_distribution", []),
                            # Plan D3: the tag axes next to the legacy keys, so
                            # a cluster whose only evidence is a mint-on-write
                            # av:/yara: tag still reports on a scan.
                            "tag_distribution": normalize_tag_distribution(
                                meta.get("tag_distribution", {}),
                                meta.get("member_count") or 0,
                                meta.get("cohesion_score"),
                            ),
                            "via": [],
                        },
                    )
                    entry["max_similarity"] = max(entry["max_similarity"], score)
                    entry["via"].append({"file_md5": row["file_md5"], "score": score})
                    axis_meta[(found_axis, cluster_uuid)] = meta

        extra_scores = {}
        sample_size = 16
        for axis, clusters in out.items():
            field = score_fields.get(axis)
            if not field:
                continue
            for cluster_uuid, entry in clusters.items():
                meta = axis_meta.get((axis, cluster_uuid)) or {}
                cluster_id = meta.get("cluster_id")
                if cluster_id is None:
                    continue
                axis_algo = (
                    params["algo"] if axis == "overall" else f"{params['algo']}:{axis}"
                )
                members = {
                    _s(member).rsplit(":", 1)[-1]
                    for member in self.r.smembers(
                        f"{collection}:bin_cluster:{bin_cluster_ns(axis_algo, False)}:{cluster_id}:members"
                    )
                }
                if not members:
                    members = {via["file_md5"] for via in entry["via"]}

                known = {
                    md5: float(row[field])
                    for md5, row in scored_by_md5.items()
                    if md5 in members and row.get(field) is not None
                }
                remaining = sorted(members - known.keys())
                rng = random.Random(f"{scan_md5}:{axis}:{cluster_uuid}")
                sample = (
                    rng.sample(remaining, sample_size)
                    if len(remaining) > sample_size
                    else remaining
                )
                sample_scores = []
                for md5 in sample:
                    key = (md5, field)
                    if key not in extra_scores:
                        row = self._score_file(
                            collection,
                            md5,
                            targets,
                            candidates_by_fid,
                            params,
                            enrich_clusters=False,
                        )
                        extra_scores[key] = (
                            float(row[field])
                            if row and row.get(field) is not None
                            else 0.0
                        )
                    sample_scores.append(extra_scores[key])

                estimated_remaining = (
                    sum(sample_scores) / len(sample_scores) * len(remaining)
                    if sample_scores
                    else 0.0
                )
                count = len(members)
                affinity = (
                    (sum(known.values()) + estimated_remaining) / count
                    if count
                    else 0.0
                )
                cohesion = float(entry.get("cohesion_score") or 0.0)
                entry["cluster_affinity"] = affinity
                entry["fit_score"] = (
                    2 * affinity * cohesion / (affinity + cohesion)
                    if affinity + cohesion
                    else 0.0
                )
                entry["affinity_sample_size"] = len(known) + len(sample)
                entry["affinity_exact"] = len(sample) == len(remaining)

            out[axis] = sorted(
                clusters.values(),
                key=lambda c: (
                    -c.get("fit_score", 0.0),
                    -c.get("cluster_affinity", 0.0),
                    -c.get("max_similarity", 0.0),
                    c.get("cluster_uuid", ""),
                ),
            )
        return {axis: list(clusters) for axis, clusters in out.items()}

    def run_match(self, scan_id, job_service=None, job_id=None):
        """Compare a cached scan against its scopes. Writes no Kvrocks key."""
        doc = self.get(scan_id)
        if not doc:
            raise RuntimeError(f"Scan {scan_id} expired or unknown")

        params = doc.get("params") or {}
        top_files = int(params.get("top_files") or default_top_files())
        functions = self.load_functions(scan_id)
        scan_md5 = doc.get("file_md5") or "unknown_md5"
        targets = self._targets(scan_id, functions, scan_md5)
        targets_by_fid = {t["fid"]: t for t in targets}
        warnings = list(doc.get("warnings") or [])

        scanned = []
        for index, collection in enumerate(doc.get("scopes") or []):
            if job_service and job_id:
                job_service.update_progress(
                    job_id,
                    10 + int(80 * index / max(1, len(doc["scopes"]))),
                    f"Matching against {collection}",
                )
            scope_params = self._params_for(collection, params)
            try:
                assert_signature_settings_match(collection)
            except ValueError as e:
                # Feature hashes from a different signature mask do not
                # intersect, so this would silently score zero. Say so and
                # carry on -- the other scopes are still worth reporting.
                warnings.append(f"{collection}: {e}")

            candidates = self._discover_scope(collection, targets, scope_params)
            ranked, total_files, hits = self._rank_files(
                candidates, targets_by_fid, top_files
            )

            scored = []
            for md5, mass in ranked:
                row = self._score_file(
                    collection, md5, targets, candidates, scope_params
                )
                if not row:
                    continue
                row["matched_mass"] = round(mass, 4)
                row["matched_functions"] = hits.get(md5, 0)
                # The rows are the bulk of the report; keep them addressable
                # instead of inlining them into the summary.
                self.q.setex(
                    self.key(scan_id, "rows", collection, md5),
                    cache_ttl(),
                    json.dumps(row.pop("diff")),
                )
                scored.append(row)

            scored.sort(key=lambda r: (-float(r.get("score", 0.0)), r["file_md5"]))
            scanned.append(
                {
                    "collection": collection,
                    "params": scope_params,
                    "files_touched": total_files,
                    "files_scored": len(scored),
                    "files": scored,
                    "bin_clusters": self._bin_clusters(
                        collection, scored, scope_params, targets, candidates, scan_md5
                    ),
                }
            )

        already = [
            s["collection"]
            for s in scanned
            if any(f["file_md5"] == scan_md5 for f in s["files"])
        ]
        return self.update(
            scan_id,
            status="completed",
            scanned=scanned,
            warnings=warnings,
            already_present=already,
            function_count=len(targets),
            completed_at=int(time.time() * 1000),
        )

    # -------------------------------------------------------------- container

    def scan_container(self, scan_id, job_service=None, job_id=None):
        """Roll the child scans of one container into a container score.

        An archive has no functions of its own, so it is never analysed: its
        children are, and this is the same roll-up `container_sim_service`
        runs over a stored container -- leaf children instead of functions,
        function counts instead of feature counts. Pure reads, like the rest
        of a scan.
        """
        doc = self.get(scan_id)
        if not doc:
            raise RuntimeError(f"Scan {scan_id} expired or unknown")

        children = doc.get("children") or []
        child_docs = {}
        warnings = list(doc.get("warnings") or [])
        for child in children:
            child_doc = self.get(child["scan_id"])
            if not child_doc:
                warnings.append(f"{child['file_name']}: scan expired before roll-up")
                continue
            if child_doc.get("status") != "completed":
                warnings.append(
                    f"{child['file_name']}: {child_doc.get('status', 'unknown')}, "
                    "left out of the container score"
                )
                continue
            child_docs[child["file_md5"]] = child_doc

        # Every leaf counts in the denominator, matched or not -- an unscanned
        # child is unmatched mass, exactly as in the stored container formula.
        funcs_a = {
            child["file_md5"]: int(
                (child_docs.get(child["file_md5"]) or {}).get("function_count") or 0
            )
            for child in children
        }

        scanned = []
        for index, collection in enumerate(doc.get("scopes") or []):
            if job_service and job_id:
                job_service.update_progress(
                    job_id,
                    10 + int(80 * index / max(1, len(doc["scopes"]))),
                    f"Rolling up {collection}",
                )
            scanned.append(
                self._container_scope(scan_id, collection, child_docs, funcs_a)
            )

        already = [
            s["collection"]
            for s in scanned
            if any(f["file_md5"] == doc.get("file_md5") for f in s["files"])
        ]
        return self.update(
            scan_id,
            status="completed",
            scanned=scanned,
            warnings=warnings,
            already_present=already,
            function_count=sum(funcs_a.values()),
            completed_at=int(time.time() * 1000),
        )

    def _container_scope(self, scan_id, collection, child_docs, funcs_a):
        """One scope's container rows: the scanned tree against stored trees."""
        # What each child matched in this scope, keyed by the file it matched.
        rows_by_child = {}
        for child_md5, child_doc in child_docs.items():
            for scope in child_doc.get("scanned") or []:
                if scope.get("collection") != collection:
                    continue
                rows_by_child[child_md5] = {
                    row["file_md5"]: row for row in (scope.get("files") or [])
                }

        containers = lineage_service.container_md5s(collection, self.r)
        # A matched file answers for the whole tree it sits in, and a file with
        # no container above it stands for itself -- the rule leaf_info uses.
        roots = set()
        for rows in rows_by_child.values():
            for file_md5 in rows:
                above = [
                    edge["md5"]
                    for edge in lineage_service.ancestors(collection, file_md5, self.r)
                    if edge["md5"] in containers
                ]
                roots.add(above[-1] if above else file_md5)

        scored = []
        for root in roots:
            funcs_b, _ = container_sim_service.leaf_info(
                collection, root, self.r, containers
            )
            edges, child_scores = [], {}
            for child_md5, rows in rows_by_child.items():
                for leaf_md5 in funcs_b:
                    row = rows.get(leaf_md5)
                    if not row:
                        continue
                    sid = f"{child_md5}::{leaf_md5}"
                    edges.append((child_md5, leaf_md5, float(row["score"]), sid))
                    child_scores[sid] = {
                        "code": row.get("score_code"),
                        "library": row.get("score_library"),
                    }
            if not edges:
                continue

            rolled = container_sim_service.aggregate(
                edges, funcs_a, funcs_b, child_scores=child_scores
            )
            file_meta = _decode(self.r.get(f"{collection}:file:{root}:meta"))
            self.q.setex(
                self.key(scan_id, "rows", collection, root),
                cache_ttl(),
                json.dumps(
                    {
                        "matched": rolled["matched"],
                        "unique_to_a": rolled["unique_to_a"],
                        "unique_to_b": rolled["unique_to_b"],
                    }
                ),
            )
            scored.append(
                {
                    "collection": collection,
                    "file_md5": root,
                    "file_name": file_meta.get("file_name", ""),
                    "architecture": file_meta.get("language_id", ""),
                    "functions_count": rolled["functions_count_b"],
                    "matched_functions": len(rolled["matched"]),
                    "score": rolled["score"],
                    "score_code": rolled["score_code"],
                    "score_library": rolled["score_library"],
                    "coverage_a": rolled["coverage_a"],
                    "coverage_b": rolled["coverage_b"],
                    "is_container_pair": True,
                }
            )

        scored.sort(key=lambda r: (-float(r.get("score", 0.0)), r["file_md5"]))
        return {
            "collection": collection,
            "files_touched": len(roots),
            "files_scored": len(scored),
            "files": scored,
            # Cluster verdicts stay leaf-level: a container joins nothing, its
            # children do, and each child scan already answers that.
            "bin_clusters": {axis: [] for axis in BIN_AXES},
        }

    # ------------------------------------------------------------------- rows

    def rows(
        self,
        scan_id,
        collection,
        md5,
        table="matched",
        offset=0,
        limit=50,
        sort_col=None,
        sort_dir="desc",
    ):
        """One page of a scored pair's diff, filtered and sorted server-side."""
        diff = _decode(self.q.get(self.key(scan_id, "rows", collection, md5)))
        if not diff:
            return None

        tables = (
            ["matched", "unique_to_a", "unique_to_b"] if table == "all" else [table]
        )
        out = {}
        for name in tables:
            rows = list(diff.get(name) or [])
            if sort_col:
                rows.sort(
                    key=lambda r: (
                        _sort_key(r.get(sort_col)),
                        r.get("func_a") or r.get("func_id") or "",
                    ),
                    reverse=(sort_dir or "desc").lower() == "desc",
                )
            out[name] = {
                "total": len(rows),
                "offset": offset,
                "limit": limit,
                "rows": rows[offset : offset + limit],
            }
        return out


def _sort_key(value):
    """Numbers sort as numbers, everything else as a string."""
    if isinstance(value, (int, float)):
        return (0, value, "")
    if value is None:
        return (1, 0.0, "")
    try:
        return (0, float(value), "")
    except (TypeError, ValueError):
        return (2, 0.0, str(value))


_scan_service = None


def get_scan_service():
    """Lazy singleton: constructing one opens Redis pools."""
    global _scan_service
    if _scan_service is None:
        _scan_service = ScanService()
    return _scan_service
