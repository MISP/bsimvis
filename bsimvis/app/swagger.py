from flask import Blueprint, request, jsonify
from flask_restx import Api, Resource, fields, Namespace
import json
from redis.exceptions import BusyLoadingError
from bsimvis.similarity import registry

# Both upload paths take a build --algo, so they list what the build path can
# compute. GET /api/similarity/algorithms carries the full set with capabilities.
_BUILD_ALGO_DESC = "Similarity algorithm (%s)" % ", ".join(
    registry.names(buildable=True)
)

# Create a blueprint for the Swagger UI and API
api_bp = Blueprint("api", __name__, url_prefix="/api")
api = Api(
    api_bp,
    version="1.0",
    title="BsimVis API",
    description="API for Binary Similarity Visualization and Analysis. Supports Ghidra-based BSim features, side-by-side diffing, and similarity searching.",
    doc="/",  # Swagger UI at /api/
    mask_swagger=False,
)


@api.errorhandler(BusyLoadingError)
def handle_busy_loading_error(error):
    return {
        "detail": "Redis database is loading the dataset in memory. Please retry in a few seconds."
    }, 503


# Namespaces (matching the first part of the path after /api)
ns_index = Namespace("index", description="Database statistics and status")
ns_jobs = Namespace("jobs", description="Background job management")
ns_collection = Namespace("collection", description="Collection-level operations")
ns_batch = Namespace("batch", description="Ingestion batch operations")
ns_file = Namespace("file", description="File-level operations and search")
ns_function = Namespace("function", description="Function-level analysis and search")
ns_feature = Namespace("feature", description="Global feature search")
ns_search = Namespace("search", description="Unified search and metadata utilities")
ns_similarity = Namespace("similarity", description="Similarity engine and results")
ns_maintenance = Namespace("maintenance", description="Generated data maintenance")
ns_tags = Namespace("tags", description="Tag management")
ns_cluster = Namespace("cluster", description="Hierarchical clustering and analysis")
ns_bin_cluster = Namespace(
    "bin_cluster", description="Binary-level hierarchical clustering"
)
ns_features = Namespace("features", description="Global feature indexing and status")
ns_diff = Namespace("diff", description="Function diff and alignment")
ns_bin_sim = Namespace(
    "bin_sim", description="Binary-level similarity and clustering comparison"
)
ns_notes = Namespace("notes", description="Function notes management")
ns_llm = Namespace("llm", description="Large Language Model integration (Ollama)")
ns_pool = Namespace("pool", description="Cross-collection pool management")
# Not `ns_search` -- that's already mounted at /api/search for unified query/
# autocomplete. This is a distinct, persisted entity: /api/searches.
ns_searches = Namespace("searches", description="Persisted fast-relevance searches")
ns_scan = Namespace(
    "scan", description="Fast scan: compare a file without ingesting it"
)
ns_nway = Namespace("nway", description="N-way function set views")
ns_yara = Namespace("yara", description="Live YARA rule workbench")
ns_auth = Namespace("auth", description="Signed-in user")
ns_strings = Namespace(
    "strings", description="Strings extracted by Ghidra: per file, per function, pivot"
)

api.add_namespace(ns_index)
api.add_namespace(ns_jobs)
api.add_namespace(ns_collection)
api.add_namespace(ns_batch)
api.add_namespace(ns_file)
api.add_namespace(ns_function)
api.add_namespace(ns_feature)
api.add_namespace(ns_search)
api.add_namespace(ns_similarity)
api.add_namespace(ns_maintenance)
api.add_namespace(ns_tags)
api.add_namespace(ns_cluster)
api.add_namespace(ns_bin_cluster)
api.add_namespace(ns_features)
api.add_namespace(ns_diff)
api.add_namespace(ns_bin_sim)
api.add_namespace(ns_notes)
api.add_namespace(ns_llm)
api.add_namespace(ns_pool)
api.add_namespace(ns_searches)
api.add_namespace(ns_scan)
api.add_namespace(ns_strings)
api.add_namespace(ns_nway)
api.add_namespace(ns_yara)
api.add_namespace(ns_auth)

# --- Models & Examples ---

# Common Models
error_model = api.model(
    "Error",
    {
        "detail": fields.String(
            description="Error message", example="Function not found"
        )
    },
)

# Index Models
index_stats_model = api.model(
    "IndexStats",
    {
        "collection": fields.String(example="main"),
        "file_count": fields.Integer(example=120),
        "function_count": fields.Integer(example=45000),
        "feature_count": fields.Integer(example=1200000),
        "similarity_pairs": fields.Integer(example=850000),
        "last_updated": fields.Integer(example=1775639990508),
    },
)

# Job Models
job_model = api.model(
    "Job",
    {
        "id": fields.String(example="7b8e23af-4b2a-4e6c-8a1d-3c9f2b1a0e5d"),
        "type": fields.String(example="build_sim"),
        "status": fields.String(example="completed"),
        "progress": fields.Float(example=1.0),
        "created_at": fields.Integer(example=1775639990508),
        "error": fields.String(example=""),
        "logs": fields.List(
            fields.String,
            example=["Starting similarity build...", "Processing batch 1/10..."],
        ),
    },
)

# Function Models
function_meta_model = api.model(
    "FunctionMeta",
    {
        "function_name": fields.String(example="main"),
        "file_name": fields.String(example="libc.so.6"),
        "file_md5": fields.String(example="16c2addf057b3e3b2703500462e38c1c"),
        "language_id": fields.String(example="AARCH64:LE:64:v8A"),
        "return_type": fields.String(example="int"),
        "parameters": fields.List(fields.String, example=["int argc", "char** argv"]),
        "bsim_features_count": fields.Integer(example=42),
        "entry_date": fields.String(example="2026-05-26 10:00:00"),
    },
)

# File Models
file_upload_data_model = api.model(
    "FileUploadData",
    {
        "collection": fields.String(default="main", description="Collection name"),
        "file_md5": fields.String(
            description="File MD5 (will be calculated if missing)"
        ),
        "top_k": fields.Integer(description="Top K matches per function"),
        "min_score": fields.Float(description="Minimum similarity score threshold"),
        "min_features": fields.Integer(description="Minimum feature count required"),
        "algo": fields.String(
            default=registry.DEFAULT_ALGO,
            description=_BUILD_ALGO_DESC,
        ),
        "skip_sim": fields.Boolean(default=False, description="Skip similarity build"),
    },
)

file_metadata_update_model = api.model(
    "FileMetadataUpdate",
    {
        "collection": fields.String(default="main", description="Collection name"),
        "metadata": fields.Raw(
            required=True, description="Dictionary of metadata fields to update"
        ),
    },
)

bulk_metadata_propagate_model = api.model(
    "BulkMetadataPropagate",
    {
        "collection": fields.String(default="main", description="Collection name"),
        "updates": fields.Raw(
            required=True, description="Mapping of MD5 to metadata dictionary"
        ),
    },
)

backfill_import_tags_model = api.model(
    "BackfillImportTags",
    {
        "collection": fields.String(default="main", description="Collection name"),
    },
)

stage_metadata_model = api.model(
    "StageBatchMetadata",
    {
        "batch_uuid": fields.String(required=True, description="Batch UUID"),
        "updates": fields.Raw(
            required=True, description="Mapping of MD5 to metadata dictionary"
        ),
    },
)

# Similarity Models
similarity_build_model = api.model(
    "SimilarityBuild",
    {
        "collection": fields.String(required=True, example="main"),
        "md5": fields.String(example="16c2addf..."),
        "batch": fields.String(example="uuid..."),
        "algo": fields.String(default="unweighted_cosine"),
        "min_score": fields.Float(default=0.95),
        "top_k": fields.Integer(default=20),
        "min_features": fields.Integer(default=0),
        "all": fields.Boolean(default=False),
    },
)

similarity_clear_model = api.model(
    "SimilarityClear",
    {
        "collection": fields.String(required=True, example="main"),
        "md5": fields.String(example="16c2addf..."),
        "batch": fields.String(example="uuid..."),
        "algo": fields.String(default="unweighted_cosine"),
    },
)

bin_sim_build_model = api.model(
    "BinSimBuild",
    {
        "collection": fields.String(default="main"),
        "algo": fields.String(default="unweighted_cosine"),
        "md5_a": fields.String(),
        "md5_b": fields.String(),
        # /rebuild only, and only for the clustering stages it chains after the
        # build. The bin_sim build itself has no score or cohesion gate: it
        # writes a doc for every pair it sweeps.
        "min_cohesion": fields.Float(default=0.5),
    },
)
bin_sim_clear_model = api.model(
    "BinSimClear",
    {
        "collection": fields.String(default="main"),
        "algo": fields.String(default="unweighted_cosine"),
        "md5": fields.String(),
        "sid": fields.String(description="Exact stored pair ID to resplit"),
    },
)

# Note Models
note_model = api.model(
    "Note",
    {
        "id": fields.String(example="7b8e23af-4b2a-4e6c-8a1d-3c9f2b1a0e5d"),
        "text": fields.String(example="This function handles input validation"),
        "owner": fields.String(example="user"),
        "timestamp": fields.Integer(example=1775639990508),
    },
)

note_add_model = api.model(
    "NoteAdd",
    {
        "collection": fields.String(required=True, example="main"),
        "func_id": fields.String(required=True, example="main:func:123:456"),
        "text": fields.String(
            required=True, example="This function handles input validation"
        ),
        "owner": fields.String(example="user"),
    },
)

note_update_model = api.model(
    "NoteUpdate",
    {
        "collection": fields.String(required=True, example="main"),
        "func_id": fields.String(required=True, example="main:func:123:456"),
        "note_id": fields.String(required=True, example="uuid"),
        "text": fields.String(required=True, example="Updated note text"),
    },
)

note_remove_model = api.model(
    "NoteRemove",
    {
        "collection": fields.String(required=True, example="main"),
        "func_id": fields.String(required=True, example="main:func:123:456"),
        "note_id": fields.String(required=True, example="uuid"),
    },
)

file_note_add_model = api.model(
    "FileNoteAdd",
    {
        "collection": fields.String(required=True, example="main"),
        "file_id": fields.String(required=True, example="main:file:16c2addf..."),
        "text": fields.String(required=True, example="Suspected dropper"),
        "owner": fields.String(example="user"),
    },
)

file_note_update_model = api.model(
    "FileNoteUpdate",
    {
        "collection": fields.String(required=True, example="main"),
        "file_id": fields.String(required=True, example="main:file:16c2addf..."),
        "note_id": fields.String(required=True, example="uuid"),
        "text": fields.String(required=True, example="Updated note text"),
    },
)

file_note_remove_model = api.model(
    "FileNoteRemove",
    {
        "collection": fields.String(required=True, example="main"),
        "file_id": fields.String(required=True, example="main:file:16c2addf..."),
        "note_id": fields.String(required=True, example="uuid"),
    },
)

bin_cluster_note_add_model = api.model(
    "BinClusterNoteAdd",
    {
        "cluster_key": fields.String(
            required=True, example="main:bin_cluster:unweighted_cosine:snn:9fed13958836"
        ),
        "text": fields.String(required=True, example="Mirai variant with new scanner"),
        "owner": fields.String(example="user"),
    },
)

bin_cluster_note_update_model = api.model(
    "BinClusterNoteUpdate",
    {
        "cluster_key": fields.String(required=True),
        "note_id": fields.String(required=True, example="uuid"),
        "text": fields.String(required=True),
    },
)

bin_cluster_note_remove_model = api.model(
    "BinClusterNoteRemove",
    {
        "cluster_key": fields.String(required=True),
        "note_id": fields.String(required=True, example="uuid"),
    },
)

bin_sim_note_add_model = api.model(
    "BinSimNoteAdd",
    {
        "sid": fields.String(
            required=True, example="main:bin_sim:unweighted_cosine:aaa...::bbb..."
        ),
        "text": fields.String(required=True, example="Confirmed same family"),
        "owner": fields.String(example="user"),
    },
)

bin_sim_note_update_model = api.model(
    "BinSimNoteUpdate",
    {
        "sid": fields.String(
            required=True, example="main:bin_sim:unweighted_cosine:..."
        ),
        "note_id": fields.String(required=True, example="uuid"),
        "text": fields.String(required=True, example="Updated note text"),
    },
)

bin_sim_note_remove_model = api.model(
    "BinSimNoteRemove",
    {
        "sid": fields.String(
            required=True, example="main:bin_sim:unweighted_cosine:..."
        ),
        "note_id": fields.String(required=True, example="uuid"),
    },
)

# LLM Models
llm_summary_request_model = api.model(
    "LLMSummaryRequest",
    {
        "func_id": fields.String(required=True, example="main:func:123:456"),
        "prompt": fields.String(description="Optional custom prompt"),
        "code": fields.String(description="Optional code string"),
        "func_name": fields.String(description="Optional function name"),
    },
)

llm_chat_request_model = api.model(
    "LLMChatRequest",
    {
        "messages": fields.List(
            fields.Raw,
            required=True,
            example=[{"role": "user", "content": "What does this function do?"}],
        )
    },
)

# --- Routes & Resources ---
sim_pair_model = api.model(
    "SimilarityPair",
    {
        "id1": fields.String(example="main:func:16c2addf:10400"),
        "id2": fields.String(example="main:func:0ed905e8:10520"),
        "name1": fields.String(example="main"),
        "name2": fields.String(example="main"),
        "score": fields.Float(example=0.985),
        "feat_count": fields.Integer(example=42),
        "meta1": fields.Nested(function_meta_model),
        "meta2": fields.Nested(function_meta_model),
    },
)

similarity_search_response = api.model(
    "SimilaritySearchResponse",
    {
        "total": fields.Integer(example=1500),
        "offset": fields.Integer(example=0),
        "limit": fields.Integer(example=50),
        "pairs": fields.List(fields.Nested(sim_pair_model)),
    },
)


# --- Index Namespace ---
@ns_index.route("/status")
class IndexStatus(Resource):
    @ns_index.doc(
        params={
            "collection": "Collection name (default: main)",
            "details": "Return detailed stats (true/false)",
        }
    )
    @ns_index.response(200, "Success", index_stats_model)
    def get(self):
        """Returns database index statistics and counts."""
        from bsimvis.app.routes.index import get_index_status

        return get_index_status()


@ns_index.route("/home/stats")
class HomeStats(Resource):
    def get(self):
        """Instance-wide counters (files, functions, collections, pools) plus job queue health."""
        from bsimvis.app.routes.home import get_home_stats

        return get_home_stats()


@ns_index.route("/home/insights")
class HomeInsights(Resource):
    @ns_index.doc(params={"refresh": "true to bypass the 120s cache"})
    def get(self):
        """Heavier homepage panels: top tags, biggest binary clusters, recent batches (cached 120s)."""
        from bsimvis.app.routes.home import get_home_insights

        return get_home_insights()


@ns_index.route("/collection/overview")
class CollectionOverview(Resource):
    @ns_index.doc(
        params={
            "collection": "Collection name (required)",
            "axis": "Cluster axis: code (default), overall, library or content",
            "refresh": "true to bypass the 120s cache",
        }
    )
    def get(self):
        """Landing cards of one collection: top file families, recent files, rare (unclustered) files (cached 120s)."""
        from bsimvis.app.routes.home import get_collection_overview

        return get_collection_overview()


@ns_index.route("/languages")
class IndexLanguages(Resource):
    def get(self):
        """Lists Ghidra language IDs and the compiler specs valid for each."""
        from bsimvis.app.routes.index import get_languages

        return get_languages()


@ns_index.route("/config")
class IndexConfig(Resource):
    def get(self):
        """Returns default configurations from bsimvis_config.toml."""
        from bsimvis.app.routes.index import get_config

        return get_config()


# --- Jobs Namespace ---
@ns_jobs.route("")
class JobList(Resource):
    @ns_jobs.doc(
        params={
            "limit": {
                "description": "Number of jobs to return",
                "default": 100,
                "example": 20,
            },
            "offset": {"description": "Pagination offset", "default": 0, "example": 0},
            "collection": {
                "description": "Filter by collection name",
                "required": False,
            },
            "pool": {"description": "Filter by pool UUID", "required": False},
            "status": {"description": "Filter by job status", "required": False},
            "type": {"description": "Filter by job type", "required": False},
        }
    )
    def get(self):
        """Lists recent and active background jobs."""
        from bsimvis.app.routes.jobs import list_jobs

        return list_jobs()


@ns_jobs.route("/stats")
class JobStats(Resource):
    def get(self):
        """Returns aggregate metrics across all jobs (total, completed, failed, pending)."""
        from bsimvis.app.routes.jobs import get_global_stats

        return get_global_stats()


@ns_jobs.route("/<string:job_id>")
class JobDetail(Resource):
    @ns_jobs.doc(
        params={
            "job_id": {
                "description": "Job or pipeline UUID",
                "example": "7b8e23af-4b2a-4e6c-8a1d-3c9f2b1a0e5d",
            }
        }
    )
    @ns_jobs.response(200, "Success", job_model)
    @ns_jobs.response(404, "Job not found", error_model)
    def get(self, job_id):
        """Returns detailed status and logs for a specific job or pipeline."""
        from bsimvis.app.routes.jobs import get_job

        return get_job(job_id)


@ns_jobs.route("/pause")
class JobPause(Resource):
    def get(self):
        """Returns whether workers are currently paused."""
        from bsimvis.app.routes.jobs import get_pause_state

        return get_pause_state()

    def post(self):
        """Pauses the fleet: workers finish their current job and claim no more."""
        from bsimvis.app.routes.jobs import pause_jobs

        return pause_jobs()

    def delete(self):
        """Resumes the fleet."""
        from bsimvis.app.routes.jobs import resume_jobs

        return resume_jobs()


@ns_jobs.route("/all/cancel")
class JobCancelAll(Resource):
    def post(self):
        """Cancels all pending or running jobs and pipelines."""
        from bsimvis.app.routes.jobs import cancel_all_jobs

        return cancel_all_jobs()


@ns_jobs.route("/<string:job_id>/cancel")
class JobCancel(Resource):
    @ns_jobs.doc(
        params={
            "job_id": {
                "description": "Job or pipeline UUID to cancel",
                "example": "7b8e23af-4b2a-4e6c-8a1d-3c9f2b1a0e5d",
            }
        }
    )
    def post(self, job_id):
        """Cancels a pending or running job/pipeline."""
        from bsimvis.app.routes.jobs import cancel_job

        return cancel_job(job_id)


@ns_jobs.route("/<string:job_id>/pause")
class JobPauseOne(Resource):
    @ns_jobs.doc(
        params={
            "job_id": {
                "description": "Job, group or pipeline UUID to hold back",
                "example": "7b8e23af-4b2a-4e6c-8a1d-3c9f2b1a0e5d",
            }
        }
    )
    def post(self, job_id):
        """Pauses one job/group/pipeline. Other jobs keep being processed.

        A running leaf finishes first; nothing underneath the paused job is
        claimed again until it is resumed.
        """
        from bsimvis.app.routes.jobs import pause_job

        return pause_job(job_id)

    def delete(self, job_id):
        """Resumes a paused job/group/pipeline."""
        from bsimvis.app.routes.jobs import resume_job

        return resume_job(job_id)


@ns_jobs.route("/<string:job_id>/retry")
class JobRetry(Resource):
    @ns_jobs.doc(
        params={
            "job_id": {
                "description": "Job or pipeline UUID to retry",
                "example": "7b8e23af-4b2a-4e6c-8a1d-3c9f2b1a0e5d",
            }
        }
    )
    def post(self, job_id):
        """Retries a failed or cancelled job/pipeline. For pipelines, resets all sub-tasks."""
        from bsimvis.app.routes.jobs import retry_job

        return retry_job(job_id)


# --- Collection Namespace ---
@ns_collection.route("/search")
class CollectionSearch(Resource):
    @ns_collection.doc(
        params={
            "offset": {"description": "Pagination offset", "default": 0, "example": 0},
            "limit": {
                "description": "Max results per page",
                "default": 100,
                "example": 50,
            },
            "q": {
                "description": "Keyword search across collection names",
                "example": "main",
            },
            "name": {"description": "Substring filter on collection name"},
            "sort_by": {
                "description": "name | total_files | total_functions | total_batches | last_updated",
                "example": "last_updated",
            },
            "sort_order": {"description": "asc | desc", "example": "desc"},
            "min_files": {"description": "Min file count"},
            "max_files": {"description": "Max file count"},
            "min_functions": {"description": "Min function count"},
            "max_functions": {"description": "Max function count"},
            "min_batches": {"description": "Min batch count"},
            "max_batches": {"description": "Max batch count"},
            "min_last_updated": {"description": "Min last-updated (Unix ms)"},
            "max_last_updated": {"description": "Max last-updated (Unix ms)"},
            "format": {"description": "Export format: csv or json", "example": "json"},
        }
    )
    def get(self):
        """Lists and searches available collections. Supports keyword filtering and CSV/JSON export."""
        from bsimvis.app.routes.search_collection import search_collections

        return search_collections()


@ns_collection.route("/create")
class CollectionCreate(Resource):
    @ns_collection.expect(
        api.model(
            "CollectionCreate",
            {
                "name": fields.String(required=True, description="Collection name"),
                "tlp": fields.String(description="clear, green, amber or red"),
                "min_features": fields.Integer(description="BSim floor (0-10000)"),
                "min_score": fields.Float(description="Edge score floor (0.0-1.0)"),
                "algo": fields.String(description="Function similarity algorithm"),
            },
        )
    )
    def post(self):
        """Creates an empty collection; the caller becomes its owner."""
        from bsimvis.app.routes.search_collection import create_collection

        return create_collection()


@ns_collection.route("/delete")
class CollectionDelete(Resource):
    @ns_collection.expect(
        api.model(
            "CollectionDelete",
            {
                "collection": fields.String(
                    required=True, description="Collection name to delete"
                ),
            },
        )
    )
    def post(self):
        """Wipes and deletes a collection entirely (asynchronous background job)."""
        from bsimvis.app.routes.search_collection import delete_collection

        return delete_collection()


@ns_collection.route("/counts")
class CollectionCounts(Resource):
    @ns_collection.doc(
        params={"collection": {"description": "Collection name", "required": True}}
    )
    def get(self):
        """Similarity and cluster totals of a collection (cheap cardinality reads)."""
        from bsimvis.app.routes.search_collection import get_collection_counts

        return get_collection_counts()


@ns_collection.route("/params")
class CollectionParams(Resource):
    @ns_collection.doc(
        params={
            "collection": {
                "description": "Collection name",
                "required": True,
                "example": "main",
            }
        }
    )
    def get(self):
        """Sticky similarity params of a collection (locked value + config default)."""
        from bsimvis.app.routes.search_collection import get_collection_config

        return get_collection_config()

    @ns_collection.expect(
        api.model(
            "CollectionParams",
            {
                "collection": fields.String(required=True, description="Collection"),
                "min_features": fields.Integer(
                    description="BSim-vs-FunctionID-hash floor (0-10000)"
                ),
                "min_score": fields.Float(description="Edge score floor (0.0-1.0)"),
                "algo": fields.String(description="Function similarity algorithm"),
                "compact_storage": fields.Boolean(
                    description="Compact blobs (only while the collection is empty)"
                ),
                "function_search": fields.Boolean(
                    description="Store function edge docs (only while the collection is empty)"
                ),
            },
        )
    )
    def post(self):
        """Overwrites the collection's locked similarity params. Existing edges are not recomputed — rebuild the collection to apply."""
        from bsimvis.app.routes.search_collection import set_collection_config

        return set_collection_config()


@ns_collection.route("/slim")
class CollectionSlim(Resource):
    @ns_collection.expect(
        api.model(
            "CollectionSlim",
            {
                "collection": fields.String(required=True, description="Collection"),
                "dry_run": fields.Boolean(
                    description="Default true: count and measure, write nothing"
                ),
                "bin_sim": fields.Boolean(
                    description="Also strip unique_to_* from bin_sim docs"
                ),
            },
        )
    )
    def post(self):
        """Converts an existing collection to compact storage in place (chunked job; idle collection only)."""
        from bsimvis.app.routes.search_collection import slim_collection

        return slim_collection()


@ns_collection.route("/access")
class CollectionAccess(Resource):
    @ns_collection.doc(params={"collection": "Collection or pool namespace"})
    def get(self):
        """The caller's role on a collection, its TLP, and (owners only) its acl."""
        from bsimvis.app.routes.access import get_collection_access

        return get_collection_access()

    @ns_collection.expect(
        api.model(
            "CollectionAccess",
            {
                "collection": fields.String(required=True),
                "tlp": fields.String(description="clear, green, amber or red"),
                "acl": fields.Raw(
                    description='{user: role, "*": role}; role = none, read, annotate, write or owner'
                ),
            },
        )
    )
    def post(self):
        """Sets a collection's TLP and acl (owner only)."""
        from bsimvis.app.routes.access import set_collection_access

        return set_collection_access()


@ns_auth.route("/me")
class AuthMe(Resource):
    def get(self):
        """The signed-in user (from the proxy header) and whether they are an admin."""
        from bsimvis.app.routes.access import get_me

        return get_me()


@ns_auth.route("/login")
class AuthLogin(Resource):
    @ns_auth.expect(
        api.model(
            "AuthLogin",
            {
                "user": fields.String(required=True),
                "password": fields.String(required=True),
            },
        )
    )
    def post(self):
        """Local mode: checks a password and sets the session cookie. 429 after too many failures."""
        from bsimvis.app.routes.access import login

        return login()


@ns_auth.route("/logout")
class AuthLogout(Resource):
    def post(self):
        """Clears the session cookie."""
        from bsimvis.app.routes.access import logout

        return logout()


@ns_auth.route("/password")
class AuthPassword(Resource):
    @ns_auth.expect(
        api.model(
            "AuthPassword",
            {"old": fields.String(required=True), "new": fields.String(required=True)},
        )
    )
    def post(self):
        """Local mode: changes the caller's own password; their other sessions end."""
        from bsimvis.app.routes.access import change_password

        return change_password()


@ns_auth.route("/tokens")
class AuthTokens(Resource):
    @ns_auth.doc(params={"all": "Admin: every user's keys"})
    def get(self):
        """Local mode: the caller's API keys (never the secrets)."""
        from bsimvis.app.routes.access import list_tokens

        return list_tokens()

    @ns_auth.expect(api.model("AuthToken", {"name": fields.String(required=True)}))
    def post(self):
        """Creates an API key with the caller's rights; the secret is answered once."""
        from bsimvis.app.routes.access import create_token

        return create_token()


@ns_auth.route("/tokens/<string:token_id>")
class AuthTokenOne(Resource):
    def delete(self, token_id):
        """Revokes a key: your own, or any as admin."""
        from bsimvis.app.routes.access import revoke_token

        return revoke_token(token_id)


@ns_auth.route("/users")
class AuthUsers(Resource):
    def get(self):
        """Admin: local accounts (never their passwords)."""
        from bsimvis.app.routes.access import list_users

        return list_users()


@ns_auth.route("/users/bulk")
class AuthUsersBulk(Resource):
    @ns_auth.expect(
        api.model(
            "AuthUsersBulk",
            {
                "names": fields.Raw(
                    required=True, description="List, or text with one name per line"
                ),
                "admin": fields.Boolean(default=False),
                "collection": fields.String(
                    description="Also give each new user `role` on this collection"
                ),
                "role": fields.String(default="annotate"),
                "personal": fields.Boolean(
                    default=False, description="Make each user owner of ws-{name}"
                ),
            },
        )
    )
    def post(self):
        """Admin: creates accounts; answers each generated password once."""
        from bsimvis.app.routes.access import bulk_create_users

        return bulk_create_users()


@ns_auth.route("/users/<string:name>")
class AuthUser(Resource):
    @ns_auth.expect(
        api.model(
            "AuthUser",
            {
                "disabled": fields.Boolean(),
                "admin": fields.Boolean(),
                "reset_password": fields.Boolean(
                    description="Generate a new password (answered once)"
                ),
            },
        )
    )
    def post(self, name):
        """Admin: disables, promotes or resets a local account."""
        from bsimvis.app.routes.access import update_user

        return update_user(name)

    def delete(self, name):
        """Admin: deletes a local account (its acl entries stay)."""
        from bsimvis.app.routes.access import delete_user

        return delete_user(name)


@ns_collection.route("/clean")
class CollectionClean(Resource):
    @ns_collection.expect(
        api.model(
            "CollectionClean",
            {
                "collection": fields.String(
                    required=True, description="Collection name to clean"
                ),
            },
        )
    )
    def post(self):
        """Cleans up temporary raw and JSON upload keys in a collection (asynchronous background job)."""
        from bsimvis.app.routes.search_collection import clean_collection

        return clean_collection()


# --- Batch Namespace ---
@ns_batch.route("/search")
class BatchSearch(Resource):
    @ns_batch.doc(
        params={
            "collection": {
                "description": "Target collection name",
                "required": True,
                "example": "main",
            },
            "q": {
                "description": "Keyword search across batch UUID/name",
                "example": "my_batch",
            },
            "offset": {"description": "Pagination offset", "default": 0},
            "limit": {"description": "Max results", "default": 100},
            "format": {"description": "Export format: csv or json", "example": "json"},
        }
    )
    def get(self):
        """Lists and searches ingestion batches within a collection."""
        from bsimvis.app.routes.search_collection import search_batches

        return search_batches()


# --- File Namespace ---
@ns_file.route("/search")
class FileSearch(Resource):
    @ns_file.doc(
        params={
            "collection": {
                "description": "Collection name",
                "example": "main",
            },
            "dir": {
                "description": "Files in this archive folder or below it (full path from the "
                "archive root); older data needs the archive path backfill",
                "example": "samples/lockbit5",
            },
            "path": {
                "description": "Files whose path in the archive contains this text (`*` allowed)",
                "example": "lockbit",
            },
            "string_id": {
                "description": "Files holding exactly this string (its id from /api/strings/*; "
                "`strings=` matches lowercased bucket text instead)",
            },
            "string_kind": {
                "description": "Files holding a string of any of these kinds (comma list, "
                "e.g. ip,path; the kinds of /api/strings/search); older data needs the "
                "string kind backfill",
            },
            "func_cluster_uuid": {
                "description": "Files holding a member function of this function cluster",
            },
            "bin_clusters": {
                "description": "false: rows carry no bin cluster badges and "
                "bin_cluster_map is empty (skips the cluster meta reads)",
                "enum": ["true", "false"],
            },
            "pool": {
                "description": "Pool ID (targets a cross-collection pool)",
                "example": "test_pool",
            },
            "q": {
                "description": "Global keyword search (name, md5, language, batch)",
                "example": "libc",
            },
            "file_name": {
                "description": "Filter by filename substring",
                "example": "libcrypto",
            },
            "file_md5": {
                "description": "Filter by exact file MD5",
                "example": "59281a167473ca9b98515b11cb709f82",
            },
            "exact_md5": {
                "description": "This file only, by its own MD5 (file_md5 also matches the files it contains)",
                "example": "59281a167473ca9b98515b11cb709f82",
            },
            "sha256": {
                "description": "Filter by exact file SHA256",
                "example": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
            },
            "root_md5": {
                "description": "Every file extracted out of one upload, at any depth",
                "example": "59281a167473ca9b98515b11cb709f82",
            },
            "language_id": {
                "description": "Filter by Ghidra language ID",
                "example": "x86:LE:64:default",
            },
            "batch_uuid": {
                "description": "Filter by batch UUID",
                "example": "uuid-1234-abcd",
            },
            "bin_cluster_uuid": {
                "description": "Filter by binary cluster UUID",
                "example": "a1b2c3d4e5f6",
            },
            "bin_cluster_name": {
                "description": "Filter by binary cluster name substring",
                "example": "libc",
            },
            "tag": {
                "description": "Filter by tag (static or user)",
                "example": "malware",
            },
            "avtype": {
                "description": (
                    "Deprecated: matches the av: tag family too (plan D4). "
                    "Filter by imported AV label substring."
                ),
                "example": "mirai",
            },
            "yara": {
                "description": (
                    "Deprecated: matches the yara: tag family too (plan D4). "
                    "Filter by imported YARA rule name substring."
                ),
            },
            "cc_ip": {
                "description": (
                    "Deprecated: matches the ip: tag family too (plan D4). "
                    "Filter by imported C2 IP substring."
                ),
            },
            "inferred_avtype": {
                "description": (
                    "Deprecated: matches inferred_tags' av: entries too "
                    "(plan D4). Filter by a cluster's inferred AV label."
                ),
            },
            "inferred_yara": {
                "description": (
                    "Deprecated: matches inferred_tags' yara: entries too "
                    "(plan D4). Filter by a cluster's inferred YARA rule."
                ),
            },
            "inferred_ccip": {
                "description": (
                    "Deprecated: matches inferred_tags' ip: entries too "
                    "(plan D4). Filter by a cluster's inferred C2 IP."
                ),
            },
            "static_tag": {
                "description": "Filter by static analysis tag only",
                "example": "packed",
            },
            "user_tag": {
                "description": "Filter by user-assigned tag only",
                "example": "reviewed",
            },
            "file_tag": {
                "description": "Filter by file-level tag (alias for tag)",
            },
            "file_static_tag": {
                "description": "Filter by file-level static tag",
            },
            "file_user_tag": {
                "description": "Filter by file-level user tag",
            },
            "exclude_tag": {
                "description": "Exclude files with this tag",
                "example": "benign",
            },
            "exclude_static_tag": {
                "description": "Exclude files with this static tag",
            },
            "exclude_user_tag": {
                "description": "Exclude files with this user tag",
            },
            "exclude_file_tag": {
                "description": "Exclude files with this file-level tag",
            },
            "exclude_file_static_tag": {
                "description": "Exclude files with this file-level static tag",
            },
            "exclude_file_user_tag": {
                "description": "Exclude files with this file-level user tag",
            },
            "min_function_count": {
                "description": "Minimum number of indexed functions",
                "example": 10,
            },
            "max_function_count": {
                "description": "Maximum number of indexed functions",
                "example": 500,
            },
            "min_entry_date": {
                "description": "Earliest upload date (ISO or timestamp)",
                "example": "2026-01-01",
            },
            "max_entry_date": {"description": "Latest upload date (ISO or timestamp)"},
            "min_file_date": {
                "description": "Earliest file date (ISO or timestamp)",
            },
            "max_file_date": {
                "description": "Latest file date (ISO or timestamp)",
            },
            "min_cohesion": {
                "description": "Minimum cluster cohesion score (0.0–1.0)",
                "example": 0.5,
            },
            "max_cohesion": {
                "description": "Maximum cluster cohesion score (0.0–1.0)",
                "example": 1.0,
            },
            "algo": {
                "description": "Similarity algorithm",
                "default": "unweighted_cosine",
            },
            "sort_by": {
                "description": "Sort field: entry_date, file_date, function_count",
                "example": "entry_date",
            },
            "sort_order": {
                "description": "Sort direction: asc or desc",
                "default": "desc",
            },
            "offset": {"description": "Pagination offset", "default": 0},
            "limit": {"description": "Results per page", "default": 100},
            "format": {"description": "Export format: csv or json"},
        }
    )
    def get(self):
        """Search for files within a collection with rich filtering, sorting, and export."""
        from bsimvis.app.routes.search_file import search_files

        return search_files()


@ns_file.route("/search/by_cluster")
class FileSearchByCluster(Resource):
    @ns_file.doc(
        description="File search paged by cluster: ranked root clusters with their nested "
        "clusters and first files. Takes every /file/search filter; a filter keeps the "
        "cluster and drops only the files that do not match.",
        params={
            "collection": "Collection name (required)",
            "axis": "Similarity axis: overall, code, library, content",
            "limit": "Root clusters per page (default 20)",
            "offset": "Root clusters to skip",
            "per_cluster": "Files returned per cluster (default 12)",
            "cluster_sort": "relevance (default), size or cohesion",
            "cluster": "Cluster id: page through its own files (offset/limit count files)",
            "unclustered": "1: page through the matching files that are in no shown cluster",
            "no_containers": "1 (with unclustered): leave out container files (archives)",
            "cluster_min_members": "Smallest cluster shown (default 3)",
            "cluster_min_cohesion": "Lowest cohesion shown (default 0.1)",
            "cluster_jump": "A nested cluster must be this much tighter than its parent (default 0.1)",
            "cluster_depth": "Nesting levels shown (default 3)",
        },
    )
    def get(self):
        """Search for files, grouped by cluster."""
        from bsimvis.app.routes.search_file_clusters import search_files_by_cluster

        return search_files_by_cluster()


@ns_file.route("/search/by_folder")
class FileSearchByFolder(Resource):
    @ns_file.doc(
        description="File search paged by archive folder: each folder with its file count, "
        "the clusters its files are in and the folders it shares clusters with. Takes every "
        "/file/search filter.",
        params={
            "collection": "Collection name (required)",
            "axis": "Similarity axis of the clusters: overall, code, library, content",
            "limit": "Folders per page (default 50); files per page with under / loose",
            "offset": "Folders (or files) to skip",
            "folder_sort": "size (default), name or shared (most folders sharing a cluster)",
            "under": "Folder path: its subfolders and one page of its own files",
            "own": "1 (with under): its own files only",
            "loose": "1: page through the matching files that came out of no archive folder",
        },
    )
    def get(self):
        """Search for files, grouped by archive folder."""
        from bsimvis.app.routes.search_file_folders import search_files_by_folder

        return search_files_by_folder()


@ns_file.route("/details/<string:file_md5>")
class FileDetails(Resource):
    @ns_file.doc(description="Get full metadata for a file including its clusters")
    @ns_file.expect(
        api.parser()
        .add_argument("collection", type=str, default="main", location="args")
        .add_argument("algo", type=str, default="unweighted_cosine", location="args")
    )
    def get(self, file_md5):
        from flask import request

        collection = request.args.get("collection", "main")
        from bsimvis.app.routes.search_file import get_file_details

        return get_file_details(collection, file_md5)


@ns_file.route("/upload_file_data")
class FileUpload(Resource):
    @ns_file.expect(file_upload_data_model)
    def post(self):
        """Uploads raw analysis data for a new file."""
        from bsimvis.app.routes.file import upload_file_data

        return upload_file_data()


@ns_file.route("/upload_chunk")
class FileUploadChunk(Resource):
    def post(self):
        """Uploads a chunk of function analysis data (avoiding memory bloat)."""
        from bsimvis.app.routes.file import upload_chunk

        return upload_chunk()


@ns_file.route("/upload")
class RawFileUpload(Resource):
    @ns_file.doc(
        params={
            "collection": "Collection name (default: main)",
            "file_name": "Original name of the file",
            "batch_uuid": "Batch UUID",
            "batch_name": "Batch Name (default: Ghidra Batch)",
            "tags": "Optional tags to associate with the uploaded file",
            "profile": "Ghidra analysis profile: fast or full (default: fast)",
            "min_func_len": "Minimum function length (default: 10)",
            "processor": "Force a specific Ghidra Language ID (e.g., 'x86:LE:64:default')",
            "cspec": "Force a specific Ghidra Compiler Spec ID (e.g., 'gcc')",
            "top_k": "Top K matches per function",
            "min_score": "Minimum similarity score threshold",
            "min_features": "Minimum feature count required",
            "algo": _BUILD_ALGO_DESC,
            "skip_sim": "Set to true to skip building similarities",
            "enqueue": "Set to false to require batch_finalize (default: true)",
            "debounce": "Set to true to batch uploads before building (default: false)",
            "archive_password": "Password for an uploaded zip archive (default: infected)",
            "unpack": "Set to false to analyze the upload exactly as-is (default: true)",
            "parent_md5": "md5 of the container this file was extracted from",
            "parent_file_name": "File name of the declared parent_md5 container",
            "path_in_parent": "Path of this file inside the declared parent container",
            "first_seen": "Optional: when the sample was first seen in the wild (ISO date or epoch). A re-upload keeps the earliest",
            "last_seen": "Optional: when the sample was last seen in the wild (ISO date or epoch). A re-upload keeps the latest",
            "file_metadata_extra": "Optional JSON object merged into the file metadata",
        }
    )
    def post(self):
        """Uploads a raw binary, an archive/APK, or a packed executable.

        Archives, APKs and fat Mach-O binaries are unpacked and every binary
        inside is analyzed; a UPX-packed executable is analyzed both packed and
        unpacked. Everything unpacked is tagged with the format it came from
        (packer:upx, container:apk, ...) and carries the parent's md5.
        """
        from bsimvis.app.routes.file import upload_raw_binary

        return upload_raw_binary()


@ns_file.route("/upload/batch_finalize")
class BatchFinalize(Resource):
    @ns_file.doc(
        params={
            "pipeline_ids": "List of pipeline IDs to group",
            "batch_uuid": "Batch UUID",
            "collection": "Collection name",
            "algo": "Similarity algorithm",
            "skip_sim": "Skip binary similarity",
        }
    )
    def post(self):
        """Finalizes a batch upload by orchestrating a master pipeline."""
        from bsimvis.app.routes.file import finalize_batch_upload

        return finalize_batch_upload()


@ns_file.route("/transfer")
class FileTransfer(Resource):
    @ns_file.expect(
        api.model(
            "FileTransfer",
            {
                "source_collection": fields.String(
                    description="Optional source collection"
                ),
                "collection": fields.String(
                    required=True, description="Destination collection"
                ),
                "md5s": fields.Raw(description="MD5s in any pasted text or list"),
                "batch_uuid": fields.String(description="Source batch UUID"),
                "batch_name": fields.String(description="Destination batch name"),
                "preview": fields.Boolean(
                    description="List files without queuing them"
                ),
            },
        )
    )
    def post(self):
        """Transfers analyzed files and reruns indexing/similarity, not Ghidra."""
        from bsimvis.app.routes.file import transfer_analyzed_files

        return transfer_analyzed_files()


@ns_file.route("/locations")
class FileLocations(Resource):
    @ns_file.doc(
        params={
            "collection": "Collection name",
            "md5s": "Comma-separated file MD5s (1000 at most)",
        }
    )
    def get(self):
        """Archive and path of each file, one entry per place it was found in."""
        from bsimvis.app.routes.function_context import get_file_locations

        return get_file_locations()


@ns_file.route("/<string:file_md5>/lineage")
class FileLineage(Resource):
    @ns_file.doc(
        params={"collection": "Collection name (default: main)"},
        description=(
            "Containment lineage for one file: the containers it came out of "
            "(nearest first) and the files extracted out of it. Nodes carry an "
            "`exists` flag, false for a container that was declared but never "
            "uploaded."
        ),
    )
    def get(self, file_md5):
        """Returns the parents, ancestors and children of a file."""
        from bsimvis.app.routes.file import get_file_lineage

        return get_file_lineage(file_md5)


ext_lookup_model = api.model(
    "ExtLookup",
    {
        "collection": fields.String(default="main"),
        "source": fields.String(description="mb | mwdb | vt | kunai", required=True),
    },
)
ext_import_model = api.model(
    "ExtImport",
    {
        "collection": fields.String(default="main"),
        "source": fields.String(description="mb | mwdb | vt | kunai", required=True),
        "tags": fields.List(
            fields.String, description="Only these card tags (bare, no prefix)"
        ),
    },
)
ext_submit_model = api.model(
    "ExtSubmit",
    {
        "collection": fields.String(default="main"),
        "source": fields.String(description="vt | kunai", required=True),
        "confirm_tlp": fields.Boolean(
            description="Required: the user accepted the upload warning", required=True
        ),
    },
)
ext_bulk_model = api.model(
    "ExtLookupBulk",
    {
        "collection": fields.String(default="main"),
        "md5s": fields.List(fields.String, required=True),
        "sources": fields.List(
            fields.String,
            description="mb, mwdb, vt, misp (every instance) or misp:<name>",
            required=True,
        ),
        "import_tags": fields.Boolean(default=False),
    },
)


@ns_file.route("/<string:file_md5>/ext")
class FileExtIntel(Resource):
    @ns_file.doc(
        params={"collection": "Collection name (default: main)"},
        description="Cached MalwareBazaar / MWDB / VT / Kunai / MISP (misp:<name>) lookups of a file. Never calls out.",
    )
    def get(self, file_md5):
        """Cached external intel cards of a file."""
        from bsimvis.app.routes.file import ext_intel

        return ext_intel(file_md5)


@ns_file.route("/<string:file_md5>/overview")
class FileOverview(Resource):
    @ns_file.doc(
        params={"collection": "Collection name (default: main)"},
        description=(
            "Overview tab data: origin and severity mix of the file's functions, "
            "its notable functions and notable strings. Read-only."
        ),
    )
    def get(self, file_md5):
        """Composition and notable items of a file."""
        from bsimvis.app.routes.file_overview import get_file_overview

        return get_file_overview(file_md5)


@ns_file.route("/<string:file_md5>/ext/lookup")
class FileExtLookup(Resource):
    @ns_file.doc(
        description=(
            "Sends the file's hash to MalwareBazaar or MWDB and caches the answer. "
            "Only on an explicit user request: the hash leaves the instance."
        )
    )
    @ns_file.expect(ext_lookup_model)
    def post(self, file_md5):
        """Looks a file up on one external source."""
        from bsimvis.app.routes.file import ext_intel_lookup

        return ext_intel_lookup(file_md5)


@ns_file.route("/<string:file_md5>/ext/import")
class FileExtImport(Resource):
    @ns_file.doc(
        description="Writes a cached lookup's tags as mb:<tag> / mwdb:<tag> (MISP: misp-galaxy:..., tlp:..., misp:<free text>)."
    )
    @ns_file.expect(ext_import_model)
    def post(self, file_md5):
        """Imports a cached lookup's tags onto the file."""
        from bsimvis.app.routes.file import ext_intel_import

        return ext_intel_import(file_md5)


@ns_file.route("/<string:file_md5>/ext/submit")
class FileExtSubmit(Resource):
    @ns_file.doc(
        description=(
            "Uploads the stored file to VirusTotal or the Kunai sandbox (job). "
            "The file itself leaves the instance: needs confirm_tlp, never on TLP:RED."
        )
    )
    @ns_file.expect(ext_submit_model)
    def post(self, file_md5):
        """Queues an upload of the file to a sandbox."""
        from bsimvis.app.routes.file import ext_intel_submit

        return ext_intel_submit(file_md5)


@ns_file.route("/<string:file_md5>/ext/refresh")
class FileExtRefresh(Resource):
    @ns_file.doc(description="Advances a pending VT / Kunai analysis card.")
    @ns_file.expect(ext_lookup_model)
    def post(self, file_md5):
        """Polls the sandbox for a submitted file."""
        from bsimvis.app.routes.file import ext_intel_refresh

        return ext_intel_refresh(file_md5)


@ns_file.route("/ext/lookup_bulk")
class FileExtLookupBulk(Resource):
    @ns_file.doc(
        description=(
            "Queues an EXT_LOOKUP job over many files. Sends every hash out: "
            "only on an explicit user request."
        )
    )
    @ns_file.expect(ext_bulk_model)
    def post(self):
        """Queues an external lookup of many files."""
        from bsimvis.app.routes.file import ext_intel_bulk

        return ext_intel_bulk()


@ns_file.route("/<string:file_md5>/download")
class FileDownload(Resource):
    @ns_file.doc(
        params={"collection": "Collection name (default: main)"},
        produces=["application/zip"],
        description=(
            "Downloads the stored sample as a zip encrypted with the password "
            "`infected`. A sample that already is a zip protected by `infected` "
            "is sent as-is. 404 for containers, which keep no bytes."
        ),
    )
    def get(self, file_md5):
        """Downloads a file as an infected-password zip."""
        from bsimvis.app.routes.file import download_file

        return download_file(file_md5)


@ns_file.route("/<string:file_md5>/metadata")
class FileMetadata(Resource):
    @ns_file.doc(description="Updates metadata fields for a file and propagates them")
    @ns_file.expect(file_metadata_update_model)
    def patch(self, file_md5):
        """Partially updates metadata for a file and triggers propagation."""
        from bsimvis.app.routes.file import update_file_metadata

        return update_file_metadata(file_md5)


@ns_file.route("/metadata/stage")
class BatchMetadataStage(Resource):
    @ns_file.doc(
        description=(
            "Stages a batch's MD5 -> metadata map. Uploads in that batch resolve "
            "their own metadata by hash, including binaries that only exist after "
            "server-side unpacking (archive members, UPX payloads, GPR programs)."
        )
    )
    @ns_file.expect(stage_metadata_model)
    def post(self):
        """Stages a batch's MD5 -> metadata map for the ingest path."""
        from bsimvis.app.routes.file import stage_batch_metadata

        return stage_batch_metadata()


@ns_file.route("/metadata/propagate")
class BulkMetadataPropagate(Resource):
    @ns_file.doc(description="Updates metadata fields in bulk and propagates them")
    @ns_file.expect(bulk_metadata_propagate_model)
    def post(self):
        """Updates metadata fields in bulk and propagates them."""
        from bsimvis.app.routes.file import bulk_propagate_metadata

        return bulk_propagate_metadata()


@ns_file.route("/backfill_entrypoints")
class BackfillEntrypoints(Resource):
    @ns_file.doc(
        description=(
            "Tags the program entry function (entry:process) of already-analysed "
            "files from their stored raw bytes, with no Ghidra run. Chunked "
            "self-continuing job (BACKFILL_ENTRYPOINTS)."
        )
    )
    @ns_file.expect(backfill_import_tags_model)
    def post(self):
        """Enqueues the entry-point backfill job for a collection."""
        from bsimvis.app.routes.file import backfill_entrypoints

        return backfill_entrypoints()


@ns_file.route("/metadata/backfill_sha256")
class BackfillSha256(Resource):
    @ns_file.doc(
        description=(
            "Stores and indexes `sha256` on files analysed before it was a field "
            "(Ghidra's Executable SHA256, else the stored raw bytes). "
            "Chunked self-continuing job (BACKFILL_SHA256)."
        )
    )
    @ns_file.expect(backfill_import_tags_model)
    def post(self):
        """Enqueues the sha256 backfill job for a collection."""
        from bsimvis.app.routes.file import backfill_sha256

        return backfill_sha256()


@ns_file.route("/metadata/backfill_archive_paths")
class BackfillArchivePaths(Resource):
    @ns_file.doc(
        description=(
            "Stores and indexes `archive_paths` (the `dir` and `path` filters) on files "
            "unpacked before it was a field. Chunked self-continuing job "
            "(BACKFILL_ARCHIVE_PATHS)."
        )
    )
    @ns_file.expect(backfill_import_tags_model)
    def post(self):
        """Enqueues the archive path backfill job for a collection."""
        from bsimvis.app.routes.file import backfill_archive_paths

        return backfill_archive_paths()


@ns_file.route("/metadata/backfill_import_tags")
class BackfillImportTags(Resource):
    @ns_file.doc(
        description=(
            "Plan D2: enqueues the collection-wide av:/yara:/ip: tag backfill "
            "(BACKFILL_IMPORT_TAGS), chunked as a self-continuing job."
        )
    )
    @ns_file.expect(backfill_import_tags_model)
    def post(self):
        """Enqueues the import-tag backfill job for a collection."""
        from bsimvis.app.routes.file import backfill_import_tags

        return backfill_import_tags()


@ns_file.route("/call_graph")
class FileCallGraph(Resource):
    @ns_file.doc(
        params={
            "collection": "Target collection",
            "file_md5": "Target file MD5",
            "retain": "Reference file MD5; retain only functions unique to the target",
            "retain_collection": "Reference collection (defaults to target collection)",
            "pool": "Pool ID for a cross-collection pair",
            "algo": "Binary similarity algorithm",
            "max_nodes": "Maximum retained nodes after degree/feature ranking",
        }
    )
    def get(self):
        """Returns a full file call graph or its unique subgraph versus a reference."""
        from bsimvis.app.routes.function_code import get_file_call_graph

        return get_file_call_graph()


# --- Function Namespace ---
@ns_function.route("/search")
class FunctionSearch(Resource):
    @ns_function.doc(
        params={
            "collection": {
                "description": "Collection name",
                "example": "main",
            },
            "dir": {
                "description": "Functions of files in this archive folder or below it (full path from the "
                "archive root); older data needs the archive path backfill",
                "example": "samples/lockbit5",
            },
            "path": {
                "description": "Functions of files whose path in the archive contains this text (`*` allowed)",
                "example": "lockbit",
            },
            "string_id": {
                "description": "Functions that reference exactly this string (its id from "
                "/api/strings/*; `strings=` matches lowercased bucket text instead)",
            },
            "string_kind": {
                "description": "Functions holding a string of any of these kinds (comma list, "
                "e.g. ip,path; the kinds of /api/strings/search); older data needs the "
                "string kind backfill",
            },
            "bin_cluster_uuid": {
                "description": "Functions of the files of this file cluster; ANDs with every other filter, `string_id` included",
            },
            "pool": {
                "description": "Pool ID (targets a cross-collection pool)",
                "example": "test_pool",
            },
            "q": {
                "description": "Global keyword search across all indexed fields",
                "example": "encrypt",
            },
            "function_name": {
                "description": "Filter by function name substring",
                "example": "aes",
            },
            "file_md5": {
                "description": "Filter by file MD5",
                "example": "59281a167473ca9b98515b11cb709f82",
            },
            "file_name": {
                "description": "Filter by file name substring",
                "example": "libcrypto",
            },
            "language_id": {
                "description": "Filter by Ghidra language ID",
                "example": "x86:LE:64:default",
            },
            "namespace": {"description": "Filter by namespace", "example": "std"},
            "return_type": {"description": "Filter by return type", "example": "int"},
            "entrypoint_address": {
                "description": "Filter by entrypoint address",
                "example": "0x401000",
            },
            "tag": {
                "description": "Filter by tag (static or user)",
                "example": "crypto",
            },
            "static_tag": {"description": "Filter by static analysis tag only"},
            "user_tag": {"description": "Filter by user-assigned tag only"},
            "func_tag": {"description": "Filter by function-level tag"},
            "func_static_tag": {"description": "Filter by function-level static tag"},
            "func_user_tag": {"description": "Filter by function-level user tag"},
            "file_tag": {"description": "Filter by file-level tag"},
            "file_static_tag": {"description": "Filter by file-level static tag"},
            "file_user_tag": {"description": "Filter by file-level user tag"},
            "exclude_tag": {"description": "Exclude functions with this tag"},
            "exclude_static_tag": {
                "description": "Exclude functions with this static tag"
            },
            "exclude_user_tag": {"description": "Exclude functions with this user tag"},
            "exclude_func_tag": {
                "description": (
                    "Exclude functions with this function-level tag. "
                    "Matching is exact on the tag value; hierarchical tags also "
                    "match by namespace, so `origin:lib` excludes "
                    "`origin:lib:uclibc:0.9:seekdir`. "
                    "Use `*` for wildcards (`origin:lib*`, `*uclibc*`) and wrap a value "
                    'in double quotes to keep it literal ("DIR *").'
                )
            },
            "exclude_func_static_tag": {
                "description": "Exclude functions with this function-level static tag"
            },
            "exclude_func_user_tag": {
                "description": "Exclude functions with this function-level user tag"
            },
            "exclude_file_tag": {
                "description": "Exclude functions with this file-level tag"
            },
            "exclude_file_static_tag": {
                "description": "Exclude functions with this file-level static tag"
            },
            "exclude_file_user_tag": {
                "description": "Exclude functions with this file-level user tag"
            },
            "tag_axis": {
                "description": "Repeatable function-tag axis filter; selected axes match as an OR (for example tag_axis=origin&tag_axis=family)."
            },
            "score_axis": {
                "description": "Binary scoring axis: overall (all functions), code (non-library functions), library (library-tagged functions), or content (no function-level score).",
                "default": "overall",
            },
            "min_features": {"description": "Minimum BSim feature count", "example": 5},
            "min_callers": {
                "description": "Minimum number of callers (direct-call in-degree)",
                "example": 5,
            },
            "min_callees": {
                "description": "Minimum number of callees, including calls that leave the binary",
                "example": 5,
            },
            "min_cohesion": {
                "description": "Minimum cluster cohesion score (0.0–1.0). Clusters below this threshold are excluded from the response.",
                "example": 0.5,
            },
            "sort_by": {
                "description": "Sort field: id, function_name, bsim_features_count, caller_count, callee_count",
                "example": "bsim_features_count",
            },
            "sort_order": {
                "description": "Sort direction: asc or desc",
                "default": "desc",
            },
            "offset": {"description": "Pagination offset", "default": 0},
            "limit": {"description": "Results per page", "default": 100},
            "pool_limit": {
                "description": "Max candidates to intersect (default: 1000000)"
            },
            "format": {"description": "Export format: csv or json"},
        }
    )
    def get(self):
        """Search for functions with rich filtering: name, file, tags, features, sorting, and export."""
        from bsimvis.app.routes.search_function import search_functions

        return search_functions()


@ns_function.route("/code")
class FunctionCode(Resource):
    @ns_function.doc(params={"id": "Function ID (idx:col:func:md5:addr)"})
    def get(self):
        """Returns decompiler tokens and metadata for a single function."""
        from bsimvis.app.routes.function_code import get_function_code

        return get_function_code()


@ns_function.route("/context")
class FunctionContext(Resource):
    @ns_function.doc(
        params={
            "collection": "Collection name",
            "md5": "File MD5",
            "address": "Function entrypoint address",
            "cluster_id": "Function cluster to put on a timeline (optional)",
            "pool": "Pool id, when the cluster is a pool cluster",
            "algo": "Algorithm",
        }
    )
    def get(self):
        """Read-only context for the function page: FunctionID bucket, origin, cluster file timeline."""
        from bsimvis.app.routes.function_context import get_function_context

        return get_function_context()


@ns_function.route("/file_dates")
class FunctionFileDates(Resource):
    @ns_function.doc(
        params={"collection": "Collection name", "md5s": "Comma-separated file MD5s"}
    )
    def get(self):
        """First-seen (else upload) date per file, read-only."""
        from bsimvis.app.routes.function_context import get_file_dates

        return get_file_dates()


@ns_function.route("/emerging")
class FunctionEmerging(Resource):
    @ns_function.doc(
        params={
            "collection": "Collection name",
            "cluster_id": "Function cluster",
            "bin_cluster_id": "One file cluster (default: every one holding the function cluster)",
            "algo": "Function cluster algorithm",
            "level": "coarse | medium (default) | fine: how finely file clusters split into families",
        }
    )
    def get(self):
        """Is a function cluster gaining coverage over time in a file cluster? Read-only."""
        from bsimvis.app.routes.function_context import get_emerging

        return get_emerging()


@ns_function.route("/call_graph")
class FunctionCallGraph(Resource):
    @ns_function.doc(params={"id": "Function ID (idx:col:func:md5:addr)"})
    def get(self):
        """Returns the function plus its direct callers/callees (depth 1), without decompiled code."""
        from bsimvis.app.routes.function_code import get_function_call_graph

        return get_function_call_graph()


@ns_function.route("/call_graph_similarity")
class FunctionCallGraphSimilarity(Resource):
    @ns_function.doc(
        params={
            "collection_a": "Collection name for side A",
            "collection_b": "Collection name for side B",
            "md5_a": "First binary MD5 hash",
            "md5_b": "Second binary MD5 hash",
            "addr_a": "Function address on side A",
            "addr_b": "Function address on side B",
            "pool": "Pool ID for cross-collection similarity",
            "algo": "Function similarity algorithm (default: unweighted_cosine)",
            "min_score": "Runtime minimum similarity (0-1)",
            "unweighted": "runtime source only: count every match as 1.0 (1/true/yes)",
            "source": "local (default, neighbors only), stored (file pair doc) or runtime (file pair re-matched at min_score)",
        }
    )
    def get(self):
        """Matches direct callers and callees, locally or through the file pair's greedy match."""
        from bsimvis.app.routes.function_diff import call_graph_similarity_api

        return call_graph_similarity_api()


@ns_function.route("/relations")
class FunctionRelations(Resource):
    @ns_function.doc(
        params={
            "ids": "Comma-separated function ids to check relations among",
            "collection": "Collection name",
            "pool": "Pool ID (targets a cross-collection pool similarity index)",
            "algo": "Similarity algorithm (default: unweighted_cosine)",
            "min_score": "Minimum similarity score to include (default: 0.85)",
            "new_ids": "Comma-separated subset of ids that are new -- only checks new_ids x ids instead of every pair",
        }
    )
    def get(self):
        """Bulk relation lookup: every direct-call edge and every similarity edge among an arbitrary set of already-known function ids."""
        from bsimvis.app.routes.function_code import get_function_relations

        return get_function_relations()


@ns_function.route("/diff")
class FunctionDiff(Resource):
    @ns_function.doc(
        params={
            "collection_a": "Collection name for side A (default: main)",
            "collection_b": "Collection name for side B (defaults to collection_a)",
            "md5_a": "First binary MD5 hash",
            "md5_b": "Second binary MD5 hash",
            "addr_a": "Function address on side A (omit for file-level bin_sim diff)",
            "addr_b": "Function address on side B (omit for file-level bin_sim diff)",
            "pool": "Pool ID for cross-collection pool-based lookups",
        }
    )
    def get(self):
        """Unified diff endpoint. Without addr_a/addr_b returns file bin_sim doc. With addr_a/addr_b returns side-by-side aligned function code diff."""
        from bsimvis.app.routes.function_diff import diff_api

        return diff_api()


@ns_function.route("/features")
class FunctionFeatures(Resource):
    @ns_function.doc(params={"id": "Function ID"})
    def get(self):
        """Lists all features for a function with their code context."""
        from bsimvis.app.routes.function_feature import get_function_features

        return get_function_features()


# --- Feature Namespace ---
@ns_feature.route("/search")
class FeatureSearch(Resource):
    @ns_feature.doc(
        params={
            "collection": "Collection name",
            "q": "Search query",
            "hash": "Filter by feature hash (hex prefix)",
            "type": "Filter by feature type",
            "op": "Filter by opcode",
            "sort_by": "Sort by 'tf_score' or 'default'",
            "sort_order": "Sort direction (asc/desc)",
            "offset": "Pagination offset",
            "limit": "Max results",
            "format": "Output format (json/csv)",
        }
    )
    def get(self):
        """Search for BSim features and their frequency across the collection."""
        from bsimvis.app.routes.search_feature import search_features

        return search_features()


@ns_feature.route("/details/<string:f_hash>")
class FeatureDetails(Resource):
    @ns_feature.doc(
        params={
            "collection": "Collection name",
            "offset": "Pagination offset",
            "limit": "Max results",
        }
    )
    def get(self, f_hash):
        """Returns all function occurrences for a specific feature hash."""
        from bsimvis.app.routes.search_feature import get_feature_details
        from flask import g

        g.f_hash = f_hash
        return get_feature_details(f_hash)


# --- Search Namespace ---
@ns_search.route("/unified")
class SearchUnified(Resource):
    @ns_search.doc(
        params={
            "q": {"description": "Free-text query", "required": True},
            "limit": "Max results per entity type (default: 5)",
            "collection": "Restrict to these collections (repeatable). Default: all",
            "max_collections": "Cap on collections fanned out to (default: unlimited)",
            "kind": "Only this result group (files, functions, tags, ...)",
        }
    )
    def get(self):
        """Searches batches, files, functions, clusters, tags, features, collections and pools at once."""
        from bsimvis.app.routes.home import unified_search

        return unified_search()


@ns_search.route("/unified/stream")
class SearchUnifiedStream(Resource):
    @ns_search.doc(
        params={
            "q": {"description": "Free-text query", "required": True},
            "limit": "Max results per entity type (default: 5)",
            "collection": "Restrict to these collections (repeatable). Default: all",
            "max_collections": "Cap on collections fanned out to (default: unlimited)",
            "kind": "Only this result group (files, functions, tags, ...)",
        }
    )
    def get(self):
        """Streams the same unified search as NDJSON, one group per line as it is found."""
        from bsimvis.app.routes.home import unified_search_stream

        return unified_search_stream()


@ns_search.route("/autocomplete")
class SearchAutocomplete(Resource):
    @ns_search.doc(
        params={
            "collection": "Collection name",
            "pool": "Pool ID (optional, targets a cross-collection pool)",
            "level": "Index level (func, file, sim)",
            "field": "Field to search (e.g., function_name)",
            "q": "Search query prefix",
            "limit": "Max results (default: 50)",
        }
    )
    def get(self):
        """Autocomplete for metadata fields."""
        from bsimvis.app.routes.search_similarity import autocomplete

        return autocomplete()


@ns_search.route("/fields")
class SearchFields(Resource):
    @ns_search.doc(
        params={
            "collection": "Collection name",
            "level": "Index level",
            "field": "List of fields to get stats for",
        }
    )
    def get(self):
        """Returns cardinality stats for specified metadata fields."""
        from bsimvis.app.routes.search_similarity import get_field_stats

        return get_field_stats()


# --- Similarity Namespace ---
@ns_similarity.route("")
class SimilarityPair(Resource):
    @ns_similarity.doc(
        params={
            "id1": {
                "description": "First function ID",
                "required": True,
                "example": "main:func:59281a167473ca9b98515b11cb709f82:00101144",
            },
            "id2": {
                "description": "Second function ID",
                "required": True,
                "example": "main:func:0ed905e8abcdef12:00101144",
            },
        }
    )
    def get(self):
        """Returns similarity score and tags for a specific function pair."""
        from bsimvis.app.routes.function_similarity import similarity_api

        return similarity_api()


@ns_similarity.route("/search")
class SimilaritySearch(Resource):
    @ns_similarity.doc(
        params={
            "collection": {
                "description": "Collection name",
                "example": "main",
            },
            "dir": {
                "description": "Pairs with a file in this archive folder or below it (full path from the "
                "archive root); older data needs the archive path backfill",
                "example": "samples/lockbit5",
            },
            "path": {
                "description": "Pairs with a file whose path in the archive contains this text (`*` allowed)",
                "example": "lockbit",
            },
            "pool": {
                "description": "Pool ID (targets a cross-collection pool)",
                "example": "test_pool",
            },
            "score_axis": {
                "description": "Scoring metric: overall (all pairs), code (pairs without library functions), library (pairs involving library functions), or content (no function pairs).",
                "default": "overall",
            },
            "min_score": {
                "description": "Minimum similarity score (inclusive)",
                "default": 0.95,
                "example": 0.95,
            },
            "max_score": {
                "description": "Maximum similarity score (inclusive)",
                "default": 1.0,
                "example": 1.0,
            },
            "q": {
                "description": "Global keyword search across all metadata",
                "example": "encrypt",
            },
            "name": {
                "description": "Filter by function name substring",
                "example": "aes",
            },
            "file_name": {
                "description": "Filter by file name substring",
                "example": "libcrypto",
            },
            "md5": {
                "description": "Filter pairs involving this file MD5",
                "example": "59281a167473ca9b98515b11cb709f82",
            },
            "tag": {
                "description": "Filter by tag (static or user, any entity)",
                "example": "crypto",
            },
            "static_tag": {"description": "Filter by static analysis tag only"},
            "user_tag": {"description": "Filter by user-assigned tag only"},
            "sim_tag": {"description": "Filter by similarity-level tag"},
            "sim_static_tag": {"description": "Filter by similarity-level static tag"},
            "sim_user_tag": {"description": "Filter by similarity-level user tag"},
            "func_tag": {"description": "Filter by function-level tag"},
            "func_static_tag": {"description": "Filter by function-level static tag"},
            "func_user_tag": {"description": "Filter by function-level user tag"},
            "file_tag": {"description": "Filter by file-level tag"},
            "file_static_tag": {"description": "Filter by file-level static tag"},
            "file_user_tag": {"description": "Filter by file-level user tag"},
            "exclude_tag": {"description": "Exclude pairs with this tag"},
            "exclude_static_tag": {"description": "Exclude pairs with this static tag"},
            "exclude_user_tag": {"description": "Exclude pairs with this user tag"},
            "exclude_sim_tag": {
                "description": "Exclude pairs with this similarity-level tag"
            },
            "exclude_sim_static_tag": {
                "description": "Exclude pairs with this similarity-level static tag"
            },
            "exclude_sim_user_tag": {
                "description": "Exclude pairs with this similarity-level user tag"
            },
            "exclude_func_tag": {
                "description": "Exclude pairs with this function-level tag"
            },
            "exclude_func_static_tag": {
                "description": "Exclude pairs with this function-level static tag"
            },
            "exclude_func_user_tag": {
                "description": "Exclude pairs with this function-level user tag"
            },
            "exclude_file_tag": {
                "description": "Exclude pairs with this file-level tag"
            },
            "exclude_file_static_tag": {
                "description": "Exclude pairs with this file-level static tag"
            },
            "exclude_file_user_tag": {
                "description": "Exclude pairs with this file-level user tag"
            },
            "language": {
                "description": "Filter by language ID",
                "example": "x86:LE:64:default",
            },
            "namespace": {"description": "Filter by namespace", "example": "std"},
            "ret_type": {"description": "Filter by return type", "example": "int"},
            "address": {
                "description": "Filter by entrypoint address",
                "example": "0x401000",
            },
            "cross_binary": {
                "description": "Only cross-binary pairs: true or false",
                "example": "true",
            },
            "match_mode": {
                "description": "any = either function matches, both = both must match",
                "default": "any",
            },
            "min_features": {"description": "Minimum feature count", "example": 5},
            "min_cohesion": {
                "description": "Minimum cluster cohesion score (0.0-1.0). Clusters below this threshold are excluded.",
                "example": 0.5,
            },
            "sort_by": {
                "description": "Sort field: score or feat_count",
                "default": "score",
            },
            "sort_order": {
                "description": "Sort direction: asc or desc",
                "default": "desc",
            },
            "offset": {"description": "Pagination offset", "default": 0},
            "limit": {"description": "Results per page", "default": 100},
            "use_cache": {
                "description": "Use cached result for this filter set (true/false)",
                "default": "false",
            },
            "format": {"description": "Export format: csv or json"},
        }
    )
    def get(self):
        """Search function pairs using the configured algorithm and optional scoring metric filter."""
        from bsimvis.app.routes.search_similarity import similarity_search

        return similarity_search()


@ns_similarity.route("/discover")
class SimilarityDiscover(Resource):
    @ns_similarity.doc(
        params={
            "collection": {
                "description": "Anchor function's collection",
                "required": True,
            },
            "md5": {"description": "Anchor function's file md5", "required": True},
            "address": {"description": "Anchor function's address", "required": True},
            "pool": "Discover across this pool's member collections instead",
            "min_score": "Floor; clamped up to similarity.discovery_min_score",
            "max_score": "Upper bound on the live score",
            "limit": "Rows returned (default 50, max 1000)",
            "cross_binary": "true / false",
        }
    )
    def get(self):
        """Live similar functions below the stored edges' min_score (read-only).

        Any /api/function/search filter (name, func_tag, file_name, q, ...) also
        applies, to the partner function. Partners that already have a stored
        edge are left out; rows have
        `live: true` and no `sid`. Save one with POST /discover/persist.
        """
        from bsimvis.app.routes.function_similarity import discover_similar

        return discover_similar()


@ns_similarity.route("/discover/persist")
class SimilarityDiscoverPersist(Resource):
    @ns_similarity.expect(
        api.model(
            "SimilarityDiscoverPersistRequest",
            {
                "collection": fields.String(required=True, example="main"),
                "md5": fields.String(required=True),
                "address": fields.String(required=True),
                "partner_ids": fields.List(
                    fields.String,
                    required=True,
                    example=["main:func:0ed905e8abcdef12:00101144"],
                ),
                "pool": fields.String(),
            },
        )
    )
    def post(self):
        """Stores live-discovered pairs as real edges tagged `discovered`.

        Scores are recomputed server-side; pairs below the discovery floor or
        already stored are reported under `skipped`.
        """
        from bsimvis.app.routes.function_similarity import persist_discovered

        return persist_discovered()


@ns_similarity.route("/tag")
class SimilarityTag(Resource):
    @ns_similarity.expect(
        api.model(
            "SimilarityTagRequest",
            {
                "collection": fields.String(required=True, example="main"),
                "id1": fields.String(
                    required=True,
                    description="First function ID",
                    example="main:func:59281a167473ca9b98515b11cb709f82:00101144",
                ),
                "id2": fields.String(
                    required=True,
                    description="Second function ID",
                    example="main:func:0ed905e8abcdef12:00101144",
                ),
                "algo": fields.String(default="unweighted_cosine"),
                "tag": fields.String(required=True, example="interesting"),
            },
        )
    )
    def post(self):
        """Adds a user tag to a similarity pair."""
        from bsimvis.app.routes.similarity import tag_similarity

        return tag_similarity()


@ns_similarity.route("/untag")
class SimilarityUntag(Resource):
    @ns_similarity.expect(
        api.model(
            "SimilarityUntagRequest",
            {
                "collection": fields.String(required=True, example="main"),
                "id1": fields.String(
                    required=True,
                    example="main:func:59281a167473ca9b98515b11cb709f82:00101144",
                ),
                "id2": fields.String(
                    required=True, example="main:func:0ed905e8abcdef12:00101144"
                ),
                "algo": fields.String(default="unweighted_cosine"),
                "tag": fields.String(required=True, example="interesting"),
            },
        )
    )
    def post(self):
        """Removes a user tag from a similarity pair."""
        from bsimvis.app.routes.similarity import untag_similarity

        return untag_similarity()


@ns_similarity.route("/status")
class SimilarityStatus(Resource):
    @ns_similarity.doc(
        params={
            "collection": {
                "description": "Collection name",
                "required": True,
                "example": "main",
            },
            "md5": {
                "description": "File MD5 to check build status for",
                "example": "59281a167473ca9b98515b11cb709f82",
            },
            "batch": {
                "description": "Batch UUID to check build status for",
                "example": "uuid-1234-abcd",
            },
            "algo": {"description": "Algorithm", "default": "unweighted_cosine"},
        }
    )
    def get(self):
        """Returns similarity build status (total vs built) for a target."""
        from bsimvis.app.routes.similarity import similarity_status

        return similarity_status()


@ns_similarity.route("/batches")
class SimilarityBatches(Resource):
    @ns_similarity.doc(
        params={
            "collection": {
                "description": "Collection name",
                "required": True,
                "example": "main",
            },
            "by": {
                "description": "Group by 'batch' or 'md5'",
                "default": "batch",
                "example": "md5",
            },
            "algo": {"description": "Algorithm", "default": "unweighted_cosine"},
        }
    )
    def get(self):
        """Lists similarity build status grouped by batch or file."""
        from bsimvis.app.routes.similarity import list_batches

        return list_batches()


@ns_similarity.route("/algorithms")
class SimilarityAlgorithms(Resource):
    def get(self):
        """Lists the similarity algorithms this server offers, with their capabilities."""
        from bsimvis.app.routes.similarity import list_algorithms

        return list_algorithms()


@ns_similarity.route("/list")
class SimilarityList(Resource):
    @ns_similarity.doc(
        params={
            "collection": "Collection name (default: main)",
            "md5": "File MD5 (required unless batch is provided)",
            "batch": "Batch UUID (required unless md5 is provided)",
            "algo": "Similarity algorithm (default: unweighted_cosine)",
            "limit": "Max results to return (default: 20)",
            "offset": "Pagination offset (default: 0)",
        }
    )
    def get(self):
        """Lists pre-calculated similarity results for a file."""
        from bsimvis.app.routes.similarity import list_similarities

        return list_similarities()


@ns_similarity.route("/build")
class SimilarityBuild(Resource):
    @ns_similarity.expect(similarity_build_model)
    def post(self):
        """Enqueues a job to pre-calculate similarities."""
        from bsimvis.app.routes.similarity import build_similarity

        return build_similarity()


@ns_similarity.route("/rebuild")
class SimilarityRebuild(Resource):
    @ns_similarity.expect(similarity_build_model)
    def post(self):
        """Enqueues a clear + build pipeline for similarities."""
        from bsimvis.app.routes.similarity import rebuild_similarity

        return rebuild_similarity()


@ns_similarity.route("/clear")
class SimilarityClear(Resource):
    @ns_similarity.expect(similarity_clear_model)
    def post(self):
        """Enqueues a similarity clear job."""
        from bsimvis.app.routes.similarity import clear_similarity

        return clear_similarity()


# --- Tags Namespace ---
@ns_tags.route("")
class TagList(Resource):
    @ns_tags.doc(
        params={
            "collection": {
                "description": "Collection name",
                "required": True,
                "example": "main",
            }
        }
    )
    def get(self):
        """Returns the global tag index (all tags with colors and priorities) for a collection."""
        from bsimvis.app.routes.tags import get_tags

        return get_tags()


@ns_tags.route("/provenance")
class TagProvenance(Resource):
    @ns_tags.doc(
        params={
            "tag": {
                "description": "Tag id; repeat for several, or pass a comma-separated `tags`",
                "required": True,
                "example": "yara:trojan:mirai#Linux_Trojan_Mirai",
            }
        }
    )
    def get(self):
        """Returns the rule each tag came from, with a link to its source."""
        from bsimvis.app.routes.tags import get_tag_provenance

        return get_tag_provenance()


@ns_tags.route("/rule_source")
class TagRuleSource(Resource):
    @ns_tags.doc(
        params={
            "id": {
                "description": "Rule id as returned by /tags/provenance",
                "required": True,
                "example": "000067b2-3e11-4ac7-889a-0dc05e0efe91",
            }
        }
    )
    def get(self):
        """Returns one rule's own source text, read from the ruleset on disk."""
        from bsimvis.app.routes.tags import get_rule_source

        return get_rule_source()


@ns_tags.route("/match_provenance")
class TagMatchProvenance(Resource):
    @ns_tags.expect(
        api.model(
            "TagMatchProvenance",
            {
                "collection": fields.String(required=True, example="main"),
                "entity_ids": fields.List(
                    fields.String, required=True, example=["main:file:1234"]
                ),
            },
        )
    )
    def post(self):
        """Returns match metadata (rules) for a list of entities."""
        from bsimvis.app.routes.tags import get_match_provenance

        return get_match_provenance()


@ns_tags.route("/add")
class TagAdd(Resource):
    @ns_tags.expect(
        api.model(
            "TagAdd",
            {
                "collection": fields.String(required=True, example="main"),
                "entity_type": fields.String(
                    required=True,
                    enum=[
                        "file",
                        "function",
                        "similarity",
                        "cluster",
                        "bin_cluster",
                    ],
                ),
                "entity_id": fields.String(required=True, example="16c2addf..."),
                "tag": fields.String(required=True, example="vulnerable"),
                "algo": fields.String(example="unweighted_cosine"),
                "node_type": fields.String(enum=["file", "container"]),
            },
        )
    )
    def post(self):
        """Adds a tag to an entity."""
        from bsimvis.app.routes.tags import add_tag

        return add_tag()


@ns_tags.route("/bulk_add")
class TagBulkAdd(Resource):
    @ns_tags.expect(
        api.model(
            "TagBulkAdd",
            {
                "collection": fields.String(required=True),
                "entity_type": fields.String(required=True),
                "entity_ids": fields.List(fields.String, required=True),
                "tag": fields.String(required=True),
            },
        )
    )
    def post(self):
        """Adds a tag to multiple entities."""
        from bsimvis.app.routes.tags import add_bulk_tags

        return add_bulk_tags()


@ns_tags.route("/remove")
class TagRemove(Resource):
    @ns_tags.expect(
        api.model(
            "TagRemove",
            {
                "collection": fields.String(required=True),
                "entity_type": fields.String(required=True),
                "entity_id": fields.String(required=True),
                "tag": fields.String(required=True),
                "algo": fields.String(example="unweighted_cosine"),
                "node_type": fields.String(enum=["file", "container"]),
            },
        )
    )
    def post(self):
        """Removes a tag from an entity."""
        from bsimvis.app.routes.tags import remove_tag

        return remove_tag()


@ns_tags.route("/bulk_remove")
class TagBulkRemove(Resource):
    @ns_tags.expect(
        api.model(
            "TagBulkRemove",
            {
                "collection": fields.String(required=True),
                "entity_type": fields.String(required=True),
                "entity_ids": fields.List(fields.String, required=True),
                "tag": fields.String(required=True),
            },
        )
    )
    def post(self):
        """Removes a tag from multiple entities."""
        from bsimvis.app.routes.tags import remove_bulk_tags

        return remove_bulk_tags()


@ns_tags.route("/metadata")
class TagMetadata(Resource):
    @ns_tags.doc(params={"collection": "Collection name"})
    def get(self):
        """Returns all tag metadata for a collection."""
        from bsimvis.app.routes.tags import get_metadata

        return get_metadata()


@ns_tags.route("/stats")
class TagStats(Resource):
    @ns_tags.doc(params={"collection": "Collection name", "tag": "Tag name"})
    def get(self):
        """Returns statistics for a specific tag."""
        from bsimvis.app.routes.tags import get_tag_stats

        return get_tag_stats()


@ns_tags.route("/colors")
class TagColorConfig(Resource):
    def get(self):
        """Returns the parameters tag colours are derived from."""
        from bsimvis.app.routes.tags import get_color_config

        return get_color_config()


@ns_tags.route("/color")
class TagSetColor(Resource):
    @ns_tags.expect(
        api.model(
            "TagSetColor",
            {
                "collection": fields.String(required=True),
                "tag": fields.String(required=True),
                "color": fields.String(required=True, example="#ff0000"),
            },
        )
    )
    def post(self):
        """Sets a custom color for a tag."""
        from bsimvis.app.routes.tags import set_color

        return set_color()


@ns_tags.route("/priority")
class TagSetPriority(Resource):
    @ns_tags.expect(
        api.model(
            "TagSetPriority",
            {
                "collection": fields.String(required=True),
                "tag": fields.String(required=True),
                "priority": fields.Integer(required=True),
            },
        )
    )
    def post(self):
        """Sets a custom priority for a tag."""
        from bsimvis.app.routes.tags import set_priority

        return set_priority()


@ns_tags.route("/list")
class TagVocabularyList(Resource):
    @ns_tags.doc(
        params={
            "collection": {"description": "Collection name", "required": True},
            "q": {"description": "Substring filter on the tag name"},
            "sort_by": {"description": "tag | priority | total_count | function_count"},
            "sort_order": {"description": "asc | desc"},
        }
    )
    def get(self):
        """Lists the tag vocabulary with usage counts and the LLM flag."""
        from bsimvis.app.routes.tags import list_tags

        return list_tags()


@ns_tags.route("/create")
class TagCreate(Resource):
    @ns_tags.expect(
        api.model(
            "TagCreate",
            {
                "collection": fields.String(required=True),
                "tag": fields.String(required=True, example="crypto"),
                "color": fields.String(example="#ff0000"),
                "priority": fields.Integer(example=0),
                "llm": fields.Boolean(example=True),
            },
        )
    )
    def post(self):
        """Creates a tag in the vocabulary without tagging any entity."""
        from bsimvis.app.routes.tags import create_tag

        return create_tag()


@ns_tags.route("/delete")
class TagDelete(Resource):
    @ns_tags.expect(
        api.model(
            "TagDelete",
            {
                "collection": fields.String(required=True),
                "tag": fields.String(required=True),
            },
        )
    )
    def post(self):
        """Deletes a tag AND strips it from every entity carrying it."""
        from bsimvis.app.routes.tags import delete_tag

        return delete_tag()


@ns_tags.route("/llm")
class TagSetLLM(Resource):
    @ns_tags.expect(
        api.model(
            "TagSetLLM",
            {
                "collection": fields.String(required=True),
                "tag": fields.String(required=True),
                "llm": fields.Boolean(required=True),
            },
        )
    )
    def post(self):
        """Includes or excludes a tag from the LLM tagging vocabulary."""
        from bsimvis.app.routes.tags import set_llm_flag

        return set_llm_flag()


# --- Cluster Namespace ---
@ns_cluster.route("/build")
class ClusterBuild(Resource):
    @ns_cluster.expect(
        api.model(
            "ClusterBuild",
            {
                "collection": fields.String(default="main"),
                "algo": fields.String(default="unweighted_cosine"),
                "min_cluster_size": fields.Integer(default=2),
                "min_samples": fields.Integer(default=1),
                "epsilon": fields.Float(default=0.1),
                "selection_method": fields.String(default="eom"),
                "min_sim": fields.Float(default=0.0),
                "min_features": fields.Integer(default=0),
            },
        )
    )
    def post(self):
        """Enqueues a clustering job."""
        from bsimvis.app.routes.cluster import build_cluster

        return build_cluster()


@ns_cluster.route("/rebuild")
class ClusterRebuild(Resource):
    @ns_cluster.expect(api.models["ClusterBuild"])
    def post(self):
        """Enqueues a clear + cluster pipeline."""
        from bsimvis.app.routes.cluster import rebuild_cluster

        return rebuild_cluster()


@ns_cluster.route("/rebuild_all")
class ClusterRebuildAll(Resource):
    @ns_cluster.expect(api.models["ClusterBuild"])
    def post(self):
        """Enqueues a full re-analysis pipeline (Clusters + Binary Sim)."""
        from bsimvis.app.routes.cluster import rebuild_all_pipeline

        return rebuild_all_pipeline()


@ns_cluster.route("/clear")
class ClusterClear(Resource):
    @ns_cluster.expect(
        api.model(
            "ClusterClear",
            {
                "collection": fields.String(default="main"),
                "algo": fields.String(default="unweighted_cosine"),
            },
        )
    )
    def post(self):
        """Enqueues a cluster clear job."""
        from bsimvis.app.routes.cluster import clear_cluster

        return clear_cluster()


@ns_cluster.route("/list")
class ClusterList(Resource):
    @ns_cluster.doc(
        params={
            "collection": "Collection name",
            "algo": "Algorithm",
            "min_stability": "Min cluster stability",
            "min_count": "Min member count",
            "min_features": "Min features",
            "min_cohesion": "Min cohesion score",
            "sort_by": "Sort field (count, stability, features, cohesion)",
            "sort_order": "Sort order (asc/desc)",
            "format": "Output format (json/csv)",
            "q": "Search query across IDs and names",
            "cluster_id": "Filter by cluster ID",
            "cluster_uuid": "Filter by cluster UUID",
            "cluster_name": "Filter by cluster name",
            "cluster_tag": "Require a cluster user tag; repeat for AND filtering",
            "exclude_cluster_tag": "Exclude clusters carrying this user tag",
            "inferred_tag": "Require a tag inferred from the cluster members; repeat for AND filtering",
            "exclude_inferred_tag": "Exclude clusters carrying this inferred tag",
            "show_members": "Whether to return direct member IDs/names (true/false)",
            "show_parents": "Also return the matched clusters' ancestors, up to the root (true/false)",
            "show_children": "Also return the matched clusters' whole descendant subtree (true/false)",
            "parent": "Return only the direct children of this cluster ID",
            "with_medoid": "With cluster_uuid: add the most central member function (medoid, medoid_centrality) (true/false)",
        }
    )
    def get(self):
        """Lists discovered clusters with metadata and filtering."""
        from bsimvis.app.routes.cluster import list_clusters

        return list_clusters()


@ns_cluster.route("/tree")
class ClusterTree(Resource):
    @ns_cluster.doc(params={"collection": "Collection name", "algo": "Algorithm"})
    def get(self):
        """Returns the condensed tree for the clustering."""
        from bsimvis.app.routes.cluster import get_cluster_tree

        return get_cluster_tree()


@ns_cluster.route("/meta")
class ClusterMeta(Resource):
    @ns_cluster.expect(
        api.model(
            "ClusterMetaUpdate",
            {
                "collection": fields.String(required=True),
                "algo": fields.String(default="unweighted_cosine"),
                "cluster_id": fields.String(required=True),
                "cluster_name": fields.String(required=True),
            },
        )
    )
    def post(self):
        """Updates metadata for a cluster (e.g. rename)."""
        from bsimvis.app.routes.cluster import update_cluster_meta

        return update_cluster_meta()


@ns_cluster.route("/members")
class ClusterMembers(Resource):
    @ns_cluster.doc(
        params={
            "collection": "Collection name",
            "algo": "Algorithm",
            "cluster_id": "Target cluster ID",
            "limit": "Max results",
            "offset": "Pagination offset",
        }
    )
    def get(self):
        """Lists all function IDs in a specific cluster."""
        from bsimvis.app.routes.cluster import list_cluster_members

        return list_cluster_members()


@ns_cluster.route("/functions")
class ClusterFunctions(Resource):
    @ns_cluster.doc(
        params={
            "collection": "Collection name",
            "algo": "Algorithm",
            "cluster_uuid": "Target cluster UUID",
            "limit": "Max results",
            "offset": "Pagination offset",
        }
    )
    def get(self):
        """Returns a quick sample of function metadata for a cluster UUID."""
        from bsimvis.app.routes.cluster import get_cluster_functions

        return get_cluster_functions()


# --- Binary Cluster Namespace ---
@ns_bin_cluster.route("/build")
class BinClusterBuild(Resource):
    @ns_bin_cluster.expect(
        api.model(
            "BinClusterBuild",
            {
                "collection": fields.String(default="main"),
                "algo": fields.String(default="unweighted_cosine"),
                "axis": fields.String(
                    default="overall", description="overall, code, library, content"
                ),
                "min_cluster_size": fields.Integer(default=2),
                "min_samples": fields.Integer(default=1),
                "epsilon": fields.Float(default=0.1),
                "selection_method": fields.String(default="eom"),
                "min_sim": fields.Float(default=0.0),
            },
        )
    )
    def post(self):
        """Enqueues a binary clustering job."""
        from bsimvis.app.routes.bin_cluster import build_bin_cluster

        return build_bin_cluster()


@ns_bin_cluster.route("/timeline/backfill")
class BinClusterTimelineBackfill(Resource):
    @ns_bin_cluster.expect(backfill_import_tags_model)
    def post(self):
        """Recomputes the member timeline (upload, first/last seen dates) on every
        stored binary cluster of a collection, without a rebuild. Chunked job."""
        from bsimvis.app.routes.bin_cluster import backfill_bin_cluster_timeline

        return backfill_bin_cluster_timeline()


@ns_bin_cluster.route("/rebuild")
class BinClusterRebuild(Resource):
    @ns_bin_cluster.expect(api.models["BinClusterBuild"])
    def post(self):
        """Enqueues a clear + cluster pipeline for binaries."""
        from bsimvis.app.routes.bin_cluster import rebuild_bin_cluster

        return rebuild_bin_cluster()


@ns_bin_cluster.route("/clear")
class BinClusterClear(Resource):
    @ns_bin_cluster.expect(
        api.model(
            "BinClusterClear",
            {
                "collection": fields.String(default="main"),
                "algo": fields.String(default="unweighted_cosine"),
                "axis": fields.String(
                    default="overall", description="overall, code, library, content"
                ),
            },
        )
    )
    def post(self):
        """Enqueues a binary cluster clear job."""
        from bsimvis.app.routes.bin_cluster import clear_bin_cluster

        return clear_bin_cluster()


@ns_bin_cluster.route("/list")
class BinClusterList(Resource):
    @ns_bin_cluster.doc(
        params={
            "collection": "Collection name",
            "algo": "Algorithm",
            "axis": "Similarity axis (overall, code, library, content)",
            "min_stability": "Min cluster stability",
            "min_count": "Min member count",
            "min_cohesion": "Min cohesion score",
            "min_avg_funcs": "Min average functions per member file",
            "max_avg_funcs": "Max average functions per member file",
            "min_relevance": "Min relevance, log(1 + member count) * cohesion / (cohesion + 0.2)",
            "max_relevance": "Max relevance",
            "active_days": "Window for new_members and sort_by=active, in days (default 30)",
            "min_new": "Min members added (upload date) in the last active_days",
            "min_first_added": "Earliest member upload on or after (ISO date or epoch)",
            "max_first_added": "Earliest member upload on or before",
            "min_last_added": "Latest member upload on or after",
            "max_last_added": "Latest member upload on or before",
            "min_first_seen": "Earliest member first_seen / last_seen on or after",
            "max_first_seen": "Earliest member first_seen / last_seen on or before",
            "min_last_seen": "Latest member first_seen / last_seen on or after",
            "max_last_seen": "Latest member first_seen / last_seen on or before",
            "sort_by": "Sort field (relevance (default), count, stability, cohesion, functions, active, last_added, first_added, first_seen, last_seen). Clusters with no such date sort last",
            "sort_order": "Sort order (asc/desc)",
            "format": "Output format (json/csv)",
            "q": "Search query across IDs and names",
            "cluster_id": "Filter by cluster ID",
            "cluster_uuid": "Filter by cluster UUID",
            "cluster_name": "Filter by cluster name",
            "cluster_tag": "Require a cluster user tag; repeat for AND filtering",
            "exclude_cluster_tag": "Exclude clusters carrying this user tag",
            "inferred_tag": "Require a tag inferred from the cluster members; repeat for AND filtering",
            "exclude_inferred_tag": "Exclude clusters carrying this inferred tag",
            "show_members": "Whether to return direct member IDs/names (true/false)",
            "show_parents": "Also return the matched clusters' ancestors, up to the root (true/false)",
            "show_children": "Also return the matched clusters' whole descendant subtree (true/false)",
            "parent": "Return only the direct children of this cluster ID",
            "with_stats": "Compute the member function-count spread when the cluster was built without it (true/false)",
        }
    )
    def get(self):
        """Lists discovered binary clusters with metadata and filtering."""
        from bsimvis.app.routes.bin_cluster import list_bin_clusters

        return list_bin_clusters()


@ns_bin_cluster.route("/tree")
class BinClusterTree(Resource):
    @ns_bin_cluster.doc(
        params={
            "collection": "Collection name",
            "algo": "Algorithm",
            "axis": "Similarity axis",
        }
    )
    def get(self):
        """Returns the condensed tree for binary clustering."""
        from bsimvis.app.routes.bin_cluster import get_bin_cluster_tree

        return get_bin_cluster_tree()


@ns_bin_cluster.route("/history")
class BinClusterHistory(Resource):
    @ns_bin_cluster.doc(
        params={
            "collection": "Collection name",
            "pool": "Pool ID (optional)",
            "uuid": "Cluster uuid, live or retired",
            "axis": "Score axis of a live uuid (for `inherited`)",
            "node_type": "file | container",
        }
    )
    def get(self):
        """What became of a cluster uuid after a rebuild (successors, kept tags
        and notes), and the retired clusters a live one may inherit data from."""
        from bsimvis.app.routes.bin_cluster import get_bin_cluster_history

        return get_bin_cluster_history()


@ns_bin_cluster.route("/history/carry")
class BinClusterHistoryCarry(Resource):
    @ns_bin_cluster.expect(
        api.model(
            "BinClusterHistoryCarry",
            {
                "collection": fields.String(required=True),
                "pool": fields.String(),
                "axis": fields.String(example="overall"),
                "node_type": fields.String(example="file"),
                "from_uuid": fields.String(required=True, example="9fed13958836"),
                "to_uuid": fields.String(required=True),
                "tags": fields.Boolean(default=True),
                "notes": fields.Boolean(default=True),
                "dismiss": fields.Boolean(default=False),
            },
        )
    )
    def post(self):
        """Copy a retired cluster's tags / notes onto a live one, or dismiss."""
        from bsimvis.app.routes.bin_cluster import carry_bin_cluster_history

        return carry_bin_cluster_history()


@ns_bin_cluster.route("/meta")
class BinClusterMeta(Resource):
    @ns_bin_cluster.expect(
        api.model(
            "BinClusterMetaUpdate",
            {
                "collection": fields.String(required=True),
                "algo": fields.String(default="unweighted_cosine"),
                "axis": fields.String(default="overall"),
                "node_type": fields.String(default="file"),
                "cluster_id": fields.String(required=True),
                "cluster_name": fields.String(required=True),
            },
        )
    )
    def post(self):
        """Updates metadata for a binary cluster (e.g. rename)."""
        from bsimvis.app.routes.bin_cluster import update_bin_cluster_meta

        return update_bin_cluster_meta()


@ns_bin_cluster.route("/chain")
class BinClusterChain(Resource):
    @ns_bin_cluster.doc(
        params={
            "collection": "Collection name",
            "algo": "Algorithm",
            "axis": "Similarity axis",
            "node_type": "Node type (file/container)",
            "cluster_id": "Target cluster ID",
            "cluster_uuid": "Target cluster UUID (instead of cluster_id)",
        }
    )
    def get(self):
        """The chain of near-identical clusters around a file cluster, largest first."""
        from bsimvis.app.routes.bin_cluster import get_bin_cluster_chain

        return get_bin_cluster_chain()


@ns_bin_cluster.route("/members")
class BinClusterMembers(Resource):
    @ns_bin_cluster.doc(
        params={
            "collection": "Collection name",
            "algo": "Algorithm",
            "axis": "Similarity axis",
            "node_type": "Node type (file/container)",
            "cluster_id": "Target cluster ID",
            "sort": "Set to 'centrality' to rank members by centrality, highest first",
            "limit": "Max results",
            "offset": "Pagination offset",
        }
    )
    def get(self):
        """Lists all file IDs in a specific binary cluster."""
        from bsimvis.app.routes.bin_cluster import list_bin_cluster_members

        return list_bin_cluster_members()


@ns_bin_cluster.route("/files")
class BinClusterFiles(Resource):
    @ns_bin_cluster.doc(
        params={
            "collection": "Collection name",
            "algo": "Algorithm",
            "axis": "Similarity axis",
            "node_type": "Node type (file/container)",
            "cluster_uuid": "Target cluster UUID",
            "limit": "Max results",
            "offset": "Pagination offset",
        }
    )
    def get(self):
        """Returns a quick sample of file metadata for a cluster UUID."""
        from bsimvis.app.routes.bin_cluster import get_bin_cluster_files

        return get_bin_cluster_files()


# --- Features Namespace ---
@ns_features.route("/status")
class FeaturesStatus(Resource):
    @ns_features.doc(params={"collection": "Collection", "details": "Boolean"})
    def get(self):
        """Returns feature indexing status."""
        from bsimvis.app.routes.features import get_status

        return get_status()


@ns_features.route("/files")
class FeaturesFiles(Resource):
    @ns_features.doc(params={"collection": "Collection"})
    def get(self):
        """Returns indexing status for all files."""
        from bsimvis.app.routes.features import get_file_status

        return get_file_status()


@ns_features.route("/index")
class FeaturesIndex(Resource):
    @ns_features.expect(
        api.model(
            "FeatureIndexRequest",
            {
                "collection": fields.String(required=True),
                "md5": fields.String(),
                "batch": fields.String(),
            },
        )
    )
    def post(self):
        """Enqueues a feature indexing job."""
        from bsimvis.app.routes.features import index_features

        return index_features()


@ns_features.route("/clear")
class FeaturesClear(Resource):
    @ns_features.expect(
        api.model(
            "FeatureClearRequest",
            {
                "collection": fields.String(required=True),
                "md5": fields.String(),
                "batch": fields.String(),
            },
        )
    )
    def post(self):
        """Enqueues a feature clear job."""
        from bsimvis.app.routes.features import clear_features

        return clear_features()


# --- Diff Namespace ---
@ns_diff.route("")
class DiffView(Resource):
    @ns_diff.doc(
        params={
            "collection_a": "Collection name for side A (default: main)",
            "collection_b": "Collection name for side B (defaults to collection_a)",
            "md5_a": "First binary MD5 hash",
            "md5_b": "Second binary MD5 hash",
            "addr_a": "Function address on side A (omit for file-level bin_sim diff)",
            "addr_b": "Function address on side B (omit for file-level bin_sim diff)",
            "algo": "Similarity algorithm (default: unweighted_cosine)",
            "runtime": "Use runtime greedy file matching when set to greedy",
            "min_score": "Runtime minimum similarity (0-1)",
            "pool": "Pool ID for cross-collection pool-based lookups",
        }
    )
    def get(self):
        """Unified diff endpoint. Without addr_a/addr_b returns file bin_sim doc. With addr_a/addr_b returns side-by-side aligned function code diff."""
        from bsimvis.app.routes.function_diff import diff_api

        return diff_api()


# --- Bin Sim Namespace ---
@ns_bin_sim.route("/build")
class BinSimBuild(Resource):
    @ns_bin_sim.expect(bin_sim_build_model)
    def post(self):
        """Enqueues a job to build binary similarities."""
        from bsimvis.app.routes.bin_sim import build_bin_sim

        return build_bin_sim()


@ns_bin_sim.route("/rebuild")
class BinSimRebuild(Resource):
    @ns_bin_sim.expect(bin_sim_build_model)
    def post(self):
        """Enqueues a pipeline to clear and build binary similarities."""
        from bsimvis.app.routes.bin_sim import rebuild_bin_sim

        return rebuild_bin_sim()


@ns_bin_sim.route("/resplit")
class BinSimResplit(Resource):
    @ns_bin_sim.expect(bin_sim_clear_model)
    def post(self):
        """Recomputes the tag split of stored pairs (cheap; no rebuild)."""
        from bsimvis.app.routes.bin_sim import resplit_bin_sim

        return resplit_bin_sim()


@ns_bin_sim.route("/clear")
class BinSimClear(Resource):
    @ns_bin_sim.expect(bin_sim_clear_model)
    def post(self):
        """Enqueues a job to clear binary similarities."""
        from bsimvis.app.routes.bin_sim import clear_bin_sim

        return clear_bin_sim()


@ns_bin_sim.route("/diff")
class BinSimDiff(Resource):
    @ns_bin_sim.doc(
        params={
            "collection_a": "Collection name for side A (default: main)",
            "collection_b": "Collection name for side B (defaults to collection_a)",
            "md5_a": "First binary MD5",
            "md5_b": "Second binary MD5",
            "addr_a": "Function address on side A (omit for file-level bin_sim diff)",
            "addr_b": "Function address on side B (omit for file-level bin_sim diff)",
            "algo": "Algorithm (default: unweighted_cosine)",
            "pool": "Pool ID for cross-collection pool-based lookups",
        }
    )
    def get(self):
        """Unified diff endpoint. Without addr_a/addr_b returns file bin_sim doc. With addr_a/addr_b returns side-by-side aligned function code diff."""
        from bsimvis.app.routes.function_diff import diff_api

        return diff_api()


@ns_bin_sim.route("/nway/lane_fids")
class BinSimNwayLaneFids(Resource):
    @ns_bin_sim.doc(
        params={
            "lane": "Group id of a lane (a key of `groups` in /nway)",
            "group": "Same table params as /nway (md5s / cluster_uuid, group, group_lane_*, q, tags, ...)",
        }
    )
    def get(self):
        """Function ids of every row in one lane, as `rows` ([fid, ...] per row) and flat `fids`."""
        from bsimvis.app.routes.nway import get_nway_lane_fids

        return get_nway_lane_fids()


@ns_bin_sim.route("/nway/neighbors")
class BinSimNwayNeighbors(Resource):
    @ns_bin_sim.doc(
        params={
            "fids": "Comma-separated function ids of one N-way row (its cells)",
            "lane_scope": "With lane: the table's scope (this call's own scope is the graph's)",
            "lane": "Instead of fids: the id of a group of the table (a lane) described by the same table params as /nway; its rows' functions are the focus together",
            "role": "callees (default), callers, or cocallers (the other callers of the focus's callees)",
            "depth": "How many hops to walk from the row, 1 (default) to 5; later hops are capped (8 per row, 60 nodes) and return in `levels`",
            "scope": "code, library or all (default): only rows in this scope are expanded past the first hop",
            "md5s": "Same file set / scope params as /nway (cluster_uuid, collection, pool, mode, ...)",
        }
    )
    def get(self):
        """Callers or callees of one N-way row, regrouped by the rows holding them, with how many files reach each."""
        from bsimvis.app.routes.nway import get_nway_neighbors

        return get_nway_neighbors()


@ns_bin_sim.route("/nway/strings")
class BinSimNwayStrings(Resource):
    @ns_bin_sim.doc(
        params={
            "md5s": "Same file set / column params as /nway (cluster_uuid, col_set, col_by, columns, col_open, pool, ...)",
            "family": "Column ids describing the family (see /nway); rows get `stats` with cover, leak, reach and score. Without it rows carry no stats",
            "ignore": "Column ids left out of the contrast",
            "family_only": "With family: 1 (default) keeps strings some family file holds, 0 keeps all",
            "cover_min": "Keep rows whose cover (0-1) is at least this",
            "leak_max": "Keep rows whose leak rate (0-1) is at most this",
            "min_length": "Shortest string kept (default 6)",
            "group": "lane, prefix or lane,prefix: group the strings like /nway rows (lane = same set of files; group_lane_* and group_open / group_flip work as there). Rows come back in group order with a group id `g`; `groups` describes the ones on the page. Lane groups carry `fids`: functions that use their heaviest strings, which the lane names (POST /nway/lane_names with kind=string) are read from",
            "refs": "1 adds `refs` to each string row: {direct: [{name, n}], functions}, the N-way function rows whose functions reference the string (the links stored in the database; `cells` = {file id: function id} of a few of them) and how many functions do. The response then carries `functions_metadata` for those function ids, as /nway does",
            "scope": "code (default), library (strings tagged origin:lib) or all",
            "q": "Substring of the string value",
            "sort_col": "score (default with family), cover, leak, reach, span, weight or name",
            "sort_dir": "asc or desc",
            "offset": "Page offset",
            "limit": "Page size (default 100, max 1000)",
        }
    )
    def get(self):
        """N-way table of strings: one row per string value, one column per file or group, with Cover / Leak / Reach / Score for a lane. `reach` counts the files of the collection outside the table holding the string."""
        from bsimvis.app.routes.nway import get_nway_strings

        return get_nway_strings()


@ns_bin_sim.route("/nway/expand")
class BinSimNwayExpand(Resource):
    @ns_bin_sim.doc(
        params={
            "kind": "function (sub-rows are the strings its functions reference), callers / callees (the rows that call it / it calls), consts (its constants) or string (sub-rows are the function rows that reference it)",
            "cells": "kind=function, callers, callees, consts: JSON object `{file column id: function id}`, the row's `files` / `cells`",
            "id": "kind=string: the string id (`id` of a /nway/strings row)",
            "md5s": "Same file set / column params as /nway (cluster_uuid, col_set, col_by, columns, col_open, pool, ...)",
        }
    )
    def get(self):
        """Sub-rows of one N-way row with presence per column: `{items, total}`, each item `{id, name, cells: {column id: {present, total, on}}, span}`."""
        from bsimvis.app.routes.nway import get_nway_expand

        return get_nway_expand()


@ns_bin_sim.route("/nway/indicators")
class BinSimNwayIndicators(Resource):
    @ns_bin_sim.doc(
        params={
            "family": "Required. Column ids describing the family (see /nway)",
            "ignore": "Column ids left out of the contrast",
            "kinds": "string, function or both (default `string,function`)",
            "cover_min": "Keep indicators whose cover (0-1) is at least this",
            "leak_max": "Keep indicators whose leak rate (0-1) is at most this",
            "scope": "code (default), library or all",
            "limit": "Indicators returned (default 50, max 500)",
            "md5s": "Same file set / column params as /nway",
        }
    )
    def get(self):
        """Strings and function blocks of the table ranked by how well they single out the family: `[{kind, id, preview, files, stats}]`, best score first."""
        from bsimvis.app.routes.nway import get_nway_indicators

        return get_nway_indicators()


@ns_bin_sim.route("/nway/facets")
class BinSimNwayFacets(Resource):
    @ns_bin_sim.doc(
        params={
            "fids": "Comma-separated function ids of one N-way row (at least 2)",
            "blocks": "Code blocks: hybrid (default; Ghidra basic blocks where stored, text elsewhere), cfg (Ghidra only) or text",
            "scope": "files (default; file set params below) or functions (fids alone, any collections, scored pairwise from their vectors; optional algo / min_score)",
            "md5s": "Same file set / scope params as /nway (cluster_uuid, collection, pool, mode, min_edge, ...)",
        }
    )
    def get(self):
        """Inline function diff of one row: string / API / callee / constant facets, shape, similarity matrix and consensus code."""
        from bsimvis.app.routes.nway import get_nway_facets

        return get_nway_facets()


@ns_bin_sim.route("/nway/facets/titles")
class BinSimNwayBlockTitles(Resource):
    @ns_bin_sim.doc(
        params={
            "fids": "Comma-separated function ids of one N-way row (at least 2)",
            "md5s": "Same file set / scope params as /nway/facets",
        }
    )
    def get(self):
        """LLM titles of the reference blocks of a row: cached, or started in the background (status pending, poll again)."""
        from bsimvis.app.routes.nway import get_nway_block_titles

        return get_nway_block_titles()


@ns_bin_sim.route("/nway/lane_names")
class BinSimNwayLaneNames(Resource):
    @ns_bin_sim.doc(
        body=ns_bin_sim.model(
            "NwayLaneNames",
            {
                "lanes": fields.List(
                    fields.Raw,
                    description="Lane groups: id, files, total, rows, sample (function names, or string values with kind=string), hint (shared prefix), fids (functions read for evidence), kind (string for a lane of strings)",
                )
            },
        )
    )
    def post(self):
        """LLM names of lane groups: cached, or started in the background (status pending, poll again)."""
        from bsimvis.app.routes.nway import post_nway_lane_names

        return post_nway_lane_names()


@ns_bin_sim.route("/nway/role")
class BinSimNwayRole(Resource):
    @ns_bin_sim.doc(
        body=ns_bin_sim.model(
            "NwayRole",
            {
                "func_ids": fields.List(
                    fields.String, required=True, description="Function ids"
                ),
                "role": fields.String(
                    description="orchestrator, entry, logic, compute, leaf, plumbing, runtime or library; empty clears the override"
                ),
            },
        )
    )
    def post(self):
        """Override the triage role of functions (a `role:<role>` user tag); the N-way rows take it over the call-graph rules."""
        from bsimvis.app.routes.nway import post_nway_role

        return post_nway_role()


@ns_bin_sim.route("/nway/facets/explain")
class BinSimNwayBlockExplain(Resource):
    @ns_bin_sim.doc(
        params={
            "fids": "Comma-separated function ids of one N-way row (at least 2)",
            "block": "Reference block id, e.g. B3",
            "fn": "Index in fids of the function to compare with the reference",
            "md5s": "Same file set / scope params as /nway/facets",
        }
    )
    def get(self):
        """LLM explanation of how one function's block differs from the reference: cached, or started in the background (status pending, poll again)."""
        from bsimvis.app.routes.nway import get_nway_block_explain

        return get_nway_block_explain()


@ns_bin_sim.route("/nway/facets/summaries")
class BinSimNwaySummaries(Resource):
    @ns_bin_sim.doc(params={"fids": "Comma-separated function ids"})
    def get(self):
        """One-line LLM summaries of functions that already have an LLM note (no model call)."""
        from bsimvis.app.routes.nway import get_nway_summaries

        return get_nway_summaries()


@ns_bin_sim.route("/nway/lineage")
class BinSimNwayLineage(Resource):
    @ns_bin_sim.doc(
        params={
            "md5s": "Same file set / scope params as /nway (collection, pool, mode, min_edge, ...)",
            "root": "Root file, md5 or collection:md5 (default: the file with most functions)",
            "file": "Big sets (more than 60 files): file id (or md5) whose per-file overlay (by_file) to include",
            "order": "tree (maximum spanning tree, default; `lineage` is read as tree), chain (seriation, at most 200 files), star (every file vs root) or time (each file's parent is the most similar file dated before it; a file with no earlier relative starts its own root; files of one UTC day are ordered by similarity; nodes get `t`, `rank` and `time_inversion`: the file fits better on an earlier day (moving it there adds at least 0.15 to the tree's total parent similarity), its `time_move` = {before, gain}; `root` is ignored)",
            "tmove": "order=time: `a,b;c,d` places node a just before node b's day (then c before d) in this answer only, to try a `time_move`; stored dates never change. An id is a node id, a member file id or an md5. The answer echoes the pairs as `tmove` and marks a moved node `t_moved` = {before, t0 (its own date)}",
            "tsrc": "order=time: where first_seen / last_seen come from: meta (default, the file's own) or intel (also the cached MalwareBazaar / MWDB / VT / MISP cards: oldest first_seen, latest last_seen; nodes get `t_src`). Cache only, nothing is sent out",
            "tfield": "order=time: the date a node is placed by: first_seen (default), last_seen or entry_date (upload). The earliest over a node's files (latest for last_seen); undated nodes rank last",
            "columns": "files (default), twins (each node is a twin column) or children (each node is a child file cluster, opened with `col_open`); `nodes[i].members` are its files, `path` the groups it was opened out of",
            "tab": "With q, k, scope, tags, column, feat_min, feat_max, support_min, ...: the /nway row filter, flagged per row in `rows.match` (the tree always uses every row)",
        }
    )
    def get(self):
        """Lineage tree of the files: parent -> child edges with gained, lost, shared and recall_suspect counts.

        Also `rows` (every row, column-wise: n, fid, fids (left out on huge sets),
        name, mask (hex, bit i = nodes[i]), role, region, library, weight, match),
        `regions` ({id: {label, kind}}, display order) and `counts` (as /nway).
        """
        from bsimvis.app.routes.nway import get_nway_lineage

        return get_nway_lineage()


@ns_bin_sim.route("/nway/progress")
class BinSimNwayProgress(Resource):
    @ns_bin_sim.doc(params={"id": "The `progress_id` sent with a running /nway call"})
    def get(self):
        """Progress (`fraction` 0-1, `label`) of a running /nway computation; {} when none is reported."""
        from bsimvis.app.routes.nway import get_nway_progress

        return get_nway_progress()


@ns_bin_sim.route("/nway/cancel")
class BinSimNwayCancel(Resource):
    @ns_bin_sim.doc(params={"id": "The `progress_id` sent with a running /nway call"})
    def post(self):
        """Cancel a running /nway computation; it stops at its next progress step."""
        from bsimvis.app.routes.nway import cancel_nway

        return cancel_nway()


@ns_bin_sim.route("/nway/build")
class BinSimNwayBuild(Resource):
    @ns_bin_sim.doc(
        params={
            "md5s": "Same file set / scope params as /nway (cluster_uuid, collection, pool, mode, min_edge, ...)",
            "pair_k": "Build depth: one of the `depths` the 428 answer lists (fast = nway.pair_k, balanced = 64, deep = 0, every pair). It sticks to the set: later calls without pair_k read this build",
        }
    )
    def post(self):
        """Build a large set's N-way as a NWAY_BUILD job.

        A set over `nway.auto_build_max_members` files is never built by a request:
        `/nway` (and every call that reads its doc) answers 428 `needs_build` until
        this job ran. Answers `{status: ready}` when built, else the job `id` and the
        `progress_id` that `/nway/progress` and `/nway/cancel` take. The 428 answer
        lists `depths`: `{id, label, pair_k, note, pairs, total_pairs, secs}`, the
        file pairs each depth reads and its estimated build time.
        """
        from bsimvis.app.routes.nway import post_nway_build

        return post_nway_build()


@ns_bin_sim.route("/nway")
class BinSimNway(Resource):
    @ns_bin_sim.doc(
        params={
            "md5s": "Comma-separated files, each `<collection>:<md5>` or a bare md5 with `collection` (2 or more); or use cluster_uuid",
            "batch_uuid": "Upload batch whose files are added to `md5s` (with `collection`, or searched in every collection); unknown batch -> 404",
            "cluster_uuid": "Binary cluster (file node) to diff instead of `md5s`; with `collection` or `pool`, optional `axis`/`algo`",
            "columns": "auto (default), by (see col_by), files, children (cluster_uuid only: one column per child cluster + direct files) or twins (any set: files that hold a function in exactly the same shared rows share one column; tabs still count files)",
            "col_open": 'JSON list of column ids to expand: with columns=children a child cluster shows its own child clusters (recursively) and a leaf one column per file; with columns=twins a twin column shows its files; `["*"]` expands every column, `["*5"]` the first 5 levels (within the column limit). Columns come back with `path` (the groups they were expanded out of) and `expandable`',
            "twin_depth": "columns=twins: group levels above the files (default 1 = exact twins only). Above 1, twin columns nest under looser groups of files whose shared rows overlap",
            "twin_link": "columns=twins with twin_depth > 1: average Jaccard of two files' shared rows below which they are not grouped (default 0.5)",
            "col_by": "Merge files into one column per value of a key (sets columns=by): `collection`, `tag:<namespace>` (value = the tag after the namespace), or any scalar file field (`batch_uuid`, `architecture`, `executable_format`...). Files without a value go to `(none)`; a group of one file stays a file column. `col_open` expands a group to its files. `/nway/column_axes` lists the usable keys. With exactly two top-level groups the tabs work like focus (core = both, unique = one group) and `side` takes a / b",
            "col_by_multi": "col_by with several values per file (tags, lists): first (default; the file goes under its most shared value) or all (listed under each)",
            "col_pick": 'col_by: JSON list of values (`["lockbit","conti"]`) that become the columns, in that order; the other files are merged as one `other` column (or left out with col_rest=drop). With exactly two columns the tabs compare them like A / B',
            "col_rest": "col_pick: other (default, the unpicked files are one `other` column) or drop (they leave the set)",
            "col_set": "Column groups saved by POST /nway/columns (replaces md5s; sets columns=by)",
            "col_presence": "columns=by: a group holds a function when any (default 0.5 child_presence otherwise), half or all of its files do",
            "sample_above": "stored mode: files above which pairs are sampled (default nway.sample_above = 100)",
            "bridges": "stored mode, sampled sets: what links files beyond the pairs read, a subset of lane,fid,cluster or none (default nway.bridges = lane). lane matches once, then reads the best pair between lanes sharing no file (nway.lane_k per lane, default 8, for nway.lane_rounds rounds, default 3); fid matches functions under min_features sharing a FunctionID hash at 1.0; above min_features a shared hash or primary cluster is kept only when its BSim score reaches min_score",
            "pair_k": "stored mode, sets over nway.sample_above files (default 100): file pairs read per file, its k best-scored partners plus nway.pair_random random ones (default nway.pair_k = 16; 0 reads every pair)",
            "child_presence": "children columns: share of a child's files that must hold a function for it to count as present (default 0.5)",
            "collection": "Collection for bare md5s",
            "pool": "Pool ID; members must come from the pool's collections",
            "mode": "stored (default: stored pair docs) or virtual (rebuild edges as a fresh collection of these files would; always used when files span collections without a pool)",
            "algo": "virtual mode: similarity algorithm (default: the first file's collection lock)",
            "min_score": "virtual mode: function min_score (default: locked value)",
            "min_features": "virtual mode: BSim feature floor (default: locked value)",
            "min_edge": "Drop function matches below this similarity (default similarity.file_min_score)",
            "tab": "all, core (in every file), partial (in at least k files) or unique (one file)",
            "k": "Minimum files for the partial tab (default 2)",
            "focus": "Comma-separated file column ids (`<collection>:<md5>`) to compare against the rest: two columns, Focus and Rest (core = both, unique = one side); must leave a file out",
            "focus_rule": "focus: a row is in Focus when any (default) or all of the focus files hold a function; Rest uses child_presence",
            "side": "focus (or two col_by groups) only: keep rows present on the focus or rest side (a / b for the first / second group)",
            "scope": "code (default), library or all",
            "column": "Only rows that have a function in this file (`<collection>:<md5>`)",
            "q": "Search function names, addresses, tags and cluster names; also functions that reference a string containing the text (3+ characters)",
            "tags": "Comma-separated tag prefixes to keep: a row needs one of them on every tag axis named (OR inside an axis, AND across axes)",
            "facets": "1 adds `tag_facets`: {axis: [[level id, parent id, rows]]}, every tag level the filtered rows carry, busiest first; each axis is counted over the rows passing the other axes' `tags`",
            "feat_min": "Minimum row weight",
            "feat_max": "Maximum row weight",
            "support_min": "Minimum share of file pairs matched inside a row (0-1)",
            "sort_col": "span, weight, support, cohesion or name; with family also cover, leak or score",
            "calls": "1 adds `calls` to each row: `{callers, callees}`, each `{total, top: [{name, n, of, ext}]}`, the other table rows it is called by / calls (a row is one neighbor however many files hold it; ext = a call out of the binary)",
            "consts": "1 adds `consts` to each row: `{total, top: [{value, n, of}]}`, the pcode constants its functions use",
            "strings": "1 adds `strings` to each row: `{total, top: [{id, value, n, of}]}`, the strings its functions reference (n = functions of the row referencing it)",
            "family": "Comma-separated column ids (a file or a group) describing the family to single out. Rows get `stats`: cover (share of family files holding the row), leak (contrast files also holding it) and score. The response `family` lists the family, contrast and ignored file ids",
            "ignore": "With family: column ids left out of the contrast (a sibling variant you do not want counted as leak)",
            "cover_min": "With family: keep rows whose cover (0-1) is at least this",
            "leak_max": "With family: keep rows whose leak rate (share of contrast files, 0-1) is at most this",
            "sort_dir": "asc or desc",
            "order": "lineage: file or twin columns in lineage-tree DFS order (the /nway/lineage tree, most similar child first; `root` as there). Adds `column_parents` {column id: parent id or null} and `order`; group=delta then groups rows by the column they were born in (kind born). Other column modes ignore it",
            "root": "order=lineage: root file (id or md5; default the file with most functions)",
            "group": "Group the rows: prefix (first word of the function name, e.g. `attack_*`), lane (same file set) and/or tag (nest under one tag axis), comma separated, each once, up to three; each level splits every group of the previous one. Functions a level cannot place (no prefix, a prefix held by one function) go on to the next level beside its groups. Optional when group_merge is set. Rows come back in group order with a group id `g`; `groups` describes the ones on the page. sort_col orders rows inside a group",
            "group_merge": "Merge rows that are probably one function first: name, call or name,call (shared function name, shared caller row). Rows that share a file are never merged. With a group level, the merged function is what gets grouped (it sits in the lane of all its files together); merged functions show as `same` sub-groups holding their rows, and are ordered with the plain rows by sort_col as if each were one function (span: files covered, weight: heaviest row, support/cohesion: mean)",
            "group_axis": "group=tag: origin (default), severity, category, user, capa, mitre, mbc, yara, ruleset, family or vuln",
            "group_axis_b": "group=tag: a second axis crossed with group_axis",
            "group_tag_depth": "group=tag: tag levels below the namespace to nest (1-8, default 2)",
            "group_lane_fit": "group=lane: a unit whose files all lie inside a bundle and make up at least this share of the bundle's files (default 0.9) joins it, with `sub` (files missing) and `miss` set; 1 turns it off",
            "group_lane_link": "group=lane with group_lane_depth > 1: sibling lanes whose files overlap by at least this Jaccard share (0-1, default 0 = off) get a synthetic parent `mix:<files>` covering their union, with `core` (files all its lanes share) and `lanes`",
            "group_lane_depth": "group=lane: levels of nested lanes (default 1 = flat). Above 1 a lane sits under the smallest lane holding all its files, and its group counts include the sub-lanes",
            "group_lane_tier": "group=lane: share of the files (0-1, default 0 = off) a lane must cover to be Core; lanes covering half that many files or more are Common, the rest Rare. Lanes and loose rows are wrapped in `tier:` groups (kind `tier`, open by default); a sub-lane in a weaker band than its parent heads its own band with `under` (the parent's file count)",
            "group_lane_fold": "group=lane: sibling lanes holding fewer rows than this (integer, default 0 = off; needs two such lanes) are gathered in one closed `fold:` group (kind `fold`, `lanes` = how many). Lane, tier and fold groups also carry `sample` (heaviest function names) and `hint` (a shared name prefix)",
            "group_lane_min": "group=lane: units that must share a set of files before it makes a lane (default 2); the others stay plain rows",
            "group_prefix_min": "group=prefix: functions that must share a prefix before it makes a group (default 2)",
            "group_min_link": "group_merge=call: a shared caller joins two rows only when an edge between them scores at least this (default 0.3; 0 = no edge needed)",
            "group_sort": "Order of the groups, every kind side by side at one level: files (default: groups covering more files first, features then rows break ties, plain rows mixed in), lanes (groups first, widest file coverage first, plain rows after), weight (features) or rows",
            "group_open": "Default state of every group: none (default, headers only) or all. Closed groups return one `header` item and no rows, so `total`/`offset` count headers and rows together",
            "group_flip": "JSON list of group ids whose state differs from group_open",
            "limit": "Page size",
            "offset": "Pagination offset",
            "progress_id": "Client-chosen token; poll /nway/progress?id= for the base load's progress",
        }
    )
    def get(self):
        """Rows of functions shared across N files, with core/partial/unique tabs and per-tab code/library counts."""
        from bsimvis.app.routes.nway import get_nway

        return get_nway()


@ns_bin_sim.route("/list")
class BinSimList(Resource):
    @ns_bin_sim.doc(
        params={
            "collection": "Collection name (default: main)",
            "algo": "Algorithm (default: unweighted_cosine)",
            "md5": "Target binary MD5",
            "limit": "Max results",
            "offset": "Pagination offset",
            "group": (
                "Set to 'container' to fold every match that was extracted from "
                "a container into that container's row, as `children`. Ignored "
                "for pools."
            ),
        }
    )
    def get(self):
        """Lists pre-calculated similar binaries for a given binary MD5."""
        from bsimvis.app.routes.bin_sim import list_bin_sims

        return list_bin_sims()


@ns_bin_sim.route("/search")
class BinSimSearch(Resource):
    @ns_bin_sim.doc(
        params={
            "collection": {
                "description": "Collection name",
                "example": "main",
            },
            "pool": {
                "description": "Pool ID (targets a cross-collection pool)",
                "example": "test_pool",
            },
            "algo": {
                "description": "Algorithm (default: unweighted_cosine)",
                "default": "unweighted_cosine",
            },
            "q": {"description": "Keyword search (MD5, file names)", "example": "libc"},
            "md5": {"description": "Filter pairs involving this MD5 (either side)"},
            "md5_a": {"description": "Filter by exact md5_a"},
            "md5_b": {"description": "Filter by exact md5_b"},
            "file_name": {
                "description": "Filter by file name substring (either side)",
                "example": "libc",
            },
            "file_tag": {
                "description": "Filter by file tag (either side)",
                "example": "malware",
            },
            "min_score": {
                "description": "Minimum score (collection-weighted)",
                "example": 0.5,
            },
            "max_score": {"description": "Maximum score", "example": 1.0},
            "min_coverage_a": {
                "description": "Minimum coverage for binary A",
                "example": 0.5,
            },
            "max_coverage_a": {"description": "Maximum coverage for binary A"},
            "min_coverage_b": {"description": "Minimum coverage for binary B"},
            "max_coverage_b": {"description": "Maximum coverage for binary B"},
            "min_shared": {"description": "Minimum shared clusters", "example": 5},
            "max_shared": {"description": "Maximum shared clusters"},
            "dir": {
                "description": "Pairs with a file in this archive folder or below it (full path from the "
                "archive root); older data needs the archive path backfill",
                "example": "samples/lockbit5",
            },
            "path": {
                "description": "Pairs with a file whose path in the archive contains this text (`*` allowed)",
                "example": "lockbit",
            },
            "same_dir": {
                "description": "true: both files sit in one archive folder; "
                "false: both came out of an archive, in different folders",
            },
            "bin_cluster_uuid": {
                "description": (
                    "Keep pairs where either binary belongs to this binary "
                    "cluster (substring match on the uuid). Resolved through the "
                    "file-level cluster index, so it reflects the current "
                    "clustering rather than a build-time snapshot."
                )
            },
            "min_funcs": {
                "description": "Minimum function count — both sides must reach it",
                "example": 20,
            },
            "max_funcs": {
                "description": "Maximum function count — both sides must stay under it"
            },
            "containers": {
                "description": (
                    "Container membership of the pair: 'both' (both sides are "
                    "containers), 'any' (at least one), 'none' (plain files only). "
                    "Empty = no filter."
                ),
                "example": "both",
            },
            "sort_by": {
                "description": "Sort by: score (default), coverage_a, coverage_b, shared_clusters, computed_at"
            },
            "sort_order": {"description": "Sort direction: desc (default) or asc"},
            "offset": {"description": "Pagination offset", "default": 0},
            "limit": {"description": "Results per page", "default": 50},
        }
    )
    def get(self):
        """Search binary similarity pairs with rich filtering and sorting."""
        from bsimvis.app.routes.search_bin_sim import search_bin_sims

        return search_bin_sims()


@ns_bin_sim.route("/reindex")
class BinSimReindex(Resource):
    @ns_bin_sim.expect(
        api.model(
            "BinSimReindex",
            {
                "collection": fields.String(default="main"),
                "algo": fields.String(default="unweighted_cosine"),
                "pool_id": fields.String(
                    required=False, description="Reindex a pool instead of a collection"
                ),
            },
        )
    )
    def post(self):
        """Rebuilds secondary indexes for all existing binary similarity pairs (backfill).
        Pass pool_id to index a pool (enables fast pool search)."""
        from bsimvis.app.routes.bin_sim import reindex_bin_sim

        return reindex_bin_sim()


# --- Notes Routes ---


@ns_notes.route("/add")
class NoteAdd(Resource):
    @ns_notes.expect(note_add_model)
    @ns_notes.response(200, "Success", note_model)
    def post(self):
        """Adds a note to a function."""
        from bsimvis.app.routes.notes import add_note

        return add_note()


@ns_notes.route("/update")
class NoteUpdate(Resource):
    @ns_notes.expect(note_update_model)
    @ns_notes.response(200, "Success", note_model)
    def put(self):
        """Updates an existing note."""
        from bsimvis.app.routes.notes import update_note

        return update_note()


@ns_notes.route("/remove")
class NoteRemove(Resource):
    @ns_notes.expect(note_remove_model)
    @ns_notes.response(200, "Success")
    def delete(self):
        """Removes a note from a function."""
        from bsimvis.app.routes.notes import remove_note

        return remove_note()


@ns_notes.route("/list")
class NoteList(Resource):
    @ns_notes.doc(params={"collection": "Collection name", "func_id": "Function ID"})
    @ns_notes.response(200, "Success", fields.List(fields.Nested(note_model)))
    def get(self):
        """Lists all notes for a function."""
        from bsimvis.app.routes.notes import get_notes

        return get_notes()


# --- File Note Routes ---


rename_model = api.model(
    "FunctionRename",
    {
        "func_ids": fields.List(fields.String),
        "name": fields.String(description="Empty clears the name"),
        "owner": fields.String(example="user"),
        "renames": fields.List(
            fields.Raw,
            description="Batch of {func_ids, name, owner}; replaces the above",
        ),
    },
)


@ns_notes.route("/rename")
class FunctionRename(Resource):
    @ns_notes.expect(rename_model)
    def post(self):
        """Sets or clears the analyst name of functions; shown by the N-way view."""
        from bsimvis.app.routes.notes import rename_functions

        return rename_functions()


@ns_notes.route("/rename/suggest")
class FunctionRenameSuggest(Resource):
    @ns_notes.expect(
        api.model(
            "FunctionRenameSuggest",
            {"func_ids": fields.List(fields.String, required=True)},
        )
    )
    def post(self):
        """Asks the LLM for a function name. Returns it without applying it."""
        from bsimvis.app.routes.notes import suggest_function_name

        return suggest_function_name()


@ns_notes.route("/file/add")
class FileNoteAdd(Resource):
    @ns_notes.expect(file_note_add_model)
    @ns_notes.response(200, "Success", note_model)
    def post(self):
        """Adds a note to a file."""
        from bsimvis.app.routes.notes import add_file_note

        return add_file_note()


@ns_notes.route("/file/update")
class FileNoteUpdate(Resource):
    @ns_notes.expect(file_note_update_model)
    @ns_notes.response(200, "Success", note_model)
    def put(self):
        """Updates an existing file note."""
        from bsimvis.app.routes.notes import update_file_note

        return update_file_note()


@ns_notes.route("/file/remove")
class FileNoteRemove(Resource):
    @ns_notes.expect(file_note_remove_model)
    @ns_notes.response(200, "Success")
    def delete(self):
        """Removes a note from a file."""
        from bsimvis.app.routes.notes import remove_file_note

        return remove_file_note()


@ns_notes.route("/file/list")
class FileNoteList(Resource):
    @ns_notes.doc(
        params={
            "collection": "Collection name",
            "file_id": "File ID (e.g. main:file:{md5})",
        }
    )
    @ns_notes.response(200, "Success", fields.List(fields.Nested(note_model)))
    def get(self):
        """Lists all notes for a file."""
        from bsimvis.app.routes.notes import get_file_notes

        return get_file_notes()


# --- Bin_sim Pair Note Routes ---


@ns_notes.route("/bin_sim/add")
class BinSimNoteAdd(Resource):
    @ns_notes.expect(bin_sim_note_add_model)
    @ns_notes.response(200, "Success", note_model)
    def post(self):
        """Adds a note to a bin_sim pair."""
        from bsimvis.app.routes.notes import add_bin_sim_note

        return add_bin_sim_note()


@ns_notes.route("/bin_sim/update")
class BinSimNoteUpdate(Resource):
    @ns_notes.expect(bin_sim_note_update_model)
    @ns_notes.response(200, "Success", note_model)
    def put(self):
        """Updates an existing bin_sim pair note."""
        from bsimvis.app.routes.notes import update_bin_sim_note

        return update_bin_sim_note()


@ns_notes.route("/bin_sim/remove")
class BinSimNoteRemove(Resource):
    @ns_notes.expect(bin_sim_note_remove_model)
    @ns_notes.response(200, "Success")
    def delete(self):
        """Removes a note from a bin_sim pair."""
        from bsimvis.app.routes.notes import remove_bin_sim_note

        return remove_bin_sim_note()


@ns_notes.route("/bin_sim/list")
class BinSimNoteList(Resource):
    @ns_notes.doc(params={"sid": "Bin_sim pair sid"})
    @ns_notes.response(200, "Success", fields.List(fields.Nested(note_model)))
    def get(self):
        """Lists all notes for a bin_sim pair."""
        from bsimvis.app.routes.notes import get_bin_sim_notes

        return get_bin_sim_notes()


@ns_notes.route("/bin_cluster/add")
class BinClusterNoteAdd(Resource):
    @ns_notes.expect(bin_cluster_note_add_model)
    @ns_notes.response(200, "Success", note_model)
    def post(self):
        """Adds a note to a file cluster (kept across rebuilds, see uuid history)."""
        from bsimvis.app.routes.notes import add_cluster_note

        return add_cluster_note()


@ns_notes.route("/bin_cluster/update")
class BinClusterNoteUpdate(Resource):
    @ns_notes.expect(bin_cluster_note_update_model)
    @ns_notes.response(200, "Success", note_model)
    def put(self):
        """Updates a file cluster note."""
        from bsimvis.app.routes.notes import update_cluster_note

        return update_cluster_note()


@ns_notes.route("/bin_cluster/remove")
class BinClusterNoteRemove(Resource):
    @ns_notes.expect(bin_cluster_note_remove_model)
    @ns_notes.response(200, "Success")
    def delete(self):
        """Removes a file cluster note."""
        from bsimvis.app.routes.notes import remove_cluster_note

        return remove_cluster_note()


@ns_notes.route("/bin_cluster/list")
class BinClusterNoteList(Resource):
    @ns_notes.doc(params={"cluster_key": "{collection}:bin_cluster:{algo}:{uuid}"})
    @ns_notes.response(200, "Success", fields.List(fields.Nested(note_model)))
    def get(self):
        """Lists the notes of a file cluster."""
        from bsimvis.app.routes.notes import get_cluster_notes

        return get_cluster_notes()


# --- LLM Namespace ---


@ns_llm.route("/summarize")
class LLMSummarize(Resource):
    @ns_llm.expect(llm_summary_request_model)
    def post(self):
        """Generates a summary for a function using LLM."""
        from bsimvis.app.routes.llm import summarize

        return summarize()


@ns_llm.route("/chat")
class LLMChat(Resource):
    @ns_llm.expect(llm_chat_request_model)
    def post(self):
        """Continues a discussion about a function using LLM."""
        from bsimvis.app.routes.llm import chat

        return chat()


@ns_llm.route("/summarize_file")
class LLMSummarizeFile(Resource):
    @ns_llm.expect(
        api.model(
            "LLMFileSummaryRequest",
            {"file_id": fields.String(required=True, example="main:file:16c2addf...")},
        )
    )
    def post(self):
        """Streams a threat-intel summary for a binary file using all available metadata."""
        from bsimvis.app.routes.llm import summarize_file

        return summarize_file()


@ns_llm.route("/batch")
class LLMBatch(Resource):
    @ns_llm.expect(
        api.model(
            "LLMBatchRequest",
            {
                "collection": fields.String(required=True, example="main"),
                "func_ids": fields.List(
                    fields.String, description="Explicit function ids"
                ),
                "filters": fields.String(
                    description="Function-search query string, resolved server-side "
                    "(alternative to func_ids)",
                    example="file_md5=16c2addf...&min_features=10",
                ),
                "actions": fields.List(
                    fields.String, enum=["notes", "tags"], example=["notes", "tags"]
                ),
                "overwrite": fields.Boolean(default=False),
                "custom_prompt": fields.String,
                "tag_vocabulary": fields.List(fields.String),
            },
        )
    )
    def post(self):
        """Starts a background LLM enrichment job (notes and/or tags) over functions."""
        from bsimvis.app.routes.llm import batch

        return batch()


@ns_llm.route("/batch/<string:job_id>")
class LLMBatchStatus(Resource):
    def get(self, job_id):
        """Returns progress, per-function state and errors for an LLM batch job."""
        from bsimvis.app.routes.llm import batch_status

        return batch_status(job_id)


@ns_llm.route("/batch/<string:job_id>/cancel")
class LLMBatchCancel(Resource):
    def post(self, job_id):
        """Cancels an LLM batch job."""
        from bsimvis.app.routes.llm import batch_cancel

        return batch_cancel(job_id)


# --- Agentic analysis: interactive tool-using chat + context-aware batch ---


@ns_llm.route("/chat/session")
class LLMChatSession(Resource):
    @ns_llm.expect(
        api.model(
            "LLMChatSessionStart",
            {
                "collection": fields.String(required=True, example="main"),
                "pool": fields.String(description="Pool id, alternative to collection"),
                "system_prompt": fields.String(
                    description="Overrides the default analyst system prompt"
                ),
                "context": fields.String(
                    description="Appended to the system prompt, e.g. "
                    "'Analyst is currently viewing function X.' so a "
                    "panel opened on a specific function can start scoped."
                ),
            },
        )
    )
    def post(self):
        """Starts a new interactive analyst chat session with tool access to
        the collection (function lookup, call graph, similarity, tags)."""
        from bsimvis.app.routes.llm_analysis import start_chat_session

        return start_chat_session()


@ns_llm.route("/chat/session/<string:session_id>")
class LLMChatSessionGet(Resource):
    def get(self, session_id):
        """Returns the message history for a chat session."""
        from bsimvis.app.routes.llm_analysis import get_chat_session

        return get_chat_session(session_id)


@ns_llm.route("/chat/session/<string:session_id>/message")
class LLMChatMessage(Resource):
    @ns_llm.expect(
        api.model(
            "LLMChatMessage",
            {
                "message": fields.String(
                    required=True,
                    example="Does this function look like a fake installer?",
                )
            },
        )
    )
    def post(self, session_id):
        """Sends an analyst message; the model may call tools to look up
        functions/call-graph/similarity/tags before answering. Streams one
        NDJSON event per line as each tool call resolves, then a final
        "done" (or "error") event with the reply."""
        from bsimvis.app.routes.llm_analysis import chat_message

        return chat_message(session_id)


@ns_llm.route("/contextual_batch")
class LLMContextualBatch(Resource):
    @ns_llm.expect(
        api.model(
            "LLMContextualBatchRequest",
            {
                "collection": fields.String(required=True, example="main"),
                "func_ids": fields.List(
                    fields.String, description="Explicit function ids"
                ),
                "filters": fields.String(
                    description="Function-search query string (alternative to func_ids)"
                ),
                "actions": fields.List(
                    fields.String, enum=["notes", "tags"], example=["notes", "tags"]
                ),
                "overwrite": fields.Boolean(default=False),
                "custom_prompt": fields.String,
                "unit_max_size": fields.Integer(
                    default=5,
                    description="Max functions batched into one LLM call for a "
                    "call-connected, non-cyclic cluster. 1 or less disables "
                    "batching (one call per function/SCC).",
                ),
            },
        )
    )
    def post(self):
        """Starts a background context-aware LLM tagging job: partitions the
        selection by call-graph locality (bottom-up, mutually-recursive
        groups combined) instead of judging each function in isolation."""
        from bsimvis.app.routes.llm_analysis import contextual_batch

        return contextual_batch()


@ns_llm.route("/contextual_batch/<string:job_id>")
class LLMContextualBatchStatus(Resource):
    def get(self, job_id):
        """Progress, per-function state and errors for a contextual batch job."""
        from bsimvis.app.routes.llm_analysis import contextual_batch_status

        return contextual_batch_status(job_id)


@ns_llm.route("/contextual_batch/<string:job_id>/cancel")
class LLMContextualBatchCancel(Resource):
    def post(self, job_id):
        """Cancels a contextual batch job."""
        from bsimvis.app.routes.llm_analysis import contextual_batch_cancel

        return contextual_batch_cancel(job_id)


@ns_llm.route("/file_analysis")
class LLMFileAnalysis(Resource):
    @ns_llm.expect(
        api.model(
            "LLMFileAnalysisRequest",
            {
                "collection": fields.String(required=True, example="main"),
                "pool": fields.String(description="Pool id, alternative to collection"),
                "file_md5": fields.String(
                    required=False,
                    example="16c2addf...",
                    description="File to analyse; omit to analyse every file in the collection",
                ),
                "actions": fields.List(
                    fields.String, enum=["notes", "tags"], example=["notes", "tags"]
                ),
                "overwrite": fields.Boolean(
                    default=False,
                    description="Re-analyse and replace this file's existing LLM "
                    "tags/notes/report instead of skipping already-enriched functions",
                ),
                "skip_fid_tagged": fields.Boolean(
                    default=True,
                    description="Skip functions already carrying a fid: "
                    "library-attribution tag",
                ),
                "min_complexity": fields.Integer(
                    default=0,
                    description="Skip functions with fewer than this many BSim "
                    "features (0 = no floor)",
                ),
                "custom_prompt": fields.String,
            },
        )
    )
    def post(self):
        """Starts agentic LLM analysis for one file or every file in a collection."""
        from bsimvis.app.routes.llm_analysis import file_analysis

        return file_analysis()


@ns_llm.route("/file_analysis/<string:job_id>")
class LLMFileAnalysisStatus(Resource):
    def get(self, job_id):
        """Progress, per-function state and errors for a file-analysis job."""
        from bsimvis.app.routes.llm_analysis import contextual_batch_status

        return contextual_batch_status(job_id)


@ns_llm.route("/file_analysis/<string:job_id>/cancel")
class LLMFileAnalysisCancel(Resource):
    def post(self, job_id):
        """Cancels a file-analysis job."""
        from bsimvis.app.routes.llm_analysis import contextual_batch_cancel

        return contextual_batch_cancel(job_id)


@ns_llm.route("/pair_analysis")
class LLMPairAnalysis(Resource):
    @ns_llm.expect(
        api.model(
            "LLMPairAnalysisRequest",
            {
                "collection": fields.String(required=True),
                "coll_b": fields.String,
                "md5_a": fields.String(required=True),
                "md5_b": fields.String(required=True),
                "pool": fields.String(
                    description="Pool id for a cross-collection pair"
                ),
                "algo": fields.String(default="unweighted_cosine"),
                "threshold": fields.Float(
                    default=0.9,
                    description="Analyse matched functions below this similarity",
                ),
                "include_unique": fields.Boolean(default=True),
                "include_unchanged": fields.Boolean(default=False),
                "skip_fid_tagged": fields.Boolean(default=True),
                "min_complexity": fields.Integer(default=0),
                "max_functions": fields.Integer(
                    default=0,
                    description="0 (default) analyzes every diff-selected candidate. "
                    "Set a positive number for a fast, complexity-ranked triage subset.",
                ),
                "actions": fields.List(
                    fields.String, enum=["notes", "tags"], example=["notes", "tags"]
                ),
                "overwrite": fields.Boolean(default=False),
                "custom_prompt": fields.String,
            },
        )
    )
    def post(self):
        """Analyse differences, similarities and malicious functions in one pair."""
        from bsimvis.app.routes.llm_analysis import pair_analysis

        return pair_analysis()


# --- Pool Namespace ---

pool_func_sim_params_model = api.model(
    "PoolFuncSimParams",
    {
        "algo": fields.String(default="unweighted_cosine"),
        "top_k": fields.Integer(default=1000),
        "min_score": fields.Float(default=0.3),
        "min_features": fields.Integer(default=0),
    },
)


pool_func_cluster_params_model = api.model(
    "PoolFuncClusterParams",
    {
        "cluster_algo": fields.String(default="hierarchical_uf"),
        "min_cluster_size": fields.Integer(default=2),
        "min_samples": fields.Integer(default=1),
        "min_sim": fields.Float(default=0.0),
        "min_features": fields.Integer(default=0),
    },
)

pool_file_sim_params_model = api.model(
    "PoolFileSimParams",
    {
        "enabled": fields.Boolean(default=True),
        "top_k": fields.Integer(default=1000),
        "min_score": fields.Float(default=0.0),
        "min_cohesion": fields.Float(default=0.5),
        "discovery": fields.Boolean(default=False),
        "discovery_min_score": fields.Float(default=0.5),
        "discovery_max_df": fields.Float(default=1.0),
    },
)

pool_file_cluster_params_model = api.model(
    "PoolFileClusterParams",
    {
        "cluster_algo": fields.String(default="hierarchical_snn"),
        "min_cluster_size": fields.Integer(default=2),
        "min_samples": fields.Integer(default=1),
        "min_sim": fields.Float(default=0.0),
        "epsilon": fields.Float(default=0.1),
        "selection_method": fields.String(default="eom"),
    },
)

pool_config_model = api.model(
    "PoolConfig",
    {
        "only_cross_collection": fields.Boolean(default=False),
        "func_sim_params": fields.Nested(pool_func_sim_params_model),
        "func_cluster_params": fields.Nested(pool_func_cluster_params_model),
        "file_sim_params": fields.Nested(pool_file_sim_params_model),
        "file_cluster_params": fields.Nested(pool_file_cluster_params_model),
    },
)

pool_create_model = api.model(
    "PoolCreate",
    {
        "pool_id": fields.String(required=False, example="my_pool"),
        "name": fields.String(required=True, example="My Cross-Collection Pool"),
        "collections": fields.List(
            fields.String, required=True, example=["main", "bench"]
        ),
        "config": fields.Nested(pool_config_model),
    },
)


@ns_pool.route("")
class PoolList(Resource):
    @ns_pool.doc(
        params={
            "collection": "Filter pools by collection membership",
            "q": {
                "description": "Keyword search across pool name / id / member collections / sync status",
                "example": "mirai",
            },
            "name": {"description": "Substring filter on pool name"},
            "sync_status": {
                "description": "Exact sync status: current | outdated | created"
            },
            "sort_by": {
                "description": "name | id | created_at | last_built_at | sync_status | count fields",
                "example": "created_at",
            },
            "sort_order": {"description": "asc | desc", "example": "desc"},
            "offset": {"description": "Pagination offset", "default": 0},
            "limit": {"description": "Max results", "default": 100},
            "refresh_sync": {
                "description": "Recompute live sync status per pool (slower). 1 to enable.",
            },
            "min_created_at": {"description": "Min created-at (Unix ms)"},
            "max_created_at": {"description": "Max created-at (Unix ms)"},
            "min_last_built_at": {"description": "Min last-built (Unix ms)"},
            "max_last_built_at": {"description": "Max last-built (Unix ms)"},
        }
    )
    def get(self):
        """Lists and searches defined pools with keyword filtering and sorting."""
        from bsimvis.app.routes.pools import list_pools

        return list_pools()

    @ns_pool.expect(pool_create_model)
    def post(self):
        """Creates a new pool definition."""
        from bsimvis.app.routes.pools import create_pool

        return create_pool()


@ns_pool.route("/<string:pool_id>")
class PoolDetail(Resource):
    @ns_pool.doc(params={"pool_id": "Pool ID"})
    def get(self, pool_id):
        """Returns details for a specific pool."""
        from bsimvis.app.routes.pools import get_pool

        return get_pool(pool_id)

    def delete(self, pool_id):
        """Deletes a pool and all its data."""
        from bsimvis.app.routes.pools import delete_pool

        return delete_pool(pool_id)

    @ns_pool.expect(
        api.model(
            "PoolUpdate",
            {
                "name": fields.String(required=False, example="New Name"),
                "config": fields.Nested(pool_config_model),
            },
        )
    )
    def put(self, pool_id):
        """Updates pool name and/or parameters."""
        from bsimvis.app.routes.pools import edit_pool

        return edit_pool(pool_id)


@ns_pool.route("/<string:pool_id>/collections")
class PoolCollectionAdd(Resource):
    @ns_pool.expect(
        api.model("PoolCollectionAdd", {"collection": fields.String(required=True)})
    )
    def post(self, pool_id):
        from bsimvis.app.routes.pools import add_pool_collection

        return add_pool_collection(pool_id)


@ns_pool.route("/<string:pool_id>/collections/<string:collection>")
class PoolCollectionRemove(Resource):
    def delete(self, pool_id, collection):
        from bsimvis.app.routes.pools import remove_pool_collection

        return remove_pool_collection(pool_id, collection)


@ns_pool.route("/<string:pool_id>/maintenance")
class PoolMaintenance(Resource):
    def post(self, pool_id):
        from bsimvis.app.routes.pools import pool_maintenance

        return pool_maintenance(pool_id)


@ns_pool.route("/<string:pool_id>/build")
class PoolBuild(Resource):
    def post(self, pool_id):
        """Enqueues a job to build/rebuild similarities for a pool."""
        from bsimvis.app.routes.pools import build_pool

        return build_pool(pool_id)


@ns_pool.route("/<string:pool_id>/cluster")
class PoolCluster(Resource):
    def post(self, pool_id):
        """Enqueues a job to run clustering for a pool."""
        from bsimvis.app.routes.pools import cluster_pool

        return cluster_pool(pool_id)


@ns_pool.route("/<string:pool_id>/sync_check")
class PoolSyncCheck(Resource):
    def get(self, pool_id):
        """Checks if the pool is outdated compared to source collections."""
        from bsimvis.app.routes.pools import sync_check

        return sync_check(pool_id)


@ns_pool.route("/<string:pool_id>/rebuild")
class PoolRebuild(Resource):
    def post(self, pool_id):
        """Wipes all pool data and enqueues jobs to rebuild similarities and clusters."""
        from bsimvis.app.routes.pools import rebuild_pool

        return rebuild_pool(pool_id)


# --- Searches Namespace ---

search_scope_model = api.model(
    "SearchScope",
    {
        "type": fields.String(
            required=True,
            enum=["collection", "file", "filter", "pair"],
            description="collection: every function in the collection. file: "
            "one file (needs md5). filter: an arbitrary function-search "
            "filter string (needs filters). pair: a bin_sim pair's diff "
            "(needs md5_a/md5_b).",
        ),
        "md5": fields.String(description="scope.type=file"),
        "filters": fields.String(
            description="scope.type=filter -- same query-string syntax as /api/function/search"
        ),
        "md5_a": fields.String(description="scope.type=pair"),
        "md5_b": fields.String(description="scope.type=pair"),
        "coll_b": fields.String(description="scope.type=pair, defaults to collection"),
        "pool_id": fields.String(description="scope.type=pair"),
        "algo": fields.String(
            default="unweighted_cosine", description="scope.type=pair"
        ),
        "state": fields.String(
            enum=["all", "matched", "unique", "changed"],
            description="scope.type=pair function state. When set, overrides "
            "include_unique/include_unchanged; defaults to all.",
        ),
        "threshold": fields.Float(default=0.9, description="scope.type=pair"),
        "include_unique": fields.Boolean(default=True, description="scope.type=pair"),
        "include_unchanged": fields.Boolean(
            default=True,
            description="scope.type=pair -- defaults to True here (unlike deep "
            "pair analysis) since fast triage is cheap and should not silently "
            "skip matched functions.",
        ),
        "skip_fid_tagged": fields.Boolean(default=True, description="scope.type=pair"),
        "min_complexity": fields.Integer(default=0, description="scope.type=pair"),
        "max_functions": fields.Integer(
            default=0, description="scope.type=pair, 0 = unlimited"
        ),
    },
)

search_create_model = api.model(
    "SearchCreate",
    {
        "collection": fields.String(required=True, example="main"),
        "pool": fields.String(required=False, description="Alternative to collection"),
        "query": fields.String(
            required=True,
            example="the function that decrypts the embedded configuration",
            description="Free-text description of what the analyst is looking for.",
        ),
        "name": fields.String(required=False, description="Defaults to the query text"),
        "scope": fields.Nested(search_scope_model, required=True),
    },
)

search_tag_model = api.model(
    "SearchApplyTag",
    {
        "func_ids": fields.List(fields.String, required=True),
        "tag": fields.String(required=True, example="category:persistence:file"),
    },
)

search_analyze_model = api.model(
    "SearchAnalyzeSelection",
    {
        "func_ids": fields.List(fields.String, required=True),
        "actions": fields.List(
            fields.String, enum=["notes", "tags"], example=["notes", "tags"]
        ),
        "overwrite": fields.Boolean(default=False),
        "custom_prompt": fields.String(
            description="Defaults to the search's own query when omitted"
        ),
    },
)


@ns_searches.route("")
class SearchList(Resource):
    @ns_searches.doc(
        params={
            "offset": {"description": "Pagination offset", "default": 0},
            "limit": {"description": "Max results", "default": 50},
            "collection": {"description": "Only searches of this collection"},
            "pool": {"description": "Only searches of this pool"},
        }
    )
    def get(self):
        """Lists past searches, most recent first."""
        from bsimvis.app.routes.searches import list_searches

        return list_searches()

    @ns_searches.expect(search_create_model)
    def post(self):
        """Resolves the given scope to a function set and starts a fast
        relevance-triage classification job over it."""
        from bsimvis.app.routes.searches import create_search

        return create_search()


@ns_searches.route("/<string:search_id>")
class SearchDetail(Resource):
    @ns_searches.doc(params={"search_id": "Search ID"})
    def get(self, search_id):
        """Returns a search's metadata, merging live job status while running."""
        from bsimvis.app.routes.searches import get_search

        return get_search(search_id)

    def delete(self, search_id):
        """Deletes a search (cancelling its job first if still running)."""
        from bsimvis.app.routes.searches import delete_search

        return delete_search(search_id)


@ns_searches.route("/<string:search_id>/results")
class SearchResults(Resource):
    @ns_searches.doc(
        params={
            "search_id": "Search ID",
            "offset": {"description": "Pagination offset", "default": 0},
            "limit": {"description": "Max results", "default": 100},
            "verdict": {
                "description": "Filter to one or more verdicts (repeatable): yes | maybe | no"
            },
        }
    )
    def get(self, search_id):
        """Ranked results (yes before maybe before no)."""
        from bsimvis.app.routes.searches import get_search_results

        return get_search_results(search_id)


@ns_searches.route("/<string:search_id>/apply_tag")
class SearchApplyTag(Resource):
    @ns_searches.expect(search_tag_model)
    def post(self, search_id):
        """Directly tags the given functions -- synchronous, no job."""
        from bsimvis.app.routes.searches import apply_tag

        return apply_tag(search_id)


@ns_searches.route("/<string:search_id>/analyze")
class SearchAnalyzeSelection(Resource):
    @ns_searches.expect(search_analyze_model)
    def post(self, search_id):
        """Hands the given functions off to the existing deep-analysis
        pipeline (notes/tags/severity) as a normal LLM_CONTEXTUAL_BATCH job."""
        from bsimvis.app.routes.searches import analyze_selection

        return analyze_selection(search_id)


# --- Maintenance Namespace ---
@ns_maintenance.route("/remove")
class MaintenanceRemove(Resource):
    @ns_maintenance.expect(
        api.model(
            "MaintenanceRemove",
            {
                "collection": fields.String(required=True),
                "md5s": fields.List(fields.String, required=False),
                "batch_uuid": fields.String(required=False),
            },
        )
    )
    def post(self):
        """Queues removal of files selected by md5s or batch_uuid."""
        from bsimvis.app.routes.maintenance import remove

        return remove()


@ns_maintenance.route("")
class Maintenance(Resource):
    def post(self):
        """Queues clear, build, or rebuild work for selected generated data."""
        from bsimvis.app.routes.maintenance import maintenance

        return maintenance()


# --- Scan Namespace ---
@ns_scan.route("")
class ScanStart(Resource):
    @ns_scan.doc(
        params={
            "collection": "Collection to scan against (repeatable)",
            "pool": "Pool to scan against, expanded to its member collections (repeatable)",
            "all": "Set to true to scan against every collection",
            "file_name": "Original name of the file (raw body posts only)",
            "algo": _BUILD_ALGO_DESC,
            "min_score": "Minimum similarity score (default: the collection's locked value)",
            "min_features": "Minimum feature count (default: the collection's locked value)",
            "top_k": "Top K matches per function",
            "top_files": "How many candidate files get the exact file score (default: scan.top_files)",
            "profile": "Ghidra analysis profile: fast or full (default: fast)",
            "min_func_len": "Minimum function length (default: 10)",
            "processor": "Force a specific Ghidra Language ID (e.g., 'x86:LE:64:default')",
            "cspec": "Force a specific Ghidra Compiler Spec ID (e.g., 'gcc')",
            "enable": "Analysis module to enable on top of scan.modules (repeatable)",
            "disable": "Analysis module to disable (repeatable)",
            "unpack": "Set to false to scan the posted bytes as they are (default: true)",
            "archive_password": "Password for an encrypted archive",
        }
    )
    def post(self):
        """Scans one or more binaries against existing collections without ingesting them.

        The file gets the same Ghidra analysis an upload gets, but nothing is
        written to Kvrocks: the analysis is cached in Redis under a TTL and the
        match is computed by reading the target collections' indexes. Returns a
        scan_id to poll.

        Post the bytes as the raw body for one file, or as multipart/form-data
        parts for several -- each part becomes its own scan and the answer is a
        `scans` list, one entry per posted file (errors included, per file).

        An archive or packed file is unpacked the way an upload is: one scan per
        code file inside it, plus a container scan that rolls their scores up.
        Commit the children, not the container -- it was never analysed itself.
        """
        from bsimvis.app.routes.scan import start_scan

        return start_scan()

    @ns_scan.doc(
        params={"limit": "How many recent scans to return (default: 20, max: 1000)"}
    )
    def get(self):
        """Lists the most recent scans, newest first, as summary rows."""
        from bsimvis.app.routes.scan import list_scans

        return list_scans()


@ns_scan.route("/defaults")
class ScanDefaults(Resource):
    def get(self):
        """Reports the configured scan defaults."""
        from bsimvis.app.routes.scan import scan_defaults

        return scan_defaults()


@ns_scan.route("/<string:scan_id>")
class ScanResult(Resource):
    def get(self, scan_id):
        """Status and per-scope summary: matched files with their canonical
        BSimVis score, and candidate clusters ranked by harmonic mean of
        scan-to-cluster affinity and stored cluster cohesion."""
        from bsimvis.app.routes.scan import get_scan

        return get_scan(scan_id)

    def delete(self, scan_id):
        """Drops the scan's cache before its TTL expires."""
        from bsimvis.app.routes.scan import delete_scan

        return delete_scan(scan_id)


@ns_scan.route("/<string:scan_id>/commit")
class ScanCommit(Resource):
    @ns_scan.doc(
        params={
            "collection": "Collection to ingest the scanned file into (required)",
            "batch_name": "Batch name for the promoted file (default: 'scan {id}')",
            "skip_sim": "Set to true to index without building similarities",
            "topup": "Re-run Ghidra for the tagging modules the scan skipped (default: true)",
        }
    )
    def post(self, scan_id):
        """Ingests a cached scan into a collection without re-running Ghidra.

        The cached chunks are copied into Kvrocks and handed to the same
        indexing pipeline an upload builds, so the analysis is never repeated.
        When the scan ran lean, a `skip_sim` GHIDRA_ANALYZE is queued behind it
        to fill in the tagging modules it skipped.
        """
        from bsimvis.app.routes.scan import commit_scan

        return commit_scan(scan_id)


@ns_scan.route("/<string:scan_id>/strings")
class ScanStrings(Resource):
    @ns_scan.doc(
        params={
            "q": "Substring of the string value (`*` = glob)",
            "encoding": "ascii | utf-8 | utf-16 | utf-32",
            "section": "Memory block name, e.g. .rodata",
            "tag": "Substring of an analyzer tag",
            "kind": "Comma list of kinds, any match: ip, url, path, domain, exploit, dropper, registry, cmd, ua, or none. A command holding an address is both its shape and ip",
            "yara": "true keeps only strings a YARA rule matched",
            "sort_by": "addr | length | value | refs | encoding | section",
            "sort_order": "asc or desc (default: asc)",
            "offset": "Row offset (default: 0)",
            "limit": "Rows per page, max 5000 (default: 100)",
        }
    )
    def get(self, scan_id):
        """The scanned file's strings (cached; nothing is written to Kvrocks)."""
        from bsimvis.app.routes.scan import get_scan_strings

        return get_scan_strings(scan_id)


@ns_scan.route("/<string:scan_id>/diff")
class ScanDiff(Resource):
    @ns_scan.doc(
        params={
            "collection": "Collection the matched file belongs to (required)",
            "md5": "md5 of the matched file (required)",
            "table": "matched | unique_to_a | unique_to_b | all (default: matched)",
            "offset": "Row offset (default: 0)",
            "limit": "Rows per page, max 500 (default: 50)",
            "sort_col": "Row field to sort on",
            "sort_dir": "asc or desc (default: desc)",
        }
    )
    def get(self, scan_id):
        """One page of the function-level rows behind a scored pair."""
        from bsimvis.app.routes.scan import get_scan_diff

        return get_scan_diff(scan_id)


# --- Strings ---

_STRINGS_SCOPE = {
    "collection": "Collection name",
    "pool": "Pool id (instead of collection): reads every member collection",
}


@ns_strings.route("/file")
class StringsFile(Resource):
    @ns_strings.doc(
        params={
            **_STRINGS_SCOPE,
            "md5": "File md5 (required)",
            "q": "Substring of the string value (`*` = glob)",
            "encoding": "ascii | utf-8 | utf-16 | utf-32",
            "section": "Memory block name, e.g. .rodata",
            "tag": "Substring of an analyzer or user tag",
            "yara": "true keeps only strings a YARA rule matched",
            "referenced": "true keeps only strings a function references",
            "min_length": "Minimum string length",
            "sort_by": "addr | length | value | refs | encoding | section",
            "sort_order": "asc or desc (default: asc)",
            "offset": "Row offset (default: 0)",
            "limit": "Rows per page, max 5000 (default: 100)",
        }
    )
    def get(self):
        """A file's string table, filtered, sorted and paged server-side.

        Each row: id, value, encoding, addr, section, length, tags (analyzer),
        user_tags, rules (YARA rule ids, described in the response `rules`
        table) and funcs (entry addresses of referencing functions)."""
        from bsimvis.app.routes.strings import get_file_strings

        return get_file_strings()


@ns_strings.route("/function")
class StringsFunction(Resource):
    @ns_strings.doc(
        params={
            **_STRINGS_SCOPE,
            "md5": "File md5 (required)",
            "addr": "Function entry address (required)",
        }
    )
    def get(self):
        """Strings one function references."""
        from bsimvis.app.routes.strings import get_function_strings

        return get_function_strings()


@ns_strings.route("/functions")
class StringsFunctions(Resource):
    @ns_strings.doc(
        params={
            **_STRINGS_SCOPE,
            "value": "String value (or use id)",
            "id": "String id from a strings row",
            "offset": "Row offset (default: 0)",
            "limit": "Rows per page, max 1000 (default: 100)",
        }
    )
    def get(self):
        """Pivot: functions (and files) sharing a string, across a collection
        or pool. Full-text search over function strings is the function search
        with `strings=<text>`."""
        from bsimvis.app.routes.strings import get_string_functions

        return get_string_functions()


@ns_strings.route("/search")
class StringsSearch(Resource):
    @ns_strings.doc(
        params={
            **_STRINGS_SCOPE,
            "q": "Substring of the value (`*` = glob)",
            "encoding": "ascii | utf-8 | utf-16 | utf-32",
            "section": "Memory block name, e.g. .rodata",
            "tag": "Substring of an analyzer tag",
            "kind": "Comma list of kinds, any match: ip, url, path, domain, exploit, dropper, registry, cmd, ua, or none. A command holding an address is both its shape and ip",
            "yara": "true keeps only strings a YARA rule matched",
            "referenced": "true/false: referenced by some function",
            "min_length": "Minimum string length",
            "sort_by": "files | functions | length | value | encoding (default: files)",
            "sort_order": "asc or desc (default: desc)",
            "offset": "Row offset (default: 0)",
            "limit": "Rows per page, max 5000 (default: 100)",
        }
    )
    def get(self):
        """Distinct strings across a collection or pool, aggregated.

        Rows: id, value, length, encodings, sections, tags, rules, files,
        functions. Paged, filtered and sorted server-side."""
        from bsimvis.app.routes.strings import search_strings

        return search_strings()


_CLUSTER_STRINGS = {
    "collection": "Collection (default: main)",
    "kind": "file (a binary cluster) or func (a function cluster); default: file",
    "cluster_id": "Cluster id (required)",
    "algo": "Similarity algo (default: the collection's)",
    "axis": "File clusters: score axis (overall | code | library | content; default overall)",
}


@ns_strings.route("/kind/backfill")
class StringsKindBackfill(Resource):
    @ns_strings.expect(backfill_import_tags_model)
    def post(self):
        """Classifies the strings stored before kinds existed and fills the kind
        index (`string_kind` on function and file search). Chunked job."""
        from bsimvis.app.routes.strings import backfill_string_kinds

        return backfill_string_kinds()


@ns_strings.route("/cluster")
class StringsCluster(Resource):
    @ns_strings.doc(
        params={
            **_CLUSTER_STRINGS,
            "q": "Substring of the value (`*` = glob)",
            "string_kind": "Comma list of exploit, dropper, url, ip, domain, registry, cmd, ua, path, rule, or `notable` (any classified string)",
            "band": "common (every member) | partial | unique (one member)",
            "min_held": "Keep strings held by at least this many members",
            "max_held": "Keep strings held by at most this many members (0 = no cap)",
            "a": "Member id (md5 or function id): diff side A",
            "b": "Member id: diff side B. With a and b every row gets `in` = a | b | both",
            "side": "With a and b: keep only rows `in` this side (a | b | both)",
            "since": "ms epoch: keep strings first seen on or after it",
            "sort_by": "held | length | value | kind | first (default: held)",
            "sort_order": "asc or desc (default: desc)",
            "offset": "Row offset (default: 0)",
            "limit": "Rows per page, max 1000 (default: 100)",
            "with_members": "1 adds `members`: every member with its file / function name (for the A / B pickers)",
        }
    )
    @ns_strings.response(428, "Cluster over strings.cluster_max_members")
    def get(self):
        """Distinct strings held by a cluster's members, with how many hold each.

        Rows carry `kind` (the file Overview classifier), `held` of `of`, `band`,
        `first` (earliest holder date), `funcs` / `files` (referencing the string inside
        the cluster) and `funcs_total` / `files_total` (in the whole collection).
        `string_id` on the function and file search lists exactly those rows. Also
        per-kind and per-band counts and the notable strings. Counted from the per-file tables and cached; nothing
        is stored per cluster."""
        from bsimvis.app.routes.strings import get_cluster_strings

        return get_cluster_strings()


@ns_nway.route("/function/meta")
class NwayFunctionMeta(Resource):
    @ns_nway.doc(
        params={
            "ref": "cluster:<collection>:<id|uuid>, pool:<id>:<cluster>, or nway:<doc>:<row>",
            "fids": "Comma-separated function ids (ad-hoc set, or the row of an nway ref)",
            "set": "Short id from POST /nway/function/set, for lists too long for a URL",
            "sample": "Functions the comparison tabs take when the set is over the nway cap",
        }
    )
    def get(self):
        """Name, prototype, counts, cohesion and links of a function set (the hero)."""
        from bsimvis.app.routes.nway import get_function_meta

        return get_function_meta()


@ns_bin_sim.route("/nway/column_axes")
class BinSimNwayColumnAxes(Resource):
    @ns_bin_sim.doc(
        params={
            "md5s": "Files, as for /nway",
            "collection": "Collection for bare md5s",
        }
    )
    def get(self):
        """Keys `col_by` can merge these files on, each with its distinct value count and top values."""
        from bsimvis.app.routes.nway import get_column_axes

        return get_column_axes()

    @ns_bin_sim.doc(
        description="Same as GET, with the files as a JSON body `{md5s: [...]}` for sets too long for a URL."
    )
    def post(self):
        """Keys `col_by` can merge these files on (files in the JSON body)."""
        from bsimvis.app.routes.nway import get_column_axes

        return get_column_axes()


@ns_bin_sim.route("/nway/columns")
class BinSimNwayColumns(Resource):
    @ns_bin_sim.expect(
        api.model(
            "NwayColumnSet",
            {
                "collection": fields.String,
                "pool": fields.String,
                "preview": fields.Boolean(
                    description="Only count: save nothing, allow 1 group and empty groups"
                ),
                "within": fields.List(
                    fields.String,
                    description="File ids `<collection>:<md5>`; keep only matches inside this set",
                ),
                "groups": fields.List(
                    fields.Raw,
                    required=True,
                    description="2 to 8 of {label, queries: [...]} (or one `query`); each query = /files/search parameters; a group is the union of its queries",
                ),
            },
        )
    )
    def post(self):
        """Resolve file queries into compared column groups (an hour in Redis); returns `id` for /nway `col_set`, with the file count of each group and how many files match several."""
        from bsimvis.app.routes.nway import post_column_set

        return post_column_set()


@ns_bin_sim.route("/nway/values")
class BinSimNwayValues(Resource):
    @ns_bin_sim.doc(
        params={
            "collection": "Collection",
            "field": "tag, file_name, batch_uuid, language_id or filetype",
            "q": "Substring to match",
            "limit": "Max values (default 12, cap 50)",
        }
    )
    def get(self):
        """Values of one file field with their file counts, for Compare filter autocomplete."""
        from bsimvis.app.routes.nway import get_filter_values

        return get_filter_values()


@ns_nway.route("/function/set")
class NwayFunctionSet(Resource):
    @ns_nway.expect(
        api.model(
            "NwayFunctionSet", {"fids": fields.List(fields.String, required=True)}
        )
    )
    def post(self):
        """Keep a long function list in Redis for a day; returns the short id (`fx_set`)."""
        from bsimvis.app.routes.nway import post_function_set

        return post_function_set()


_YARA_SETS = (
    "`collection` or `pool`, `rule` (YARA source), and `targets` / `negatives`: lists "
    'of `{label, queries: [search_files params] | files: ["coll:md5"] | rest: true}`. '
    'Optional `pins: {"coll:md5": "target" | "negative" | "drop"}` moves single files '
    "between the sets, or out of them."
)


def _yara(name, *a):
    import importlib

    return getattr(importlib.import_module("bsimvis.app.routes.yara_edit"), name)(*a)


@ns_yara.route("/validate")
class YaraValidate(Resource):
    def post(self):
        """Compile a rule: errors mapped to lines. Body: `{rule}`."""
        return _yara("post_validate")


@ns_yara.route("/test")
class YaraTest(Resource):
    @ns_yara.doc(
        description="Scans the targets and a capped sample of the negatives. Body: "
        + _YARA_SETS
    )
    def post(self):
        """Precision / recall, per-group and per-string hits, hit landing."""
        return _yara("post_test")


@ns_yara.route("/seed/function")
class YaraSeedFunction(Resource):
    @ns_yara.doc(
        params={
            "collection": "Origin collection",
            "md5": "File md5",
            "addr": "Function entry (hex)",
        }
    )
    def get(self):
        """A function's raw bytes as a YARA hex string."""
        return _yara("get_seed_function")


@ns_yara.route("/suggest")
class YaraSuggest(Resource):
    @ns_yara.doc(
        description="Body: `targets`, `negatives`, `min_frac` (default 0.8), scope as /test."
    )
    def post(self):
        """Strings most target files hold and the negatives do not."""
        return _yara("post_suggest")


@ns_yara.route("/suggest/functions")
class YaraSuggestFunctions(Resource):
    @ns_yara.doc(
        description="Body: `nway` (the N-way table's query, with `family`), `targets`, "
        "`negatives`, scope as /test."
    )
    def post(self):
        """Hex strings of the functions that single out an N-way family."""
        return _yara("post_suggest_functions")


@ns_yara.route("/external-checks")
class YaraExternalChecks(Resource):
    @ns_yara.doc(
        description="Body: `{format, text}`, the contract of the rulezet-editor "
        "Checks panel. `results.yarax`: diagnostics with line/column and a formatted "
        "`fixed_text`. A tool that is not installed answers `available: false`."
    )
    def post(self):
        """Advice from external YARA tools (YARA-X)."""
        return _yara("post_external_checks")


@ns_yara.route("/lint")
class YaraLint(Resource):
    def post(self):
        """Missing meta, no ELF check, weak strings. Body: `{rule}`."""
        return _yara("post_lint")


@ns_yara.route("/hitmap")
class YaraHitmap(Resource):
    @ns_yara.doc(
        description="Body: `rule`, `cap` (files per set, default 60), `min_cohesion`, "
        "scope as /test. Maps each hit to its function and the function's clusters."
    )
    def post(self):
        """Function clusters a rule's hits land in, with files and groups per cluster."""
        return _yara("post_hitmap")


@ns_yara.route("/scope")
class YaraScope(Resource):
    @ns_yara.doc(
        description="Body: `rule`, `axis` (code, default; or overall, library, content), `min_purity` (default 0.8), `min_cohesion`, scope as "
        "/test. Binary clusters holding target files, with purity against the whole "
        "negative sets and the rule's hit/missed/false counts inside; `scope` covers "
        "all targets, `focus` the ones the rule misses."
    )
    def post(self):
        """File clusters worth focusing on to raise recall."""
        return _yara("post_scope")


@ns_yara.route("/seed/cluster")
class YaraSeedCluster(Resource):
    @ns_yara.doc(
        description="Body: `collection` + `cluster_id`, or `fids` (e.g. an N-way row), "
        "optional `per_arch` (default 16). Per language: the stable byte window of the "
        "members (differing bytes `??`) and the share of sampled files that hold it."
    )
    def post(self):
        """Hex seeds aligned across the members of a function cluster."""
        return _yara("post_seed_cluster")


@ns_yara.route("/draft")
class YaraDraft(Resource):
    def post(self):
        """LLM draft rule from the suggested strings. Body as /suggest plus `name`."""
        return _yara("post_draft")


@ns_yara.route("/rules")
class YaraRules(Resource):
    def get(self):
        """Saved rules, newest first."""
        return _yara("list_rules")

    @ns_yara.doc(
        description="Body: `rule`, optional `uuid` (new version of it), `scope`, `note`."
    )
    def post(self):
        """Saves the rule as the next version of its uuid."""
        return _yara("save_rule")


@ns_yara.route("/rules/<string:rule_uuid>")
class YaraRuleOne(Resource):
    @ns_yara.doc(params={"version": "Version number (default: latest)"})
    def get(self, rule_uuid):
        """One saved rule and its version list."""
        return _yara("get_rule", rule_uuid)

    def delete(self, rule_uuid):
        """Deletes a rule and all its versions."""
        return _yara("delete_rule", rule_uuid)


@ns_yara.route("/rules/<string:rule_uuid>/export")
class YaraRuleExport(Resource):
    def get(self, rule_uuid):
        """The rule as a `.yar` body with its uuid and version in a header comment."""
        return _yara("export_rule", rule_uuid)

    def post(self, rule_uuid):
        """Writes the rule to data/yara_rules/custom/ for a human to commit."""
        return _yara("export_to_vendored", rule_uuid)


@ns_yara.route("/sweep")
class YaraSweep(Resource):
    @ns_yara.doc(
        description="Body: `rule` and scope / `targets` as /test. Reads every file, writes nothing to Kvrocks."
    )
    def post(self):
        """Full sweep job: exact precision / recall."""
        return _yara("post_sweep")


@ns_yara.route("/apply")
class YaraApply(Resource):
    @ns_yara.doc(
        description="Body: `uuid` of a saved rule, `rule`, `collection` or `pool`. Writes `yara:custom:<rule>` file tags."
    )
    def post(self):
        """Apply job: tag matching files, clear this rule's stale tags."""
        return _yara("post_apply")


@ns_yara.route("/run/<string:run_id>")
class YaraRun(Resource):
    def get(self, run_id):
        """Progress and exact metrics of a sweep / apply."""
        return _yara("get_run", run_id)
