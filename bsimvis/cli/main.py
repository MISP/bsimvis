import argparse
import sys
import logging
import time
import tomllib
import os
from dotenv import load_dotenv
from bsimvis.similarity import registry
from bsimvis.cli import (
    bsimvis_index,
    bsimvis_sim,
    bsimvis_upload,
    bsimvis_features,
    bsimvis_job,
    bsimvis_worker,
    bsimvis_cluster,
    bsimvis_binsim,
    bsimvis_collection,
    bsimvis_metadata,
    bsimvis_rulezet,
    bsimvis_scan,
    bsimvis_transfer,
    bsimvis_fetch,
    bsimvis_user,
)


def main():
    # Load environment variables from .env if present
    load_dotenv()

    from importlib.metadata import version, PackageNotFoundError

    try:
        pkg_version = version("bsimvis")
    except PackageNotFoundError:
        pkg_version = "unknown"

    parser = argparse.ArgumentParser(prog="bsimvis", description="Unified BSimVis CLI")
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {pkg_version}",
    )
    parser.add_argument(
        "-H",
        "--host",
        default=None,
        help="API host:port (default: localhost:5000, or from .env, or from bsimvis_config.toml)",
    )

    subparsers = parser.add_subparsers(dest="subcommand", required=True)

    # --- FEATURES (formerly Index) ---
    features_parser = subparsers.add_parser(
        "features", help="BSim Feature management (Indexing)"
    )
    features_actions = features_parser.add_subparsers(dest="action", required=True)

    # features status
    feat_status = features_actions.add_parser(
        "status", help="Quick features indexing check"
    )
    feat_status.add_argument(
        "-c", "--collection", required=True, help="Collection name"
    )
    feat_status.add_argument("--batch", help="Filter by batch UUID")
    feat_status.add_argument("--md5", help="Filter by binary MD5")

    # features list
    feat_list = features_actions.add_parser("list", help="Show batch table and ratios")
    feat_list.add_argument("-c", "--collection", required=True, help="Collection name")
    feat_list.add_argument("--batch", help="Filter by batch UUID")
    feat_list.add_argument(
        "--md5", action="store_true", help="List status by file (MD5)"
    )

    # features build
    feat_build = features_actions.add_parser("build", help="Index missing functions")
    feat_build.add_argument("-c", "--collection", required=True, help="Collection name")
    feat_build.add_argument("--batch", help="Index a specific batch UUID")
    feat_build.add_argument(
        "--all", action="store_true", help="Clear and rebuild everything"
    )
    feat_build.add_argument(
        "--sync", action="store_true", help="Sync batch mappings (scan)"
    )
    feat_build.add_argument("--md5", help="Index functions for a specific file")

    # features rebuild
    feat_rebuild = features_actions.add_parser("rebuild", help="Clear and rebuild")
    feat_rebuild.add_argument(
        "-c", "--collection", required=True, help="Collection name"
    )
    feat_rebuild.add_argument("--batch", help="Rebuild a specific batch UUID")
    feat_rebuild.add_argument("--md5", help="Rebuild a specific file")

    # features clear
    feat_clear = features_actions.add_parser("clear", help="Remove indexing data")
    feat_clear.add_argument("-c", "--collection", required=True, help="Collection name")
    clear_group_feat = feat_clear.add_mutually_exclusive_group(required=True)
    clear_group_feat.add_argument("--batch", help="Clear a specific batch UUID")
    clear_group_feat.add_argument(
        "--all", action="store_true", help="Clear everything in the collection"
    )
    feat_clear.add_argument("--md5", help="Clear functions for a specific file")

    # --- INDEX (Stats & Health) ---
    index_parser = subparsers.add_parser("index", help="Index health and statistics")
    index_actions = index_parser.add_subparsers(dest="action", required=True)
    index_status = index_actions.add_parser(
        "status", help="Show database index statistics"
    )
    index_status.add_argument(
        "-c", "--collection", required=True, help="Collection name"
    )
    index_reg = index_actions.add_parser(
        "reg", help="Show cardinality of all metadata registries"
    )
    index_reg.add_argument(
        "-c", "--collection", required=False, help="Filter by specific collection"
    )

    # --- SIM ---
    sim_parser = subparsers.add_parser("sim", help="Similarity management")
    sim_actions = sim_parser.add_subparsers(dest="action", required=True)

    for action in ["status", "scores", "build", "rebuild", "clear"]:
        dp = sim_actions.add_parser(
            action, help=f"{action.capitalize()} similarity scores"
        )
        dp.add_argument("-c", "--collection", required=True, help="Collection name")
        dp.add_argument("--batch", help="Target specific batch UUID")
        dp.add_argument("--md5", action="append", help="Filter by binary MD5")
        dp.add_argument(
            "--func", action="append", help="Filter by specific function ID/pattern"
        )
        dp.add_argument(
            "--algo",
            choices=registry.BUILD_CHOICES,
            help="Algorithm to target",
        )

        if action in ["build", "rebuild"]:
            from bsimvis.app.services.config_service import config_service

            # Set default for build/rebuild if not provided
            dp.set_defaults(
                algo=config_service.get("similarity.algo", "unweighted_cosine")
            )
            dp.add_argument(
                "-k",
                "--top-k",
                type=int,
                default=config_service.get("similarity.top_k", 1000),
                help="Top K matches per function",
            )
            dp.add_argument(
                "--min-score",
                type=float,
                default=config_service.get("similarity.min_score", 0.9),
            )
            dp.add_argument(
                "--min-feature",
                "--min-features",
                dest="min_features",
                type=int,
                default=config_service.get("similarity.min_features", 0),
                help="Minimum number of features",
            )
            dp.add_argument("--delay", type=float, default=0.0)
            dp.add_argument(
                "--all",
                action="store_true",
                help="Build/Rebuild for all functions in the collection",
            )
            dp.add_argument(
                "--batch-size", type=int, default=100, help="Internal SCAN batch size"
            )
            dp.add_argument(
                "--ignore-indexing",
                action="store_true",
                help="Build even for functions not in indexed:functions set",
            )

    # --- CLUSTER ---
    cluster_parser = subparsers.add_parser(
        "cluster", help="Unsupervised clustering management"
    )
    cluster_actions = cluster_parser.add_subparsers(dest="action", required=True)

    # cluster build
    c_build = cluster_actions.add_parser(
        "build", help="Run HDBSCAN clustering discovery"
    )
    c_build.add_argument("-c", "--collection", required=True, help="Collection name")
    c_build.add_argument(
        "--algo",
        choices=registry.BUILD_CHOICES,
        default=registry.DEFAULT_ALGO,
        help="Algorithm to cluster",
    )
    c_build.add_argument(
        "--min-cluster-size",
        type=int,
        default=5,
        help="Minimum cluster size (default: 5)",
    )
    from bsimvis.app.services.config_service import config_service

    c_build.add_argument(
        "--min-samples",
        type=int,
        help="Min samples for HDBSCAN core points",
        default=config_service.get("clustering.min_samples", 1),
    )
    c_build.add_argument(
        "--epsilon",
        type=float,
        help="HDBSCAN epsilon threshold",
        default=config_service.get("clustering.epsilon", 0.1),
    )
    c_build.add_argument(
        "--leaf-method", action="store_true", help="Use 'leaf' selection method"
    )
    c_build.add_argument(
        "--min-sim", type=float, default=0.0, help="Minimum similarity threshold"
    )
    c_build.add_argument(
        "--min-features",
        type=int,
        default=0,
        help="Minimum number of features to include a function in clustering",
    )

    # cluster rebuild
    c_rebuild = cluster_actions.add_parser(
        "rebuild", help="Clear and run HDBSCAN clustering discovery"
    )
    c_rebuild.add_argument("-c", "--collection", required=True, help="Collection name")
    c_rebuild.add_argument(
        "--algo",
        choices=registry.BUILD_CHOICES,
        default=registry.DEFAULT_ALGO,
        help="Algorithm to cluster",
    )
    c_rebuild.add_argument(
        "--min-cluster-size",
        type=int,
        default=config_service.get("clustering.min_cluster_size", 2),
        help="Minimum cluster size",
    )
    c_rebuild.add_argument(
        "--min-samples",
        type=int,
        help="Min samples for HDBSCAN core points",
        default=config_service.get("clustering.min_samples", 1),
    )
    c_rebuild.add_argument(
        "--epsilon",
        type=float,
        help="HDBSCAN epsilon threshold",
        default=config_service.get("clustering.epsilon", 0.1),
    )
    c_rebuild.add_argument(
        "--leaf-method", action="store_true", help="Use 'leaf' selection method"
    )
    c_rebuild.add_argument(
        "--min-sim", type=float, default=0.0, help="Minimum similarity threshold"
    )
    c_rebuild.add_argument(
        "--min-features",
        type=int,
        default=0,
        help="Minimum number of features to include a function in clustering",
    )

    # cluster clear
    c_clear = cluster_actions.add_parser("clear", help="Remove clustering data")
    c_clear.add_argument("-c", "--collection", required=True, help="Collection name")
    c_clear.add_argument(
        "--algo",
        choices=registry.BUILD_CHOICES,
        default=registry.DEFAULT_ALGO,
        help="Algorithm to target",
    )

    # cluster list
    c_list = cluster_actions.add_parser(
        "list", help="List discovered clusters or members"
    )
    c_list.add_argument("-c", "--collection", required=True, help="Collection name")
    c_list.add_argument("--cluster-id", help="See members of a specific cluster")
    c_list.add_argument(
        "--algo",
        choices=registry.BUILD_CHOICES,
        default=registry.DEFAULT_ALGO,
    )
    c_list.add_argument("--limit", type=int, default=100)
    c_list.add_argument("--offset", type=int, default=0)

    # --- BINSIM ---
    binsim_parser = subparsers.add_parser(
        "binsim", help="Binary-level similarity management"
    )
    binsim_actions = binsim_parser.add_subparsers(dest="action", required=True)

    # binsim build
    bs_build = binsim_actions.add_parser("build", help="Build binary similarities")
    bs_build.add_argument("-c", "--collection", required=True, help="Collection name")
    bs_build.add_argument(
        "--algo",
        default=registry.DEFAULT_ALGO,
        choices=registry.BUILD_CHOICES,
        help="Algorithm",
    )
    bs_build.add_argument("--md5-a", help="First binary MD5 (optional)")
    bs_build.add_argument("--md5-b", help="Second binary MD5 (optional)")
    bs_build.add_argument(
        "--min-cohesion", type=float, default=0.0, help="Min cohesion"
    )

    # binsim rebuild
    bs_rebuild = binsim_actions.add_parser(
        "rebuild", help="Clear and build binary similarities"
    )
    bs_rebuild.add_argument("-c", "--collection", required=True, help="Collection name")
    bs_rebuild.add_argument(
        "--algo",
        default=registry.DEFAULT_ALGO,
        choices=registry.BUILD_CHOICES,
        help="Algorithm",
    )
    bs_rebuild.add_argument("--md5-a", help="First binary MD5 (optional)")
    bs_rebuild.add_argument("--md5-b", help="Second binary MD5 (optional)")
    bs_rebuild.add_argument(
        "--min-cohesion", type=float, default=0.0, help="Min cohesion"
    )

    # binsim clear
    bs_clear = binsim_actions.add_parser("clear", help="Clear binary similarities")
    bs_clear.add_argument("-c", "--collection", required=True, help="Collection name")
    bs_clear.add_argument(
        "--algo",
        default=registry.DEFAULT_ALGO,
        choices=registry.BUILD_CHOICES,
        help="Algorithm",
    )
    bs_clear.add_argument("--md5", help="Target specific MD5")

    # binsim list
    bs_list = binsim_actions.add_parser("list", help="List similar binaries")
    bs_list.add_argument("-c", "--collection", required=True, help="Collection name")
    bs_list.add_argument(
        "--algo",
        default=registry.DEFAULT_ALGO,
        choices=registry.BUILD_CHOICES,
        help="Algorithm",
    )
    bs_list.add_argument("--md5", required=True, help="Target specific MD5")
    bs_list.add_argument("--limit", type=int, default=20)
    bs_list.add_argument("--offset", type=int, default=0)

    # binsim diff
    bs_diff = binsim_actions.add_parser("diff", help="Get binary similarity diff")
    bs_diff.add_argument("-c", "--collection", required=True, help="Collection name")
    bs_diff.add_argument(
        "--algo",
        default=registry.DEFAULT_ALGO,
        choices=registry.BUILD_CHOICES,
        help="Algorithm",
    )
    bs_diff.add_argument("--md5-a", required=True, help="First binary MD5")
    bs_diff.add_argument("--md5-b", required=True, help="Second binary MD5")

    # sim list
    # Pair scoring is separate from the build actions on purpose: it can run
    # algorithms the build path cannot compute (weighted_cosine), so it must not
    # share their --algo choices.
    sim_score = sim_actions.add_parser(
        "score", help="Score one function pair on demand (supports weighted_cosine)"
    )
    sim_score.add_argument("-c", "--collection", help="Collection name")
    sim_score.add_argument("--id1", required=True, help="First function ID")
    sim_score.add_argument("--id2", required=True, help="Second function ID")
    sim_score.add_argument(
        "--algo",
        default="jaccard,unweighted_cosine,weighted_cosine",
        help="Comma-separated algorithms. weighted_cosine may be profile-qualified "
        "(weighted_cosine:nosize) and also reports significance.",
    )

    sim_list = sim_actions.add_parser("list", help="List similarity builds")
    sim_list.add_argument("-c", "--collection", required=True, help="Collection name")
    sim_list.add_argument("--batch", help="Target specific batch UUID")
    sim_list.add_argument(
        "--md5", action="store_true", help="List status by file (MD5)"
    )
    sim_list.add_argument(
        "--algo",
        choices=registry.BUILD_CHOICES,
        help="Algorithm to filter",
    )
    # --- JOB ---
    job_parser = subparsers.add_parser("job", help="Job & Pipeline management")
    job_actions = job_parser.add_subparsers(dest="action", required=True)

    j_list = job_actions.add_parser("list", help="List recent jobs")
    j_list.add_argument("--limit", type=int, default=20)
    j_list.add_argument(
        "-t", "--tree", action="store_true", help="Show hierarchy as a tree"
    )
    j_list.add_argument(
        "-d",
        "--depth",
        type=int,
        default=2,
        help="Max depth in tree mode (0 = unlimited, default: 2)",
    )
    j_list.add_argument(
        "--follow", action="store_true", help="Keep refreshing the output every 2s"
    )
    j_list.add_argument(
        "-p", "--parent", help="Filter: show children of this job/pipeline ID"
    )
    j_list.add_argument("-c", "--collection", help="Filter: jobs for this collection")
    j_list.add_argument("--pool", help="Filter: jobs for this pool")

    j_status = job_actions.add_parser("status", help="Get job status & logs")
    j_status.add_argument(
        "job_id", nargs="?", help="Job or Pipeline ID (optional for global stats)"
    )
    j_status.add_argument("--watch", action="store_true", help="Watch progress")
    j_status.add_argument("--logs", action="store_true", help="Show logs")

    j_perf = job_actions.add_parser(
        "perf", help="Display performance statistics for a job or pipeline"
    )
    j_perf.add_argument("job_id", help="Job or Pipeline ID")
    j_perf.add_argument(
        "--top",
        type=int,
        default=10,
        help="Show top N most demanding DB commands (default: 10)",
    )

    j_cancel = job_actions.add_parser("cancel", help="Cancel a job")
    j_cancel.add_argument("job_id", help="Job or Pipeline ID")

    j_retry = job_actions.add_parser("retry", help="Retry a failed or cancelled job")
    j_retry.add_argument("job_id", help="Job or Pipeline ID")

    # --- WORKER ---
    worker_parser = subparsers.add_parser("worker", help="Worker management")
    worker_actions = worker_parser.add_subparsers(dest="action", required=True)
    w_start = worker_actions.add_parser("start", help="Start background workers")
    w_start.add_argument(
        "-n",
        "--count",
        type=int,
        default=int(os.getenv("WORKERS_COUNT", 1)),
        help="Number of workers to start (default: from .env WORKERS_COUNT or 1)",
    )
    w_target = w_start.add_mutually_exclusive_group()
    w_target.add_argument("--collection", help="Only process this collection")
    w_target.add_argument("--pipeline", help="Only process this pipeline and its tasks")

    # --- UPLOAD ---
    upload_parser = subparsers.add_parser(
        "upload", help="Upload binaries to redis/kvrocks"
    )

    # Mirroring EXACT arguments from bsimvis_upload.py
    upload_parser.add_argument(
        "--local-analysis",
        action="store_true",
        default=False,
        help="Perform Ghidra analysis locally instead of on the server",
    )

    upload_parser.add_argument(
        "--save-json",
        metavar="PATH",
        help="Save analyzed JSON data to a file instead of (or in addition to) uploading",
    )
    upload_parser.add_argument(
        "targets",
        nargs="+",
        help="Path to Ghidra project (.gpr), a specific binary, or a directory/*",
    )
    upload_parser.add_argument(
        "-v", "--verbose", action="count", default=0, help="Increase output verbosity"
    )
    upload_parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Limit the number of targets processed (useful with *)",
    )
    upload_parser.add_argument(
        "-H",
        "--host",
        dest="hosts",
        action="append",
        metavar="HOST",
        help="Host address (can be specified multiple times)",
    )
    upload_parser.add_argument(
        "-n",
        "--threads",
        type=int,
        default=1,
        help="Number of threads to use (default: 1)",
    )
    upload_parser.add_argument(
        "-t",
        "--tag",
        dest="tags",
        action="append",
        metavar="TAG",
        default=[],
        help="Tag to filter by",
    )
    upload_parser.add_argument(
        "-c",
        "--collection",
        dest="collections",
        action="append",
        metavar="NAME",
        default=[],
        help="Collections to include",
    )
    upload_parser.add_argument(
        "-C",
        "--config",
        dest="config",
        default=None,
        metavar="FILE",
        help="Config file (default: bsimvis_config.toml in cwd, else "
        "~/.config/bsimvis/bsimvis_config.toml)",
    )

    upload_parser.add_argument(
        "--metadata",
        metavar="FILE",
        help="Path to a metadata CSV file to enrich uploaded binaries",
    )

    upload_parser.add_argument(
        "--archive-password",
        dest="archive_password",
        metavar="PASSWORD",
        default=None,
        help="Password for uploaded zip archives (server default: infected). "
        "Archives are unpacked server-side and every member analyzed.",
    )

    decomp_args = upload_parser.add_argument_group("Decompilation options")
    decomp_args.add_argument(
        "--va",
        "--verbose-analysis",
        dest="verbose_analysis",
        action="store_true",
        default=False,
    )
    # decomp_args.add_argument('-d', '--decompilers', dest="decompilers", type=int, default=1)
    decomp_args.add_argument("--temp-dir", metavar="DIR", default=None)
    decomp_args.add_argument(
        "-p",
        "--profile",
        dest="profile",
        default="fast",
        help="Profile for ghidra analysis options",
    )
    decomp_args.add_argument("--min-func-len", type=int, default=10)
    decomp_args.add_argument(
        "--processor",
        dest="processor",
        help="Force a specific Ghidra Language ID (e.g., 'x86:LE:64:default')",
        default=None,
    )
    decomp_args.add_argument(
        "--cspec",
        dest="cspec",
        help="Force a specific Ghidra Compiler Spec ID (e.g., 'gcc')",
        default=None,
    )
    decomp_args.add_argument(
        "--enable",
        action="append",
        choices=["FunctionID", "boilerplate", "capa", "yara", "rulezet"],
        metavar="MODULE",
        default=[],
        help="Enable an analysis module for this run (repeatable), on top of "
        "the server's [analysis_modules].enabled default: FunctionID "
        "(library tagging), boilerplate (CRT/startup tags), capa, yara (vendored rules), rulezet (mirrored "
        "rules)",
    )
    decomp_args.add_argument(
        "--disable",
        action="append",
        choices=["FunctionID", "boilerplate", "capa", "yara", "rulezet"],
        metavar="MODULE",
        default=[],
        help="Disable an analysis module for this run (repeatable), even if "
        "the server's [analysis_modules].enabled default turns it on",
    )

    jvm_options = upload_parser.add_argument_group("JVM Options")
    jvm_options.add_argument("--max-ram-percent", type=float, default=60.0)
    jvm_options.add_argument("--print-flags", action="store_true", default=False)
    jvm_options.add_argument(
        "--jvm-args", nargs="?", help="JVM args to add at start", default=None
    )

    batch_options = upload_parser.add_argument_group("Batch Options")
    batch_options.add_argument("--batch-uuid", help="Batch uuid", default=None)
    batch_options.add_argument(
        "--batch-name", help="Batch name", default="Ghidra Batch"
    )
    batch_options.add_argument(
        "--batch-split",
        type=int,
        default=0,
        metavar="N",
        help="Upload in independent batches of N files (0 = one batch). Each "
        "part gets its own batch uuid and is finalized before the next starts, "
        "so results appear after every N files instead of at the end.",
    )

    sim_options = upload_parser.add_argument_group("Similarity Options")
    sim_options.add_argument(
        "-k", "--top-k", type=int, default=None, help="Top K matches per function"
    )
    sim_options.add_argument(
        "--min-score", type=float, default=None, help="Minimum similarity score"
    )
    sim_options.add_argument(
        "--min-features", type=int, default=None, help="Minimum number of features"
    )
    sim_options.add_argument(
        "--algo",
        choices=registry.BUILD_CHOICES,
        help="Similarity algorithm to use (default: unweighted_cosine)",
    )
    sim_options.add_argument(
        "--skip-sim",
        action="store_true",
        default=False,
        help="Skip building similarities after upload",
    )

    # --- COLLECTION ---
    collection_parser = subparsers.add_parser(
        "collection", help="Collection management"
    )
    collection_actions = collection_parser.add_subparsers(dest="action", required=True)

    collection_delete = collection_actions.add_parser(
        "delete", help="Wipe and delete a collection completely"
    )
    collection_delete.add_argument(
        "-c", "--collection", required=True, help="Collection name to delete"
    )

    collection_clean = collection_actions.add_parser(
        "clean", help="Clean up temporary raw/JSON upload keys in a collection"
    )
    collection_clean.add_argument(
        "-c", "--collection", required=True, help="Collection name to clean"
    )

    # --- TRANSFER ---
    transfer_parser = subparsers.add_parser(
        "transfer",
        help="Copy a collection between Kvrocks instances (scp-style)",
        description="Copy a collection between Kvrocks instances. Endpoints are "
        "COLLECTION (the configured Kvrocks) or HOST:PORT:COLLECTION. Talks to "
        "Kvrocks directly, not to the API.",
    )
    transfer_parser.add_argument(
        "source", metavar="[HOST:PORT:]COLLECTION", help="Collection to copy from"
    )
    transfer_parser.add_argument(
        "dest", metavar="[HOST:PORT:]COLLECTION", help="Collection to copy into"
    )
    transfer_parser.add_argument(
        "--skip-sim",
        action="store_true",
        default=False,
        help="Skip similarities, clusters and their indexes. Much faster -- they "
        "are the bulk of the keys -- but the target needs `bsimvis sim build`.",
    )
    transfer_parser.add_argument(
        "--dry-run",
        action="store_true",
        default=False,
        help="Count the keys that would be copied, write nothing",
    )
    transfer_parser.add_argument(
        "--force",
        action="store_true",
        default=False,
        help="Merge into a destination collection that already exists",
    )

    # --- METADATA ---
    metadata_parser = subparsers.add_parser(
        "metadata", help="Metadata management and propagation"
    )
    metadata_actions = metadata_parser.add_subparsers(dest="action", required=True)

    metadata_propagate = metadata_actions.add_parser(
        "propagate", help="Propagate metadata from a CSV file"
    )
    metadata_propagate.add_argument(
        "-m",
        "--metadata",
        required=True,
        help="Path to pipe-delimited metadata CSV file",
    )
    metadata_propagate.add_argument(
        "-c", "--collection", required=True, help="Target collection name"
    )

    metadata_normalize_time = metadata_actions.add_parser(
        "normalize-time", help="Rewrite legacy timestamps as UTC epoch milliseconds"
    )
    metadata_normalize_time.add_argument(
        "-c", "--collection", required=True, help="Target collection name"
    )

    metadata_backfill_tags = metadata_actions.add_parser(
        "backfill-tags",
        help="Plan D2: mint av:/yara:/ip: tags for files that predate D1",
    )
    metadata_backfill_tags.add_argument(
        "-c", "--collection", required=True, help="Target collection name"
    )

    metadata_backfill_timeline = metadata_actions.add_parser(
        "backfill-timeline",
        help="Store the member timeline (upload / first / last seen) on clusters built before it",
    )
    metadata_backfill_timeline.add_argument(
        "-c", "--collection", required=True, help="Target collection name"
    )

    metadata_backfill_string_kind = metadata_actions.add_parser(
        "backfill-string-kind",
        help="Classify stored strings (ip, url, path, ...) and fill the kind index",
    )
    metadata_backfill_string_kind.add_argument(
        "-c", "--collection", required=True, help="Target collection name"
    )

    metadata_backfill_sha256 = metadata_actions.add_parser(
        "backfill-sha256",
        help="Store the searchable sha256 field on files analysed before it existed",
    )
    metadata_backfill_sha256.add_argument(
        "-c", "--collection", required=True, help="Target collection name"
    )

    metadata_backfill_archive_paths = metadata_actions.add_parser(
        "backfill-archive-paths",
        help="Index the archive folder (dir / path filters) of older unpacked files",
    )
    metadata_backfill_archive_paths.add_argument(
        "-c", "--collection", required=True, help="Target collection name"
    )

    rulezet_parser = subparsers.add_parser(
        "rulezet", help="Mirror YARA rules from rulezet.org"
    )
    rulezet_actions = rulezet_parser.add_subparsers(dest="action", required=True)

    rz_sync = rulezet_actions.add_parser(
        "sync", help="Fetch, tag, compile and gate the mirror"
    )
    rz_sync.add_argument(
        "--full",
        action="store_true",
        help="Ignore the last sync date and refetch everything",
    )
    rz_sync.add_argument(
        "--limit", type=int, help="Stop after N rules (for a trial run)"
    )
    rz_sync.add_argument(
        "--meta-only",
        action="store_true",
        help="Backfill metadata for a previously-synced mirror",
    )

    rz_status = rulezet_actions.add_parser(
        "status", help="Show what the next sync would change, without writing"
    )
    rz_status.add_argument(
        "--full",
        action="store_true",
        help="Diff every rule against disk instead of only changes since last sync",
    )
    rz_status.add_argument("--limit", type=int, help="Only look at N rules")

    rz_backfill = rulezet_actions.add_parser(
        "backfill",
        help="Add mirror file tags to files already in a collection (needs the originals)",
    )
    rz_backfill.add_argument("-c", "--collection", required=True)
    rz_backfill.add_argument("dir", help="Directory holding the original samples")
    rz_backfill.add_argument(
        "--dry-run", action="store_true", help="Count changes, write nothing"
    )

    rz_index = rulezet_actions.add_parser(
        "index-tags",
        help="Recover curated MISP-galaxy tags (needs rulezet.api_key)",
    )
    rz_index.add_argument(
        "galaxy",
        nargs="+",
        help="misp-galaxy cluster names, e.g. mitre-attack-pattern",
    )
    rz_index.add_argument(
        "--limit", type=int, help="Only query the first N tags of each galaxy"
    )

    rz_quar = rulezet_actions.add_parser(
        "quarantine", help="Show or release rules the gate pulled"
    )
    rz_quar.add_argument(
        "--release",
        nargs="+",
        metavar="UUID",
        help="Return these rules to the mirror and remember it",
    )

    bsimvis_fetch.add_parser(subparsers)
    bsimvis_user.add_parser(subparsers)

    # --- SCAN ---
    scan_parser = subparsers.add_parser(
        "scan",
        help="Compare a file against existing collections without ingesting it",
    )
    scan_parser.add_argument("file", help="Binary to scan")
    scan_parser.add_argument(
        "--collection",
        action="append",
        help="Collection to scan against (repeatable)",
    )
    scan_parser.add_argument(
        "--pool",
        action="append",
        help="Pool to scan against, expanded to its members (repeatable)",
    )
    scan_parser.add_argument(
        "--all", action="store_true", help="Scan against every collection"
    )
    scan_parser.add_argument("--algo", help="Similarity algorithm")
    scan_parser.add_argument("--min-score", dest="min_score", type=float)
    scan_parser.add_argument("--min-features", dest="min_features", type=int)
    scan_parser.add_argument(
        "--top-files",
        dest="top_files",
        type=int,
        help="How many candidate files get the exact file score",
    )
    scan_parser.add_argument("--profile", help="Ghidra analysis profile: fast or full")
    scan_parser.add_argument(
        "--no-unpack",
        dest="no_unpack",
        action="store_true",
        help="Scan the file as posted, without unpacking archives or packers",
    )
    scan_parser.add_argument(
        "--enable",
        action="append",
        help="Analysis module to enable (capa, yara, FunctionID, ...)",
    )
    scan_parser.add_argument(
        "--timeout",
        type=int,
        default=1800,
        help="Seconds to wait for the scan (default: 1800)",
    )
    scan_parser.add_argument(
        "--commit",
        metavar="COLLECTION",
        help="Ingest the scanned file into this collection once the scan is done",
    )
    scan_parser.add_argument(
        "--batch-name", dest="batch_name", help="Batch name for a committed scan"
    )
    scan_parser.add_argument(
        "--no-topup",
        dest="no_topup",
        action="store_true",
        help="Do not re-run Ghidra for the tagging modules the scan skipped",
    )

    # Parse and Resolve Host
    args = parser.parse_args()

    def resolve_api_host(cli_host):
        if cli_host:
            return cli_host

        env_host = os.getenv("APP_HOST")
        env_port = os.getenv("APP_PORT")
        if env_host and env_port:
            return f"{env_host}:{env_port}"
        elif env_host:
            return f"{env_host}:5000"
        elif env_port:
            return f"localhost:{env_port}"

        config_path = "bsimvis_config.toml"
        if os.path.exists(config_path):
            try:
                with open(config_path, "rb") as f:
                    config = tomllib.load(f)
                    return config.get("bsimvis", {}).get("host", "localhost:5000")
            except Exception:
                pass
        return "localhost:5000"

    # Use the first host from args.hosts if it exists and args.host is None
    effective_host = args.host
    if effective_host is None and hasattr(args, "hosts") and args.hosts:
        effective_host = args.hosts[0]

    api_host_str = resolve_api_host(effective_host)
    if ":" in api_host_str:
        g_host, g_port = api_host_str.split(":")
    else:
        g_host, g_port = api_host_str, 5000

    # For backward compatibility with things that still talk directly to Redis/Kvrocks (like setup)
    # we reuse the same host but we might need a different port if redirected.
    # For now, we assume the API host is what we use.

    try:
        if args.subcommand == "features":
            bsimvis_features.run_features(g_host, int(g_port), args)
        elif args.subcommand == "index":
            if args.action == "status":
                bsimvis_index.run_index_status(g_host, int(g_port), args)
            elif args.action == "reg":
                bsimvis_index.run_index_reg(g_host, int(g_port), args)

        elif args.subcommand == "sim":
            bsimvis_sim.run_sim(g_host, int(g_port), args)
        elif args.subcommand == "upload":
            # Pass the resolved API host to upload
            args.host = api_host_str
            if not args.hosts:
                args.hosts = [api_host_str]
            # Propagate the failure count as an exit code: upload used to exit 0
            # even when every file failed.
            rc = bsimvis_upload.run_upload(None, None, args)
            if rc:
                sys.exit(rc)
        elif args.subcommand == "job":
            bsimvis_job.run_job(g_host, int(g_port), args)
        elif args.subcommand == "worker":
            bsimvis_worker.run_worker(g_host, int(g_port), args)
        elif args.subcommand == "cluster":
            bsimvis_cluster.run_cluster(g_host, int(g_port), args)
        elif args.subcommand == "binsim":
            bsimvis_binsim.run_binsim(g_host, int(g_port), args)
        elif args.subcommand == "collection":
            bsimvis_collection.run_collection(g_host, int(g_port), args)
        elif args.subcommand == "transfer":
            # Kvrocks-to-Kvrocks, so the API host resolved above does not apply.
            rc = bsimvis_transfer.run_transfer(args)
            if rc:
                sys.exit(rc)
        elif args.subcommand == "metadata":
            bsimvis_metadata.run_metadata(g_host, int(g_port), args)
        elif args.subcommand == "rulezet":
            bsimvis_rulezet.run_rulezet(g_host, int(g_port), args)
        elif args.subcommand == "fetch":
            rc = bsimvis_fetch.run_fetch(api_host_str, args)
            if rc:
                sys.exit(rc)
        elif args.subcommand == "user":
            rc = bsimvis_user.run_user(args)
            if rc:
                sys.exit(rc)
        elif args.subcommand == "scan":
            rc = bsimvis_scan.run_scan(g_host, int(g_port), args)
            if rc:
                sys.exit(rc)

    except Exception as e:
        import traceback

        logging.error(f"Execution failed: {e}")
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
