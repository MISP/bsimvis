#!/usr/bin/env python3
"""
BSimVis API Test Suite
======================
Uploads ./data/test/crypto_test, waits for the pipeline to finish,
then exercises every known API endpoint.

Usage:
    uv run python test_api_endpoints.py            # concise summary
    uv run python test_api_endpoints.py -v         # verbose (shows full JSON)
    uv run python test_api_endpoints.py --verbose
"""

import functools
import operator
import sys
import time
import json
import os
import re

import requests
import uuid

try:
    from dotenv import load_dotenv

    load_dotenv()  # pick up APP_HOST/APP_PORT from .env like the app does
except ImportError:
    pass

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------


def _default_base_url():
    """Mirror the app's host resolution (bsimvis/cli/main.py)."""
    host = os.getenv("APP_HOST") or "localhost"
    port = os.getenv("APP_PORT") or "5000"
    # APP_HOST is the bind address (often 0.0.0.0); connect via localhost.
    if host in ("0.0.0.0", ""):
        host = "localhost"
    return f"http://{host}:{port}"


BASE_URL = os.getenv("API_URL", _default_base_url())
COLLECTION = f"test_collection_{uuid.uuid4().hex[:8]}"
POOL_ID = f"test_pool_{uuid.uuid4().hex[:8]}"
FILTER_POOL_ID = f"test_pool_{uuid.uuid4().hex[:8]}"
TEST_BINARY = "./data/test/crypto_test"
# Binary similarity needs at least two binaries to produce a pair, so the filter
# step uploads a second one. Same architecture as TEST_BINARY, or every pair
# scores zero and the sort checks compare nothing.
SECOND_BINARY = "./data/test/v01_linux_x64"
# A finished pipeline is only noticed at the next poll, so the interval is dead
# time added to every wait in the suite. One second costs a few more cheap status
# calls and stops the run rounding up to the next multiple of three.
POLL_INTERVAL = 1  # seconds between pipeline status polls
POLL_TIMEOUT = 300  # max seconds to wait for pipeline

VERBOSE = "-v" in sys.argv or "--verbose" in sys.argv


def _argv_opt(name):
    """Value of `--name X` or `--name=X` on the command line, or None."""
    for i, arg in enumerate(sys.argv):
        if arg == name and i + 1 < len(sys.argv):
            return sys.argv[i + 1]
        if arg.startswith(name + "="):
            return arg.split("=", 1)[1]
    return None


# Substring of a step's function name; only matching steps run. The upload and
# analysis prelude always runs regardless — every step reads the binaries it
# produces — so this shortens iteration on one area, it does not skip fixtures.
ONLY = _argv_opt("--only")


def _suite_algo():
    """The similarity algo the stack under test builds with: its config default."""
    from bsimvis.app.services.config_service import config_service

    return config_service.get("similarity.algo", "unweighted_cosine")


# Populated after upload
pipeline_id = None
file_md5 = None
file_md5_2 = None  # second binary, uploaded for the bin_sim filter/sort step
func_id1 = None  # first function found
func_id2 = None  # second function found (for diff)
cluster_id = None
cluster_uuid = None

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
results = []

RESET = "\033[0m"
GREEN = "\033[92m"
RED = "\033[91m"
YELLOW = "\033[93m"
CYAN = "\033[96m"
BOLD = "\033[1m"
DIM = "\033[2m"


def _color(text, color):
    return f"{color}{text}{RESET}"


def vprint(*args, **kwargs):
    """Print only in verbose mode."""
    if VERBOSE:
        print(*args, **kwargs)


def test_endpoint(
    method,
    path,
    params=None,
    data=None,
    files=None,
    raw_body=None,
    headers=None,
    expected_ok=True,
    expected_status=None,
    label=None,
):
    """
    Execute a single API call, record and print the result.

    Returns the parsed JSON body (or None on error).
    """
    url = f"{BASE_URL}{path}"
    display = label or f"{method} {path}"
    body = None
    status = None

    try:
        kwargs = {"timeout": 30}
        if headers:
            kwargs["headers"] = headers
        if params:
            kwargs["params"] = params

        if method == "GET":
            resp = requests.get(url, **kwargs)
        elif method == "POST":
            if raw_body is not None:
                kwargs["data"] = raw_body
                resp = requests.post(url, **kwargs)
            elif files:
                resp = requests.post(url, files=files, **kwargs)
            else:
                resp = requests.post(url, json=data, **kwargs)
        elif method == "PATCH":
            resp = requests.patch(url, json=data, **kwargs)
        elif method == "PUT":
            resp = requests.put(url, json=data, **kwargs)
        elif method == "DELETE":
            resp = requests.delete(url, **kwargs)
        else:
            raise ValueError(f"Unsupported method: {method}")

        status = resp.status_code
        try:
            body = resp.json()
        except Exception:
            body = resp.text[:500] if resp.text else None

        if expected_status is not None:
            success = status == expected_status
        else:
            success = (200 <= status < 300) if expected_ok else True

    except Exception as exc:
        status = "ERROR"
        body = str(exc)
        success = False

    # Record
    results.append(
        {
            "label": display,
            "method": method,
            "path": path,
            "params": params,
            "status": status,
            "success": success,
            "body_preview": (json.dumps(body)[:120] if body else ""),
        }
    )

    # Print
    icon = _color("✔", GREEN) if success else _color("✗", RED)
    scode = _color(str(status), GREEN if success else RED)
    print(f"  {icon}  {BOLD}{display}{RESET}  [{scode}]")

    if VERBOSE and body is not None:
        pretty = (
            json.dumps(body, indent=2) if isinstance(body, (dict, list)) else str(body)
        )
        # Truncate extremely long responses
        if len(pretty) > 2000:
            pretty = pretty[:2000] + f"\n{DIM}  ... (truncated){RESET}"
        for line in pretty.splitlines():
            print(f"     {DIM}{line}{RESET}")

    return body


# Applied at upload time, so it reaches the ingest the way `bsimvis upload
# --tag` does -- unlike FILE_TAG/FUNC_TAG, which are added later through the
# tag API and exercise a different code path.
UPLOAD_TAG = "upload_scope_tag"


# ---------------------------------------------------------------------------
# Step 1 – Upload the binary and get pipeline_id / file_md5
# ---------------------------------------------------------------------------
def upload_and_start():
    global pipeline_id, file_md5

    if not os.path.isfile(TEST_BINARY):
        print(
            _color(
                f"\n[SKIP] Binary not found at {TEST_BINARY} – upload skipped.", YELLOW
            )
        )
        print(
            _color(
                "       Set TEST_BINARY or place the file to enable the full test.", DIM
            )
        )
        return False

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 1 – Upload binary", BOLD))
    print(_color(f"{'='*60}", CYAN))

    with open(TEST_BINARY, "rb") as fh:
        raw = fh.read()

    file_name = os.path.basename(TEST_BINARY)
    params = {
        "collection": COLLECTION,
        "file_name": file_name,
        "batch_name": "API Test Batch",
        "profile": "fast",
        "min_func_len": 10,
        "skip_sim": "false",
        # Checked by the [File-scope tags] block in STEP 4: an upload tag is a
        # fact about the file and must not be copied onto its functions.
        "tags": [UPLOAD_TAG],
        # Checked by test_cluster_timeline: stored as epoch ms on the file.
        "first_seen": UPLOAD_FIRST_SEEN,
    }

    body = test_endpoint(
        "POST",
        "/api/file/upload",
        params=params,
        raw_body=raw,
        headers={"Content-Type": "application/octet-stream"},
        label=f"POST /api/file/upload  ({file_name})",
    )

    if not body:
        return False

    pipeline_id = body.get("pipeline_id")
    file_md5 = body.get("file_md5")
    vprint(f"\n     pipeline_id = {pipeline_id}")
    vprint(f"     file_md5    = {file_md5}")
    return True


# ---------------------------------------------------------------------------
# Step 2 – Poll until the pipeline finishes
# ---------------------------------------------------------------------------
def wait_for_pipeline(job_id=None, banner=" STEP 2 – Wait for pipeline to finish"):
    """Polls a job to completion. Defaults to the upload pipeline; later steps
    pass their own job_id (pool build, bin_sim build) to reuse the poll loop."""
    job_id = job_id or pipeline_id
    if not job_id:
        print(_color("\n[SKIP] No pipeline_id – skipping wait.", YELLOW))
        return False

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(banner, BOLD))
    print(_color(f"{'='*60}", CYAN))
    print(f"  Polling pipeline {_color(job_id, BOLD)} (max {POLL_TIMEOUT}s) …")

    deadline = time.time() + POLL_TIMEOUT
    while time.time() < deadline:
        try:
            resp = requests.get(f"{BASE_URL}/api/jobs/{job_id}", timeout=10)
            if resp.status_code == 200:
                job = resp.json()
                status = job.get("status", "unknown")
                progress = job.get("progress", 0)
                # Safely format progress as a percentage if numeric
                try:
                    progress_val = float(progress)
                    progress_str = f"{progress_val:.0%}"
                except Exception:
                    progress_str = str(progress)
                print(
                    f"     status={_color(status, YELLOW)}  progress={progress_str}",
                    end="\r",
                )
                # Normalize status for comparison (case‑insensitive)
                status_str = str(status).lower()
                if status_str in ("completed", "failed", "cancelled"):
                    print()  # newline after \r
                    icon = (
                        _color("✔", GREEN)
                        if status_str == "completed"
                        else _color("✗", RED)
                    )
                    print(
                        f"  {icon}  Pipeline {_color(status_str, GREEN if status_str == 'completed' else RED)}"
                    )
                    if VERBOSE:
                        vprint(f"\n  Pipeline details:")
                        vprint(json.dumps(job, indent=2))
                    return status == "completed"
        except Exception as exc:
            vprint(f"\n     Poll error: {exc}")

        time.sleep(POLL_INTERVAL)

    print(_color("\n  [TIMEOUT] Pipeline did not complete in time.", RED))
    return False


# ---------------------------------------------------------------------------
# Step 2b – Test duplicate upload (should fail)
# ---------------------------------------------------------------------------
def test_duplicate_upload():
    if not file_md5:
        return

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 2b – Test duplicate upload (should fail)", BOLD))
    print(_color(f"{'='*60}", CYAN))

    if not os.path.isfile(TEST_BINARY):
        return

    with open(TEST_BINARY, "rb") as fh:
        raw = fh.read()

    file_name = os.path.basename(TEST_BINARY)
    params = {
        "collection": COLLECTION,
        "file_name": file_name,
        "batch_name": "API Test Batch",
        "profile": "fast",
        "min_func_len": 10,
        "skip_sim": "false",
    }

    test_endpoint(
        "POST",
        "/api/file/upload",
        params=params,
        raw_body=raw,
        headers={"Content-Type": "application/octet-stream"},
        expected_ok=False,
        label=f"POST /api/file/upload [Duplicate] (Expected 400)",
    )


# ---------------------------------------------------------------------------
# Step 2c – Upload a second binary
#
# Binary similarity compares pairs, so a one-file collection produces no bin_sim
# docs at all and every check in step 3c would vacuously pass.
# ---------------------------------------------------------------------------
def upload_second_binary():
    global file_md5_2

    if not file_md5 or not os.path.isfile(SECOND_BINARY):
        print(
            _color(
                f"\n[SKIP] {SECOND_BINARY} not found – bin_sim needs a second binary.",
                YELLOW,
            )
        )
        return False

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 2c – Upload second binary (for bin_sim pairs)", BOLD))
    print(_color(f"{'='*60}", CYAN))

    with open(SECOND_BINARY, "rb") as fh:
        raw = fh.read()

    body = test_endpoint(
        "POST",
        "/api/file/upload",
        params={
            "collection": COLLECTION,
            "file_name": os.path.basename(SECOND_BINARY),
            "batch_name": "API Test Batch 2",
            "profile": "fast",
            "min_func_len": 10,
            "skip_sim": "false",
        },
        raw_body=raw,
        headers={"Content-Type": "application/octet-stream"},
        label=f"POST /api/file/upload  ({os.path.basename(SECOND_BINARY)})",
    )
    if not isinstance(body, dict) or not body.get("file_md5"):
        return False

    file_md5_2 = body["file_md5"]
    vprint(f"     file_md5_2 = {file_md5_2}")
    return wait_for_pipeline(
        body.get("pipeline_id"), banner=" STEP 2c – Wait for second binary pipeline"
    )


# ---------------------------------------------------------------------------
# Step 3 – Resolve IDs needed by downstream tests
# ---------------------------------------------------------------------------
def resolve_ids():
    global func_id1, func_id2, cluster_id, cluster_uuid

    if not file_md5:
        # Use placeholders for demo (allow the script to run without upload)
        func_id1 = f"{COLLECTION}:func:PLACEHOLDER_MD5:00100000"
        func_id2 = f"{COLLECTION}:func:PLACEHOLDER_MD5:00100100"
        return

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3 – Resolve function / cluster IDs", BOLD))
    print(_color(f"{'='*60}", CYAN))

    # Fetch first two functions from the uploaded file
    resp = requests.get(
        f"{BASE_URL}/api/function/search",
        params={"collection": COLLECTION, "file_md5": file_md5, "limit": 2},
        timeout=20,
    )
    if resp.status_code == 200:
        funcs = resp.json().get("functions", [])
        if len(funcs) >= 1:
            f = funcs[0]
            func_id1 = f.get("function_id") or (
                f"{COLLECTION}:func:{f.get('file_md5')}:{f.get('entrypoint_address')}"
            )
            vprint(f"     func_id1 = {func_id1}")
        if len(funcs) >= 2:
            f = funcs[1]
            func_id2 = f.get("function_id") or (
                f"{COLLECTION}:func:{f.get('file_md5')}:{f.get('entrypoint_address')}"
            )
            vprint(f"     func_id2 = {func_id2}")

    # The header entry point is tagged on exactly one function, and the file
    # metadata names it (the File view's "Entry" button reads entry_point).
    resp = requests.get(
        f"{BASE_URL}/api/function/search",
        params={
            "collection": COLLECTION,
            "file_md5": file_md5,
            "func_tag": "entry:process",
        },
        timeout=20,
    )
    entry_funcs = resp.json().get("functions", []) if resp.status_code == 200 else []
    check(
        "entry:process tags exactly one function",
        len(entry_funcs) == 1,
        f"got {len(entry_funcs)}",
    )

    if not func_id1:
        func_id1 = f"{COLLECTION}:func:{file_md5}:00100000"
    if not func_id2:
        func_id2 = func_id1  # fallback: same func for diff (won't crash the endpoint)

    # Try to get a cluster ID
    resp2 = requests.get(
        f"{BASE_URL}/api/cluster/list",
        params={"collection": COLLECTION, "limit": 1},
        timeout=20,
    )
    if resp2.status_code == 200:
        clusters = resp2.json().get("results", [])
        if clusters:
            cluster_id = clusters[0].get("cluster_id")
            cluster_uuid = clusters[0].get("cluster_uuid")
            vprint(f"     cluster_id   = {cluster_id}")
            vprint(f"     cluster_uuid = {cluster_uuid}")


def test_entrypoint_backfill():
    """Strip the entry tag as a pre-feature file would have it, backfill, expect it back."""
    from bsimvis.app.services.redis_client import get_redis

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" Entry-point backfill", BOLD))
    print(_color(f"{'='*60}", CYAN))

    r = get_redis()
    file_key = f"{COLLECTION}:file:{file_md5}:meta"
    meta = json.loads(r.get(file_key))
    addr = meta.get("entry_point")
    check("upload recorded entry_point on the file", bool(addr), str(addr))
    if not addr:
        return

    func_key = f"{COLLECTION}:func:{file_md5}:{addr}:meta"
    fmeta = json.loads(r.get(func_key))
    fmeta["tags"] = [t for t in fmeta["tags"] if t != "entry:process"]
    r.set(func_key, json.dumps(fmeta))
    r.srem(
        f"{COLLECTION}:idx:func:tags:entry:process",
        f"{COLLECTION}:func:{file_md5}:{addr}",
    )
    del meta["entry_point"]
    r.set(file_key, json.dumps(meta))

    res = test_endpoint(
        "POST",
        "/api/file/backfill_entrypoints",
        data={"collection": COLLECTION},
        label="POST /api/file/backfill_entrypoints",
    )
    wait_for_pipeline((res or {}).get("job_id"), banner=" Wait for entry backfill")

    resp = requests.get(
        f"{BASE_URL}/api/function/search",
        params={
            "collection": COLLECTION,
            "file_md5": file_md5,
            "func_tag": "entry:process",
        },
        timeout=20,
    )
    funcs = resp.json().get("functions", []) if resp.status_code == 200 else []
    check(
        "backfill restores entry:process on the entry function",
        [f.get("entrypoint_address") for f in funcs] == [addr],
        str([f.get("entrypoint_address") for f in funcs]),
    )
    check(
        "backfill restores entry_point on the file",
        json.loads(r.get(file_key)).get("entry_point") == addr,
    )


def test_file_overview():
    """Overview tab read: origin / severity mix add up, strings are classified."""
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" File overview", BOLD))
    print(_color(f"{'='*60}", CYAN))

    ov = test_endpoint(
        "GET",
        f"/api/file/{file_md5}/overview",
        params={"collection": COLLECTION},
        label="GET /api/file/<md5>/overview",
    )
    comp = (ov or {}).get("composition") or {}
    check(
        "overview: origin and severity each add up to the function total",
        not comp
        or sum(comp["origin"].values())
        == comp["total"]
        == sum(comp["severity"].values()),
        str(comp)[:200],
    )
    check(
        "overview: notable functions carry the fields a function row needs",
        all(
            n.get("function_id") and n.get("entrypoint_address")
            for n in comp.get("notable", [])
        ),
    )
    check(
        "overview: strings carry a kind",
        all(s.get("kind") for s in (ov or {}).get("strings", [])),
    )
    test_endpoint(
        "GET",
        "/api/file/0123456789abcdef0123456789abcdef/overview",
        params={"collection": COLLECTION},
        expected_status=404,
        label="GET /api/file/<md5>/overview (missing file: 404)",
    )


def test_function_context():
    """Function page context: origin kind, FunctionID bucket, cluster file timeline."""
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" Function context", BOLD))
    print(_color(f"{'='*60}", CYAN))
    if not func_id1:
        return
    md5, addr = func_id1.split(":func:", 1)[1].split(":")[:2]
    code = test_endpoint("GET", "/api/function/code", params={"id": func_id1}) or {}
    clusters = (code.get("meta") or {}).get("clusters") or []
    params = {"collection": COLLECTION, "md5": md5, "address": addr}
    if clusters:
        params["cluster_id"] = str(clusters[0]["cluster_id"])
    ctx = test_endpoint(
        "GET", "/api/function/context", params=params, label="GET /api/function/context"
    )
    ctx = ctx or {}
    check(
        "context: origin kind is library / bundle / original",
        (ctx.get("origin") or {}).get("kind") in ("library", "bundle", "original"),
        str(ctx.get("origin")),
    )
    if clusters:
        cl = ctx.get("cluster") or {}
        check(
            "context: the cluster has member files and this file in it",
            cl.get("members", 0) > 0 and cl.get("files", 0) >= 1,
            str(cl)[:200],
        )
    test_endpoint(
        "GET",
        "/api/function/context",
        params={"collection": COLLECTION},
        expected_status=400,
        label="GET /api/function/context (no md5: 400)",
    )
    fd = test_endpoint(
        "GET",
        "/api/function/file_dates",
        params={"collection": COLLECTION, "md5s": md5},
        label="GET /api/function/file_dates",
    )
    check("file_dates: answers this md5", md5 in ((fd or {}).get("dates") or {}))
    if clusters:
        em = test_endpoint(
            "GET",
            "/api/function/emerging",
            params={"collection": COLLECTION, "cluster_id": params["cluster_id"]},
            label="GET /api/function/emerging",
        )
        check("emerging: lists clusters", isinstance((em or {}).get("clusters"), list))
        if (em or {}).get("clusters"):
            check("emerging: includes full lineage scope", "scope" in em["clusters"][0])
        split = (em or {}).get("split")
        if split:
            check(
                "emerging: split has linked branches",
                len(split["branches"]) == 2
                and all(
                    "events" in b and "cluster_uuid" in b for b in split["branches"]
                ),
            )
        for lv in ("coarse", "fine"):
            test_endpoint(
                "GET",
                "/api/function/emerging",
                params={
                    "collection": COLLECTION,
                    "cluster_id": params["cluster_id"],
                    "level": lv,
                },
                label=f"GET /api/function/emerging (level={lv})",
            )
        test_endpoint(
            "GET",
            "/api/function/emerging",
            params={
                "collection": COLLECTION,
                "cluster_id": params["cluster_id"],
                "level": "x",
            },
            expected_status=400,
            label="GET /api/function/emerging (bad level: 400)",
        )
    test_endpoint(
        "GET",
        "/api/function/emerging",
        params={"collection": COLLECTION},
        expected_status=400,
        label="GET /api/function/emerging (no cluster_id: 400)",
    )


def test_sha256():
    """sha256 is stored at ingest, searchable by field and bare q, and backfilled."""
    import hashlib
    from bsimvis.app.services.redis_client import get_redis, get_raw_redis

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" sha256 field", BOLD))
    print(_color(f"{'='*60}", CYAN))

    r = get_redis()
    file_key = f"{COLLECTION}:file:{file_md5}"
    meta = json.loads(r.get(f"{file_key}:meta"))
    raw = get_raw_redis().get(f"{file_key}:raw")
    want = hashlib.sha256(raw).hexdigest() if raw else None
    check(
        "ingest stores sha256 = sha256(raw)",
        meta.get("sha256") == want,
        meta.get("sha256"),
    )

    def _found(params):
        return file_md5 in _search_file_md5s({"collection": COLLECTION, **params})

    check("file/search?sha256= finds the file", _found({"sha256": want}))
    check("bare q=<sha256> finds the file", _found({"q": want}))
    check(
        "q=sha256:#<SHA256> (upper, #) finds the file",
        _found({"q": "sha256:#" + want.upper()}),
    )
    check("sha256=<other> finds nothing", not _found({"sha256": "0" * 64}))

    # Drop the field as an older file has it, backfill, expect it back.
    del meta["sha256"]
    r.set(f"{file_key}:meta", json.dumps(meta))
    r.srem(f"{COLLECTION}:idx:file:sha256:{want}", file_key)
    check("unindexed sha256 no longer matches", not _found({"sha256": want}))
    res = test_endpoint(
        "POST",
        "/api/file/metadata/backfill_sha256",
        data={"collection": COLLECTION},
        label="POST /api/file/metadata/backfill_sha256",
    )
    wait_for_pipeline((res or {}).get("job_id"), banner=" Wait for sha256 backfill")
    check(
        "backfill restores sha256 on the meta",
        json.loads(r.get(f"{file_key}:meta")).get("sha256") == want,
    )
    check("backfill re-indexes sha256", _found({"sha256": want}))


def test_ext_intel():
    """MalwareBazaar / MWDB cards: read is cache-only, import writes mb:/mwdb: tags.

    Never reaches the network: lookups are only tried when no key is set, and
    the one card imported here is written straight into the cache.
    """
    from bsimvis.app.services.redis_client import get_redis

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" External intel", BOLD))
    print(_color(f"{'='*60}", CYAN))

    base = f"/api/file/{file_md5}/ext"
    st = test_endpoint("GET", base, params={"collection": COLLECTION})
    check("ext read: no cards yet", (st or {}).get("cards") == {}, str(st)[:200])
    # The stack inherits the launching shell's env: with a key set, any lookup
    # would send the fixture's hash out, so those checks only run without keys.
    offline = (st or {}).get("configured") == {"mb": False, "mwdb": False}
    if offline:
        test_endpoint(
            "POST",
            f"{base}/lookup",
            data={"collection": COLLECTION, "source": "mb"},
            expected_status=400,
            label="POST ext/lookup without MB_API_KEY (400)",
        )
        test_endpoint(
            "POST",
            "/api/file/ext/lookup_bulk",
            data={"collection": COLLECTION, "md5s": [file_md5], "sources": ["mb"]},
            expected_status=400,
            label="POST ext/lookup_bulk without keys (400)",
        )
    else:
        print("  (keys configured: skipping the no-key lookup checks, no call made)")
    test_endpoint(
        "POST",
        f"{base}/lookup",
        data={"collection": COLLECTION, "source": "nope"},
        expected_status=400,
        label="POST ext/lookup unknown source (400)",
    )
    test_endpoint(
        "POST",
        f"{base}/submit",
        data={"collection": COLLECTION, "source": "mb", "confirm_tlp": True},
        expected_status=400,
        label="POST ext/submit to a source that takes no upload (400)",
    )
    # TLP gate, straight on the service: it raises before any network call.
    from bsimvis.app.services import ext_intel_service as ext
    from bsimvis.app.services.redis_client import get_redis as _gr

    gr = _gr()
    probe = f"tlpgate_{uuid.uuid4().hex[:8]}"
    mk = f"global:collection:{probe}:meta"

    def blocked(tlp, **kw):
        gr.hset(mk, "tlp", tlp)
        try:
            ext.gate(gr, probe, "kunai", **kw)
            return False
        except PermissionError:
            return True

    try:
        check(
            "TLP:RED blocks a lookup even when confirmed",
            blocked("red", confirmed=True),
        )
        check(
            "TLP:RED blocks an upload even when confirmed",
            blocked("red", confirmed=True, upload=True),
        )
        check("TLP:AMBER lookup needs confirmation", blocked("amber"))
        check(
            "TLP:AMBER lookup passes once confirmed",
            not blocked("amber", confirmed=True),
        )
        check("TLP:CLEAR lookup needs none", not blocked("clear"))
        check("an upload always needs confirmation", blocked("clear", upload=True))

        # MISP: `trusted` skips only the AMBER question, and only as a real bool.
        real, env = ext.misp_instances, "BSIMVIS_TEST_MISP_KEY"
        inst = {"url": "https://misp.invalid", "key_env": env}
        ext.misp_instances = lambda: {
            "misp:t": {**inst, "name": "t", "trusted": True},
            "misp:u": {**inst, "name": "u", "trusted": "yes"},
        }
        os.environ[env] = "x"

        def misp_blocked(src, tlp, **kw):
            gr.hset(mk, "tlp", tlp)
            try:
                ext.gate(gr, probe, src, **kw)
                return False
            except PermissionError:
                return True

        try:
            check(
                "trusted MISP: AMBER needs no confirm",
                not misp_blocked("misp:t", "amber"),
            )
            check(
                "trusted MISP: RED still blocked",
                misp_blocked("misp:t", "red", confirmed=True),
            )
            check("trusted='yes' is untrusted", misp_blocked("misp:u", "amber"))
        finally:
            ext.misp_instances = real
            os.environ.pop(env, None)
    finally:
        gr.delete(mk)
    check(
        "ext read lists MISP instances",
        isinstance((st or {}).get("misp"), dict),
        str(st)[:200],
    )
    test_endpoint(
        "POST",
        f"{base}/lookup",
        data={"collection": COLLECTION, "source": "misp:not-configured"},
        expected_status=400,
        label="POST ext/lookup unconfigured MISP instance (400)",
    )
    test_endpoint(
        "POST",
        f"{base}/import",
        data={"collection": COLLECTION, "source": "mwdb"},
        expected_status=400,
        label="POST ext/import with nothing cached (400)",
    )
    test_endpoint(
        "POST",
        "/api/file/ext/lookup_bulk",
        # never a real source: with a key set this would queue a real lookup
        data={"collection": COLLECTION, "md5s": [file_md5], "sources": ["nope"]},
        expected_status=400,
        label="POST ext/lookup_bulk unknown source (400)",
    )
    test_endpoint(
        "GET",
        "/api/file/0123456789abcdef0123456789abcdef/ext",
        params={"collection": COLLECTION},
        expected_status=404,
        label="GET ext of an unknown file (404)",
    )

    r = get_redis()
    key = f"{COLLECTION}:file:{file_md5}:ext:mb"
    r.set(
        key,
        json.dumps(
            {"source": "mb", "found": True, "fetched_at": 1, "tags": ["mirai", "elf"]}
        ),
    )
    st = test_endpoint(
        "GET", base, params={"collection": COLLECTION}, label="GET ext (cached card)"
    )
    check("ext read returns the cached card", "mb" in (st or {}).get("cards", {}))
    res = test_endpoint(
        "POST",
        f"{base}/import",
        data={"collection": COLLECTION, "source": "mb", "tags": ["mirai", "nope"]},
        label="POST ext/import (picked tags)",
    )
    check(
        "import with tags= adds only the picked card tags",
        (res or {}).get("added") == ["mb:mirai"],
        str(res),
    )
    res = test_endpoint(
        "POST",
        f"{base}/import",
        data={"collection": COLLECTION, "source": "mb"},
        label="POST ext/import (cached card)",
    )
    check(
        "import adds the rest as mb:<tag>",
        (res or {}).get("added") == ["mb:elf"],
        str(res),
    )
    check(
        "q=tag:mb:mirai finds the file",
        file_md5 in _search_file_md5s({"collection": COLLECTION, "q": "tag:mb:mirai"}),
    )
    r.delete(key)


def test_cluster_tags():
    """Cluster tags persist once on cluster metadata and remain searchable."""
    from redis import Redis
    from bsimvis.app.services.config_service import config_service

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" Cluster tags", BOLD))
    print(_color(f"{'='*60}", CYAN))

    r = Redis(
        host=os.getenv("KVROCKS_HOST", "localhost"),
        port=int(os.getenv("KVROCKS_PORT", "6666")),
        decode_responses=True,
    )
    algo = _suite_algo()
    bin_engine = config_service.get("clustering.bin_engine", "hierarchical_snn")
    bin_algo = f"{algo}:snn" if bin_engine == "hierarchical_snn" else algo
    pool_bin_style = bin_engine in ("hierarchical_uf", "hierarchical_snn")
    pool_id = f"cluster_tags_{uuid.uuid4().hex[:8]}"
    tag = f"cluster-bookmark-{uuid.uuid4().hex[:8]}"
    fixtures = [
        {
            "type": "cluster",
            "collection": COLLECTION,
            "path": "/api/cluster/list",
            "id": "tag-test-function",
            "key": f"{COLLECTION}:cluster:{algo}:tag-test-function:meta",
            "list": f"{COLLECTION}:cluster:list:{algo}",
        },
        {
            "type": "bin_cluster",
            "collection": COLLECTION,
            "path": "/api/bin_cluster/list",
            "id": "tag-test-file",
            "key": f"{COLLECTION}:bin_cluster:{bin_algo}:tag-test-file:meta",
            "list": f"{COLLECTION}:bin_cluster:list:{bin_algo}",
        },
        {
            "type": "cluster",
            "collection": f"pool:{pool_id}",
            "path": "/api/cluster/list",
            "id": "tag-test-pool",
            "key": f"global:pool:{pool_id}:cluster:{algo}:tag-test-pool:meta",
            "list": f"global:pool:{pool_id}:cluster:list:{algo}",
        },
        {
            "type": "bin_cluster",
            "collection": f"pool:{pool_id}",
            "path": "/api/bin_cluster/list",
            "id": "tag-test-pool-file",
            "tag_id": "uuid-tag-test-pool-file",
            "key": f"global:pool:{pool_id}:bin_cluster:{bin_algo + ':' if pool_bin_style else ''}uuid-tag-test-pool-file:meta",
            "list": f"global:pool:{pool_id}:bin_cluster:list{':' + bin_algo if pool_bin_style else ''}",
        },
    ]

    from bsimvis.app.services.pool_service import pool_service

    try:
        # The list routes 404 on an unknown pool, so the pool must exist.
        pool_service.create_pool(pool_id, "cluster tags", [COLLECTION], {})
        for item in fixtures:
            r.set(
                item["key"],
                json.dumps(
                    {
                        "cluster_id": item["id"],
                        "cluster_uuid": f"uuid-{item['id']}",
                        "cluster_name": f"Cluster {item['id']}",
                        "member_count": 2,
                    }
                ),
            )
            r.sadd(item["list"], item.get("tag_id", item["id"]))

            added = test_endpoint(
                "POST",
                "/api/tags/add",
                data={
                    "collection": item["collection"],
                    "entity_type": item["type"],
                    "entity_id": item.get("tag_id", item["id"]),
                    "tag": tag,
                    "algo": algo,
                },
                label=f"POST /api/tags/add ({item['type']})",
            )
            check(
                f"{item['type']} tag add succeeds",
                (added or {}).get("status") == "success",
                str(added),
            )

            # Recluster writers replace metadata; annotations must survive it.
            rebuilt_meta = json.loads(r.get(item["key"]))
            rebuilt_meta["cluster_name"] += " rebuilt"
            r.set(item["key"], json.dumps(rebuilt_meta))

            listed = test_endpoint(
                "GET",
                item["path"],
                params={
                    "collection": item["collection"],
                    "algo": algo,
                    "q": tag,
                    "show_parents": "false",
                    "show_children": "false",
                },
                label=f"GET {item['path']} (tag search)",
            )
            rows = (listed or {}).get("results", [])
            tagged = next(
                (row for row in rows if str(row.get("cluster_id")) == item["id"]), None
            )
            check(
                f"{item['type']} tag is returned by cluster search",
                tagged is not None and tag in tagged.get("user_tags", []),
                str(rows[:2]),
            )

            tag_params = {
                "collection": item["collection"],
                "algo": algo,
                "cluster_tag": '"' + tag + '"',
            }
            included = requests.get(
                BASE_URL + item["path"], params=tag_params, timeout=20
            ).json()
            check(
                "{} exact tag filter includes the cluster".format(item["type"]),
                any(
                    str(row.get("cluster_id")) == item["id"]
                    for row in included.get("results", [])
                ),
                str(included.get("results", [])[:2]),
            )
            tag_params.pop("cluster_tag")
            tag_params["exclude_cluster_tag"] = '"' + tag + '"'
            excluded = requests.get(
                BASE_URL + item["path"], params=tag_params, timeout=20
            ).json()
            check(
                "{} exclude tag filter removes the cluster".format(item["type"]),
                not any(
                    str(row.get("cluster_id")) == item["id"]
                    for row in excluded.get("results", [])
                ),
                str(excluded.get("results", [])[:2]),
            )

            if item is fixtures[0]:
                replaced_meta = json.loads(r.get(item["key"]))
                replaced_meta["cluster_uuid"] = "uuid-replacement-cluster"
                r.set(item["key"], json.dumps(replaced_meta))
                replaced = requests.get(
                    f"{BASE_URL}{item['path']}",
                    params={"collection": item["collection"], "algo": algo, "q": tag},
                    timeout=20,
                ).json()
                check(
                    "replacement cluster does not inherit the old UUID's tag",
                    not replaced.get("results"),
                    str(replaced.get("results", [])[:2]),
                )
                stale_stats = requests.get(
                    f"{BASE_URL}/api/tags/stats",
                    params={"collection": item["collection"], "tag": tag},
                    timeout=20,
                ).json()
                check(
                    "replacement cluster does not leave phantom tag statistics",
                    stale_stats.get("cluster") == 0,
                    str(stale_stats),
                )
                replaced_meta["cluster_uuid"] = f"uuid-{item['id']}"
                r.set(item["key"], json.dumps(replaced_meta))
                requests.post(
                    f"{BASE_URL}/api/tags/add",
                    json={
                        "collection": item["collection"],
                        "entity_type": item["type"],
                        "entity_id": item.get("tag_id", item["id"]),
                        "tag": tag,
                        "algo": algo,
                    },
                    timeout=20,
                ).raise_for_status()

            removed = test_endpoint(
                "POST",
                "/api/tags/remove",
                data={
                    "collection": item["collection"],
                    "entity_type": item["type"],
                    "entity_id": item.get("tag_id", item["id"]),
                    "tag": tag,
                    "algo": algo,
                },
                label=f"POST /api/tags/remove ({item['type']})",
            )
            check(
                f"{item['type']} tag remove succeeds",
                (removed or {}).get("status") == "success",
                str(removed),
            )

            after_remove = requests.get(
                f"{BASE_URL}{item['path']}",
                params={"collection": item["collection"], "algo": algo, "q": tag},
                timeout=20,
            ).json()
            check(
                f"{item['type']} tag is absent after removal",
                not any(
                    str(row.get("cluster_id")) == item["id"]
                    for row in after_remove.get("results", [])
                ),
                str(after_remove.get("results", [])[:2]),
            )
    finally:
        for item in fixtures:
            r.srem(item["list"], item.get("tag_id", item["id"]))
            r.delete(item["key"])
        r.delete(f"{COLLECTION}:cluster_tags")
        r.delete(f"global:pool:{pool_id}:cluster_tags")
        r.hdel(f"{COLLECTION}:tags_metadata", tag)
        r.hdel(f"global:pool:{pool_id}:tags_metadata", tag)
        pool_service.delete_pool(pool_id)


def test_cluster_rename():
    """Renaming a cluster by uuid sticks, is remembered for rebuilds, and resets."""
    from bsimvis.app.services.cluster_utils import ClusterNameKeeper
    from bsimvis.app.services.collection_config import resolve_collection_algo
    from bsimvis.app.services.redis_client import get_redis

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" Cluster rename", BOLD))
    print(_color(f"{'='*60}", CYAN))

    r = get_redis()
    collection = f"rename_{uuid.uuid4().hex[:8]}"
    algo = resolve_collection_algo(collection, None)
    fids = [f"{collection}:func:md5{i}:0x{i}" for i in range(3)]
    c_uuid = "rn" + uuid.uuid4().hex[:8]
    meta_key = f"{collection}:cluster:{algo}:9:meta"
    keys = [f"{f}:meta" for f in fids] + [
        meta_key,
        f"{collection}:cluster:{algo}:9:members",
        f"{collection}:cluster:list:{algo}",
        f"{collection}:cluster_names:func",
    ]
    try:
        for f in fids:
            r.set(f"{f}:meta", json.dumps({"function_name": "f"}))
        r.sadd(f"{collection}:cluster:{algo}:9:members", *fids)
        r.sadd(f"{collection}:cluster:list:{algo}", "9")
        r.set(
            meta_key,
            json.dumps(
                {"cluster_id": "9", "cluster_uuid": c_uuid, "cluster_name": "auto"}
            ),
        )
        body = {"collection": collection, "algo": algo, "cluster_uuid": c_uuid}
        res = test_endpoint(
            "POST",
            "/api/cluster/meta",
            data={**body, "cluster_name": "analyst name"},
            label="POST /api/cluster/meta (by uuid)",
        )
        check(
            "rename by uuid succeeds", (res or {}).get("status") == "success", str(res)
        )
        meta = json.loads(r.get(meta_key))
        check(
            "renamed cluster is flagged custom",
            meta.get("cluster_name") == "analyst name" and meta.get("is_custom_name"),
            str(meta),
        )
        # A rebuild gives the same members a new cluster label: the name follows them.
        keeper = ClusterNameKeeper(r, collection, "func", algo, {"77": fids})
        check(
            "analyst name is remembered for the next build",
            keeper.pick("77", "auto") == ("analyst name", True),
            str(keeper.names),
        )
        res = test_endpoint(
            "POST",
            "/api/cluster/meta",
            data={**body, "cluster_name": ""},
            label="POST /api/cluster/meta (reset)",
        )
        meta = json.loads(r.get(meta_key))
        check(
            "empty name resets to the build name",
            meta.get("cluster_name") == "auto" and not meta.get("is_custom_name"),
            str(meta),
        )
        keeper = ClusterNameKeeper(r, collection, "func", algo, {"77": fids})
        check("reset forgets the saved name", not keeper.names, str(keeper.names))
    finally:
        r.delete(*keys)


def test_function_search_unindexed_cluster():
    """?cluster_uuid= / ?cluster_id= find a cluster with no idx:func bucket.

    hierarchical_uf indexes a function only under its cohesion-cut primary
    cluster, so a low-cohesion ancestor has :meta + :members but no bucket.
    Search must fall back to its :members set instead of returning 0.
    """
    from bsimvis.app.services.collection_config import resolve_collection_algo
    from bsimvis.app.services.redis_client import get_redis

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" Function search on unindexed cluster", BOLD))
    print(_color(f"{'='*60}", CYAN))

    r = get_redis()
    collection = f"unindexed_cluster_{uuid.uuid4().hex[:8]}"
    algo = resolve_collection_algo(collection, None)
    fids = [f"{collection}:func:md5{i}:0x{i}" for i in range(2)]
    c_uuid = "lowcoh" + uuid.uuid4().hex[:6]
    keys = [f"{fid}:meta" for fid in fids] + [
        f"{collection}:cluster:{algo}:7:meta",
        f"{collection}:cluster:{algo}:7:members",
        f"{collection}:cluster:tree_links:{algo}",
    ]
    try:
        for i, fid in enumerate(fids):
            r.set(
                f"{fid}:meta",
                json.dumps(
                    {
                        "function_id": fid,
                        "function_name": f"f{i}",
                        "file_md5": f"md5{i}",
                    }
                ),
            )
        r.set(
            f"{collection}:cluster:{algo}:7:meta",
            json.dumps(
                {"cluster_id": 7, "cluster_uuid": c_uuid, "cohesion_score": 0.2}
            ),
        )
        r.sadd(f"{collection}:cluster:{algo}:7:members", *fids)
        r.set(
            f"{collection}:cluster:tree_links:{algo}",
            json.dumps([{"parent": 9, "child": 7, "lambda": 1.0, "size": 2}]),
        )
        for field, val in (("cluster_uuid", c_uuid), ("cluster_id", "7")):
            body = test_endpoint(
                "GET",
                "/api/function/search",
                params={"collection": collection, field: val},
                label=f"GET /api/function/search ({field} unindexed)",
            )
            found = sorted(
                f.get("id") or f.get("function_id")
                for f in (body or {}).get("functions", [])
            )
            check(
                f"function search ?{field}= finds unindexed cluster members",
                (body or {}).get("total") == 2 and found == fids,
                f"total={(body or {}).get('total')} found={found}",
            )
        body = test_endpoint(
            "GET",
            "/api/function/search",
            params={"collection": collection, "cluster_uuid": "no-such-uuid"},
            label="GET /api/function/search (unknown cluster_uuid)",
        )
        check(
            "unknown cluster_uuid still returns 0",
            (body or {}).get("total") == 0,
            str(body)[:200],
        )
    finally:
        r.delete(*keys)


def test_function_live_discovery():
    """/api/similarity/discover + /discover/persist on a synthetic collection.

    Vectors are 10 unit-tf features each, so unweighted cosine = shared / 10:
    B shares 7 (0.7, below the 0.9 build threshold, above the discovery floor),
    C shares 10 (1.0, stored up front), D shares 3 (0.3, below the floor).
    """
    from bsimvis.app.services.pool_service import pool_service
    from bsimvis.app.services.redis_client import get_redis

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" Live below-threshold similarity discovery", BOLD))
    print(_color(f"{'='*60}", CYAN))

    r = get_redis()
    coll = f"live_disc_{uuid.uuid4().hex[:8]}"
    algo = "unweighted_cosine"  # the fixture's scores are unweighted arithmetic
    r.hset(
        f"global:collection:{coll}:meta",
        mapping={"algo": algo, "min_features": 5, "min_score": 0.9},
    )
    feats = [f"h{i:02d}" for i in range(20)]
    funcs = {
        "a": feats[0:10],
        "b": feats[0:7] + feats[10:13],
        "c": feats[0:10],
        "d": feats[0:3] + feats[13:20],
    }
    fid = {k: f"{coll}:func:md5{k}:00{k}" for k in funcs}
    for k, fs in funcs.items():
        f = fid[k]
        r.zadd(f"{f}:vec:tf", {h: 1 for h in fs})
        r.set(f"{f}:vec:norm", str(len(fs) ** 0.5))
        r.zadd(f"{coll}:idx:func:bsim_features_count", {f: len(fs)})
        r.sadd(f"{coll}:all_functions", f)
        r.set(
            f"{f}:meta",
            json.dumps(
                {
                    "function_id": f,
                    "function_name": f"fn_{k}",
                    "file_md5": f"md5{k}",
                    "entrypoint_address": f"00{k}",
                }
            ),
        )
        for h in fs:
            r.zadd(f"{coll}:feature:{h}:functions", {f: 1})
    # Partner filter fixture: only B carries func tag `keepme`.
    r.sadd(f"{coll}:idx:func:tags:keepme", fid["b"])
    r.sadd(f"{coll}:reg:func:tags", f"{coll}:idx:func:tags:keepme")
    # C is an existing stored edge.
    stored_sid = f"{coll}:sim:{algo}:md5c:00c::md5a:00a"
    r.zadd(f"{coll}:sim:score:{algo}", {stored_sid: 1.0})

    anchor = {"collection": coll, "md5": "md5a", "address": "00a"}
    score_key = f"{coll}:sim:score:{algo}"

    body = (
        test_endpoint(
            "GET",
            "/api/similarity/discover",
            params=dict(anchor, min_score="0.01"),
            label="GET /api/similarity/discover",
        )
        or {}
    )
    ids = [p.get("id2") for p in body.get("pairs", [])]
    floor = body.get("floor")
    check(
        "discover: min_score clamps up to the discovery floor",
        floor is not None and body.get("min_score") == floor,
        str({k: body.get(k) for k in ("min_score", "floor")}),
    )
    check(
        "discover: sub-threshold partner found live, stored/self/below-floor left out",
        ids == [fid["b"]]
        and body["pairs"][0].get("live") is True
        and abs(body["pairs"][0]["score"] - 0.7) < 1e-6,
        f"ids={ids} floor={floor}",
    )
    check(
        "discover: writes no similarity",
        r.zcard(score_key) == 1,
        f"zcard={r.zcard(score_key)}",
    )

    kept = (
        test_endpoint(
            "GET",
            "/api/similarity/discover",
            params=dict(anchor, func_tag="keepme"),
            label="GET /api/similarity/discover (func_tag)",
        )
        or {}
    )
    dropped = (
        test_endpoint(
            "GET",
            "/api/similarity/discover",
            params=dict(anchor, exclude_func_tag="keepme"),
            label="GET /api/similarity/discover (exclude_func_tag)",
        )
        or {}
    )
    check(
        "discover: partner filters use function-search semantics",
        [p["id2"] for p in kept.get("pairs", [])] == [fid["b"]]
        and dropped.get("total") == 0,
        f"kept={kept.get('total')} dropped={dropped.get('total')}",
    )

    saved = (
        test_endpoint(
            "POST",
            "/api/similarity/discover/persist",
            data=dict(anchor, partner_ids=[fid["b"], fid["c"], fid["d"]]),
            label="POST /api/similarity/discover/persist",
        )
        or {}
    )
    reasons = {s["id"]: s["reason"] for s in saved.get("skipped", [])}
    check(
        "persist: saves B, skips stored C and below-floor D",
        [s["id"] for s in saved.get("saved", [])] == [fid["b"]]
        and reasons == {fid["c"]: "already_stored", fid["d"]: "below_floor"},
        str(saved)[:300],
    )
    new_sid = f"{coll}:sim:{algo}:md5b:00b::md5a:00a"
    doc = json.loads(r.get(new_sid) or "{}")
    check(
        "persist: one real edge, tagged discovered",
        r.zcard(score_key) == 2 and "discovered" in (doc.get("user_tags") or []),
        f"zcard={r.zcard(score_key)} user_tags={doc.get('user_tags')}",
    )
    found = (
        test_endpoint(
            "GET",
            "/api/similarity/search",
            params={
                "collection": coll,
                "md5": "md5a",
                "address": "00a",
                "min_score": "0.5",
                "sim_tag": "discovered",
            },
            label="GET /api/similarity/search (sim_tag=discovered)",
        )
        or {}
    )
    check(
        "persist: saved edge visible to /api/similarity/search",
        found.get("total") == 1,
        f"total={found.get('total')}",
    )
    again = (
        test_endpoint(
            "GET",
            "/api/similarity/discover",
            params=anchor,
            label="GET /api/similarity/discover (after save)",
        )
        or {}
    )
    check(
        "discover: a saved partner is no longer live",
        again.get("total") == 0,
        f"total={again.get('total')}",
    )

    # Under min_features: partners are the cross-binary FunctionID bucket mates (1.0).
    for k in ("e", "f"):
        f = f"{coll}:func:md5{k}:00{k}"
        r.zadd(f"{f}:vec:tf", {"h00": 1, "h01": 1})
        r.zadd(f"{coll}:idx:func:bsim_features_count", {f: 2})
        r.set(f"{f}:funcid", "fidhash")
        r.sadd(f"{coll}:funcid:fidhash", f)
        r.set(
            f"{f}:meta",
            json.dumps({"function_id": f, "function_name": f"fn_{k}"}),
        )
    small = (
        test_endpoint(
            "GET",
            "/api/similarity/discover",
            params={"collection": coll, "md5": "md5e", "address": "00e"},
            label="GET /api/similarity/discover (under min_features)",
        )
        or {}
    )
    check(
        "discover: a function under min_features lists its FunctionID mates",
        small.get("below_min_features") is True
        and [p["id2"] for p in small.get("pairs", [])] == [f"{coll}:func:md5f:00f"]
        and small["pairs"][0]["score"] == 1.0,
        str({k: small.get(k) for k in ("below_min_features", "total")}),
    )

    # Same-file FunctionID mate: listed only with same_file=1 (the build stores none).
    g = f"{coll}:func:md5e:00g"
    r.zadd(f"{g}:vec:tf", {"h00": 1, "h01": 1})
    r.zadd(f"{coll}:idx:func:bsim_features_count", {g: 2})
    r.set(f"{g}:funcid", "fidhash")
    r.sadd(f"{coll}:funcid:fidhash", g)
    r.set(f"{g}:meta", json.dumps({"function_id": g, "function_name": "fn_g"}))
    same = (
        test_endpoint(
            "GET",
            "/api/similarity/discover",
            params={
                "collection": coll,
                "md5": "md5e",
                "address": "00e",
                "same_file": "1",
            },
            label="GET /api/similarity/discover (same_file)",
        )
        or {}
    )
    check(
        "discover: same_file adds the same-file FunctionID mate, default leaves it out",
        sorted(p["id2"] for p in same.get("pairs", []))
        == sorted([f"{coll}:func:md5f:00f", g])
        and [p["id2"] for p in small.get("pairs", [])] == [f"{coll}:func:md5f:00f"],
        str(sorted(p["id2"] for p in same.get("pairs", []))),
    )

    # Pool scope: sweeps member collections, persists into the pool namespace.
    pool_id = f"live_disc_pool_{uuid.uuid4().hex[:6]}"
    pool_service.create_pool(
        pool_id, pool_id, [coll], {"func_sim_params": {"algo": algo, "min_features": 5}}
    )
    pooled = (
        test_endpoint(
            "GET",
            "/api/similarity/discover",
            params=dict(anchor, pool=pool_id),
            label="GET /api/similarity/discover (pool)",
        )
        or {}
    )
    pool_ids = sorted(p["id2"] for p in pooled.get("pairs", []))
    check(
        "discover (pool): finds B and C, the pool has no stored edges yet",
        pool_ids == sorted([fid["b"], fid["c"]]),
        f"ids={pool_ids}",
    )
    psaved = (
        test_endpoint(
            "POST",
            "/api/similarity/discover/persist",
            data=dict(anchor, pool=pool_id, partner_ids=[fid["b"]]),
            label="POST /api/similarity/discover/persist (pool)",
        )
        or {}
    )
    check(
        "persist (pool): edge lands in the pool namespace",
        len(psaved.get("saved", [])) == 1
        and r.zcard(f"global:pool:{pool_id}:sim:score") == 1,
        str(psaved)[:200],
    )


UPLOAD_FIRST_SEEN = "2024-03-05T10:00:00Z"


def test_cluster_timeline():
    """Member dates on cluster meta: backfill, activity sorts, date filters, overview.

    The fixture forms no reliable cluster, so this writes two synthetic clusters
    (and their member file metas) into a collection of their own.
    """
    from redis import Redis
    from bsimvis.app.routes.bin_cluster import bin_cluster_algo
    from bsimvis.app.services.index_service import parse_timestamp

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" Cluster timeline", BOLD))
    print(_color(f"{'='*60}", CYAN))

    r = Redis(
        host=os.getenv("KVROCKS_HOST", "localhost"),
        port=int(os.getenv("KVROCKS_PORT", "6666")),
        decode_responses=True,
    )
    if file_md5:
        stored = json.loads(r.get(f"{COLLECTION}:file:{file_md5}:meta") or "{}")
        check(
            "upload first_seen param is stored as epoch ms",
            stored.get("first_seen") == parse_timestamp(UPLOAD_FIRST_SEEN),
            str(stored.get("first_seen")),
        )

    coll = f"{COLLECTION}_timeline"
    algo = bin_cluster_algo(coll, None, "overall", "file")
    day = 86_400_000
    now = int(time.time() * 1000)
    files = {
        "a" * 32: {"entry_date": now - 2 * day, "first_seen": "2020-01-05"},
        "b" * 32: {"entry_date": now - 100 * day, "last_seen": "2021-03-01"},
        "c" * 32: {"entry_date": now - 200 * day},
    }
    clusters = {"tl-new": ["a" * 32, "b" * 32], "tl-old": ["c" * 32]}
    keys = [f"{coll}:bin_cluster:list:{algo}"]
    for md5, meta in files.items():
        keys.append(f"{coll}:file:{md5}:meta")
        r.set(keys[-1], json.dumps({"file_md5": md5, **meta}))
    for cid, md5s in clusters.items():
        base = f"{coll}:bin_cluster:{algo}:{cid}"
        keys += [f"{base}:meta", f"{base}:members"]
        r.set(
            f"{base}:meta",
            json.dumps(
                {
                    "cluster_id": cid,
                    "cluster_uuid": f"uuid-{cid}",
                    "cluster_name": cid,
                    "member_count": len(md5s),
                    "cohesion_score": 0.9,
                }
            ),
        )
        r.sadd(f"{base}:members", *[f"{coll}:file:{m}" for m in md5s])
        r.sadd(keys[0], cid)

    def rows(**params):
        body = test_endpoint(
            "GET",
            "/api/bin_cluster/list",
            params={"collection": coll, "limit": 10, **params},
            label=f"GET /api/bin_cluster/list (timeline {params})",
        )
        return (body or {}).get("results") or []

    try:
        before = rows(sort_by="active")
        check(
            "a cluster built before the timeline lists without dates",
            len(before) == 2 and all(x.get("last_added") is None for x in before),
            str([(x.get("cluster_id"), x.get("last_added")) for x in before]),
        )
        res = test_endpoint(
            "POST",
            "/api/bin_cluster/timeline/backfill",
            data={"collection": coll},
            label="POST /api/bin_cluster/timeline/backfill",
        )
        wait_for_pipeline(
            (res or {}).get("job_id"), banner=" Wait for timeline backfill"
        )

        got = rows(sort_by="active")
        new = next((x for x in got if x.get("cluster_id") == "tl-new"), {})
        tl = new.get("timeline") or {}
        check(
            "backfill stores the member timeline",
            (tl.get("entry_date") or {}).get("n") == 2
            and new.get("first_added") == now - 100 * day
            and new.get("last_added") == now - 2 * day,
            json.dumps(new.get("timeline")),
        )
        check(
            "first/last seen span both seen fields",
            new.get("first_seen") == parse_timestamp("2020-01-05")
            and new.get("last_seen") == parse_timestamp("2021-03-01"),
            f"{new.get('first_seen')} {new.get('last_seen')}",
        )
        check(
            "sort_by=active puts the cluster with new members first",
            [x.get("cluster_id") for x in got] == ["tl-new", "tl-old"]
            and new.get("new_members") == 1,
            str([(x.get("cluster_id"), x.get("new_members")) for x in got]),
        )
        asc = rows(sort_by="last_added", sort_order="asc")
        check(
            "sort_by=last_added asc puts the quiet cluster first",
            [x.get("cluster_id") for x in asc] == ["tl-old", "tl-new"],
            str([x.get("cluster_id") for x in asc]),
        )
        since = time.strftime("%Y-%m-%d", time.gmtime((now - 50 * day) / 1000))
        for label, params, want in (
            ("min_last_added", {"min_last_added": since}, ["tl-new"]),
            ("max_last_added", {"max_last_added": since}, ["tl-old"]),
            ("max_first_added", {"max_first_added": since}, ["tl-new", "tl-old"]),
            ("min_new", {"min_new": 1}, ["tl-new"]),
            ("min_last_seen", {"min_last_seen": "2021-01-01"}, ["tl-new"]),
            ("max_first_seen", {"max_first_seen": "2019-12-31"}, []),
        ):
            ids = sorted(x.get("cluster_id") for x in rows(**params))
            check(f"bin_cluster/list {label} filter", ids == want, str(ids))
        test_endpoint(
            "GET",
            "/api/bin_cluster/list",
            params={"collection": coll, "min_last_added": "not-a-date"},
            expected_status=400,
            label="GET /api/bin_cluster/list bad date -> 400",
        )
        ov = test_endpoint(
            "GET",
            "/api/index/collection/overview",
            params={"collection": coll, "axis": "overall", "refresh": "true"},
            label="GET /api/index/collection/overview (timeline)",
        )
        ov = ov if isinstance(ov, dict) else {}
        check(
            "overview ranks most active and recently changed families",
            [f.get("cid") for f in ov.get("active") or []] == ["tl-new"]
            and [f.get("cid") for f in ov.get("changed") or []] == ["tl-new", "tl-old"],
            f"active={[f.get('cid') for f in ov.get('active') or []]} changed={[f.get('cid') for f in ov.get('changed') or []]}",
        )
        check(
            "overview ranks families by last seen and sends date histograms",
            [f.get("cid") for f in ov.get("seen") or []] == ["tl-new"]
            and set(ov.get("dates") or {}) == {"entry_date", "first_seen", "last_seen"},
            f"seen={[f.get('cid') for f in ov.get('seen') or []]} dates={list(ov.get('dates') or {})}",
        )
    finally:
        r.delete(*keys)


def test_cluster_response_contract():
    """Guards the response shape the unified search and homepage read.

    Both cluster listings page under "results", and a row spells its size
    `count` — not `member_count`. The service layer calls it `member_count`
    (cluster_service.py:847) but both routes rename it on the way out
    (cluster.py:604, bin_cluster.py:481), and every consumer reads the renamed
    one: the homepage panel (home.py:136) and the dashboard's renderer and
    sort key (dashboard.js:318, 3515). If either is renamed, this fails instead
    of the homepage silently rendering an empty panel.

    This asserted `member_count` until the fixture started forming clusters --
    with no rows the check never ran, so it never got to be wrong out loud.
    """
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" Cluster response contract", BOLD))
    print(_color(f"{'='*60}", CYAN))

    for path in ("/api/cluster/list", "/api/bin_cluster/list"):
        body = test_endpoint("GET", path, params={"collection": COLLECTION, "limit": 5})
        rows = body.get("results") if isinstance(body, dict) else None
        check(
            f"{path} pages under 'results'",
            isinstance(rows, list),
            f"keys={sorted(body) if isinstance(body, dict) else body}",
        )
        if rows:
            check(
                f"{path} rows carry count",
                "count" in rows[0],
                f"keys={sorted(rows[0])}",
            )

    # The Avg Funcs column sorts through sort_by=functions. An unknown sort key
    # falls back to cluster_id order, so the column would look sortable and do
    # nothing.
    body = test_endpoint(
        "GET",
        "/api/bin_cluster/list",
        params={
            "collection": COLLECTION,
            "limit": 20,
            "sort_by": "functions",
            "sort_order": "desc",
        },
    )
    rows = body.get("results") if isinstance(body, dict) else None
    check(
        "/api/bin_cluster/list accepts sort_by=functions",
        isinstance(rows, list),
        f"keys={sorted(body) if isinstance(body, dict) else body}",
    )
    avgs = [(r.get("function_count_stats") or {}).get("avg") or 0 for r in (rows or [])]
    check(
        "/api/bin_cluster/list sort_by=functions orders by average function count",
        avgs == sorted(avgs, reverse=True),
        f"avgs={avgs}",
    )

    # Relevance is the overview's Families rank, and the default sort.
    rels = {}
    for label, extra in (
        ("sort_by=relevance", {"sort_by": "relevance"}),
        ("default", {}),
    ):
        body = test_endpoint(
            "GET",
            "/api/bin_cluster/list",
            params={"collection": COLLECTION, "limit": 50, **extra},
        )
        rows = (body.get("results") if isinstance(body, dict) else None) or []
        rels[label] = [r.get("relevance") for r in rows]
        check(
            f"/api/bin_cluster/list {label} orders by descending relevance",
            all(isinstance(v, (int, float)) for v in rels[label])
            and rels[label] == sorted(rels[label], reverse=True),
            f"rels={rels[label]}",
        )
    vals = rels["sort_by=relevance"]
    if vals:
        # Above the lowest row: it must go. One distinct value: above all of them.
        distinct = sorted(set(vals))
        floor = distinct[1] if len(distinct) > 1 else distinct[0] + 0.01
        body = test_endpoint(
            "GET",
            "/api/bin_cluster/list",
            params={"collection": COLLECTION, "limit": 50, "min_relevance": floor},
        )
        got = [r.get("relevance") for r in (body.get("results") or [])]
        check(
            "/api/bin_cluster/list min_relevance drops lower clusters",
            all(v >= floor for v in got)
            and len(got) == sum(v >= floor for v in vals) < len(vals),
            f"floor={floor} got={got}",
        )


def test_cluster_expansion_and_bin_sim_cluster_filter():
    """The cluster detail view and the bin-sim cluster filter, at the API level.

    The view asks list_clusters for one cluster plus its ancestors, its subtree
    and its members in a single call -- show_parents / show_children /
    show_members were implemented but undocumented, so nothing guarded them.
    The filter is the other half: bin_sim pair docs carry no cluster field, so
    ?bin_cluster_uuid= resolves through the file-level cluster index and
    bin_sim:involves instead. If either stops working the UI degrades quietly
    -- an empty hierarchy, or a filter that silently returns everything.

    The fixture may or may not form clusters, so these assert status and shape,
    and only check filter semantics when there is a cluster to check with.
    """
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" Cluster expansion + bin_sim cluster filter", BOLD))
    print(_color(f"{'='*60}", CYAN))

    expand = {
        "collection": COLLECTION,
        "show_parents": "true",
        "show_children": "true",
        "show_members": "true",
        "limit": 50,
    }

    for path in ("/api/cluster/list", "/api/bin_cluster/list"):
        body = test_endpoint("GET", path, params=expand)
        rows = body.get("results") if isinstance(body, dict) else None
        check(
            f"{path} accepts the expansion flags",
            isinstance(rows, list),
            f"keys={sorted(body) if isinstance(body, dict) else body}",
        )
        if rows:
            check(
                f"{path} rows carry a parent link",
                "parent" in rows[0],
                f"keys={sorted(rows[0])}",
            )
            check(
                f"{path} show_members returns direct_members",
                isinstance(rows[0].get("direct_members"), list),
                f"direct_members={type(rows[0].get('direct_members')).__name__}",
            )

    # --- ?parent=, the detail view's one-level tree fetch --------------------

    # The detail view stopped asking for every cluster in the collection to
    # draw its sidebar; it walks the tree one level at a time through this
    # filter. An unrecognised param would be ignored and hand the view the
    # whole listing back, which is the regression this guards.
    for path in ("/api/cluster/list", "/api/bin_cluster/list"):
        all_rows = test_endpoint(
            "GET", path, params={"collection": COLLECTION, "limit": 50}
        )
        rows = (all_rows.get("results") or []) if isinstance(all_rows, dict) else []
        check(
            f"{path} rows say whether they have children",
            not rows or "has_children" in rows[0],
            f"keys={sorted(rows[0]) if rows else 'no rows'}",
        )
        orphan = test_endpoint(
            "GET",
            path,
            params={"collection": COLLECTION, "limit": 50, "parent": "no-such-parent"},
        )
        orphan_rows = (orphan.get("results") or []) if isinstance(orphan, dict) else []
        check(
            f"{path} ?parent= of an unknown cluster returns nothing",
            isinstance(orphan_rows, list) and not orphan_rows,
            f"rows={len(orphan_rows)} (unfiltered={len(rows)})",
        )
        parented = next((r for r in rows if r.get("parent")), None)
        if parented:
            kids = test_endpoint(
                "GET",
                path,
                params={
                    "collection": COLLECTION,
                    "limit": 50,
                    "parent": str(parented["parent"]),
                },
            )
            kid_rows = (kids.get("results") or []) if isinstance(kids, dict) else []
            check(
                f"{path} ?parent= returns that cluster's direct children only",
                kid_rows
                and all(
                    str(k.get("parent")) == str(parented["parent"]) for k in kid_rows
                ),
                f"parents={sorted({str(k.get('parent')) for k in kid_rows})}",
            )

    # --- the Metadata tab's inputs ------------------------------------------

    # The cluster detail view's Metadata tab draws one pie per distribution and
    # a min/average/max of functions per member. Every one of them is read off
    # this listing, so a renamed key blanks the tab rather than erroring.
    meta_rows = test_endpoint(
        "GET",
        "/api/bin_cluster/list",
        params={"collection": COLLECTION, "limit": 5, "with_stats": "true"},
    )
    meta_rows = (meta_rows.get("results") or []) if isinstance(meta_rows, dict) else []
    if meta_rows:
        row = meta_rows[0]
        missing = [
            k
            for k in (
                "tag_distribution",
                "filename_distribution",
                "md5_distribution",
                "function_count_stats",
            )
            if k not in row
        ]
        check(
            "bin cluster rows carry every distribution the Metadata tab draws",
            not missing,
            f"missing={missing}",
        )
        check(
            "retired yara/avtype/filetype/ccip distributions are gone from the response (plan D5a)",
            not any(
                k in row
                for k in (
                    "yara_distribution",
                    "avtype_distribution",
                    "filetype_distribution",
                    "ccip_distribution",
                )
            ),
            f"row keys={sorted(row)}",
        )
        stats = row.get("function_count_stats")
        check(
            "with_stats fills in the function-count spread",
            isinstance(stats, dict)
            and (not stats or {"min", "avg", "max", "files"} <= set(stats)),
            f"function_count_stats={stats!r}",
        )
        if isinstance(stats, dict) and stats:
            check(
                "the function-count spread is ordered min <= avg <= max",
                stats["min"] <= stats["avg"] <= stats["max"],
                f"function_count_stats={stats!r}",
            )

    # --- the file-similarity threshold the UI inherits -----------------------

    cfg = test_endpoint("GET", "/api/index/config")
    sim_cfg = cfg.get("similarity") if isinstance(cfg, dict) else None
    check(
        "config exposes similarity.file_min_score",
        isinstance(sim_cfg, dict) and "file_min_score" in sim_cfg,
        f"similarity keys={sorted(sim_cfg) if isinstance(sim_cfg, dict) else sim_cfg}",
    )
    # It is a separate number from min_score on purpose: min_score is the gate
    # function edges are built at, and file pairs have no score gate at build
    # time. The file views hardcoded 0.9 and hid most of what had been computed.
    if isinstance(sim_cfg, dict) and "file_min_score" in sim_cfg:
        check(
            "file_min_score is a usable threshold",
            isinstance(sim_cfg["file_min_score"], (int, float))
            and 0 <= float(sim_cfg["file_min_score"]) <= 1,
            f"file_min_score={sim_cfg['file_min_score']!r}",
        )

    # The weighting stored file scores were built with. The UI has to read it
    # rather than assume, since a score built as match coverage is not
    # comparable with a similarity mean.
    check(
        "config exposes similarity.unweighted_match as a boolean",
        isinstance(sim_cfg, dict) and isinstance(sim_cfg.get("unweighted_match"), bool),
        f"unweighted_match={(sim_cfg or {}).get('unweighted_match')!r}",
    )

    # --- bin_sim ?bin_cluster_uuid= -----------------------------------------

    # An uuid that matches nothing must return nothing, not everything. This is
    # the failure mode of an unrecognised filter param.
    unfiltered = test_endpoint(
        "GET", "/api/bin_sim/search", params={"collection": COLLECTION, "limit": 5}
    )
    bogus = test_endpoint(
        "GET",
        "/api/bin_sim/search",
        params={
            "collection": COLLECTION,
            "limit": 5,
            "bin_cluster_uuid": "no-such-cluster-uuid-0000",
        },
    )
    unfiltered_total = unfiltered.get("total", 0) if isinstance(unfiltered, dict) else 0
    # Without this the check below passes on an endpoint that returns nothing at
    # all, which is exactly the bug it is supposed to catch the other half of.
    check(
        "there are pairs to filter in the first place",
        unfiltered_total > 0,
        f"unfiltered total={unfiltered_total}",
    )
    bogus_rows = bogus.get("results") if isinstance(bogus, dict) else None
    check(
        "bin_sim rejects an unknown cluster uuid instead of ignoring it",
        isinstance(bogus_rows, list) and not bogus_rows and unfiltered_total > 0,
        f"bogus total={bogus.get('total') if isinstance(bogus, dict) else bogus}, "
        f"unfiltered total={unfiltered_total}",
    )

    clusters = test_endpoint(
        "GET",
        "/api/bin_cluster/list",
        params={"collection": COLLECTION, "limit": 5, "show_members": "true"},
    )
    cluster_rows = (clusters.get("results") or []) if isinstance(clusters, dict) else []
    target = next(
        (c for c in cluster_rows if c.get("cluster_uuid") and c.get("direct_members")),
        None,
    )
    if not target:
        # Two binaries rarely cluster, so this is the normal outcome here. The
        # positive direction of the filter -- that it returns the *right* pairs,
        # not merely fewer -- is therefore unproven by this fixture; it only
        # runs against data with clustered binaries.
        print(
            f"  {DIM}no clustered binaries in the fixture; filter semantics skipped{RESET}"
        )
        return

    member_md5s = {
        m.get("file_md5") for m in target["direct_members"] if m.get("file_md5")
    }
    filtered = test_endpoint(
        "GET",
        "/api/bin_sim/search",
        params={
            "collection": COLLECTION,
            "limit": 50,
            "bin_cluster_uuid": target["cluster_uuid"],
        },
    )
    rows = (filtered.get("results") or []) if isinstance(filtered, dict) else []
    check(
        "bin_sim cluster filter narrows the result set",
        (filtered.get("total", 0) if isinstance(filtered, dict) else 0)
        <= (unfiltered.get("total", 0) if isinstance(unfiltered, dict) else 0),
        f"filtered={filtered.get('total')} unfiltered={unfiltered.get('total')}",
    )
    if rows and member_md5s:
        offenders = [
            r for r in rows if not ({r.get("md5_a"), r.get("md5_b")} & member_md5s)
        ]
        check(
            "every returned pair has a side inside the cluster",
            not offenders,
            f"{len(offenders)}/{len(rows)} pairs had neither side in the cluster",
        )


def test_incremental_hierarchical_cluster_equivalence():
    """A real second-batch insertion must match a forced full rebuild."""
    from bsimvis.app.services.cluster_service import cluster_service
    from bsimvis.app.services.redis_client import get_redis

    algo = _suite_algo()
    collection = f"incremental_cluster_{uuid.uuid4().hex[:8]}"
    batch_1, batch_2 = "batch-1", "batch-2"
    r = get_redis()
    state_base = f"{collection}:cluster:hier:{algo}"
    score_key = f"{collection}:sim:score:{algo}"

    def fid(label):
        return f"{collection}:func:{label}"

    def add_batch(batch, labels, edges):
        for label in labels:
            function_id = fid(label)
            r.sadd(f"{collection}:batch:{batch}:functions", function_id)
            r.set(
                f"{function_id}:meta",
                json.dumps(
                    {
                        "function_id": function_id,
                        "function_name": label,
                        "file_md5": label,
                        "bsim_features_count": 10,
                    }
                ),
            )
        for left, right, score in edges:
            sid = f"{collection}:sim:{algo}:{left}::{right}"
            r.zadd(score_key, {sid: score})
            r.sadd(f"{collection}:sim:involves:func:{left}", sid)
            r.sadd(f"{collection}:sim:involves:func:{right}", sid)

    def memberships():
        return {
            frozenset(
                m.decode() if isinstance(m, bytes) else m
                for m in r.smembers(f"{collection}:cluster:{algo}:{cid}:members")
            )
            for raw in r.smembers(f"{collection}:cluster:list:{algo}")
            for cid in [raw.decode() if isinstance(raw, bytes) else raw]
        }

    # This exercises hierarchical_uf specifically, which isn't the configured
    # default engine -- pin it for the duration instead of relying on config.
    from bsimvis.app.services.config_service import config_service

    clustering_cfg = config_service._config.setdefault("clustering", {})
    prior_engine = clustering_cfg.get("engine")
    clustering_cfg["engine"] = "hierarchical_uf"

    try:
        add_batch(batch_1, ("a", "b", "c"), (("a", "b", 0.95), ("b", "c", 0.90)))
        initial_ok = cluster_service.run_clustering(collection, algo=algo)
        old_ids = r.hgetall(f"{state_base}:nodeids")

        add_batch(batch_2, ("d", "e"), (("d", "e", 0.99), ("c", "d", 0.88)))
        incremental_ok = cluster_service.run_clustering(
            collection, algo=algo, batch_uuid=batch_2
        )
        incremental = memberships()
        stable_ids = r.hgetall(f"{state_base}:nodeids")

        full_ok = cluster_service.run_clustering(collection, algo=algo)
        full = memberships()

        check(
            "incremental hierarchical state survives a real second-batch insertion",
            initial_ok
            and incremental_ok
            and bool(old_ids)
            and all(
                stable_ids.get(edge) == node_id for edge, node_id in old_ids.items()
            ),
            f"{len(old_ids)} prior defining edge id(s)",
        )
        check(
            "incremental hierarchical memberships match a forced full rebuild",
            full_ok and incremental == full,
            f"{len(incremental)} incremental / {len(full)} full cluster(s)",
        )
    finally:
        if prior_engine is None:
            clustering_cfg.pop("engine", None)
        else:
            clustering_cfg["engine"] = prior_engine
        cluster_service.clear_clustering(collection, algo)
        cursor = 0
        while True:
            cursor, keys = r.scan(cursor, match=f"{collection}:*", count=1000)
            if keys:
                r.delete(*keys)
            if cursor == 0:
                break


def test_bin_cluster_uuid_history():
    """File cluster notes + bookmarks survive rebuilds: an unchanged cluster
    keeps its uuid, a merged one leaves a history record whose tags and notes
    are proposed on (and copied to) its successor."""
    from bsimvis.app.services.bin_cluster_service import bin_cluster_service
    from bsimvis.app.services.redis_client import get_redis

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" File cluster uuid history", BOLD))
    print(_color(f"{'='*60}", CYAN))

    algo = _suite_algo()
    coll = f"uuid_hist_{uuid.uuid4().hex[:8]}"
    r = get_redis()
    md5 = lambda n: f"{n:032x}"
    score_key = f"{coll}:bin_sim:score:{algo}"

    def edge(a, b, score):
        a, b = sorted((md5(a), md5(b)))
        r.zadd(score_key, {f"{coll}:bin_sim:{algo}:{a}::{b}": score})

    def clusters():
        res = test_endpoint(
            "GET",
            "/api/bin_cluster/list",
            params={"collection": coll, "limit": 100},
            label="GET /api/bin_cluster/list (uuid history)",
        )
        rows = (res or {}).get("results") or []
        ns = (res or {}).get("algo")
        return {
            frozenset(
                r.smembers(f"{coll}:bin_cluster:{ns}:{x['cluster_id']}:members")
            ): x
            for x in rows
        }

    def group(ns):
        return frozenset(f"{coll}:file:{md5(n)}" for n in ns)

    def rebuild():
        bin_cluster_service.clear_clusters(coll, algo)
        return bin_cluster_service.run_clustering(coll, algo=algo)

    try:
        for n in range(12):
            r.set(
                f"{coll}:file:{md5(n)}:meta",
                json.dumps({"md5": md5(n), "file_name": f"f{n}", "function_count": 10}),
            )
        groups = (range(0, 4), range(4, 8), range(8, 12))
        for g in groups:
            for i in g:
                for j in g:
                    if i < j:
                        edge(i, j, 0.95)
        rebuild()
        before = clusters()
        small = [row for row in before.values() if row["count"] == 4]
        check(
            "synthetic file clusters build",
            len(small) == 3,
            f"{len(before)} cluster(s): {sorted(row['count'] for row in before.values())}",
        )
        if len(small) != 3:
            return
        keep, merged = before[group(range(8, 12))], before[group(range(4, 8))]
        key = merged["cluster_key"]
        for row, tag in ((keep, "bookmark"), (merged, "bookmark")):
            test_endpoint(
                "POST",
                "/api/tags/add",
                data={
                    "collection": coll,
                    "entity_type": "bin_cluster",
                    "entity_id": str(row["cluster_id"]),
                    "tag": tag,
                },
                label="POST /api/tags/add (bin_cluster bookmark)",
            )
        note = test_endpoint(
            "POST",
            "/api/notes/bin_cluster/add",
            data={"cluster_key": key, "text": "C2 at 1.2.3.4"},
            label="POST /api/notes/bin_cluster/add",
        )
        listed = test_endpoint(
            "GET",
            "/api/notes/bin_cluster/list",
            params={"cluster_key": key},
            label="GET /api/notes/bin_cluster/list",
        )
        check(
            "cluster note round-trips",
            note
            and [n["text"] for n in (listed or {}).get("notes", [])]
            == ["C2 at 1.2.3.4"],
        )
        slice_ = test_endpoint(
            "GET",
            "/api/bin_cluster/list",
            params={"collection": coll, "slice": merged["cluster_uuid"]},
            label="GET /api/bin_cluster/list?slice (tags + notes)",
        )
        center = next(
            (
                x
                for x in (slice_ or {}).get("results", [])
                if x["cluster_uuid"] == merged["cluster_uuid"]
            ),
            {},
        )
        check(
            "slice rows carry the sidecar tags and note count",
            center.get("user_tags") == ["bookmark"]
            and center.get("note_count") == 1
            and center.get("note_owners") == ["user"],
            json.dumps({k: center.get(k) for k in ("user_tags", "note_count")}),
        )

        rebuild()
        same = clusters()
        check(
            "an unchanged rebuild keeps every uuid",
            {k: v["cluster_uuid"] for k, v in same.items()}
            == {k: v["cluster_uuid"] for k, v in before.items()},
        )
        check(
            "bookmarks and notes stay on an unchanged rebuild",
            all(
                "bookmark" in same[k]["user_tags"]
                for k in same
                if same[k]["cluster_uuid"]
                in (keep["cluster_uuid"], merged["cluster_uuid"])
            )
            and same[group(range(4, 8))]["note_count"] == 1,
        )

        for i in range(0, 8):  # merge groups 0-3 and 4-7
            for j in range(0, 8):
                if i < j:
                    edge(i, j, 0.95)
        rebuild()
        after = clusters()
        kept = [v for v in after.values() if v["cluster_uuid"] == keep["cluster_uuid"]]
        check(
            "an untouched cluster keeps its uuid and bookmark",
            kept and "bookmark" in kept[0]["user_tags"],
        )
        hist = test_endpoint(
            "GET",
            "/api/bin_cluster/history",
            params={"collection": coll, "uuid": merged["cluster_uuid"]},
            label="GET /api/bin_cluster/history (retired uuid)",
        )
        h = (hist or {}).get("history") or {}
        live = h.get("live") or []
        check(
            "a merged cluster's uuid has a history record and a live successor",
            h.get("kind") == "merged" and live and h.get("tags") == ["bookmark"],
            json.dumps({k: h.get(k) for k in ("kind", "tags", "live")})[:300],
        )
        if not live:
            return
        succ = live[0]["uuid"]
        prop = test_endpoint(
            "GET",
            "/api/bin_cluster/history",
            params={"collection": coll, "uuid": succ},
            label="GET /api/bin_cluster/history (successor proposals)",
        )
        check(
            "the successor is offered the retired cluster's data",
            [x["uuid"] for x in (prop or {}).get("inherited", [])]
            == [merged["cluster_uuid"]],
        )
        preds = (prop or {}).get("predecessors") or []
        check(
            "the successor lists the retired cluster as a predecessor",
            [p["uuid"] for p in preds] == [merged["cluster_uuid"]]
            and preds[0].get("kind") == "merged"
            and any(s["uuid"] == succ for s in preds[0].get("successors", [])),
            json.dumps(preds)[:300],
        )
        carry = test_endpoint(
            "POST",
            "/api/bin_cluster/history/carry",
            data={
                "collection": coll,
                "from_uuid": merged["cluster_uuid"],
                "to_uuid": succ,
            },
            label="POST /api/bin_cluster/history/carry",
        )
        sliced = test_endpoint(
            "GET",
            "/api/bin_cluster/list",
            params={"collection": coll, "slice": succ},
            label="GET /api/bin_cluster/list?slice (successor)",
        )
        moved = [
            v for v in (sliced or {}).get("results", []) if v["cluster_uuid"] == succ
        ]
        check(
            "carry copies tags and notes onto the successor",
            (carry or {}).get("added") == {"tags": 1, "notes": 1}
            and moved
            and "bookmark" in moved[0]["user_tags"]
            and moved[0]["note_count"] == 1,
            json.dumps(
                {
                    "added": (carry or {}).get("added"),
                    "moved": [
                        {k: m.get(k) for k in ("user_tags", "note_count", "count")}
                        for m in moved
                    ],
                }
            ),
        )
        old_notes = test_endpoint(
            "GET",
            "/api/notes/bin_cluster/list",
            params={"cluster_key": key},
            label="GET /api/notes/bin_cluster/list (retired uuid keeps its note)",
        )
        check(
            "the retired uuid keeps its own note",
            len((old_notes or {}).get("notes", [])) == 1,
        )
        ov = test_endpoint(
            "GET",
            "/api/index/collection/overview",
            params={"collection": coll, "axis": "overall"},
            label="GET /api/index/collection/overview (bookmarks card)",
        )
        marks = {b["cluster_uuid"]: b for b in (ov or {}).get("bookmarks", [])}
        check(
            "overview lists bookmarked clusters, live and retired, with their notes",
            marks.get(keep["cluster_uuid"], {}).get("retired") is False
            and marks.get(merged["cluster_uuid"], {}).get("retired") is True
            and marks.get(succ, {}).get("note_count") == 1
            and (ov or {}).get("bookmarks_total") == 3,
            json.dumps(
                {
                    u: {k: b.get(k) for k in ("retired", "note_count")}
                    for u, b in marks.items()
                }
            ),
        )
        fam = next(iter((ov or {}).get("families") or []), {})
        test_endpoint(
            "POST",
            "/api/bin_cluster/meta",
            data={
                "collection": coll,
                "axis": "overall",
                "cluster_id": fam.get("cid"),
                "cluster_name": "renamed family",
            },
            label="POST /api/bin_cluster/meta (overview family)",
        )
        ov = test_endpoint(
            "GET",
            "/api/index/collection/overview",
            params={"collection": coll, "axis": "overall"},
            label="GET /api/index/collection/overview (after a rename)",
        )
        names = {f["cid"]: f["cluster_name"] for f in (ov or {}).get("families") or []}
        check(
            "overview shows a renamed cluster's new name at once",
            names.get(fam.get("cid")) == "renamed family",
            str(names),
        )
    finally:
        bin_cluster_service.clear_clusters(coll, algo)
        for pattern in (f"{coll}:*",):
            cursor = 0
            while True:
                cursor, keys = r.scan(cursor, match=pattern, count=1000)
                if keys:
                    r.delete(*keys)
                if cursor == 0:
                    break


# ---------------------------------------------------------------------------
# Ghidra language / compiler-spec listing and upload validation
# ---------------------------------------------------------------------------
def test_ghidra_languages():
    """Checks /api/index/languages and the processor/cspec validation on upload."""
    body = test_endpoint("GET", "/api/index/languages")
    langs = (body or {}).get("languages") or []

    if not check(
        "languages endpoint returns entries",
        langs,
        "empty list -- is GHIDRA_INSTALL_DIR set for the API process?",
    ):
        return

    check(
        "languages carry id + per-language compilers",
        all(l.get("id") and isinstance(l.get("compilers"), list) for l in langs),
    )
    check(
        "x86:LE:64:default is listed",
        any(l["id"] == "x86:LE:64:default" for l in langs),
    )

    x86 = next((l for l in langs if l["id"] == "x86:LE:64:default"), None)
    if x86:
        check(
            "x86:LE:64:default offers a gcc compiler spec",
            any(c["id"] == "gcc" for c in x86["compilers"]),
            f"got: {[c['id'] for c in x86['compilers']]}",
        )

    # Upload validation: bad processor, and a cspec valid for another language
    # but not this one, must both be rejected before the job is queued.
    bad_proc = test_endpoint(
        "POST",
        "/api/file/upload",
        params={
            "collection": COLLECTION,
            "file_name": "lang_validation.bin",
            "processor": "nonexistent:LE:64:default",
        },
        raw_body=b"\x7fELF not-a-real-binary",
        expected_ok=False,
        label="POST /api/file/upload?processor=<invalid> (expect 400)",
    )
    check(
        "invalid processor rejected with an error",
        isinstance(bad_proc, dict) and "error" in bad_proc,
        str(bad_proc)[:200],
    )

    bad_cspec = test_endpoint(
        "POST",
        "/api/file/upload",
        params={
            "collection": COLLECTION,
            "file_name": "lang_validation.bin",
            "processor": "x86:LE:64:default",
            "cspec": "not_a_cspec",
        },
        raw_body=b"\x7fELF not-a-real-binary",
        expected_ok=False,
        label="POST /api/file/upload?cspec=<invalid> (expect 400)",
    )
    check(
        "invalid cspec for the language rejected",
        isinstance(bad_cspec, dict) and "error" in bad_cspec,
        str(bad_cspec)[:200],
    )


# ---------------------------------------------------------------------------
# Archive uploads: a zip/tar is unpacked and every member analyzed
# ---------------------------------------------------------------------------
def _analyze_payload(job):
    """The GHIDRA_ANALYZE payload behind an upload's returned pipeline id.

    A raw upload creates that job directly: the per-collection job lane
    (fb36f65) replaced the single-task pipeline that used to wrap it, so
    `pipeline_id` names the analysis job itself and its payload comes back
    already decoded at the top level. The sub_tasks walk stays for the ids
    that really are pipelines.
    """
    if not isinstance(job, dict):
        return {}
    if job.get("type") == "ghidra_analyze":
        payload = job.get("payload")
        return payload if isinstance(payload, dict) else {}
    for task in job.get("sub_tasks") or []:
        if task.get("type") == "ghidra_analyze" and task.get("payload"):
            return json.loads(task["payload"])
    return {}


def test_file_download():
    """Download wraps a sample in an "infected" AES zip, except one already so."""
    import hashlib
    import io
    import pyzipper

    def _get(md5, coll):
        return requests.get(
            f"{BASE_URL}/api/file/{md5}/download",
            params={"collection": coll},
            timeout=60,
        )

    # The fixture binary has a file document, so the zip carries its name.
    name = os.path.basename(TEST_BINARY)
    with open(TEST_BINARY, "rb") as f:
        sample = f.read()
    r = _get(file_md5, COLLECTION)
    members = []
    try:
        with pyzipper.AESZipFile(io.BytesIO(r.content)) as zf:
            zf.setpassword(b"infected")
            members = [(i.filename, i.flag_bits & 1, zf.read(i)) for i in zf.infolist()]
    except Exception as e:
        members = [str(e)]
    check(
        "download is an encrypted 'infected' zip of the sample",
        r.status_code == 200 and members == [(name, 1, sample)],
        f"{r.status_code} {[m[:2] for m in members]!r}"[:200],
    )
    check(
        "download is named after the sample",
        f"{name}.zip" in r.headers.get("Content-Disposition", ""),
        r.headers.get("Content-Disposition", ""),
    )

    # Already an "infected" zip (unpack=false keeps it whole): sent untouched.
    # enqueue=false registers no file document, so the name falls back to md5.
    coll = f"{COLLECTION}_download"
    buf = io.BytesIO()
    with pyzipper.AESZipFile(buf, "w", encryption=pyzipper.WZ_AES) as zf:
        zf.setpassword(b"infected")
        zf.writestr("inner.bin", sample[:64])
    protected = buf.getvalue()
    protected_md5 = hashlib.md5(protected).hexdigest()
    test_endpoint(
        "POST",
        "/api/file/upload",
        params={
            "collection": coll,
            "file_name": "pre.zip",
            "skip_sim": "true",
            "enqueue": "false",
            "unpack": "false",
        },
        raw_body=protected,
        label="POST /api/file/upload (infected zip, unpack=false)",
    )
    r = _get(protected_md5, coll)
    check(
        "an infected zip is downloaded as-is",
        r.status_code == 200 and r.content == protected,
        f"{r.status_code} {len(r.content)} vs {len(protected)}",
    )
    check(
        "a file with no document is named by its md5",
        f"{protected_md5}.zip" in r.headers.get("Content-Disposition", ""),
        r.headers.get("Content-Disposition", ""),
    )
    test_endpoint(
        "GET",
        f"/api/file/{'0' * 32}/download",
        params={"collection": coll},
        expected_ok=False,
        expected_status=404,
        label="GET /api/file/<md5>/download (no bytes: 404)",
    )


def test_archive_upload():
    """Uploads a zip of two binaries and checks both members get a pipeline."""
    import hashlib
    import io
    import zipfile

    coll = f"{COLLECTION}_archive"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("dir/", "")
        zf.writestr("one.bin", b"\x7fELF archive member one")
        zf.writestr("two.bin", b"\x7fELF archive member two")

    # enqueue=false so the pipelines are only registered, never handed to a
    # worker: these members are not real binaries.
    body = test_endpoint(
        "POST",
        "/api/file/upload",
        params={
            "collection": coll,
            "file_name": "samples.zip",
            "skip_sim": "true",
            "enqueue": "false",
        },
        raw_body=buf.getvalue(),
        label="POST /api/file/upload (zip with 2 members)",
    )

    check(
        "archive upload queues one pipeline per member",
        isinstance(body, dict) and body.get("file_count") == 2,
        str(body)[:200],
    )
    check(
        "archive upload returns every pipeline id",
        isinstance(body, dict) and len(body.get("pipeline_ids") or []) == 2,
        str(body)[:200],
    )
    check(
        "archive members keep their own names",
        isinstance(body, dict)
        and sorted(f.get("file_name") for f in body.get("files") or [])
        == ["one.bin", "two.bin"],
        str(body)[:200],
    )

    # `upload --metadata` matches its CSV row against the md5 of the *upload*,
    # so on a member that row is inherited, not matched: its facts still apply,
    # its `file_name` does not -- ghidra_job would otherwise store every member
    # under the container's name and they become indistinguishable.
    meta_body = test_endpoint(
        "POST",
        "/api/file/upload",
        params={
            "collection": f"{coll}_meta",
            "file_name": "feedname.bin",
            "skip_sim": "true",
            "enqueue": "false",
            "file_metadata_extra": json.dumps(
                {"file_name": "feedname.bin", "yara": ["yara_from_zip"]}
            ),
        },
        raw_body=buf.getvalue(),
        label="POST /api/file/upload (zip + --metadata row)",
    )

    def _job(job_id):
        return requests.get(f"{BASE_URL}/api/jobs/{job_id}", timeout=30).json()

    analyze_payloads = []
    for pid in (meta_body or {}).get("pipeline_ids") or []:
        payload = _analyze_payload(_job(pid))
        if "file_metadata_extra" in payload:
            analyze_payloads.append(payload)
    check(
        "inherited metadata does not rename archive members",
        len(analyze_payloads) == 2
        and all("file_name" not in p["file_metadata_extra"] for p in analyze_payloads)
        and sorted(p.get("file_name") for p in analyze_payloads)
        == ["one.bin", "two.bin"],
        str(analyze_payloads)[:300],
    )
    check(
        "inherited metadata still reaches archive members",
        # The length guard is the point: `all()` over the empty list this used
        # to build passed while proving nothing.
        len(analyze_payloads) == 2
        and all(
            p["file_metadata_extra"].get("yara") == ["yara_from_zip"]
            for p in analyze_payloads
        ),
        str(analyze_payloads)[:300],
    )

    # Staged rows are matched per binary. A member's md5 only exists after the
    # server unpacks, so the whole map is staged once per batch and each blob
    # looks itself up: an exact match beats the container's inherited row, name
    # included, because it was matched against this file.
    one_md5 = hashlib.md5(b"\x7fELF archive member one").hexdigest()
    stage_batch = str(uuid.uuid4())
    staged = test_endpoint(
        "POST",
        "/api/file/metadata/stage",
        data={
            "batch_uuid": stage_batch,
            "updates": {
                one_md5: {"file_name": "member_one_real.bin", "yara": ["yara_own"]}
            },
        },
        label="POST /api/file/metadata/stage",
    )
    check(
        "staging accepts the batch map",
        isinstance(staged, dict) and staged.get("staged") == 1,
        str(staged)[:200],
    )
    staged_body = test_endpoint(
        "POST",
        "/api/file/upload",
        params={
            "collection": f"{coll}_staged",
            "file_name": "feedname.bin",
            "batch_uuid": stage_batch,
            "skip_sim": "true",
            "enqueue": "false",
            "file_metadata_extra": json.dumps(
                {"file_name": "feedname.bin", "yara": ["yara_from_zip"]}
            ),
        },
        raw_body=buf.getvalue(),
        label="POST /api/file/upload (zip, member has a staged row)",
    )
    by_md5 = {}
    for pid in (staged_body or {}).get("pipeline_ids") or []:
        payload = _analyze_payload(_job(pid))
        if "file_metadata_extra" in payload:
            by_md5[payload.get("file_md5")] = payload
    own = by_md5.get(one_md5) or {}
    other = next((p for m, p in by_md5.items() if m != one_md5), {})
    check(
        "a member's own staged row wins over the container's",
        (own.get("file_metadata_extra") or {}).get("yara") == ["yara_own"]
        and (own.get("file_metadata_extra") or {}).get("file_name")
        == "member_one_real.bin"
        and own.get("file_name") == "member_one_real.bin",
        str(own)[:300],
    )
    check(
        "a member with no staged row still inherits the container's",
        (other.get("file_metadata_extra") or {}).get("yara") == ["yara_from_zip"]
        and other.get("file_name") == "two.bin",
        str(other)[:300],
    )

    # A .gpr.zip is a Ghidra project, so it must stay a single file. Distinct
    # bytes from the archive above: that one is now a container holding this
    # collection's copy of that md5, and a collection holds one doc per md5.
    gpr_buf = io.BytesIO()
    with zipfile.ZipFile(gpr_buf, "w") as zf:
        zf.writestr("project.prp", b"ghidra project properties")
        zf.writestr("project.rep/idata/~index.bnd", b"\x7fELF project program")
    gpr = test_endpoint(
        "POST",
        "/api/file/upload",
        params={
            "collection": coll,
            "file_name": "project.gpr.zip",
            "skip_sim": "true",
            "enqueue": "false",
        },
        raw_body=gpr_buf.getvalue(),
        label="POST /api/file/upload (.gpr.zip stays one file)",
    )
    check(
        ".gpr.zip is not unpacked",
        isinstance(gpr, dict) and "file_count" not in gpr and gpr.get("file_md5"),
        str(gpr)[:200],
    )

    # A wrong password must fail the upload rather than queue garbage. Needs the
    # `zip` CLI, since stdlib zipfile cannot write encrypted archives.
    import shutil
    import subprocess
    import tempfile

    if shutil.which("zip"):
        with tempfile.TemporaryDirectory() as td:
            member = os.path.join(td, "enc.bin")
            with open(member, "wb") as fh:
                fh.write(b"\x7fELF encrypted member")
            zip_path = os.path.join(td, "enc.zip")
            subprocess.run(
                ["zip", "-P", "infected", "-j", "-q", zip_path, member], check=True
            )
            enc_bytes = open(zip_path, "rb").read()

        bad = test_endpoint(
            "POST",
            "/api/file/upload",
            params={
                "collection": coll,
                "file_name": "enc.zip",
                "archive_password": "wrong",
                "skip_sim": "true",
                "enqueue": "false",
            },
            raw_body=enc_bytes,
            expected_ok=False,
            label="POST /api/file/upload (wrong archive password, expect 400)",
        )
        check(
            "wrong archive password rejected",
            isinstance(bad, dict) and "error" in bad,
            str(bad)[:200],
        )

        ok = test_endpoint(
            "POST",
            "/api/file/upload",
            params={
                "collection": coll,
                "file_name": "enc.zip",
                "skip_sim": "true",
                "enqueue": "false",
            },
            raw_body=enc_bytes,
            label="POST /api/file/upload (encrypted zip, default password)",
        )
        check(
            "encrypted zip unpacks with the default 'infected' password",
            isinstance(ok, dict) and ok.get("file_count") == 1,
            str(ok)[:200],
        )
    else:
        print(_color("[SKIP] `zip` CLI missing – password checks skipped.", YELLOW))

    for name in (coll, f"{coll}_meta", f"{coll}_staged"):
        requests.post(
            f"{BASE_URL}/api/collection/delete", json={"collection": name}, timeout=60
        )


def test_unpack_upload():
    """Checks the pluggable unpack layer: APK, fat Mach-O, UPX and opt-out."""
    import io
    import struct
    import zipfile

    coll = f"{COLLECTION}_unpack"
    # enqueue=false everywhere: these are synthetic blobs, not real binaries, so
    # they must be registered but never handed to a worker.
    common = {"collection": coll, "skip_sim": "true", "enqueue": "false"}

    # -- APK: resources dropped, dex and native libraries kept ---------------
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("AndroidManifest.xml", b"manifest")
        zf.writestr("classes.dex", b"dex\n035\x00payload")
        zf.writestr("lib/arm64-v8a/libfoo.so", b"\x7fELF native lib")
        zf.writestr("res/drawable/icon.png", b"\x89PNG not code")
    apk = test_endpoint(
        "POST",
        "/api/file/upload",
        params={**common, "file_name": "app.apk"},
        raw_body=buf.getvalue(),
        label="POST /api/file/upload (apk keeps only code members)",
    )
    check(
        "apk ingests dex and native libs, not resources",
        isinstance(apk, dict)
        and sorted(f.get("file_name") for f in apk.get("files") or [])
        == ["classes.dex", "lib/arm64-v8a/libfoo.so"],
        str(apk)[:200],
    )

    # -- fat Mach-O: one child per architecture slice ------------------------
    slices = [
        (0x01000007, b"\xcf\xfa\xed\xfe x86_64 slice"),
        (0x0100000C, b"\xcf\xfa\xed\xfe arm64 slice"),
    ]
    header = struct.pack(">II", 0xCAFEBABE, len(slices))
    body = b""
    for cputype, payload in slices:
        header += struct.pack(
            ">IIIII", cputype, 0, 8 + 20 * len(slices) + len(body), len(payload), 4
        )
        body += payload
    fat = test_endpoint(
        "POST",
        "/api/file/upload",
        params={**common, "file_name": "tool"},
        raw_body=header + body,
        label="POST /api/file/upload (fat Mach-O splits per arch)",
    )
    check(
        "fat Mach-O yields one file per architecture",
        isinstance(fat, dict)
        and sorted(f.get("file_name") for f in fat.get("files") or [])
        == ["tool:arm64", "tool:x86_64"],
        str(fat)[:200],
    )

    # -- unpack=false opts out entirely --------------------------------------
    # A different APK from the one above: that upload's container now owns its
    # md5, and re-sending the same bytes is a duplicate whatever unpack says.
    flat_buf = io.BytesIO()
    with zipfile.ZipFile(flat_buf, "w") as zf:
        zf.writestr("AndroidManifest.xml", b"manifest of the opt-out apk")
        zf.writestr("classes.dex", b"dex\n035\x00opt-out payload")
    flat = test_endpoint(
        "POST",
        "/api/file/upload",
        params={**common, "file_name": "app2.apk", "unpack": "false"},
        raw_body=flat_buf.getvalue(),
        label="POST /api/file/upload?unpack=false (stays one file)",
    )
    check(
        "unpack=false analyzes the upload as-is",
        isinstance(flat, dict) and "file_count" not in flat and flat.get("file_md5"),
        str(flat)[:200],
    )

    # -- a declared parent is honoured on a plain binary ---------------------
    declared = test_endpoint(
        "POST",
        "/api/file/upload",
        params={
            **common,
            "file_name": "hand_unpacked.bin",
            "parent_md5": "0" * 32,
            "parent_file_name": "outer.7z",
        },
        raw_body=b"\x7fELF unpacked out of band",
        label="POST /api/file/upload?parent_md5=... (declared parent)",
    )
    check(
        "declared parent keeps the flat single-file response",
        isinstance(declared, dict) and declared.get("file_name") == "hand_unpacked.bin",
        str(declared)[:200],
    )

    # -- UPX: packed and unpacked both analyzed ------------------------------
    import shutil
    import subprocess
    import tempfile

    from bsimvis.app.services import unpack_service

    upx = unpack_service.upx_path()
    if upx and os.path.isfile(TEST_BINARY):
        with tempfile.TemporaryDirectory() as td:
            packed_path = os.path.join(td, "packed.bin")
            shutil.copy(TEST_BINARY, packed_path)
            proc = subprocess.run([upx, "-q", "-f", packed_path], capture_output=True)
            packed = open(packed_path, "rb").read() if proc.returncode == 0 else None

        if packed is None:
            print(_color("[SKIP] upx could not pack the test binary.", YELLOW))
        else:
            res = test_endpoint(
                "POST",
                "/api/file/upload",
                params={**common, "file_name": "packed.bin"},
                raw_body=packed,
                label="POST /api/file/upload (UPX-packed binary)",
            )
            names = sorted(f.get("file_name") for f in (res or {}).get("files") or [])
            check(
                "UPX upload analyzes the packed binary and its unpacked child",
                isinstance(res, dict)
                and res.get("file_count") == 2
                and names == ["packed.bin", "packed.bin.unpacked"],
                str(res)[:200],
            )
    else:
        print(_color("[SKIP] upx not installed – UPX upload check skipped.", YELLOW))

    requests.post(
        f"{BASE_URL}/api/collection/delete", json={"collection": coll}, timeout=60
    )


def test_archive_paths():
    """Folder and path of a file inside its archive: search, sort, pairs, backfill."""
    import hashlib
    import io
    import zipfile

    from bsimvis.app.services.redis_client import get_redis

    if not os.path.isfile(TEST_BINARY):
        print(_color("\n[SKIP] archive paths need the test binary.", YELLOW))
        return

    coll = f"{COLLECTION}_paths"
    with open(TEST_BINARY, "rb") as fh:
        elf = fh.read()

    # Trailing bytes keep the code and change the md5.
    x, y, z, deep = elf + b"x", elf + b"y", elf + b"z", elf + b"deep"
    md5 = {
        k: hashlib.md5(v).hexdigest()
        for k, v in (("x", x), ("y", y), ("z", z), ("deep", deep))
    }
    inner = io.BytesIO()
    with zipfile.ZipFile(inner, "w") as zf:
        zf.writestr("in/deep.elf", deep)
    outer = io.BytesIO()
    with zipfile.ZipFile(outer, "w") as zf:
        zf.writestr("a/x.elf", x)
        zf.writestr("a/b c/y.elf", y)
        zf.writestr("c/z.elf", z)
        zf.writestr("d/x_copy.elf", x)
        zf.writestr("nested/inner.zip", inner.getvalue())
    # Function edges are off by default (similarity.function_search).
    test_endpoint(
        "POST",
        "/api/collection/create",
        data={"name": coll, "function_search": True},
    )
    body = test_endpoint(
        "POST",
        "/api/file/upload",
        params={"collection": coll, "file_name": "paths.zip", "profile": "fast"},
        raw_body=outer.getvalue(),
        label="POST /api/file/upload (zip with folders)",
    )
    body = body or {}
    for pid in body.get("pipeline_ids") or [body.get("pipeline_id")]:
        if not wait_for_pipeline(pid, banner=" Wait for archive members"):
            check("archive members analysed", False, "pipeline did not complete")
            return

    name_of = {v: k for k, v in md5.items()}

    def files(**params):
        got = _search_file_md5s({"collection": coll, "limit": 100, **params})
        return sorted(name_of[m] for m in got if m in name_of)

    def expect(label, got, want):
        check(label, got == want, f"{got} != {want}")

    expect("dir= holds the folder and all below it", files(dir="a"), ["x", "y"])
    expect("dir= takes a trailing slash", files(dir="/a/"), ["x", "y"])
    expect("dir= is exact, not a prefix of a name", files(dir="a/b"), [])
    expect("dir= takes a space in the folder", files(dir="a/b c"), ["y"])
    expect("dir= finds a file under its first folder", files(dir="a", path="x"), ["x"])
    expect("dir= finds the same file under its second", files(dir="d"), ["x"])
    expect("path= matches any text of the path", files(path="b c"), ["y"])
    expect("q=dir: works", files(q="dir:c"), ["z"])
    expect("q=path: works", files(q="path:x_copy"), ["x"])

    loc = test_endpoint(
        "GET",
        "/api/file/locations",
        params={"collection": coll, "md5s": ",".join([*md5.values(), "0" * 32])},
    )
    loc = (loc or {}).get("locations", {})
    expect(
        "locations: both places of a twice held file",
        sorted((e["archive"], e["path"]) for e in loc.get(md5["x"], [])),
        [("paths.zip", "a/x.elf"), ("paths.zip", "d/x_copy.elf")],
    )
    expect(
        "locations: a nested archive member names the inner archive",
        [e["path"] for e in loc.get(md5["deep"], [])],
        ["in/deep.elf"],
    )
    check("locations: unknown md5 left out", "0" * 32 not in loc)

    res = test_endpoint(
        "GET",
        "/api/file/search",
        params={"collection": coll, "sort_by": "path", "sort_order": "asc"},
        label="GET /api/file/search (sort_by=path)",
    )
    order = [name_of.get(f.get("file_md5")) for f in (res or {}).get("files", [])]
    expect("sort_by=path", [n for n in order if n], ["y", "x", "z", "deep"])

    def folders(**params):
        got = test_endpoint(
            "GET",
            "/api/file/search/by_folder",
            params={"collection": coll, **params},
            label=f"GET /api/file/search/by_folder {params}",
        )
        return got or {}

    got = folders()
    expect(
        "by_folder: folders with their file counts, archives left out",
        [(d["dir"], d["n"], d["folders"]) for d in got.get("items", [])],
        [("a", 2, 1), ("c", 1, 0), ("d", 1, 0), ("in", 1, 0)],
    )
    expect("by_folder: total counts folders", got.get("total"), 4)
    got = folders(under="a")
    expect("by_folder: subfolders", [d["dir"] for d in got.get("items", [])], ["a/b c"])
    expect(
        "by_folder: a folder's own files",
        [name_of.get(f["file_md5"]) for f in got.get("files", [])],
        ["x"],
    )
    got = folders(dir="c")
    expect("by_folder: takes the filters", [d["dir"] for d in got["items"]], ["c"])

    def func_files(**params):
        got = test_endpoint(
            "GET",
            "/api/function/search",
            params={"collection": coll, "limit": 500, **params},
            label=f"GET /api/function/search {params}",
        )
        return sorted(
            {name_of.get(f.get("file_md5")) for f in (got or {}).get("functions", [])}
        )

    expect("function dir=", func_files(dir="a"), ["x", "y"])
    expect("function path=", func_files(path="x_copy"), ["x"])
    expect("function q=dir:", func_files(q="dir:c"), ["z"])

    def pairs(url, rows_key, sides, **params):
        got = test_endpoint(
            "GET",
            url,
            params={"collection": coll, "limit": 500, "min_score": 0, **params},
            label=f"GET {url} {params}",
        )
        return {
            tuple(sorted(name_of.get(m, m) for m in sides(p)))
            for p in (got or {}).get(rows_key, [])
        }

    def sim(**params):
        return pairs(
            "/api/similarity/search",
            "pairs",
            lambda p: [
                str(p[k]).replace("idx:", "").split(":")[2] for k in ("id1", "id2")
            ],
            **params,
        )

    got = sim(dir="c")
    check(
        "similarity dir= keeps pairs with z",
        got and all("z" in p for p in got),
        str(got),
    )
    got = sim(path="b c")
    check(
        "similarity path= keeps pairs with y",
        got and all("y" in p for p in got),
        str(got),
    )

    def bins(**params):
        return pairs(
            "/api/bin_sim/search",
            "results",
            lambda p: [p["md5_a"], p["md5_b"]],
            containers="none",
            **params,
        )

    every = bins()
    check("bin_sim has pairs to filter", ("x", "y") in every, str(every))
    got = bins(dir="c")
    check(
        "bin_sim dir= keeps pairs with z",
        got == {p for p in every if "z" in p},
        str(got),
    )
    got = bins(path="x_copy")
    check(
        "bin_sim path= keeps pairs with x",
        got == {p for p in every if "x" in p},
        str(got),
    )
    same, other = bins(same_dir="true"), bins(same_dir="false")
    check("same_dir=true: no two files share a folder", same == set(), str(same))
    check("same_dir=false: every pair", other == every, str(other))

    # Drop the field as an older file has it, backfill, expect it back.
    r = get_redis()
    key = f"{coll}:file:{md5['x']}"
    meta = json.loads(r.get(f"{key}:meta"))
    check(
        "the document lists every path",
        meta.pop("archive_paths", None) == ["a/x.elf", "d/x_copy.elf"],
    )
    r.set(f"{key}:meta", json.dumps(meta))
    for b in ("a", "a/x.elf", "d", "d/x_copy.elf"):
        r.srem(f"{coll}:idx:file:archive_paths:{b}", key)
    expect("unindexed path no longer matches", files(dir="d"), [])
    res = test_endpoint(
        "POST",
        "/api/file/metadata/backfill_archive_paths",
        data={"collection": coll},
    )
    wait_for_pipeline((res or {}).get("job_id"), banner=" Wait for path backfill")
    expect("backfill restores the folders", files(dir="d"), ["x"])

    res = test_endpoint(
        "POST",
        "/api/maintenance/remove",
        data={"collection": coll, "md5s": [md5["z"]]},
        label="POST /api/maintenance/remove (archive member)",
    )
    wait_for_pipeline((res or {}).get("job_id"), banner=" Wait for file removal")
    expect("a deleted file leaves its folder", files(dir="c"), [])
    requests.post(
        f"{BASE_URL}/api/collection/delete", json={"collection": coll}, timeout=60
    )


def test_lineage():
    """Checks containment lineage: container docs, edges, multi-parent, dangling."""
    import hashlib
    import io
    import zipfile

    coll = f"{COLLECTION}_lineage"
    # enqueue=false: children never reach a worker, so only the container gets a
    # document here. That is exactly the case the `exists` flag exists for.
    common = {"collection": coll, "skip_sim": "true", "enqueue": "false"}

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("AndroidManifest.xml", b"manifest")
        zf.writestr("classes.dex", b"dex\n035\x00lineage payload")
        zf.writestr("lib/arm64-v8a/libfoo.so", b"\x7fELF lineage native lib")
    apk_bytes = buf.getvalue()
    apk_md5 = hashlib.md5(apk_bytes).hexdigest()
    dex_md5 = hashlib.md5(b"dex\n035\x00lineage payload").hexdigest()

    test_endpoint(
        "POST",
        "/api/file/upload",
        params={**common, "file_name": "app.apk"},
        raw_body=apk_bytes,
        label="POST /api/file/upload (apk, for lineage)",
    )

    down = test_endpoint(
        "GET",
        f"/api/file/{apk_md5}/lineage",
        params={"collection": coll},
        label="GET /api/file/<md5>/lineage (container)",
    )
    check(
        "container gets an identity document of its own",
        isinstance(down, dict)
        and down.get("file", {}).get("exists") is True
        and down["file"].get("is_container") is True
        and down["file"].get("file_name") == "app.apk",
        str(down)[:250],
    )
    child_paths = sorted(
        c.get("path_in_parent") for c in (down or {}).get("children", [])
    )
    check(
        "container lists its children with their path inside it",
        child_paths == ["classes.dex", "lib/arm64-v8a/libfoo.so"],
        str(child_paths)[:250],
    )
    check(
        "a child with no document yet is reported as not existing",
        all(c.get("exists") is False for c in (down or {}).get("children", [])),
        str(down)[:250],
    )

    # The same containment recorded a second time under a less specific path --
    # what the indexer does, since it only ever knows the file name. It is one
    # edge, so it must stay one child, keeping the path that says the most.
    test_endpoint(
        "POST",
        "/api/file/upload",
        params={
            **common,
            "file_name": "libfoo.so",
            "parent_md5": apk_md5,
        },
        raw_body=b"\x7fELF lineage native lib",
        label="POST /api/file/upload (same child, path-less edge)",
    )
    again = test_endpoint(
        "GET",
        f"/api/file/{apk_md5}/lineage",
        params={"collection": coll},
        label="GET /api/file/<md5>/lineage (after a duplicate edge)",
    )
    dup_paths = sorted(
        c.get("path_in_parent") for c in (again or {}).get("children", [])
    )
    check(
        "an edge recorded twice stays one child, on its fullest path",
        dup_paths == ["classes.dex", "lib/arm64-v8a/libfoo.so"]
        and (again or {}).get("child_count") == 2,
        str(dup_paths)[:250],
    )

    up = test_endpoint(
        "GET",
        f"/api/file/{dex_md5}/lineage",
        params={"collection": coll},
        label="GET /api/file/<md5>/lineage (child)",
    )
    check(
        "child resolves back to its container",
        isinstance(up, dict)
        and [p.get("file_md5") for p in up.get("parents", [])] == [apk_md5]
        and up["parents"][0].get("file_name") == "app.apk"
        and up["parents"][0].get("exists") is True,
        str(up)[:250],
    )
    check(
        "ancestors are ordered nearest first",
        isinstance(up, dict)
        and [a.get("file_md5") for a in up.get("ancestors", [])] == [apk_md5],
        str(up)[:250],
    )
    # A lineage node is rendered by the same row renderer as a search hit, so
    # it has to carry the same document, not a hand-picked handful of fields.
    lineage_only = {
        "file_md5",
        "file_id",
        "collection",
        "path_in_parent",
        "file_name",
        "exists",
        "is_container",
        "child_count",
        "function_count",
        "filetype",
        "tags",
        "user_tags",
    }
    parent = (up or {}).get("parents", [{}])[0]
    check(
        "a lineage node carries the whole file document",
        parent.get("file_id") == f"{coll}:file:{apk_md5}"
        and parent.get("collection") == coll
        and isinstance(parent.get("tags"), list)
        and isinstance(parent.get("user_tags"), list)
        and bool(set(parent) - lineage_only),
        str(parent)[:250],
    )

    # The same member inside a second container: the upload is rejected as a
    # duplicate md5, but that container holding it is still new information.
    buf2 = io.BytesIO()
    with zipfile.ZipFile(buf2, "w") as zf:
        zf.writestr("AndroidManifest.xml", b"manifest two")
        zf.writestr("classes.dex", b"dex\n035\x00lineage payload")
    apk2_md5 = hashlib.md5(buf2.getvalue()).hexdigest()
    test_endpoint(
        "POST",
        "/api/file/upload",
        params={**common, "file_name": "app2.apk"},
        raw_body=buf2.getvalue(),
        # Its only member already exists, so the upload itself reports 400.
        expected_ok=False,
        label="POST /api/file/upload (second apk sharing a member)",
    )
    multi = test_endpoint(
        "GET",
        f"/api/file/{dex_md5}/lineage",
        params={"collection": coll},
        label="GET /api/file/<md5>/lineage (multi-parent)",
    )
    check(
        "a member shared by two containers keeps both parents",
        isinstance(multi, dict)
        and sorted(p.get("file_md5") for p in multi.get("parents", []))
        == sorted([apk_md5, apk2_md5]),
        str(multi)[:250],
    )

    # A declared parent we were never given: the edge stands, the node does not.
    test_endpoint(
        "POST",
        "/api/file/upload",
        params={
            **common,
            "file_name": "hand_unpacked.bin",
            "parent_md5": "0" * 32,
            "parent_file_name": "outer.7z",
            "path_in_parent": "bin/hand_unpacked.bin",
        },
        raw_body=b"\x7fELF lineage out of band",
        label="POST /api/file/upload (declared parent, for lineage)",
    )
    declared_md5 = hashlib.md5(b"\x7fELF lineage out of band").hexdigest()
    dangling = test_endpoint(
        "GET",
        f"/api/file/{declared_md5}/lineage",
        params={"collection": coll},
        label="GET /api/file/<md5>/lineage (declared parent)",
    )
    parent0 = (
        (dangling or {}).get("parents", [{}])[0]
        if (dangling or {}).get("parents")
        else {}
    )
    check(
        "a declared container that was never uploaded is flagged, not hidden",
        parent0.get("file_md5") == "0" * 32
        and parent0.get("exists") is False
        and parent0.get("path_in_parent") == "bin/hand_unpacked.bin",
        str(dangling)[:250],
    )

    # Containers are ordinary rows in the file list.
    listing = test_endpoint(
        "GET",
        "/api/file/search",
        params={"collection": coll, "file_name": "app.apk"},
        label="GET /api/file/search (container is listed)",
    )
    check(
        "container is visible in the file list",
        isinstance(listing, dict)
        and any(f.get("file_md5") == apk_md5 for f in (listing.get("files") or [])),
        str(listing)[:250],
    )

    # The file list draws its expand toggle from child_count, so a row has to
    # say whether it opens without the UI guessing from tags.
    apk_row = next(
        (f for f in (listing or {}).get("files") or [] if f.get("file_md5") == apk_md5),
        {},
    )
    check(
        "a container row carries the child count that drives the tree toggle",
        apk_row.get("child_count") == 2 and apk_row.get("is_container") is True,
        str(apk_row)[:250],
    )

    details = test_endpoint(
        "GET",
        f"/api/file/details/{apk_md5}",
        params={"collection": coll},
        label="GET /api/file/details/<md5> (container)",
    )
    check(
        "the file view is told the file is a container and how much it holds",
        isinstance(details, dict)
        and details.get("file", {}).get("is_container") is True
        and details["file"].get("child_count") == 2,
        str(details)[:250],
    )

    # Nested tree rows need the same signal per lineage node: a node that holds
    # nothing gets no toggle of its own.
    check(
        "a lineage node reports its own child count for nested expansion",
        all(c.get("child_count") == 0 for c in (down or {}).get("children", [])),
        str((down or {}).get("children"))[:250],
    )

    # The file tree (file_tree.js) loads every upload behind a page in two
    # requests: root_md5 for everything under the roots, exact_md5 for the
    # roots themselves. Both take a comma list.
    def _files(params, label):
        res = test_endpoint(
            "GET",
            "/api/file/search",
            params={"collection": coll, "limit": 50, **params},
            label=label,
        )
        return (res or {}).get("files") or []

    def _md5s(params, label):
        return {f.get("file_md5") for f in _files(params, label)}

    # The shared classes.dex was re-uploaded under other parents above, so ask
    # it which upload it belongs to now instead of assuming the first apk.
    dex_doc = next(
        iter(_files({"exact_md5": dex_md5}, "GET /api/file/search?exact_md5=<dex>")),
        {},
    )
    dex_root = dex_doc.get("root_md5")
    under = _md5s(
        {"root_md5": f"{dex_root or apk_md5},{'f' * 32}"},
        "GET /api/file/search?root_md5=a,b (file tree subtree load)",
    )
    check(
        "root_md5 takes a list and returns what is under the roots, not the roots",
        (
            (dex_md5 in under and dex_root not in under)
            if dex_root
            else under == _md5s({"root_md5": apk_md5}, "GET root_md5 (single)")
        ),
        f"root={dex_root} {str(under)[:200]}",
    )
    roots = _md5s(
        {"exact_md5": f"{apk_md5},{'f' * 32}"},
        "GET /api/file/search?exact_md5=a,b (file tree root load)",
    )
    check(
        "exact_md5 returns the listed file only, not the files it contains",
        roots == {apk_md5},
        str(roots)[:250],
    )

    # Cluster-grouped search: no clusters are built here, so every matching
    # file is unclustered and the same filters give the same total.
    flat = test_endpoint(
        "GET",
        "/api/file/search",
        params={"collection": coll, "limit": 1},
        label="GET /api/file/search (total for the by_cluster check)",
    )
    grouped = test_endpoint(
        "GET",
        "/api/file/search/by_cluster",
        params={"collection": coll},
        label="GET /api/file/search/by_cluster (no clusters built)",
    )
    check(
        "by_cluster with no clusters: nothing grouped, every file unclustered",
        bool(grouped)
        and grouped.get("has_clusters") is False
        and grouped.get("clusters") == []
        and grouped.get("unclustered_total")
        == grouped.get("total")
        == (flat or {}).get("total"),
        str(grouped)[:250],
    )
    rest = test_endpoint(
        "GET",
        "/api/file/search/by_cluster",
        params={"collection": coll, "unclustered": 1, "limit": 5},
        label="GET /api/file/search/by_cluster?unclustered=1",
    )
    check(
        "by_cluster unclustered=1 pages the files outside any cluster",
        bool(rest)
        and len(rest.get("files") or []) == min(5, rest.get("files_total", 0)) > 0,
        str(rest)[:250],
    )

    requests.post(
        f"{BASE_URL}/api/collection/delete", json={"collection": coll}, timeout=60
    )


# ---------------------------------------------------------------------------
# Step 4 – Full endpoint sweep
# ---------------------------------------------------------------------------
def run_all_tests():
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 4 – Testing all endpoints", BOLD))
    print(_color(f"{'='*60}", CYAN))

    # ── Index ──────────────────────────────────────────────────────────────
    print(_color("\n  [Index]", BOLD))
    test_endpoint("GET", "/api/index/status", params={"collection": COLLECTION})
    test_endpoint(
        "GET",
        "/api/index/status",
        params={"collection": COLLECTION, "details": "true"},
        label="GET /api/index/status?details=true",
    )

    home_stats = test_endpoint("GET", "/api/index/home/stats")
    check(
        "home stats counts the test collection",
        isinstance(home_stats, dict)
        and home_stats.get("totals", {}).get("collections", 0) >= 1
        and home_stats.get("totals", {}).get("files", 0) >= 1,
        str(home_stats.get("totals") if isinstance(home_stats, dict) else home_stats),
    )
    insights = test_endpoint(
        "GET", "/api/index/home/insights", params={"refresh": "true"}
    )
    check(
        "home insights returns its three panels",
        isinstance(insights, dict)
        and all(k in insights for k in ("tags", "biggest_clusters", "recent_batches")),
        str(sorted(insights.keys()) if isinstance(insights, dict) else insights),
    )

    # ── YARA workbench: lint, hit map, cluster seeds ───────────────────────
    print(_color("\n  [YARA workbench]", BOLD))
    lint = test_endpoint(
        "POST",
        "/api/yara/lint",
        data={
            "rule": 'rule t {\n strings:\n  $a = "ab"\n condition:\n  any of them\n}'
        },
    )
    msgs = [w["message"] for w in (lint or {}).get("warnings", [])]
    check(
        "yara lint flags missing meta, short string, no ELF check",
        any("meta `description` missing" in m for m in msgs)
        and any("only 2 chars" in m for m in msgs)
        and any("ELF magic" in m for m in msgs),
        str(msgs)[:200],
    )
    test_endpoint(
        "POST",
        "/api/yara/seed/cluster",
        data={},
        expected_status=400,
        label="POST /api/yara/seed/cluster without ids -> 400",
    )
    test_endpoint(
        "POST",
        "/api/yara/seed/cluster",
        data={"fids": ["not-a-fid"]},
        expected_status=400,
        label="POST /api/yara/seed/cluster bad fid -> 400",
    )
    test_endpoint(
        "POST",
        "/api/yara/hitmap",
        data={"collection": COLLECTION, "rule": "rule x {", "targets": []},
        expected_status=400,
        label="POST /api/yara/hitmap bad rule -> 400",
    )
    test_endpoint(
        "POST",
        "/api/yara/scope",
        data={"collection": COLLECTION, "rule": "rule x {", "targets": []},
        expected_status=400,
        label="POST /api/yara/scope bad rule -> 400",
    )
    test_endpoint(
        "POST",
        "/api/yara/external-checks",
        data={"format": "yara", "text": "rule x { condition: true }"},
        expected_status=200,
        label="POST /api/yara/external-checks",
    )
    for path in ("scope", "hitmap"):
        test_endpoint(
            "POST",
            f"/api/yara/{path}",
            data={"collection": COLLECTION, "run_id": "000000000000"},
            expected_status=404,
            label=f"POST /api/yara/{path} unknown run_id -> 404",
        )

    ov = test_endpoint(
        "GET",
        "/api/index/collection/overview",
        params={"collection": COLLECTION, "refresh": "true"},
    )
    check(
        "collection overview returns families, recent and rare files",
        isinstance(ov, dict)
        and all(
            k in ov
            for k in (
                "families",
                "recent",
                "rare",
                "unclustered_total",
                "uploads",
                "arch",
                "tags",
            )
        )
        and (ov.get("uploads") or {}).get("counts") is not None
        and sum(ov["uploads"]["counts"]) >= 1,
        str(sorted(ov.keys()) if isinstance(ov, dict) else ov),
    )
    check(
        "collection overview defaults to the code axis",
        isinstance(ov, dict) and ov.get("axis") == "code",
        str(ov.get("axis") if isinstance(ov, dict) else ov),
    )
    ov_all = test_endpoint(
        "GET",
        "/api/index/collection/overview",
        params={"collection": COLLECTION, "axis": "overall", "refresh": "true"},
        label="GET /api/index/collection/overview?axis=overall",
    )
    check(
        "collection overview honours axis=overall",
        isinstance(ov_all, dict) and ov_all.get("axis") == "overall",
        str(ov_all.get("axis") if isinstance(ov_all, dict) else ov_all),
    )
    test_endpoint(
        "GET",
        "/api/index/collection/overview",
        params={"collection": COLLECTION, "axis": "bogus"},
        expected_status=400,
        label="GET /api/index/collection/overview?axis=bogus -> 400",
    )

    # ── Unified search ─────────────────────────────────────────────────────
    print(_color("\n  [Unified search]", BOLD))
    # Scope the entity fanout; collection-name matching still searches globally.
    uni = test_endpoint(
        "GET",
        "/api/search/unified",
        params={"q": COLLECTION, "limit": 3, "collection": COLLECTION},
        label="GET /api/search/unified?q=<collection>&collection=<collection>",
    )
    kinds = (
        {g["kind"] for g in uni.get("groups", [])} if isinstance(uni, dict) else set()
    )
    check(
        "unified search finds the collection by name",
        "collections" in kinds,
        f"kinds={sorted(kinds)}",
    )
    if file_md5:
        uni_md5 = test_endpoint(
            "GET",
            "/api/search/unified",
            params={"q": file_md5, "limit": 3, "collection": COLLECTION},
            label="GET /api/search/unified?q=<md5>",
        )
        md5_kinds = (
            {g["kind"] for g in uni_md5.get("groups", [])}
            if isinstance(uni_md5, dict)
            else set()
        )
        check(
            "unified search finds a file by md5",
            "files" in md5_kinds,
            f"kinds={sorted(md5_kinds)}",
        )
        # Every hit is a link the palette navigates to. A mapper reading a key
        # the search route does not return yields ".../None" and a dead page.
        urls = [
            it.get("url", "")
            for g in uni_md5.get("groups", [])
            for it in g.get("items", [])
        ]
        bad = [u for u in urls if not u.startswith("/") or "/None" in u or "=None" in u]
        check(
            "unified search links carry no missing path segments",
            urls and not bad,
            f"{len(bad)} bad of {len(urls)}: {bad[:3]}",
        )
        file_urls = [
            it["url"]
            for g in uni_md5.get("groups", [])
            if g["kind"] == "files"
            for it in g["items"]
        ]
        check(
            "unified search includes a link to the queried md5",
            any(u.endswith(f"/files/{file_md5}") for u in file_urls),
            str(file_urls[:3]),
        )
        only = test_endpoint(
            "GET",
            "/api/search/unified",
            params={"q": file_md5, "kind": "files", "collection": COLLECTION},
            label="GET /api/search/unified?kind=files",
        )
        only_kinds = [g["kind"] for g in (only or {}).get("groups", [])]
        check(
            "unified search kind= returns only that group",
            only_kinds == ["files"],
            str(only_kinds),
        )
        views = ((only or {}).get("groups") or [{}])[0].get("views", [])
        check(
            "unified search files group links its collection's files view",
            any(
                v.get("collection") == COLLECTION
                and v.get("url", "").startswith(f"/collections/{COLLECTION}/files?q=")
                for v in views
            ),
            str(views),
        )
        if views:
            page = requests.get(f"{BASE_URL}{views[0]['url']}", timeout=10)
            check(
                "files view link serves a page",
                page.status_code == 200,
                str(page.status_code),
            )
    empty = test_endpoint(
        "GET", "/api/search/unified", label="GET /api/search/unified (no query)"
    )
    check(
        "unified search with no query returns nothing",
        isinstance(empty, dict) and empty.get("groups") == [],
        str(empty),
    )
    with requests.get(
        f"{BASE_URL}/api/search/unified/stream",
        params={"q": COLLECTION, "collection": COLLECTION},
        stream=True,
        timeout=60,
    ) as streamed:
        check(
            "unified search stream is not buffered",
            "Content-Length" not in streamed.headers,
            str(dict(streamed.headers)),
        )

    # ── Collections ────────────────────────────────────────────────────────
    print(_color("\n  [Collections]", BOLD))
    test_endpoint("GET", "/api/collection/search")
    test_endpoint(
        "GET",
        "/api/collection/search",
        params={"q": COLLECTION},
        label="GET /api/collection/search?q=<name>",
    )

    # ── Jobs ───────────────────────────────────────────────────────────────
    print(_color("\n  [Jobs]", BOLD))
    test_endpoint("GET", "/api/jobs", params={"limit": 10, "offset": 0})
    test_endpoint("GET", "/api/jobs/stats")
    if pipeline_id:
        test_endpoint(
            "GET", f"/api/jobs/{pipeline_id}", label=f"GET /api/jobs/<pipeline_id>"
        )

        # Per-job pause: hold this pipeline back, confirm the flag is readable,
        # then always resume so the suite leaves nothing stuck.
        paused = test_endpoint(
            "POST", f"/api/jobs/{pipeline_id}/pause", label="POST /api/jobs/<id>/pause"
        )
        check("pause reports paused", (paused or {}).get("paused") is True, str(paused))
        after = test_endpoint(
            "GET", f"/api/jobs/{pipeline_id}", label="GET /api/jobs/<id> (paused)"
        )
        check(
            "paused flag visible on job",
            str((after or {}).get("paused", "")) == "1",
            str((after or {}).get("paused")),
        )
        resumed = test_endpoint(
            "DELETE",
            f"/api/jobs/{pipeline_id}/pause",
            label="DELETE /api/jobs/<id>/pause",
        )
        check(
            "resume clears paused", (resumed or {}).get("paused") is False, str(resumed)
        )

    test_endpoint(
        "POST",
        "/api/jobs/does-not-exist/pause",
        expected_ok=False,
        label="POST /api/jobs/<missing>/pause -> 404",
    )

    # ── Batches ────────────────────────────────────────────────────────────
    print(_color("\n  [Batches]", BOLD))
    test_endpoint("GET", "/api/batch/search", params={"collection": COLLECTION})

    # ── Files ──────────────────────────────────────────────────────────────
    print(_color("\n  [Files]", BOLD))
    all_files = test_endpoint(
        "GET", "/api/file/search", params={"collection": COLLECTION}
    )

    # q understands field:value terms; an unknown prefix stays a bare word.
    first = ((all_files or {}).get("files") or [{}])[0]
    fname = first.get("file_name")
    if fname:

        def _qfiles(q):
            res = test_endpoint(
                "GET",
                "/api/file/search",
                params={"collection": COLLECTION, "q": q},
                label=f"GET /api/file/search?q={q}",
            )
            return [f.get("file_name") for f in (res or {}).get("files") or []]

        check(
            "q=name:<file> finds the file",
            fname in _qfiles(f'name:"{fname}"'),
            fname,
        )
        check("q=name:zzz_nomatch finds nothing", _qfiles("name:zzz_nomatch") == [])
        check(
            "q=<unknown prefix>:x behaves as a bare word",
            _qfiles("zzqprefix:x") == _qfiles('"zzqprefix:x"') == [],
        )
        # Bare q searches identity fields only: a tag needs `tag:`.
        check(
            "bare q=<upload tag> does not match by tag",
            fname not in _qfiles(UPLOAD_TAG),
        )
        check(
            "q=tag:<upload tag> finds the file", fname in _qfiles(f"tag:{UPLOAD_TAG}")
        )
        uni = test_endpoint(
            "GET",
            "/api/search/unified",
            params={"q": f"tag:{UPLOAD_TAG}", "collection": COLLECTION},
            label="GET /api/search/unified?q=tag:<upload tag>",
        )
        kinds = {g["kind"] for g in (uni or {}).get("groups", [])}
        check(
            "unified q=tag:x returns files, skips batches/features",
            "files" in kinds and not kinds & {"batches", "features"},
            sorted(kinds),
        )
    test_endpoint(
        "GET",
        "/api/file/search",
        params={
            "collection": COLLECTION,
            "limit": 5,
            "offset": 0,
            "sort_by": "entry_date",
            "sort_order": "desc",
        },
        label="GET /api/file/search (sorted)",
    )
    lite = test_endpoint(
        "GET",
        "/api/file/search",
        params={"collection": COLLECTION, "limit": 5, "bin_clusters": "false"},
        label="GET /api/file/search?bin_clusters=false",
    )
    check(
        "bin_clusters=false returns rows without cluster badges",
        isinstance(lite, dict)
        and lite.get("files")
        and lite.get("bin_cluster_map") == {}
        and all(f.get("bin_clusters") == [] for f in lite["files"]),
        str(lite)[:250],
    )
    # Plan D5b/Decision 9: inferred_filetype's bucket is gone everywhere
    # (replaced by executable_format_distribution, Decision 5), so it must
    # 400 rather than silently match nothing.
    test_endpoint(
        "GET",
        "/api/file/search",
        params={"collection": COLLECTION, "inferred_filetype": "x"},
        expected_status=400,
        label="GET /api/file/search?inferred_filetype= (retired, plan D5b)",
    )
    if file_md5:
        test_endpoint(
            "GET",
            "/api/file/search",
            params={"collection": COLLECTION, "file_md5": file_md5},
            label="GET /api/file/search?file_md5=<md5>",
        )
        test_endpoint(
            "GET",
            "/api/file/call_graph",
            params={"collection": COLLECTION, "file_md5": file_md5},
        )

    # ── Functions ──────────────────────────────────────────────────────────
    print(_color("\n  [Functions]", BOLD))
    test_endpoint(
        "GET", "/api/function/search", params={"collection": COLLECTION, "limit": 5}
    )
    if file_md5:
        test_endpoint(
            "GET",
            "/api/function/search",
            params={"collection": COLLECTION, "file_md5": file_md5, "limit": 5},
            label="GET /api/function/search?file_md5=<md5>",
        )
    test_endpoint(
        "GET",
        "/api/function/search",
        params={
            "collection": COLLECTION,
            "sort_by": "bsim_features_count",
            "sort_order": "desc",
            "limit": 5,
        },
        label="GET /api/function/search (sort by features)",
    )

    # Plan D5a/Decision 9: avtype/yara/cc_ip left INDEX_CONFIG at the func
    # level (Decision 6), so the retired param must 400 loud rather than
    # silently match nothing and return every function.
    for retired_param in ("avtype", "yara", "cc_ip"):
        test_endpoint(
            "GET",
            "/api/function/search",
            params={"collection": COLLECTION, retired_param: "x"},
            expected_status=400,
            label=f"GET /api/function/search?{retired_param}= (retired, plan D5a)",
        )
    if file_md5:
        print(_color("\n  [File-scope tags]", BOLD))
        # A file tag is true of the file, not of each function in it. It reaches
        # function documents as `file_tags` (searchable, enriched from the file
        # doc) and must never be copied into the function's own `tags`, which
        # hold per-function evidence only: Function ID, capa, and the YARA
        # offsets that resolved to this function. Copying the set is what put
        # `ms-caro-malware-full:malware-type:backdoor` on uclibc's `fcntl64`.
        frows = _search_rows(
            "/api/function/search",
            {"collection": COLLECTION, "file_md5": file_md5, "limit": 100},
            "functions",
        )
        check(
            "upload tag reaches functions as file_tags",
            frows and all(UPLOAD_TAG in _tags_of(r, "file_tags") for r in frows),
            f"{len(frows)} function(s)",
        )
        leaked = [r for r in frows if UPLOAD_TAG in _tags_of(r, "tags")]
        check(
            "upload tag is NOT copied into function tags",
            not leaked,
            f"{len(leaked)} of {len(frows)} function(s) carry it in `tags`",
        )
        # The two fields being identical is the symptom that the copy is back.
        same = [
            r
            for r in frows
            if _tags_of(r, "tags") and _tags_of(r, "tags") == _tags_of(r, "file_tags")
        ]
        check(
            "function tags are not a copy of file_tags",
            not same,
            f"{len(same)} function(s) with tags == file_tags",
        )
        drows = _search_rows(
            "/api/file/search",
            {"collection": COLLECTION, "file_md5": file_md5, "limit": 5},
            "files",
        )
        check(
            "the file itself keeps the upload tag",
            drows and UPLOAD_TAG in _tags_of(drows[0], "tags", "user_tags"),
            f"file tags={drows[0].get('tags') if drows else None}",
        )

    if func_id1:
        code_body = test_endpoint("GET", "/api/function/code", params={"id": func_id1})
        check(
            "function/code passes cfg and tok_block through (null on old analyses)",
            isinstance(code_body, dict)
            and "cfg" in code_body
            and "tok_block" in code_body,
            f"keys={sorted(code_body) if isinstance(code_body, dict) else code_body}",
        )
        test_endpoint("GET", "/api/function/features", params={"id": func_id1})
        cg_body = test_endpoint(
            "GET", "/api/function/call_graph", params={"id": func_id1}
        )
        if cg_body:
            check(
                "function/call_graph: node/callers/callees keys present",
                "node" in cg_body and "callers" in cg_body and "callees" in cg_body,
                f"keys={list(cg_body.keys())}",
            )
            check(
                "function/call_graph: node.id matches requested function",
                cg_body.get("node", {}).get("id") == func_id1,
                f"node.id={cg_body.get('node', {}).get('id')} vs {func_id1}",
            )
            # The indexed counts and the live call-graph totals are derived from
            # the same SETs, so any drift means the index went stale.
            _parts = func_id1.split(":")
            _srch = test_endpoint(
                "GET",
                "/api/function/search",
                params={
                    "collection": COLLECTION,
                    "file_md5": _parts[-2],
                    "entrypoint_address": _parts[-1],
                    "limit": 1,
                },
                label="GET /api/function/search (call-count cross-check)",
            )
            _fn = (_srch or {}).get("functions") or []
            if _fn:
                check(
                    "function search: caller_count matches call_graph callers_total",
                    _fn[0].get("caller_count") == cg_body.get("callers_total"),
                    f"caller_count={_fn[0].get('caller_count')} vs callers_total={cg_body.get('callers_total')}",
                )
                check(
                    "function search: callee_count matches call_graph callees_total",
                    _fn[0].get("callee_count") == cg_body.get("callees_total"),
                    f"callee_count={_fn[0].get('callee_count')} vs callees_total={cg_body.get('callees_total')}",
                )
    if func_id1 and func_id2:
        test_endpoint(
            "GET", "/api/function/diff", params={"id1": func_id1, "id2": func_id2}
        )
        test_endpoint(
            "GET",
            "/api/diff",
            params={"id1": func_id1, "id2": func_id2},
            label="GET /api/diff (alias)",
        )
        _pa, _pb = func_id1.split(":func:"), func_id2.split(":func:")
        if len(_pa) == 2 and len(_pb) == 2:
            _q = {
                "collection_a": _pa[0],
                "collection_b": _pb[0],
                "md5_a": _pa[1].split(":")[0],
                "md5_b": _pb[1].split(":")[0],
                "addr_a": _pa[1].split(":")[1],
                "addr_b": _pb[1].split(":")[1],
            }
            for _src in ("local", "stored", "runtime"):
                _r = requests.get(
                    f"{BASE_URL}/api/function/call_graph_similarity",
                    params={**_q, "source": _src},
                    timeout=60,
                )
                # a pair without stored sims is a clean 404, never a 500
                check(
                    f"call_graph_similarity source={_src}: 200 or 404",
                    _r.status_code in (200, 404),
                    f"status={_r.status_code}",
                )
                if _r.status_code == 200:
                    _b = _r.json()
                    check(
                        f"call_graph_similarity source={_src}: echoes source, has counts",
                        _b.get("source") == _src and "matched" in _b.get("counts", {}),
                        str(_b)[:200],
                    )
            _r = requests.get(
                f"{BASE_URL}/api/function/call_graph_similarity",
                params={**_q, "source": "bogus"},
                timeout=30,
            )
            check(
                "call_graph_similarity rejects unknown source",
                _r.status_code == 400,
                f"status={_r.status_code}",
            )

    # ── Features (global) ──────────────────────────────────────────────────
    print(_color("\n  [Features – global]", BOLD))
    test_endpoint("GET", "/api/feature/search", params={"collection": COLLECTION})
    test_endpoint(
        "GET",
        "/api/feature/search",
        params={"collection": COLLECTION, "sort": "tf"},
        label="GET /api/feature/search?sort=tf",
    )
    test_endpoint("GET", "/api/features/status", params={"collection": COLLECTION})
    test_endpoint(
        "GET",
        "/api/features/status",
        params={"collection": COLLECTION, "details": "true"},
        label="GET /api/features/status?details=true",
    )
    test_endpoint("GET", "/api/features/files", params={"collection": COLLECTION})

    # ── Search / Autocomplete / Fields ────────────────────────────────────
    print(_color("\n  [Search / Autocomplete]", BOLD))
    test_endpoint(
        "GET",
        "/api/search/autocomplete",
        params={
            "collection": COLLECTION,
            "level": "func",
            "field": "function_name",
            "q": "ma",
        },
    )
    test_endpoint(
        "GET",
        "/api/search/autocomplete",
        params={
            "collection": COLLECTION,
            "level": "file",
            "field": "file_name",
            "q": "",
        },
        label="GET /api/search/autocomplete (file level)",
    )
    test_endpoint(
        "GET",
        "/api/search/fields",
        params={
            "collection": COLLECTION,
            "level": "func",
            "field": ["function_name", "language_id", "return_type"],
        },
    )

    # ── Similarity ─────────────────────────────────────────────────────────
    print(_color("\n  [Similarity]", BOLD))
    test_endpoint(
        "GET",
        "/api/similarity/search",
        params={"collection": COLLECTION, "min_score": 0.95, "limit": 5},
    )
    test_endpoint(
        "GET",
        "/api/similarity/search",
        params={
            "collection": COLLECTION,
            "min_score": 0.80,
            "cross_binary": "true",
            "limit": 5,
        },
        label="GET /api/similarity/search (cross-binary)",
    )
    test_endpoint("GET", "/api/similarity/status", params={"collection": COLLECTION})
    if file_md5:
        test_endpoint(
            "GET",
            "/api/similarity/status",
            params={"collection": COLLECTION, "md5": file_md5},
            label="GET /api/similarity/status?md5=<md5>",
        )
        test_endpoint(
            "GET",
            "/api/similarity/list",
            params={"collection": COLLECTION, "md5": file_md5},
        )
    test_endpoint(
        "GET", "/api/similarity/batches", params={"collection": COLLECTION, "by": "md5"}
    )
    test_endpoint(
        "GET",
        "/api/similarity/batches",
        params={"collection": COLLECTION, "by": "batch"},
        label="GET /api/similarity/batches?by=batch",
    )
    if func_id1 and func_id2 and func_id1 != func_id2:
        test_endpoint(
            "GET", "/api/similarity", params={"id1": func_id1, "id2": func_id2}
        )

        # weighted_cosine is opt-in via ?algo= and is the only algorithm that
        # also reports a significance value.
        weighted = test_endpoint(
            "GET",
            "/api/similarity",
            params={
                "id1": func_id1,
                "id2": func_id2,
                "algo": "unweighted_cosine,weighted_cosine",
            },
            label="GET /api/similarity?algo=weighted_cosine",
        )
        if weighted:
            scores = weighted.get("scores", {})
            sig = weighted.get("significance", {})
            check(
                "weighted_cosine score returned",
                isinstance(scores.get("weighted_cosine"), (int, float)),
                f"scores={scores}",
            )
            check(
                "weighted_cosine reports significance",
                "weighted_cosine" in sig,
                f"significance={sig}",
            )
            check(
                "unweighted_cosine carries no significance",
                "unweighted_cosine" not in sig,
                f"significance={sig}",
            )

        # A profile-qualified algorithm must resolve to the same score.
        qualified = test_endpoint(
            "GET",
            "/api/similarity",
            params={
                "id1": func_id1,
                "id2": func_id2,
                "algo": "weighted_cosine:nosize",
            },
            label="GET /api/similarity?algo=weighted_cosine:nosize",
        )
        if qualified and weighted:
            a = (weighted.get("scores") or {}).get("weighted_cosine")
            b = (qualified.get("scores") or {}).get("weighted_cosine:nosize")
            check(
                "profile-qualified weighted score matches the default profile",
                a is not None and b is not None and abs(a - b) < 1e-12,
                f"{a} vs {b}",
            )

        # An unknown profile must report an error, not 500 or a silent null.
        bad = test_endpoint(
            "GET",
            "/api/similarity",
            params={
                "id1": func_id1,
                "id2": func_id2,
                "algo": "weighted_cosine:no_such_profile",
            },
            label="GET /api/similarity?algo=weighted_cosine:<unknown>",
        )
        if bad:
            check(
                "unknown weights profile reported as an error",
                "Unknown BSim profile"
                in str(
                    (bad.get("errors") or {}).get("weighted_cosine:no_such_profile")
                ),
                f"errors={bad.get('errors')}",
            )

    # The algorithm registry the CLI, the API and the dashboard pickers all read.
    algos = test_endpoint("GET", "/api/similarity/algorithms")
    if algos:
        entries = algos.get("algorithms") or []
        by_name = {a.get("name"): a for a in entries}
        check(
            "algorithms lists every similarity algorithm",
            {"jaccard", "unweighted_cosine", "binary_cosine", "weighted_cosine"}
            <= set(by_name),
            f"names={sorted(by_name)}",
        )
        check(
            "default algorithm is listed",
            algos.get("default") in by_name,
            f"default={algos.get('default')}",
        )
        check(
            "weighted_cosine is marked buildable",
            by_name.get("weighted_cosine", {}).get("buildable") is True,
            f"weighted_cosine={by_name.get('weighted_cosine')}",
        )
        check(
            "weighted_cosine is the only one reporting significance",
            [n for n, a in by_name.items() if a.get("significance")]
            == ["weighted_cosine"],
            f"significance={[n for n, a in by_name.items() if a.get('significance')]}",
        )
        check(
            "every algorithm carries a label and an icon for the UI",
            all(a.get("label") and a.get("icon") for a in entries),
            f"entries={entries}",
        )

    # The build path cannot compute weighted_cosine; it must refuse rather than
    # emit unfiltered pairs.
    test_endpoint(
        "POST",
        "/api/similarity/build",
        data={"collection": COLLECTION, "all": True, "algo": "weighted_cosine"},
        expected_ok=False,
        label="POST /api/similarity/build?algo=weighted_cosine (expect 400)",
    )

    # ── Tags ───────────────────────────────────────────────────────────────
    print(_color("\n  [Tags]", BOLD))
    all_tags = test_endpoint("GET", "/api/tags", params={"collection": COLLECTION})
    test_endpoint("GET", "/api/tags/metadata", params={"collection": COLLECTION})

    # The parameters the UI derives tag colours from. Every field is load-bearing
    # -- a missing one silently turns the graphs grey rather than erroring.
    colors = test_endpoint("GET", "/api/tags/colors")
    if colors:
        missing = [
            k
            for k in (
                "severity_hues",
                "hue_depth",
                "hue_depth_default",
                "tag_separators",
                "tag_separators_default",
                "tag_detail",
                "hue_shrink",
                "hue_slots",
                "tones",
                "max_step",
                "step_lum",
            )
            if k not in colors
        ]
        check("tags: colour config is complete", not missing, str(missing))

    # Tag provenance: the rule behind an analysis tag. Derived for `capa:`
    # (the tag id *is* the capa-rules path), stored at scan time for `yara:`.
    test_endpoint(
        "GET",
        "/api/tags/provenance",
        expected_ok=False,
        label="GET /api/tags/provenance (no tag, expect 400)",
    )
    capa_tag = "capa:host-interaction:file-system:write"
    prov = test_endpoint("GET", "/api/tags/provenance", params={"tag": capa_tag})
    capa_rec = ((prov or {}).get("provenance") or {}).get(capa_tag) or []
    check(
        "provenance: capa tag resolves to its capa-rules directory",
        capa_rec
        and capa_rec[0].get("url", "").endswith("/host-interaction/file-system/write"),
        str(capa_rec)[:200],
    )

    # Scan-time yara tags only: the vocabulary keeps a workbench rule's old
    # `yara:custom:` name after a rename, and test_yara_editor checks those.
    yara_tags = [
        t
        for t in (all_tags or {})
        if str(t).startswith("yara:") and not str(t).startswith("yara:custom:")
    ]
    if yara_tags:
        prov = test_endpoint(
            "GET",
            "/api/tags/provenance",
            params={"tag": yara_tags[0]},
            label="GET /api/tags/provenance (yara tag)",
        )
        recs = ((prov or {}).get("provenance") or {}).get(yara_tags[0]) or []
        check(
            "provenance: yara tag names the rule file or the rulezet rule",
            recs and all(r.get("path") or r.get("id") for r in recs),
            f"{yara_tags[0]} -> {str(recs)[:200]}",
        )
        # The rule list is paged, so the count has to come back with it --
        # otherwise a page of 50 out of 20k mirror rules reads as the answer.
        counts = (prov or {}).get("counts") or {}
        check(
            "provenance: ruleset endpoint reports the full rule count",
            counts.get(yara_tags[0], 0) >= len(recs) > 0,
            f"counts={counts.get(yara_tags[0])} rows={len(recs)}",
        )
        # The popup's rule preview: the rule's own text, read off disk. A
        # vendored rule id must return the one rule block, not the whole file.
        rid = next(
            (r.get("id") for r in recs if str(r.get("id", "")).startswith("yara:")),
            None,
        )
        if rid:
            src = test_endpoint(
                "GET",
                "/api/tags/rule_source",
                params={"id": rid},
                label="GET /api/tags/rule_source (yara rule)",
            )
            text = (src or {}).get("text") or ""
            check(
                "rule_source: returns exactly the rule block that fired",
                len(re.findall(r"^\s*rule\s", text, re.M)) == 1
                and "condition:" in text,
                f"{rid} -> {len(text)} bytes",
            )
    test_endpoint(
        "GET",
        "/api/tags/rule_source",
        expected_ok=False,
        label="GET /api/tags/rule_source (no id, expect 400)",
    )

    # match_provenance: which rules actually fired on this file, as opposed to
    # every rule in the ruleset that carries the tag. Recorded at scan time, so
    # it is empty for a collection analysed with yara skipped.
    if file_md5:
        hits = test_endpoint(
            "POST",
            "/api/tags/match_provenance",
            data={
                "collection": COLLECTION,
                "entity_ids": [f"{COLLECTION}:file:{file_md5}"],
            },
            label="POST /api/tags/match_provenance",
        )
        by_tag = ((hits or {}).get("hits") or {}).get(
            f"{COLLECTION}:file:{file_md5}"
        ) or {}
        rules = (hits or {}).get("rules") or {}
        check(
            "match_provenance: every hit id is described in the rules table",
            all(rid in rules for ids in by_tag.values() for rid in ids),
            f"{len(by_tag)} tags, {len(rules)} rules",
        )
    # Add a test tag to a file entity
    if file_md5:
        file_entity_id = f"{COLLECTION}:file:{file_md5}"
        test_endpoint(
            "POST",
            "/api/tags/add",
            data={
                "collection": COLLECTION,
                "entity_type": "file",
                "entity_id": file_entity_id,
                "tag": "test_tag",
            },
            label="POST /api/tags/add (file tag)",
        )
        test_endpoint(
            "GET",
            "/api/tags/stats",
            params={"collection": COLLECTION, "tag": "test_tag"},
        )
        test_endpoint(
            "POST",
            "/api/tags/color",
            data={"collection": COLLECTION, "tag": "test_tag", "color": "#ff6600"},
            label="POST /api/tags/color",
        )
        test_endpoint(
            "POST",
            "/api/tags/priority",
            data={"collection": COLLECTION, "tag": "test_tag", "priority": 1},
            label="POST /api/tags/priority",
        )
        # Bulk add
        test_endpoint(
            "POST",
            "/api/tags/bulk_add",
            data={
                "collection": COLLECTION,
                "entity_type": "file",
                "entity_ids": [file_entity_id],
                "tag": "bulk_test",
            },
            label="POST /api/tags/bulk_add",
        )
        # Remove and bulk remove
        test_endpoint(
            "POST",
            "/api/tags/remove",
            data={
                "collection": COLLECTION,
                "entity_type": "file",
                "entity_id": file_entity_id,
                "tag": "test_tag",
            },
            label="POST /api/tags/remove",
        )
        test_endpoint(
            "POST",
            "/api/tags/bulk_remove",
            data={
                "collection": COLLECTION,
                "entity_type": "file",
                "entity_ids": [file_entity_id],
                "tag": "bulk_test",
            },
            label="POST /api/tags/bulk_remove",
        )

    # ── Clusters ───────────────────────────────────────────────────────────
    print(_color("\n  [Clusters]", BOLD))
    test_endpoint("GET", "/api/cluster/list", params={"collection": COLLECTION})
    test_endpoint(
        "GET",
        "/api/cluster/list",
        params={
            "collection": COLLECTION,
            "sort_by": "stability",
            "sort_order": "desc",
            "min_count": 2,
        },
        label="GET /api/cluster/list (filtered)",
    )
    body_tree = test_endpoint(
        "GET", "/api/cluster/tree", params={"collection": COLLECTION}, expected_ok=False
    )  # may return 404 if no tree yet
    test_endpoint(
        "GET",
        "/api/cluster/dendrogram",
        params={"collection": COLLECTION},
        expected_ok=False,
    )
    if cluster_id:
        test_endpoint(
            "GET",
            "/api/cluster/members",
            params={"collection": COLLECTION, "cluster_id": cluster_id},
        )
    if cluster_uuid:
        test_endpoint(
            "GET",
            "/api/cluster/functions",
            params={"collection": COLLECTION, "cluster_uuid": cluster_uuid},
        )

    # ── Binary Similarity ──────────────────────────────────────────────────
    print(_color("\n  [Binary Similarity]", BOLD))
    bs_search = test_endpoint(
        "GET", "/api/bin_sim/search", params={"collection": COLLECTION}
    )
    if bs_search and bs_search.get("results"):
        first_pair = bs_search["results"][0]
        check(
            "Binary similarity doc contains tags_summary list",
            "tags_summary" in first_pair
            and isinstance(first_pair["tags_summary"], list),
            "Checking for tags_summary list in the diff document",
        )
        if first_pair.get("tags_summary"):
            tag_elem = first_pair["tags_summary"][0]
            check(
                "tags_summary element contains fractional split fields",
                all(
                    k in tag_elem
                    for k in (
                        "tag_id",
                        "score",
                        "contribution_pct",
                        "coverage_pct_a",
                        "coverage_pct_b",
                        "bins",
                    )
                ),
                "Fields: tag_id, score, contribution_pct, coverage_pct_a/b, bins",
            )

        # The list path strips the per-version tree off every summary row: only
        # the detail view (/diff) renders it, and leaving it in made a page of
        # 50 pairs a 150 MB response. Top-level rows must survive, children
        # must not.
        summary_rows = [
            row
            for pair in bs_search["results"]
            for field, val in pair.items()
            if field.endswith("_summary")
            for row in (val if isinstance(val, list) else [])
            if isinstance(row, dict)
        ]
        check(
            "bin_sim search summary rows carry no version children",
            not any("children" in row for row in summary_rows),
            f"Checked {len(summary_rows)} summary rows across the page",
        )

        # Severity, behaviour and user ride alongside the origin split: separate
        # rows, separate mass, plus the one joint table that crosses any two of
        # them. The schema stamp is what tells a reader the doc has all four.
        check(
            "Binary similarity doc carries all four tag axes",
            all(
                isinstance(first_pair.get(f, []), list)
                for f in ("severity_summary", "category_summary", "user_summary")
            )
            and isinstance(first_pair.get("joint", {}), dict),
            "Checking for severity/category/user summaries + joint dict",
        )
        check(
            "Binary similarity doc stamps the split schema",
            isinstance(first_pair.get("split_schema"), int),
            "split_schema marks a doc split by the four-axis code",
        )

    if file_md5:
        test_endpoint(
            "GET",
            "/api/bin_sim/list",
            params={"collection": COLLECTION, "md5": file_md5},
        )

    # Tagging changes only the split, so it gets a job that replays it over the
    # stored diff instead of a rebuild.
    test_endpoint(
        "POST",
        "/api/bin_sim/resplit",
        data={"collection": COLLECTION},
    )

    # ── Binary Clusters ────────────────────────────────────────────────────
    print(_color("\n  [Binary Clusters]", BOLD))
    test_endpoint("GET", "/api/bin_cluster/list", params={"collection": COLLECTION})

    # ── Pools ──────────────────────────────────────────────────────────────
    print(_color("\n  [Pools]", BOLD))
    test_endpoint("GET", "/api/pool", params={"collection": COLLECTION})

    # ── Notes ──────────────────────────────────────────────────────────────
    print(_color("\n  [Notes]", BOLD))
    if func_id1:
        test_endpoint(
            "GET",
            "/api/notes/list",
            params={"collection": COLLECTION, "func_id": func_id1},
            label="GET /api/notes/list?func_id=<id>",
        )
    if file_md5:
        test_endpoint(
            "GET",
            "/api/notes/file/list",
            params={
                "collection": COLLECTION,
                "file_id": f"{COLLECTION}:file:{file_md5}",
            },
            label="GET /api/notes/file/list?file_id=<id>",
        )

    # ── Misc (index config / details) ──────────────────────────────────────
    print(_color("\n  [Misc]", BOLD))
    test_endpoint("GET", "/api/index/config")
    test_ghidra_languages()
    if file_md5:
        test_endpoint(
            "GET",
            f"/api/file/details/{file_md5}",
            params={"collection": COLLECTION},
            label="GET /api/file/details/<md5>",
        )

    # ── Metadata Propagation ───────────────────────────────────────────────
    print(_color("\n  [Metadata Propagation]", BOLD))
    if file_md5:
        patch_body = test_endpoint(
            "PATCH",
            f"/api/file/{file_md5}/metadata",
            data={
                "collection": COLLECTION,
                "metadata": {
                    "yara": ["test_yara_rule_propagate"],
                    "avtype": ["test_avtype_propagate"],
                    "file_names": ["propagated_test_name.exe"],
                },
            },
            label=f"PATCH /api/file/{file_md5}/metadata",
        )
        if patch_body and "job_id" in patch_body:
            job_id = patch_body["job_id"]
            deadline = time.time() + 60
            while time.time() < deadline:
                try:
                    resp = requests.get(f"{BASE_URL}/api/jobs/{job_id}", timeout=10)
                    if resp.status_code == 200:
                        job = resp.json()
                        status = str(job.get("status", "unknown")).lower()
                        if status in ("completed", "failed", "cancelled"):
                            print(f"     propagation job status={status}")
                            break
                except Exception as e:
                    vprint(f"     Poll propagation error: {e}")
                time.sleep(2)

            test_endpoint(
                "GET",
                "/api/file/search",
                params={"collection": COLLECTION, "yara": "test_yara_rule_propagate"},
                label="GET /api/file/search (by propagated yara)",
            )

            # Plan D1/D5a: propagate_metadata mints av:/yara: tags from the
            # same avtype/yara fields, and the API surfaces the tags now,
            # not the legacy fields.
            tag_body = test_endpoint(
                "GET",
                "/api/file/search",
                params={"collection": COLLECTION, "tag": "av:*test_avtype_propagate*"},
                label="GET /api/file/search (by minted av: tag)",
            )
            tag_rows = (
                (tag_body.get("files") or []) if isinstance(tag_body, dict) else []
            )
            check(
                "propagated avtype mints a matching av: tag (plan D1)",
                any(r.get("file_md5") == file_md5 for r in tag_rows),
                f"rows={[r.get('file_md5') for r in tag_rows]}",
            )
            yara_tag_body = test_endpoint(
                "GET",
                "/api/file/search",
                params={
                    "collection": COLLECTION,
                    "tag": "yara:*test_yara_rule_propagate*",
                },
                label="GET /api/file/search (by minted yara: tag)",
            )
            yara_tag_rows = (
                (yara_tag_body.get("files") or [])
                if isinstance(yara_tag_body, dict)
                else []
            )
            check(
                "propagated yara mints a matching yara: tag (plan D1)",
                any(r.get("file_md5") == file_md5 for r in yara_tag_rows),
                f"rows={[r.get('file_md5') for r in yara_tag_rows]}",
            )

        # A file tag change must not overwrite each function's own tags: they
        # are `file_tags` at function level, joined at read time.
        def _func_tags():
            body = test_endpoint(
                "GET",
                "/api/function/search",
                params={"collection": COLLECTION, "md5": file_md5, "limit": 50},
                label="GET /api/function/search?md5=<md5> (own tags)",
            )
            rows = (body.get("functions") or []) if isinstance(body, dict) else []
            return {f.get("full_id"): f for f in rows}

        def _wait_job(body):
            jid = body.get("job_id") if isinstance(body, dict) else None
            deadline = time.time() + 60
            while jid and time.time() < deadline:
                job = requests.get(f"{BASE_URL}/api/jobs/{jid}", timeout=10).json()
                if str(job.get("status", "")).lower() in ("completed", "failed"):
                    return
                time.sleep(2)

        before = _func_tags()
        if before:
            old_file_tags = next(iter(before.values())).get("file_tags") or []
            _wait_job(
                test_endpoint(
                    "PATCH",
                    f"/api/file/{file_md5}/metadata",
                    data={
                        "collection": COLLECTION,
                        "metadata": {"tags": old_file_tags + ["fid:propagate-test"]},
                    },
                    label=f"PATCH /api/file/{file_md5}/metadata (file tags)",
                )
            )
            after = _func_tags()
            changed = [
                k
                for k, f in after.items()
                if sorted(f.get("tags") or [])
                != sorted((before.get(k) or {}).get("tags") or [])
            ]
            check(
                "file tag change leaves functions' own tags alone",
                not changed,
                f"changed={changed[:3]}",
            )
            _wait_job(
                test_endpoint(
                    "PATCH",
                    f"/api/file/{file_md5}/metadata",
                    data={
                        "collection": COLLECTION,
                        "metadata": {"tags": old_file_tags},
                    },
                    label=f"PATCH /api/file/{file_md5}/metadata (restore tags)",
                )
            )

        bulk_body = test_endpoint(
            "POST",
            "/api/file/metadata/propagate",
            data={
                "collection": COLLECTION,
                "updates": {
                    file_md5: {
                        "yara": ["bulk_yara_rule_propagate"],
                        "avtype": ["bulk_avtype_propagate"],
                    }
                },
            },
            label="POST /api/file/metadata/propagate",
        )
        if bulk_body and "job_id" in bulk_body:
            job_id = bulk_body["job_id"]
            deadline = time.time() + 60
            while time.time() < deadline:
                try:
                    resp = requests.get(f"{BASE_URL}/api/jobs/{job_id}", timeout=10)
                    if resp.status_code == 200:
                        job = resp.json()
                        status = str(job.get("status", "unknown")).lower()
                        if status in ("completed", "failed", "cancelled"):
                            print(f"     bulk propagation job status={status}")
                            break
                except Exception as e:
                    vprint(f"     Poll bulk propagation error: {e}")
                time.sleep(2)

            test_endpoint(
                "GET",
                "/api/file/search",
                params={"collection": COLLECTION, "yara": "bulk_yara_rule_propagate"},
                label="GET /api/file/search (by bulk propagated yara)",
            )
            bulk_tag_body = test_endpoint(
                "GET",
                "/api/file/search",
                params={"collection": COLLECTION, "tag": "av:*bulk_avtype_propagate*"},
                label="GET /api/file/search (by bulk-minted av: tag)",
            )
            bulk_tag_rows = (
                (bulk_tag_body.get("files") or [])
                if isinstance(bulk_tag_body, dict)
                else []
            )
            check(
                "bulk-propagated avtype mints a matching av: tag (plan D1)",
                any(r.get("file_md5") == file_md5 for r in bulk_tag_rows),
                f"rows={[r.get('file_md5') for r in bulk_tag_rows]}",
            )

    # ── Collection Params ──────────────────────────────────────────────────
    print(_color("\n  [Collection Counts]", BOLD))
    counts_body = test_endpoint(
        "GET",
        "/api/collection/counts",
        params={"collection": COLLECTION},
        label="GET /api/collection/counts",
    )
    check(
        "collection counts has four non-negative integers",
        all(
            isinstance((counts_body or {}).get(k), int) and counts_body[k] >= 0
            for k in (
                "function_sims",
                "file_sims",
                "function_clusters",
                "file_clusters",
            )
        ),
        f"counts={counts_body}",
    )

    print(_color("\n  [Collection Create]", BOLD))
    cname = f"{COLLECTION}_created"
    try:
        made = requests.post(
            f"{BASE_URL}/api/collection/create",
            json={"name": cname, "tlp": "green", "min_features": 4, "min_score": 0.5},
            timeout=30,
        )
        mp = (made.json().get("params") or {}) if made.ok else {}
        check(
            "POST /api/collection/create locks the given params",
            made.status_code == 200
            and mp.get("min_features", {}).get("value") == 4
            and mp.get("min_features", {}).get("locked") is True,
            f"status={made.status_code} body={made.text[:200]}",
        )
        lay = mp.get("compact_storage") or {}
        check(
            "new collection exposes layout flags, editable while empty",
            lay.get("editable") is True and "function_search" in mp,
            f"compact_storage={lay}",
        )
        flip = requests.post(
            f"{BASE_URL}/api/collection/params",
            json={"collection": cname, "compact_storage": True},
            timeout=30,
        )
        got = (flip.json().get("params") or {}).get("compact_storage", {})
        check(
            "layout flag editable on an empty collection",
            flip.status_code == 200 and got.get("value") is True,
            f"status={flip.status_code} body={flip.text[:200]}",
        )
        nos = requests.post(
            f"{BASE_URL}/api/collection/slim",
            json={"collection": "no_such_collection_x"},
            timeout=30,
        )
        check("slim of an unknown collection is a 404", nos.status_code == 404)
        dry = requests.post(
            f"{BASE_URL}/api/collection/slim", json={"collection": cname}, timeout=30
        )
        check(
            "slim defaults to a dry run",
            dry.status_code == 200 and dry.json().get("dry_run") is True,
            f"status={dry.status_code} body={dry.text[:200]}",
        )
        again = requests.post(
            f"{BASE_URL}/api/collection/create", json={"name": cname}, timeout=30
        )
        check("creating an existing collection is a 409", again.status_code == 409)
        badn = requests.post(
            f"{BASE_URL}/api/collection/create", json={"name": "a:b"}, timeout=30
        )
        check("a collection name with ':' is rejected", badn.status_code == 400)
    except Exception as e:
        check("collection create round trip", False, str(e))
    finally:
        requests.post(
            f"{BASE_URL}/api/collection/delete", json={"collection": cname}, timeout=60
        )

    print(_color("\n  [Collection Params]", BOLD))
    params_body = test_endpoint(
        "GET",
        "/api/collection/params",
        params={"collection": COLLECTION},
        label="GET /api/collection/params",
    )
    original = ((params_body or {}).get("params") or {}).get("min_features") or {}
    check(
        "collection params expose min_features (value/default/locked)",
        {"value", "default", "locked"} <= set(original.keys()),
        f"min_features={original}",
    )
    # The first build locks the algo, so a later change of similarity.algo
    # cannot point this collection at edges it never built.
    algo_p = ((params_body or {}).get("params") or {}).get("algo") or {}
    check(
        "the first similarity build locks the collection's algo",
        algo_p.get("locked") is True and bool(algo_p.get("value")),
        f"algo={algo_p}",
    )

    set_body = test_endpoint(
        "POST",
        "/api/collection/params",
        data={"collection": COLLECTION, "min_features": 7},
        label="POST /api/collection/params (min_features=7)",
    )
    check(
        "POST /api/collection/params overwrites the locked min_features",
        (set_body or {}).get("updated", {}).get("min_features") == 7,
        f"updated={(set_body or {}).get('updated')}",
    )

    reread = test_endpoint(
        "GET",
        "/api/collection/params",
        params={"collection": COLLECTION},
        label="GET /api/collection/params (after set)",
    )
    after = ((reread or {}).get("params") or {}).get("min_features") or {}
    check(
        "changed min_features reads back as locked",
        after.get("value") == 7 and after.get("locked") is True,
        f"min_features={after}",
    )

    try:
        bad = requests.post(
            f"{BASE_URL}/api/collection/params",
            json={"collection": COLLECTION, "min_score": 5},
            timeout=30,
        )
        check(
            "out-of-range min_score is rejected",
            bad.status_code == 400,
            f"status={bad.status_code} body={bad.text[:200]}",
        )
        empty = requests.post(
            f"{BASE_URL}/api/collection/params",
            json={"collection": COLLECTION, "total_files": 0},
            timeout=30,
        )
        check(
            "non-whitelisted collection meta field is not writable",
            empty.status_code == 400,
            f"status={empty.status_code} body={empty.text[:200]}",
        )
    except Exception as exc:
        check("collection params validation", False, str(exc))

    # Put the collection back the way the rest of the suite expects it
    if original.get("value") is not None:
        test_endpoint(
            "POST",
            "/api/collection/params",
            data={"collection": COLLECTION, "min_features": original["value"]},
            label="POST /api/collection/params (restore)",
        )

    # ── Collection Clean ───────────────────────────────────────────────────
    print(_color("\n  [Collection Clean]", BOLD))
    clean_body = test_endpoint(
        "POST",
        "/api/collection/clean",
        data={"collection": COLLECTION},
        label="POST /api/collection/clean",
    )
    if clean_body and "job_id" in clean_body:
        job_id = clean_body["job_id"]
        deadline = time.time() + 60
        while time.time() < deadline:
            try:
                resp = requests.get(f"{BASE_URL}/api/jobs/{job_id}", timeout=10)
                if resp.status_code == 200:
                    job = resp.json()
                    status = str(job.get("status", "unknown")).lower()
                    if status in ("completed", "failed", "cancelled"):
                        print(f"     clean status={status}")
                        break
            except Exception as e:
                vprint(f"     Poll clean error: {e}")
            time.sleep(2)

    # ── Collection Delete ──────────────────────────────────────────────────
    print(_color("\n  [Collection Delete]", BOLD))
    delete_body = test_endpoint(
        "POST",
        "/api/collection/delete",
        data={"collection": COLLECTION},
        label="POST /api/collection/delete",
    )
    if delete_body and "job_id" in delete_body:
        job_id = delete_body["job_id"]
        deadline = time.time() + 60
        while time.time() < deadline:
            try:
                resp = requests.get(f"{BASE_URL}/api/jobs/{job_id}", timeout=10)
                if resp.status_code == 200:
                    job = resp.json()
                    status = str(job.get("status", "unknown")).lower()
                    if status in ("completed", "failed", "cancelled"):
                        print(f"     deletion status={status}")
                        break
            except Exception as e:
                vprint(f"     Poll deletion error: {e}")
            time.sleep(2)


# ---------------------------------------------------------------------------
# Step 3b – Pool <-> collection annotation propagation
#
# Runs BEFORE run_all_tests(): that step ends by calling /api/collection/clean
# and /api/collection/delete, which removes the very docs these checks tag.
#
# Inspired by test_pools.py: builds a pool over the uploaded collection and
# checks the ownership rule from both directions.
#   - tags and notes are OWNED by the origin collection and MIRRORED into every
#     pool containing it, no matter which side wrote them;
#   - clusters are an auto-analysis artifact of whichever namespace computed
#     them, so a pool must never inherit its collections' cluster labels.
# ---------------------------------------------------------------------------
def check(label, condition, detail=""):
    """Record a content assertion in the same results table as test_endpoint()."""
    success = bool(condition)
    results.append(
        {
            "label": label,
            "method": "CHECK",
            "path": "",
            "params": None,
            "status": "OK" if success else "ASSERT",
            "success": success,
            "body_preview": detail,
        }
    )
    icon = _color("✔", GREEN) if success else _color("✗", RED)
    print(f"  {icon}  {BOLD}{label}{RESET}")
    if detail and (VERBOSE or not success):
        print(f"     {DIM}{detail}{RESET}")
    return success


def _search_file_md5s(params):
    """Returns the set of md5s returned by /api/file/search for given params."""
    try:
        resp = requests.get(f"{BASE_URL}/api/file/search", params=params, timeout=30)
        if resp.status_code != 200:
            return set()
        body = resp.json()
        rows = body.get("files", []) if isinstance(body, dict) else body
        if not isinstance(rows, list):
            return set()
        found = set()
        for row in rows:
            if not isinstance(row, dict):
                continue
            md5 = row.get("file_md5") or row.get("md5")
            if not md5 and row.get("file_id"):
                # file_id is "{collection}:file:{md5}"
                parts = str(row["file_id"]).split(":")
                md5 = parts[2] if len(parts) >= 3 else None
            if md5:
                found.add(md5)
        return found
    except Exception as exc:
        vprint(f"     file search error: {exc}")
        return set()


def _note_texts(body):
    """Extracts note texts from a /api/notes/list body: {"status":..,"notes":[..]}."""
    notes = body.get("notes", []) if isinstance(body, dict) else body
    if not isinstance(notes, list):
        return []
    return [n.get("text") for n in notes if isinstance(n, dict)]


def test_call_edge_id_dedup():
    """_call_edge_ids collapses duplicate targets -- the one bit of real logic
    behind caller_count/callee_count. Pure Python, needs no running stack."""
    from bsimvis.app.services.processing_service import _call_edge_ids

    edges = [
        # same name, no/!= entrypoint, both external -> one ext: id
        {"name": "printf", "entrypoint": None, "is_external": True},
        {"name": "printf", "entrypoint": "1000", "is_external": True},
        # same internal target twice -> one id
        {"name": "parse", "entrypoint": "2000", "is_external": False},
        {"name": "parse", "entrypoint": "2000", "is_external": False},
    ]
    got = _call_edge_ids(edges, "c", "md5")
    check(
        "_call_edge_ids: duplicate targets collapse to one id each",
        got == {"ext:printf", "c:func:md5:2000"},
        f"got={sorted(got)}",
    )
    check(
        "_call_edge_ids: empty and None are both empty sets",
        _call_edge_ids([], "c", "m") == set()
        and _call_edge_ids(None, "c", "m") == set(),
    )


def test_yara_editor():
    """Live YARA workbench: validate, test (P/R), seeds, registry, sweep, apply."""
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP – YARA workbench", BOLD))
    print(_color(f"{'='*60}", CYAN))
    if not file_md5_2:
        print(_color("\n[SKIP] No second analysed test binary.", YELLOW))
        return

    size1 = os.path.getsize(TEST_BINARY)
    ids = [f"{COLLECTION}:{file_md5}", f"{COLLECTION}:{file_md5_2}"]
    sets = {
        "collection": COLLECTION,
        "targets": [{"label": "one", "files": [ids[0]]}],
        "negatives": [{"label": "two", "files": [ids[1]]}],
    }
    exact = f"rule only_one {{ condition: filesize == {size1} }}"
    both = "rule any_elf { condition: uint32(0) == 0x464c457f }"

    one = requests.get(
        f"{BASE_URL}/api/file/search",
        params={"collection": COLLECTION, "only_md5": file_md5},
        timeout=30,
    ).json()
    check(
        "only_md5 selects exactly one file",
        [f["file_md5"] for f in one.get("files", [])] == [file_md5],
        str(one.get("files")),
    )
    fh = requests.post(
        f"{BASE_URL}/api/yara/test", json={**sets, "rule": both}, timeout=60
    ).json()
    check(
        "a false hit carries its match evidence",
        bool((fh.get("false_hits") or [{}])[0].get("matches")),
        str(fh.get("false_hits")),
    )
    check(
        "a true hit carries its match evidence",
        bool((fh.get("true_hits") or [{}])[0].get("matches")),
        str(fh.get("true_hits")),
    )

    bad = test_endpoint(
        "POST",
        "/api/yara/validate",
        data={"rule": "rule a { condition: $nope }"},
        label="POST /api/yara/validate (bad rule)",
    )
    check(
        "validate maps the error to a line",
        bad and not bad["ok"] and bad["errors"][0]["line"] == 1,
        str(bad),
    )
    good = test_endpoint(
        "POST",
        "/api/yara/validate",
        data={"rule": exact},
        label="POST /api/yara/validate",
    )
    check("validate accepts a good rule", good and good["ok"])
    inc = test_endpoint(
        "POST",
        "/api/yara/validate",
        data={"rule": 'include "/etc/passwd"\nrule a { condition: true }'},
        label="POST /api/yara/validate (include is refused)",
    )
    check("include directive is not honoured", inc and not inc["ok"], str(inc))

    res = test_endpoint(
        "POST",
        "/api/yara/test",
        data={**sets, "rule": exact},
        label="POST /api/yara/test (separates)",
    )
    m = (res or {}).get("metrics") or {}
    check(
        "separating rule: precision and recall are 1",
        (m.get("precision"), m.get("recall")) == (1.0, 1.0),
        str(m),
    )
    check(
        "groups report their hit rates",
        {g["label"]: g["hit_rate"] for g in res["groups"]} == {"one": 1.0, "two": 0.0},
        str(res.get("groups")),
    )

    res = test_endpoint(
        "POST",
        "/api/yara/test",
        data={**sets, "rule": both},
        label="POST /api/yara/test (matches both)",
    )
    m = (res or {}).get("metrics") or {}
    check(
        "matching both files: one false positive",
        (m.get("tp"), m.get("fp"), m.get("precision")) == (1, 1, 0.5),
        str(m),
    )
    check(
        "the false hit is listed",
        [f["id"] for f in res["false_hits"]] == [ids[1]],
        str(res.get("false_hits")),
    )

    str_rule = "rule hex { strings: $m = { 7f 45 4c 46 } condition: $m at 0 }"
    res = test_endpoint(
        "POST",
        "/api/yara/test",
        data={**sets, "rule": str_rule},
        label="POST /api/yara/test (string stats)",
    )
    row = {x["id"]: x for x in (res or {}).get("strings", [])}.get("$m", {})
    check(
        "per-string counts cover targets and negatives",
        (row.get("pos"), row.get("neg")) == (1, 1),
        str(row),
    )
    check(
        "hit landing is reported per string",
        "hex:$m" in (res or {}).get("landing", {}),
        str((res or {}).get("landing")),
    )

    rest = {**sets, "negatives": [{"label": "rest", "rest": True}]}
    res = test_endpoint(
        "POST",
        "/api/yara/test",
        data={**rest, "rule": exact},
        label="POST /api/yara/test (rest negatives)",
    )
    check(
        "'rest' negatives exclude the targets",
        (res or {}).get("metrics", {}).get("fp") == 0
        and res["sample"]["negatives_scanned"] >= 1,
        str((res or {}).get("sample")),
    )
    test_endpoint(
        "POST",
        "/api/yara/test",
        data={**sets, "rule": "rule a {"},
        expected_ok=True,
        label="POST /api/yara/test (syntax error -> ok false)",
    )
    test_endpoint(
        "POST",
        "/api/yara/test",
        data={"rule": exact, "targets": []},
        expected_status=400,
        label="POST /api/yara/test (no scope -> 400)",
    )

    sug = test_endpoint(
        "POST",
        "/api/yara/suggest",
        data={**sets, "min_frac": 1.0},
        label="POST /api/yara/suggest",
    )
    check(
        "suggest answers with a strings list",
        isinstance(sug and sug.get("strings"), list),
    )
    fsug = test_endpoint(
        "POST",
        "/api/yara/suggest/functions",
        data={
            **sets,
            "nway": {
                "collection": COLLECTION,
                "md5s": f"{file_md5},{file_md5_2}",
                "columns": "files",
                "family": f"{COLLECTION}:{file_md5}",
            },
        },
        label="POST /api/yara/suggest/functions",
    )
    check(
        "suggest/functions answers with a functions list",
        isinstance(fsug and fsug.get("functions"), list),
    )
    test_endpoint(
        "POST",
        "/api/yara/suggest/functions",
        data={**sets, "nway": {"collection": COLLECTION}},
        expected_status=400,
        label="POST /api/yara/suggest/functions (no family -> 400)",
    )

    # registry: versions, export, apply, sweep
    saved = test_endpoint(
        "POST",
        "/api/yara/rules",
        data={
            "rule": exact,
            "scope": {"targets": sets["targets"], "negatives": sets["negatives"]},
        },
        label="POST /api/yara/rules",
    )
    uuid_ = (saved or {}).get("uuid")
    check(
        "save returns a uuid at version 1",
        bool(uuid_) and saved["version"] == 1,
        str(saved),
    )
    if not uuid_:
        return
    v2 = test_endpoint(
        "POST",
        "/api/yara/rules",
        data={"rule": exact.replace("only_one", "only_one2"), "uuid": uuid_},
        label="POST /api/yara/rules (v2)",
    )
    check("saving the same uuid bumps the version", v2 and v2["version"] == 2, str(v2))
    got = test_endpoint(
        "GET",
        f"/api/yara/rules/{uuid_}",
        params={"version": 1},
        label="GET /api/yara/rules/<uuid>?version=1",
    )
    check(
        "an old version reads back unchanged",
        got and "only_one {" in got["text"],
        str(got),
    )
    test_endpoint(
        "POST",
        "/api/yara/rules",
        data={"rule": "rule a {"},
        expected_status=400,
        label="POST /api/yara/rules (does not compile -> 400)",
    )
    exp = test_endpoint(
        "GET",
        f"/api/yara/rules/{uuid_}/export",
        label="GET /api/yara/rules/<uuid>/export",
    )
    check(
        "export header carries uuid and version",
        exp and uuid_ in exp["content"] and "v2" in exp["content"],
        str(exp),
    )
    check(
        "rule appears in the list",
        any(
            r["uuid"] == uuid_
            for r in (
                test_endpoint("GET", "/api/yara/rules", label="GET /api/yara/rules")
                or {}
            ).get("rules", [])
        ),
    )

    sweep = test_endpoint(
        "POST",
        "/api/yara/sweep",
        data={**sets, "rule": exact},
        label="POST /api/yara/sweep",
    )
    run = (sweep or {}).get("run_id")
    if run:
        for _ in range(60):
            st = requests.get(f"{BASE_URL}/api/yara/run/{run}", timeout=20).json()
            if st.get("done"):
                break
            time.sleep(2)
        check(
            "sweep hits exactly the target file",
            st.get("done")
            and st.get("hits") == 1
            and st.get("metrics", {}).get("recall") == 1.0
            and st.get("metrics", {}).get("fp") == 0,
            str(st),
        )

    app = test_endpoint(
        "POST",
        "/api/yara/apply",
        data={**sets, "rule": exact.replace("only_one", "only_one2"), "uuid": uuid_},
        label="POST /api/yara/apply",
    )
    run = (app or {}).get("run_id")
    if run:
        for _ in range(60):
            st = requests.get(f"{BASE_URL}/api/yara/run/{run}", timeout=20).json()
            if st.get("done"):
                break
            time.sleep(2)
        tagged = _search_file_md5s(
            {"collection": COLLECTION, "tag": "yara:custom:only_one2"}
        )
        check("apply tags exactly the matching file", tagged == {file_md5}, str(tagged))
        # the tag popup names the editor rule and shows its text
        _prov = requests.get(
            f"{BASE_URL}/api/tags/provenance",
            params={"tag": "yara:custom:only_one2"},
            timeout=20,
        ).json()
        _recs = (_prov.get("provenance") or {}).get("yara:custom:only_one2") or []
        _src = requests.get(
            f"{BASE_URL}/api/tags/rule_source",
            params={"id": f"custom:{uuid_}"},
            timeout=20,
        ).json()
        check(
            "apply: the custom tag's provenance is the editor rule, with its text",
            f"custom:{uuid_}" in [r.get("id") for r in _recs]
            and "only_one2" in (_src.get("text") or ""),
            f"{_recs} / {str(_src)[:120]}",
        )
        # a rename must drop the old version's tag
        test_endpoint(
            "POST",
            "/api/yara/rules",
            data={"rule": exact.replace("only_one", "renamed"), "uuid": uuid_},
            label="POST /api/yara/rules (v3, renamed)",
        )
        app = test_endpoint(
            "POST",
            "/api/yara/apply",
            data={**sets, "rule": exact.replace("only_one", "renamed"), "uuid": uuid_},
            label="POST /api/yara/apply (renamed)",
        )
        for _ in range(60):
            st = requests.get(
                f"{BASE_URL}/api/yara/run/{app['run_id']}", timeout=20
            ).json()
            if st.get("done"):
                break
            time.sleep(2)
        check(
            "renamed rule: old tag is gone, new tag is set",
            not _search_file_md5s(
                {"collection": COLLECTION, "tag": "yara:custom:only_one2"}
            )
            and _search_file_md5s(
                {"collection": COLLECTION, "tag": "yara:custom:renamed"}
            )
            == {file_md5},
        )
        _ids = lambda tag: [
            r.get("id")
            for r in (
                requests.get(
                    f"{BASE_URL}/api/tags/provenance", params={"tag": tag}, timeout=20
                ).json()["provenance"][tag]
            )
        ]
        check(
            "renamed rule: provenance follows the rename",
            f"custom:{uuid_}" not in _ids("yara:custom:only_one2")
            and f"custom:{uuid_}" in _ids("yara:custom:renamed"),
        )
    test_endpoint(
        "DELETE", f"/api/yara/rules/{uuid_}", label="DELETE /api/yara/rules/<uuid>"
    )
    test_endpoint(
        "GET",
        f"/api/yara/rules/{uuid_}",
        expected_status=404,
        label="GET /api/yara/rules/<uuid> (deleted -> 404)",
    )


def test_strings():
    """Ghidra strings flow analyze -> index -> API, pivot, search and tagging.

    Uses the second fixture (v01_linux_x64): it has strings that functions
    reference, which crypto_test lacks."""
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP – Strings", BOLD))
    print(_color(f"{'='*60}", CYAN))
    if not file_md5_2:
        print(_color("\n[SKIP] No second analysed test binary.", YELLOW))
        return

    base = {"collection": COLLECTION, "md5": file_md5_2}
    allp = test_endpoint(
        "GET", "/api/strings/file", params=base, label="GET /api/strings/file"
    )
    rows = (allp or {}).get("strings") or []
    check("file has extracted strings", bool(rows), str((allp or {}).get("total")))
    if not rows:
        return
    check(
        "string rows carry the contract fields",
        all(
            {"id", "value", "encoding", "addr", "section", "length"} <= set(r)
            for r in rows
        ),
        str(sorted(rows[0])),
    )

    ref = test_endpoint(
        "GET",
        "/api/strings/file",
        params={**base, "referenced": "true"},
        label="referenced strings",
    )
    ref_rows = (ref or {}).get("strings") or []
    check(
        "some strings are referenced by functions",
        bool(ref_rows),
        str((ref or {}).get("total")),
    )
    if not ref_rows:
        return
    check(
        "referenced filter is server-side",
        (ref["total"] <= allp["total"]) and all(r["funcs"] for r in ref_rows),
    )
    s = ref_rows[0]
    entry = s["funcs"][0]
    fid = f"{COLLECTION}:func:{file_md5_2}:{entry}"

    srt = test_endpoint(
        "GET",
        "/api/strings/file",
        params={**base, "sort_by": "length", "sort_order": "desc", "limit": 5},
        label="sort by length desc, paged",
    )
    lens = [r["length"] for r in (srt or {}).get("strings", [])]
    check(
        "sort + limit are applied server-side",
        lens == sorted(lens, reverse=True) and len(lens) <= 5,
        str(lens),
    )
    q = test_endpoint(
        "GET",
        "/api/strings/file",
        params={**base, "q": s["value"][:6].upper()},
        label="q filter (case-insensitive)",
    )
    check(
        "q filter finds the string",
        any(r["id"] == s["id"] for r in (q or {}).get("strings", [])),
    )

    fs = test_endpoint(
        "GET",
        "/api/strings/function",
        params={**base, "addr": entry},
        label="GET /api/strings/function",
    )
    check(
        "function strings include the referenced string",
        any(r["id"] == s["id"] for r in (fs or {}).get("strings", [])),
    )

    pv = test_endpoint(
        "GET",
        "/api/strings/functions",
        params={"collection": COLLECTION, "id": s["id"]},
        label="pivot by id",
    )
    check(
        "pivot lists the referencing function",
        fid in [f["id"] for f in (pv or {}).get("functions", [])],
        str(pv)[:300],
    )
    pv2 = test_endpoint(
        "GET",
        "/api/strings/functions",
        params={"collection": COLLECTION, "value": s["value"]},
        label="pivot by value",
    )
    check(
        "pivot by literal value matches pivot by id",
        (pv2 or {}).get("total") == (pv or {}).get("total"),
    )

    needle = s["value"][:10]
    fsearch = test_endpoint(
        "GET",
        "/api/function/search",
        params={"collection": COLLECTION, "strings": needle},
        label="function search strings=",
    )
    check(
        "function search by string finds the function",
        fid
        in [
            f"{COLLECTION}:func:{f['file_md5']}:{f['entrypoint_address']}"
            for f in (fsearch or {}).get("functions", [])
        ],
        str(fsearch)[:300],
    )
    filesearch = test_endpoint(
        "GET",
        "/api/file/search",
        params={"collection": COLLECTION, "strings": needle},
        label="file search strings=",
    )
    check(
        "file search by string finds the file",
        file_md5_2 in [f.get("file_md5") for f in (filesearch or {}).get("files", [])],
    )
    ss = test_endpoint(
        "GET",
        "/api/strings/search",
        params={"collection": COLLECTION, "q": needle},
        label="GET /api/strings/search",
    )
    all_strings = test_endpoint(
        "GET", "/api/strings/search", params={"collection": COLLECTION, "limit": 1}
    )
    counts = test_endpoint(
        "GET", "/api/collection/counts", params={"collection": COLLECTION}
    )
    check(
        "navbar string count matches listing",
        (counts or {}).get("strings") == (all_strings or {}).get("total"),
    )
    hit = next((x for x in (ss or {}).get("items", []) if x["id"] == s["id"]), None)
    check(
        "aggregated search lists the string with file and function counts",
        bool(hit) and hit["files"] >= 1 and hit["functions"] >= 1,
        str(ss)[:300],
    )
    page = test_endpoint(
        "GET",
        "/api/strings/search",
        params={
            "collection": COLLECTION,
            "sort_by": "length",
            "sort_order": "desc",
            "limit": 3,
            "referenced": "true",
        },
        label="aggregated search: sorted, paged, filtered",
    )
    lens = [x["length"] for x in (page or {}).get("items", [])]
    check(
        "aggregated listing sorts, pages and filters server-side",
        len(lens) <= 3
        and lens == sorted(lens, reverse=True)
        and all(x["functions"] > 0 for x in page["items"])
        and page["total"] >= len(lens),
        str(page)[:300],
    )
    both = test_endpoint(
        "GET",
        "/api/strings/search",
        params={"collection": COLLECTION, "q": needle, "encoding": "nope"},
        label="aggregated search: encoding filter",
    )
    check("encoding filter excludes non-matching", (both or {}).get("total") == 0)

    # String kinds: the facet counts, the kind filter and string_kind on the
    # function / file search agree. The fixture may hold no IP, so the kinds
    # under test are whatever it has.
    kall = test_endpoint(
        "GET",
        "/api/strings/search",
        params={"collection": COLLECTION, "limit": 5000},
        label="aggregated search: kind facets",
    )
    facets = (kall or {}).get("kinds") or {}
    check(
        "every string is counted under a kind or none",
        isinstance(facets, dict)
        and all(
            any(k in (x.get("kinds") or ["none"]) for k in facets)
            for x in (kall or {}).get("items", [])
        ),
        str(facets),
    )
    for kind, n in list(facets.items())[:3]:
        byk = test_endpoint(
            "GET",
            "/api/strings/search",
            params={"collection": COLLECTION, "kind": kind, "limit": 1},
            label=f"aggregated search: kind={kind}",
        )
        check(
            f"kind={kind} total matches its facet count",
            (byk or {}).get("total") == n,
            str(byk)[:200],
        )
        if kind == "none":
            continue
        test_endpoint(
            "POST",
            "/api/strings/kind/backfill",
            data={"collection": COLLECTION},
            label="POST /api/strings/kind/backfill",
        )
        time.sleep(3)  # the worker fills the kind sets; the search reads them
        fk = test_endpoint(
            "GET",
            "/api/function/search",
            params={"collection": COLLECTION, "string_kind": kind, "limit": 1},
            label=f"function search string_kind={kind}",
        )
        refd = test_endpoint(
            "GET",
            "/api/strings/search",
            params={
                "collection": COLLECTION,
                "kind": kind,
                "referenced": "true",
                "limit": 1,
            },
            label=f"referenced strings of kind={kind}",
        )
        check(
            f"function search string_kind={kind} agrees with referenced strings",
            ((fk or {}).get("total", 0) >= 1) == ((refd or {}).get("total", 0) >= 1),
            f"{str(fk)[:120]} / {str(refd)[:120]}",
        )
        flk = test_endpoint(
            "GET",
            "/api/file/search",
            params={"collection": COLLECTION, "string_kind": kind},
            label=f"file search string_kind={kind}",
        )
        check(
            f"file search string_kind={kind} finds a file",
            (flk or {}).get("total", len((flk or {}).get("files", []))) >= 1,
            str(flk)[:200],
        )
        break

    # Cluster strings: the fixture forms no clusters, so only the answers a
    # request can get without one (the aggregate itself is a service self-check).
    for params, status, label in (
        ({"collection": COLLECTION}, 400, "needs cluster_id"),
        ({"collection": COLLECTION, "cluster_id": "x", "kind": "no"}, 400, "bad kind"),
        ({"collection": COLLECTION, "cluster_id": "nope"}, 404, "unknown file cluster"),
        (
            {"collection": COLLECTION, "cluster_id": "nope", "kind": "func"},
            404,
            "unknown function cluster",
        ),
    ):
        test_endpoint(
            "GET",
            "/api/strings/cluster",
            params=params,
            expected_status=status,
            label=f"GET /api/strings/cluster ({label}: {status})",
        )
    # Exact string filters on the search views, and the AND with a cluster scope
    # (a file cluster for functions, which `strings=` could not express).
    fn_sid = test_endpoint(
        "GET",
        "/api/function/search",
        params={"collection": COLLECTION, "string_id": s["id"], "limit": 1},
        label="function search string_id",
    )
    check(
        "function search string_id lists what the pivot lists",
        (fn_sid or {}).get("total") == (pv or {}).get("total"),
        str(fn_sid)[:200],
    )
    fn_none = test_endpoint(
        "GET",
        "/api/function/search",
        params={
            "collection": COLLECTION,
            "string_id": s["id"],
            "bin_cluster_uuid": "no-such-cluster",
            "limit": 1,
        },
        label="function search string_id AND an unknown file cluster",
    )
    check(
        "an unknown file cluster matches no function", (fn_none or {}).get("total") == 0
    )
    fl_sid = test_endpoint(
        "GET",
        "/api/file/search",
        params={"collection": COLLECTION, "string_id": s["id"]},
        label="file search string_id",
    )
    check(
        "file search string_id finds the file holding the string",
        file_md5_2 in [f.get("file_md5") for f in (fl_sid or {}).get("files", [])],
    )

    eid = f"{COLLECTION}:string:{file_md5_2}:{s['addr']}"
    tagged = test_endpoint(
        "POST",
        "/api/tags/add",
        data={
            "collection": COLLECTION,
            "entity_type": "string",
            "entity_id": eid,
            "tag": "strings-test",
        },
        label="tag a string (tags/add, entity_type=string)",
    )
    check("string tag accepted", (tagged or {}).get("status") == "success")
    bytag = test_endpoint(
        "GET",
        "/api/strings/file",
        params={**base, "tag": "strings-test"},
        label="filter strings by tag",
    )
    check(
        "tag filter returns only the tagged string",
        [r["id"] for r in (bytag or {}).get("strings", [])] == [s["id"]],
    )
    test_endpoint(
        "POST",
        "/api/tags/remove",
        data={
            "collection": COLLECTION,
            "entity_type": "string",
            "entity_id": eid,
            "tag": "strings-test",
        },
        label="untag a string",
    )
    after = test_endpoint(
        "GET",
        "/api/strings/file",
        params={**base, "tag": "strings-test"},
        label="tag removed",
    )
    check("untagged string no longer matches", (after or {}).get("total") == 0)

    # A pool reads its members' string keys; the strings index field merges
    # into the pool like any other func field. Built through the service so no
    # async pool pipeline races the checks.
    from bsimvis.app.services.pool_service import pool_service

    pid = f"strings_{uuid.uuid4().hex[:6]}"
    ok, msg = pool_service.create_pool(pid, "strings pool", [COLLECTION], {})
    try:
        if check("strings test pool created", ok, msg):
            pool_service.build_pool_indexes(pid)
            pooled = test_endpoint(
                "GET",
                "/api/strings/functions",
                params={"pool": pid, "id": s["id"]},
                label="pivot through a pool",
            )
            check(
                "pool pivot finds the referencing function",
                fid in [f["id"] for f in (pooled or {}).get("functions", [])],
            )
            psearch = test_endpoint(
                "GET",
                "/api/function/search",
                params={"pool": pid, "strings": needle},
                label="function search strings= through a pool",
            )
            check(
                "pool function search by string finds the function",
                fid
                in [
                    f"{COLLECTION}:func:{f['file_md5']}:{f['entrypoint_address']}"
                    for f in (psearch or {}).get("functions", [])
                ],
            )
    finally:
        pool_service.delete_pool(pid)


def test_branch_badge():
    """The dashboard page and icons carry the checkout's branch, hashed to a stable hue."""
    page = requests.get(f"{BASE_URL}/collections").text
    m = re.search(r'data-branch="([^"]+)" data-branch-hue="(\d+)"', page)
    if not check("index stamps branch on <html>", m, page[:300]):
        return
    name, hue = m.groups()
    check("title names the branch", f"<title>[{name}] BSimVis</title>" in page)
    check("favicon link carries the hue", f'href="/favicon.svg?h={hue}"' in page)
    again = requests.get(f"{BASE_URL}/").text
    check("hue is stable across loads", f'data-branch-hue="{hue}"' in again)
    for icon in ("/favicon.svg", "/logo.svg"):
        r = requests.get(f"{BASE_URL}{icon}")
        check(
            f"{icon} served tinted",
            r.ok and r.headers.get("content-type", "").startswith("image/svg+xml"),
            f"{r.status_code} {r.headers.get('content-type')}",
        )


def test_maintenance_remove_validation():
    """The remove route requires one valid file selector."""
    test_endpoint(
        "POST",
        "/api/maintenance/remove",
        data={"collection": COLLECTION},
        expected_status=400,
        label="remove requires selector",
    )
    test_endpoint(
        "POST",
        "/api/maintenance/remove",
        data={"collection": COLLECTION, "md5s": ["a"], "batch_uuid": "b"},
        expected_status=400,
        label="remove rejects two selectors",
    )
    test_endpoint(
        "POST",
        "/api/maintenance/remove",
        data={"collection": COLLECTION, "md5s": []},
        expected_status=400,
        label="remove rejects empty md5 list",
    )


def test_maintenance_remove_file():
    """A queued file removal clears indexed data and retains its sample bytes.

    Runs on its own collection: removing the shared fixture file would break
    every later step that reads it."""
    rm_coll = f"{COLLECTION}_rm"
    try:
        uploaded = _upload_eq(TEST_BINARY, rm_coll)
        rm_md5 = uploaded.get("file_md5")
        if not rm_md5:
            raise AssertionError("removal fixture upload returned no file_md5")
        if not wait_for_pipeline(
            uploaded.get("pipeline_id"), " STEP – Wait for removal fixture"
        ):
            raise AssertionError("removal fixture pipeline did not complete")
        had = requests.get(
            f"{BASE_URL}/api/strings/file",
            params={"collection": rm_coll, "md5": rm_md5, "limit": 1},
            timeout=30,
        ).json()
        queued = test_endpoint(
            "POST",
            "/api/maintenance/remove",
            data={"collection": rm_coll, "md5s": [rm_md5]},
            label="queue file removal",
        )
        if not queued or not queued.get("job_id"):
            raise AssertionError("remove endpoint returned no job_id")
        if not wait_for_pipeline(queued["job_id"], " STEP – Wait for removal"):
            raise AssertionError("file removal job did not complete")
        from bsimvis.app.services.redis_client import get_redis

        r = get_redis()
        _check = r.exists(f"{rm_coll}:file:{rm_md5}:raw")
        check(
            "removed file is absent from all_files",
            not r.sismember(f"{rm_coll}:all_files", f"{rm_coll}:file:{rm_md5}"),
            f"{rm_coll}:all_files",
        )
        check("raw sample bytes remain", bool(_check), f"{rm_coll}:file:{rm_md5}:raw")
        check(
            "removal clears the string table and its indexes",
            had.get("total", 0) > 0
            and not r.exists(f"{rm_coll}:file:{rm_md5}:strings")
            and not r.scard(f"{rm_coll}:reg:file:strings")
            and not r.scard(f"{rm_coll}:reg:string:value"),
            f"had {had.get('total')} strings",
        )
        check(
            "removed file search returns no hit",
            not requests.get(
                f"{BASE_URL}/api/file/search",
                params={"collection": rm_coll, "file_md5": rm_md5},
                timeout=30,
            )
            .json()
            .get("files", []),
            f"/api/file/search?file_md5={rm_md5}",
        )
    finally:
        del_jobs = []
        try:
            resp = requests.post(
                f"{BASE_URL}/api/collection/delete",
                json={"collection": rm_coll},
                timeout=10,
            )
            if resp.status_code == 200:
                del_jobs.append(resp.json().get("job_id"))
        except Exception as exc:
            vprint(f"     cleanup of {rm_coll} failed: {exc}")
        _wait_all(del_jobs, "collection cleanup")


def test_pool_member_removal():
    """Removing the last member clears both links and leaves a reusable pool."""
    from bsimvis.app.services.pool_service import pool_service

    pool_id = f"remove_member_{uuid.uuid4().hex[:8]}"
    success, message = pool_service.create_pool(
        pool_id, "remove test", [COLLECTION], {}
    )
    check("create removal test pool", success, message)
    test_endpoint(
        "DELETE",
        f"/api/pool/{pool_id}/collections/{COLLECTION}",
        label="remove last pool member",
    )
    check(
        "pool has no members",
        pool_service.get_pool(pool_id).get("collections") == [],
        pool_id,
    )
    check(
        "collection reverse pool link cleared",
        not pool_service.r.sismember(f"{COLLECTION}:pools", pool_id),
        COLLECTION,
    )
    check(
        "pool can accept a member again",
        pool_service.add_collection(pool_id, COLLECTION)[0],
        pool_id,
    )
    pool_service.delete_pool(pool_id)


def test_pool_hierarchical_axis_fanout():
    """The pool dispatcher must build every binary-score axis for SNN."""
    from unittest.mock import patch

    from bsimvis.app.services.bin_cluster_service import bin_cluster_service
    from bsimvis.app.services.cluster_service import ClusterService
    from bsimvis.app.services.pool_service import pool_service

    calls = []
    pool = {
        "file_sim_params": {"enabled": True},
        "file_cluster_params": {"cluster_algo": "hierarchical_snn"},
        "func_sim_params": {"algo": "jaccard"},
    }

    def record_axis(**kwargs):
        calls.append(kwargs["axis"])
        return True

    dispatcher = ClusterService.__new__(ClusterService)
    with (
        patch.object(pool_service, "get_pool", return_value=pool),
        patch.object(bin_cluster_service, "run_clustering", side_effect=record_axis),
    ):
        success = dispatcher.run_pool_bin_clustering("test-pool")

    check(
        "hierarchical pool binary clustering builds every score axis",
        success and calls == ["code", "library", "content", "overall"],
        f"axes={calls}",
    )


def test_pool_annotation_propagation():
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3b – Pool <-> collection tag/note propagation", BOLD))
    print(_color(f"{'='*60}", CYAN))

    if not file_md5:
        print(_color("\n[SKIP] No file_md5 – pool propagation test skipped.", YELLOW))
        return

    from bsimvis.app.services.pool_service import pool_service
    from bsimvis.app.services.redis_client import get_redis

    r = get_redis()
    file_entity_id = f"{COLLECTION}:file:{file_md5}"
    added_note_ids = []

    # ── Create a pool over the uploaded collection ─────────────────────────
    # Created through the service, not POST /api/pool, on purpose: the API
    # enqueues a full async pipeline (pool similarity + clustering) that would
    # both race these assertions and compute real pool clusters, which would
    # make the "clusters are not inherited" check below meaningless.
    # build_pool_indexes() is the merge under test, and nothing else.
    print(_color("\n  [Pool setup]", BOLD))
    success, msg = pool_service.create_pool(
        POOL_ID,
        "API Test Propagation Pool",
        [COLLECTION],
        {"only_cross_collection": False},
    )
    if not check(f"pool {POOL_ID} created over {COLLECTION}", success, msg):
        return
    pool_service.build_pool_indexes(POOL_ID)

    try:
        check(
            "pool is registered on the collection (reverse membership)",
            POOL_ID
            in {
                p.decode() if isinstance(p, bytes) else p
                for p in r.smembers(f"{COLLECTION}:pools")
            },
            f"{COLLECTION}:pools",
        )

        # ── Direction 1: tag written in COLLECTION context ─────────────────
        print(_color("\n  [Direction 1: tag added on the collection]", BOLD))
        coll_tag = "prop_from_coll"
        test_endpoint(
            "POST",
            "/api/tags/add",
            data={
                "collection": COLLECTION,
                "entity_type": "file",
                "entity_id": file_entity_id,
                "tag": coll_tag,
            },
            label="POST /api/tags/add (collection context)",
        )
        check(
            "collection-added tag is indexed on the collection",
            r.exists(f"{COLLECTION}:idx:file:user_tags:{coll_tag}"),
            f"{COLLECTION}:idx:file:user_tags:{coll_tag}",
        )
        check(
            "collection-added tag is mirrored into the pool index",
            r.exists(f"global:pool:{POOL_ID}:idx:file:user_tags:{coll_tag}"),
            f"global:pool:{POOL_ID}:idx:file:user_tags:{coll_tag}",
        )
        check(
            "collection-added tag filters files inside the pool",
            file_md5 in _search_file_md5s({"pool": POOL_ID, "user_tag": coll_tag}),
            f"GET /api/file/search?pool={POOL_ID}&user_tag={coll_tag}",
        )

        # ── Direction 2: tag written in POOL context ───────────────────────
        print(_color("\n  [Direction 2: tag added from the pool]", BOLD))
        pool_tag = "prop_from_pool"
        test_endpoint(
            "POST",
            "/api/tags/add",
            data={
                "pool": POOL_ID,
                "entity_type": "file",
                "entity_id": file_entity_id,
                "tag": pool_tag,
            },
            label="POST /api/tags/add (pool context)",
        )
        # The rule: a tag written from a pool is still OWNED by the collection.
        check(
            "pool-added tag is indexed back onto the origin collection",
            r.exists(f"{COLLECTION}:idx:file:user_tags:{pool_tag}"),
            f"{COLLECTION}:idx:file:user_tags:{pool_tag}",
        )
        check(
            "pool-added tag filters files in the collection",
            file_md5
            in _search_file_md5s({"collection": COLLECTION, "user_tag": pool_tag}),
            f"GET /api/file/search?collection={COLLECTION}&user_tag={pool_tag}",
        )
        check(
            "pool-added tag filters files in the pool",
            file_md5 in _search_file_md5s({"pool": POOL_ID, "user_tag": pool_tag}),
            f"GET /api/file/search?pool={POOL_ID}&user_tag={pool_tag}",
        )

        # ── Notes, both directions ─────────────────────────────────────────
        print(_color("\n  [Notes: both directions]", BOLD))
        if func_id1:
            added = test_endpoint(
                "POST",
                "/api/notes/add",
                data={
                    "pool": POOL_ID,
                    "collection": COLLECTION,
                    "func_id": func_id1,
                    "text": "note written from the pool",
                    "owner": "pool_writer",
                },
                label="POST /api/notes/add (pool context)",
            )
            if isinstance(added, dict) and added.get("note"):
                added_note_ids.append(added["note"].get("id"))
            coll_notes = test_endpoint(
                "GET",
                "/api/notes/list",
                params={"collection": COLLECTION, "func_id": func_id1},
                label="GET /api/notes/list (collection context)",
            )
            texts = _note_texts(coll_notes)
            check(
                "pool-added note is readable from the collection",
                "note written from the pool" in texts,
                f"notes seen from collection: {texts}",
            )
            check(
                "pool-added note owner is indexed onto the origin collection",
                r.exists(f"{COLLECTION}:idx:func:note_owners:pool_writer"),
                f"{COLLECTION}:idx:func:note_owners:pool_writer",
            )
            check(
                "pool-added note owner is mirrored into the pool index",
                r.exists(f"global:pool:{POOL_ID}:idx:func:note_owners:pool_writer"),
                f"global:pool:{POOL_ID}:idx:func:note_owners:pool_writer",
            )

            added = test_endpoint(
                "POST",
                "/api/notes/add",
                data={
                    "collection": COLLECTION,
                    "func_id": func_id1,
                    "text": "note written on the collection",
                    "owner": "coll_writer",
                },
                label="POST /api/notes/add (collection context)",
            )
            if isinstance(added, dict) and added.get("note"):
                added_note_ids.append(added["note"].get("id"))
            pool_notes = test_endpoint(
                "GET",
                "/api/notes/list",
                params={"pool": POOL_ID, "func_id": func_id1},
                label="GET /api/notes/list (pool context)",
            )
            pool_texts = _note_texts(pool_notes)
            check(
                "collection-added note is readable from the pool",
                "note written on the collection" in pool_texts,
                f"notes seen from pool: {pool_texts}",
            )
        else:
            print(
                _color("     [SKIP] no func_id resolved – note checks skipped.", YELLOW)
            )

        # ── Rebuild: mirrors must survive an index rebuild ─────────────────
        # init_pool_build() wipes the pool namespace before merging, so live
        # propagation cannot be what restores these — the merge has to pull them
        # back from the member collections. This is also the only path by which
        # annotations made BEFORE the pool existed ever reach it.
        print(_color("\n  [Pool index rebuild (wipe + merge)]", BOLD))
        pool_service.init_pool_build(POOL_ID)
        for tag in (coll_tag, pool_tag):
            check(
                f"tag '{tag}' survives a pool index rebuild",
                r.exists(f"global:pool:{POOL_ID}:idx:file:user_tags:{tag}"),
                f"global:pool:{POOL_ID}:idx:file:user_tags:{tag}",
            )
        if func_id1:
            check(
                "note owner survives a pool index rebuild",
                r.exists(f"global:pool:{POOL_ID}:idx:func:note_owners:pool_writer"),
                f"global:pool:{POOL_ID}:idx:func:note_owners:pool_writer",
            )
        check(
            "rebuilt pool still filters files by user tag",
            file_md5 in _search_file_md5s({"pool": POOL_ID, "user_tag": coll_tag}),
            f"GET /api/file/search?pool={POOL_ID}&user_tag={coll_tag}",
        )

        # ── Clusters must NOT propagate ────────────────────────────────────
        # This pool was built with build_pool_indexes() only, so pool clustering
        # never ran: any cluster bucket in the pool namespace could only have
        # been inherited from the collection, which is exactly what must not
        # happen. The collection must have clusters for the check to mean
        # anything, so that is asserted first.
        print(_color("\n  [Clusters stay namespace-local]", BOLD))
        for field in ("bin_cluster_id", "cluster_id", "cluster_uuid", "inferred_yara"):
            level = "file" if field.startswith(("bin_cluster", "inferred")) else "func"
            coll_buckets = list(
                r.scan_iter(match=f"{COLLECTION}:idx:{level}:{field}:*", count=100)
            )
            pool_buckets = list(
                r.scan_iter(
                    match=f"global:pool:{POOL_ID}:idx:{level}:{field}:*", count=100
                )
            )
            if not coll_buckets:
                vprint(f"     [skip] collection has no '{field}' buckets to inherit")
                continue
            check(
                f"pool did not inherit '{field}' from the collection",
                not pool_buckets,
                f"collection has {len(coll_buckets)} bucket(s), pool has {len(pool_buckets)}",
            )

    finally:
        # ── Cleanup ────────────────────────────────────────────────────────
        for tag in ("prop_from_coll", "prop_from_pool"):
            try:
                requests.post(
                    f"{BASE_URL}/api/tags/remove",
                    json={
                        "collection": COLLECTION,
                        "entity_type": "file",
                        "entity_id": file_entity_id,
                        "tag": tag,
                    },
                    timeout=30,
                )
            except Exception:
                pass
        for note_id in added_note_ids:
            try:
                requests.delete(
                    f"{BASE_URL}/api/notes/remove",
                    json={
                        "collection": COLLECTION,
                        "func_id": func_id1,
                        "note_id": note_id,
                    },
                    timeout=30,
                )
            except Exception:
                pass
        try:
            pool_service.delete_pool(POOL_ID)
            print(_color(f"\n  Pool {POOL_ID} deleted.", DIM))
        except Exception as exc:
            print(_color(f"\n  Pool cleanup failed: {exc}", YELLOW))


# ---------------------------------------------------------------------------
# Step 3c – Cross-level filtering and sorting, collection vs pool
#
# The levels do not share an index model, so a tag filter is a different query
# at each one, and each has broken independently:
#   - function level indexes the file's tags under file_user_tags;
#   - similarity level is reached by propagation through sim:involves:*;
#   - bin_sim keeps its own denormalized copy of the file's tags, written at
#     build time only.
# Every tag here is therefore added AFTER both builds: a snapshot-based filter
# passes when the tag predates the build and fails afterwards, which is exactly
# the failure the checks have to catch. Pools are checked on both of their
# bin_sim search paths — the O(N) scan used before reindexing, and the
# index-backed path used after.
# ---------------------------------------------------------------------------
FILE_TAG = "filt_file_tag"
FUNC_TAG = "filt_func_tag"


def _search(path, params, key):
    """Returns (rows, total) from a search endpoint, or ([], 0) on any failure."""
    try:
        resp = requests.get(f"{BASE_URL}{path}", params=params, timeout=60)
        if resp.status_code != 200:
            vprint(f"     {path} -> HTTP {resp.status_code}")
            return [], 0
        body = resp.json()
        if not isinstance(body, dict):
            return (body, len(body)) if isinstance(body, list) else ([], 0)
        rows = body.get(key, [])
        if not isinstance(rows, list):
            return [], 0
        return rows, int(body.get("total", len(rows)) or len(rows))
    except Exception as exc:
        vprint(f"     {path} error: {exc}")
        return [], 0


def _search_rows(path, params, key):
    return _search(path, params, key)[0]


def _tags_of(row, *fields):
    out = set()
    for f in fields:
        v = row.get(f) or []
        out.update(t.lower() for t in v if isinstance(t, str))
    return out


# ---------------------------------------------------------------------------
# Generic filter/sort sweep
#
# One spec per searchable endpoint instead of a hand-written check each: the
# routes accept ~130 params between them and the interesting failures are all
# the same shapes — a sort that isn't ordered, a sort that changes which rows
# come back, a filter that doesn't narrow, a filter whose rows don't satisfy it.
#
# "sorts" maps each sort_by value to the row field carrying it, which is not
# always the same name: bin_sim sorts "coverage" via coverage_a, cluster sorts
# "count" via member_count but exposes it as "count". Where a sort orders on
# data the row never exposes, the field is None and only the set-equality half
# runs — a check that cannot see the value must not pretend to verify it.
# ---------------------------------------------------------------------------
SEARCH_SPECS = [
    {
        "name": "files",
        "path": "/api/file/search",
        "key": "files",
        "pool": True,
        "sorts": {
            # file_name is this endpoint's DEFAULT sort, so it is the one that
            # must not silently return arbitrary order.
            "file_name": "file_name",
            "language_id": "language_id",
            "function_count": "function_count",
            "bsim_features_count": "bsim_features_count",
            "cohesion_score": "cohesion_score",
            "entry_date": "entry_date",
        },
        "ranges": [
            ("min_function_count", "function_count", "min"),
            ("max_function_count", "function_count", "max"),
            ("min_bsim_features", "bsim_features_count", "min"),
            ("max_bsim_features", "bsim_features_count", "max"),
            ("min_entry_date", "entry_date", "min"),
            ("max_entry_date", "entry_date", "max"),
        ],
        "substr": [("file_name", "file_name"), ("md5", "file_md5")],
    },
    {
        "name": "functions",
        "path": "/api/function/search",
        "key": "functions",
        "pool": True,
        "sorts": {
            "instruction_count": "instruction_count",
            "bsim_features_count": "bsim_features_count",
            "caller_count": "caller_count",
            "callee_count": "callee_count",
        },
        "ranges": [
            ("min_features", "bsim_features_count", "min"),
            ("min_callers", "caller_count", "min"),
            ("min_callees", "callee_count", "min"),
        ],
        "substr": [
            ("file_name", "file_name"),
            ("md5", "file_md5"),
            ("namespace", "namespace"),
            ("ret_type", "return_type"),
        ],
    },
    {
        "name": "similarities",
        "path": "/api/similarity/search",
        "key": "pairs",
        "pool": True,
        "base": {"min_score": 0.0},
        "sorts": {"score": "score", "feat_count": "feat_count", "min_features": None},
        "ranges": [
            ("min_score", "score", "min"),
            ("max_score", "score", "max"),
            ("min_features", "feat_count", "min"),
        ],
        "substr": [],
    },
    {
        "name": "bin_sim",
        "path": "/api/bin_sim/search",
        "key": "results",
        "pool": True,
        "sorts": {
            "score": "score",
            "coverage": "coverage_a",
            "shared_clusters": "shared_clusters",
            "functions_count": "functions_count_a",
            "computed_at": "computed_at",
            "architecture": "architecture_a",
        },
        "ranges": [
            ("min_score", "score", "min"),
            ("max_score", "score", "max"),
            ("min_shared", "shared_clusters", "min"),
            ("max_shared", "shared_clusters", "max"),
        ],
        "substr": [("file_name", "file_name_a"), ("md5", "md5_a")],
    },
    {
        "name": "features",
        "path": "/api/feature/search",
        "key": "features",
        "pool": False,
        "sorts": {"tf_score": "tf_score", "frequency": "frequency"},
        "ranges": [
            ("min_frequency", "frequency", "min"),
            ("max_frequency", "frequency", "max"),
            ("min_tf_score", "tf_score", "min"),
            ("max_tf_score", "tf_score", "max"),
        ],
        # `type` and `op` are a controlled vocabulary (pcode op names, BSim
        # feature kinds), so they are not in index_config.SUBSTRING_FIELDS and a
        # wildcard-free filter on them is an exact bucket lookup -- the
        # documented rule for every field that isn't free text. Sweeping them as
        # substrings asked for `type=DATA` to match `DATA_...` and got the zero
        # rows the design promises.
        "substr": [],
        "exact": [("type", "type"), ("op", "op")],
    },
    {
        "name": "clusters",
        "path": "/api/cluster/list",
        "key": "results",
        "pool": True,
        "sorts": {
            "count": "count",
            "stability": "avg_stability",
            "features": "avg_features",
            "cohesion": "cohesion_score",
        },
        "ranges": [
            ("min_count", "count", "min"),
            ("max_count", "count", "max"),
            ("min_stability", "avg_stability", "min"),
            ("min_features", "avg_features", "min"),
            ("min_cohesion", "cohesion_score", "min"),
        ],
        "substr": [("cluster_name", "cluster_name")],
    },
    {
        "name": "bin_clusters",
        "path": "/api/bin_cluster/list",
        "key": "results",
        "pool": True,
        "sorts": {
            "count": "count",
            "stability": "avg_stability",
            "cohesion": "cohesion_score",
        },
        "ranges": [
            ("min_count", "count", "min"),
            ("max_count", "count", "max"),
            ("min_cohesion", "cohesion_score", "min"),
        ],
        "substr": [("cluster_name", "cluster_name")],
    },
]

# Pools are global, not scoped to a collection or pool namespace.
POOLS_SPEC = {
    "name": "pools",
    "path": "/api/pool",
    "key": "pools",
    "sorts": {
        "name": "name",
        "id": "id",
        "sync_status": "sync_status",
        "created_at": "created_at",
        "last_built_at": "last_built_at",
        "total_files": "total_files",
        "total_functions": "total_functions",
        "total_func_similarities": "total_func_similarities",
        "total_func_clusters": "total_func_clusters",
        "total_file_similarities": "total_file_similarities",
        "total_file_clusters": "total_file_clusters",
    },
    "ranges": [
        ("min_created_at", "created_at", "min"),
        ("max_created_at", "created_at", "max"),
        ("min_total_files", "total_files", "min"),
    ],
    "substr": [("name", "name"), ("id", "id")],
}


def _sort_key(v):
    """Comparable key across the mixed types rows carry (None/str/number)."""
    if v is None:
        return (0, 0.0, "")
    if isinstance(v, bool):
        return (1, float(v), "")
    if isinstance(v, (int, float)):
        return (1, float(v), "")
    return (2, 0.0, str(v).lower())


def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _sweep_sorts(spec, ns, label):
    for field, row_field in spec["sorts"].items():
        base = dict(spec.get("base", {}), **ns)
        desc, total = _search(
            spec["path"],
            dict(base, sort_by=field, sort_order="desc", limit=50),
            spec["key"],
        )
        asc, _ = _search(
            spec["path"],
            dict(base, sort_by=field, sort_order="asc", limit=50),
            spec["key"],
        )
        if len(desc) < 2:
            vprint(f"     [skip] {label} {spec['name']}: <2 rows to sort by {field}")
            continue
        # Set equality only holds on a complete result. Once the total spills past
        # the page, desc and asc legitimately return opposite ends of the data.
        if total <= len(desc):
            ids_d = sorted(_json_ids(desc))
            ids_a = sorted(_json_ids(asc))
            check(
                f"{label}: {spec['name']} sort_by={field} keeps the same result set",
                ids_d == ids_a,
                f"desc={len(ids_d)} asc={len(ids_a)} rows",
            )
        else:
            vprint(
                f"     [skip] {label} {spec['name']}: {total} rows > page, set equality N/A"
            )
        if not row_field:
            vprint(
                f"     [skip] {label} {spec['name']}: {field} not exposed on the row"
            )
            continue
        if any(row_field not in row for row in desc):
            vprint(f"     [skip] {label} {spec['name']}: rows lack '{row_field}'")
            continue
        d_keys = [_sort_key(row.get(row_field)) for row in desc]
        a_keys = [_sort_key(row.get(row_field)) for row in asc]
        check(
            f"{label}: {spec['name']} sort_by={field} desc is ordered",
            all(a >= b for a, b in zip(d_keys, d_keys[1:])),
            f"{[row.get(row_field) for row in desc][:5]}",
        )
        check(
            f"{label}: {spec['name']} sort_by={field} asc is ordered",
            all(a <= b for a, b in zip(a_keys, a_keys[1:])),
            f"{[row.get(row_field) for row in asc][:5]}",
        )
        # sort_doc_ids stops its index walk at offset + limit: a small page deep
        # in the list must hold the same keys as that slice of the big page.
        if spec["name"] == "files":
            page, _ = _search(
                spec["path"],
                dict(base, sort_by=field, sort_order="desc", limit=1, offset=1),
                spec["key"],
            )
            check(
                f"{label}: {spec['name']} sort_by={field} offset page matches",
                [_sort_key(row.get(row_field)) for row in page] == d_keys[1:2],
                f"{[row.get(row_field) for row in page]} vs {d_keys[1:2]}",
            )


def _json_ids(rows):
    """Stable per-row identity for set comparison across sort orders."""
    out = []
    for row in rows:
        rid = (
            row.get("_id")
            or row.get("function_id")
            or row.get("file_id")
            or row.get("cluster_uuid")
            or row.get("cluster_id")
            or row.get("id")
            or row.get("hash")
        )
        if rid is None:
            rid = json.dumps(row, sort_keys=True)[:200]
        out.append(str(rid))
    return out


def _sweep_ranges(spec, ns, label):
    """Pick the threshold from live data (median), so the filter is exercised
    rather than trivially matching everything or nothing."""
    base = dict(spec.get("base", {}), **ns)
    baseline, total = _search(spec["path"], dict(base, limit=100), spec["key"])
    if len(baseline) < 2:
        vprint(f"     [skip] {label} {spec['name']}: <2 rows for range filters")
        return
    complete = total <= len(baseline)  # baseline saw everything -> exact counts hold
    for param, row_field, kind in spec.get("ranges", []):
        vals = sorted(
            v for v in (_num(row.get(row_field)) for row in baseline) if v is not None
        )
        if len(vals) < 2 or vals[0] == vals[-1]:
            vprint(f"     [skip] {label} {spec['name']}: {row_field} has no spread")
            continue
        threshold = vals[len(vals) // 2]
        # Several routes parse these with int(), which raises on "20.0" and makes
        # the filter silently default to off. Send integral values as integers.
        sent = int(threshold) if float(threshold).is_integer() else threshold
        rows, f_total = _search(
            spec["path"], dict(base, limit=100, **{param: sent}), spec["key"]
        )
        got = [v for v in (_num(row.get(row_field)) for row in rows) if v is not None]
        if kind == "min":
            bad = [v for v in got if v < threshold - 1e-6]
            expected = sum(1 for v in vals if v >= threshold)
        else:
            bad = [v for v in got if v > threshold + 1e-6]
            expected = sum(1 for v in vals if v <= threshold)
        check(
            f"{label}: {spec['name']} {param}={sent} returns only matching rows",
            not bad,
            f"{len(got)} row(s), out-of-range={bad[:3]}",
        )
        if complete:
            check(
                f"{label}: {spec['name']} {param}={sent} narrows the result set",
                f_total == expected,
                f"baseline={total} filtered={f_total} expected={expected}",
            )
        else:
            check(
                f"{label}: {spec['name']} {param}={sent} narrows the result set",
                f_total <= total,
                f"baseline={total} filtered={f_total} (partial page, exact count N/A)",
            )


def _sweep_exact(spec, ns, label):
    """Controlled-vocabulary filters: feed back a whole value, assert it holds.

    The counterpart to _sweep_substr for fields outside
    index_config.SUBSTRING_FIELDS, where a wildcard-free value is an exact
    bucket lookup and a prefix legitimately matches nothing.
    """
    base = dict(spec.get("base", {}), **ns)
    baseline = _search_rows(spec["path"], dict(base, limit=100), spec["key"])
    if not baseline:
        return
    for param, row_field in spec.get("exact", []):
        value = next(
            (str(row[row_field]) for row in baseline if row.get(row_field)), None
        )
        if not value or value == "N/A":
            vprint(f"     [skip] {label} {spec['name']}: no usable {row_field} value")
            continue
        rows = _search_rows(
            spec["path"], dict(base, limit=100, **{param: value}), spec["key"]
        )
        if not check(
            f"{label}: {spec['name']} {param}={value!r} returns rows",
            bool(rows),
            f"{len(rows)} of {len(baseline)}",
        ):
            continue
        off = [
            str(row.get(row_field))
            for row in rows
            if str(row.get(row_field)).lower() != value.lower()
        ]
        check(
            f"{label}: {spec['name']} {param}={value!r} returns only that value",
            not off,
            f"{len(rows)} row(s), other values={off[:3]}",
        )


def _sweep_substr(spec, ns, label):
    """Substring filters: take a real value from the data, assert every row carries it."""
    base = dict(spec.get("base", {}), **ns)
    baseline = _search_rows(spec["path"], dict(base, limit=100), spec["key"])
    if not baseline:
        return
    for param, row_field in spec.get("substr", []):
        source = next(
            (str(row[row_field]) for row in baseline if row.get(row_field)), None
        )
        if not source or len(source) < 3:
            vprint(f"     [skip] {label} {spec['name']}: no usable {row_field} value")
            continue
        needle = source[: max(3, len(source) // 2)]
        rows = _search_rows(
            spec["path"], dict(base, limit=100, **{param: needle}), spec["key"]
        )
        check(
            f"{label}: {spec['name']} {param}~'{needle}' returns rows",
            bool(rows),
            f"{len(rows)} of {len(baseline)}",
        )
        if rows:
            # The value can legitimately match a sibling field (md5 vs parent_md5,
            # file_name vs related_file_name), so only require SOME field to carry it.
            hits = sum(
                1
                for row in rows
                if any(
                    needle.lower() in str(v).lower()
                    for v in row.values()
                    if isinstance(v, (str, int, float))
                )
            )
            check(
                f"{label}: {spec['name']} {param}~'{needle}' rows all contain it",
                hits == len(rows),
                f"{hits}/{len(rows)} row(s) carry '{needle}'",
            )


def _sweep_bin_sim_pair_filters(ns, label):
    """bin_sim filters that constrain BOTH sides of a pair, which the generic
    range sweep (one row field at a time) cannot express."""
    base = dict(ns, limit=100)
    baseline, total = _search("/api/bin_sim/search", base, "results")
    if not baseline:
        vprint(f"     [skip] {label} bin_sim: no pairs for pair-level filters")
        return

    def sides(row):
        return _num(row.get("functions_count_a")), _num(row.get("functions_count_b"))

    vals = sorted(v for row in baseline for v in sides(row) if v is not None)
    if vals and vals[0] != vals[-1]:
        threshold = vals[len(vals) // 2]
        sent = int(threshold) if float(threshold).is_integer() else threshold
        rows, _ = _search("/api/bin_sim/search", dict(base, min_funcs=sent), "results")
        bad = [
            row
            for row in rows
            if any(v is None or v < threshold - 1e-6 for v in sides(row))
        ]
        check(
            f"{label}: bin_sim min_funcs={sent} constrains both sides of the pair",
            not bad,
            f"{len(rows)} row(s), {len(bad)} with a side under the threshold",
        )
    else:
        vprint(f"     [skip] {label} bin_sim: functions_count has no spread")

    # Container modes partition the pairs: none = pairs with no container side,
    # any = its complement, both is a subset of any.
    totals = {}
    for mode in ("both", "any", "none"):
        _, totals[mode] = _search(
            "/api/bin_sim/search", dict(base, containers=mode), "results"
        )
    check(
        f"{label}: bin_sim containers=none/any partition every pair",
        totals["none"] + totals["any"] == total,
        f"none={totals['none']} any={totals['any']} all={total}",
    )
    check(
        f"{label}: bin_sim containers=both is a subset of containers=any",
        totals["both"] <= totals["any"],
        f"both={totals['both']} any={totals['any']}",
    )


def _sweep_namespace(label, ns):
    print(_color(f"\n  [{label}: filter/sort sweep]", BOLD))
    for spec in SEARCH_SPECS:
        if ns and not spec.get("pool", True) and "pool" in ns:
            continue
        _sweep_sorts(spec, ns, label)
        _sweep_ranges(spec, ns, label)
        _sweep_substr(spec, ns, label)
        _sweep_exact(spec, ns, label)
    _sweep_bin_sim_pair_filters(ns, label)


def _check_namespace_filters(label, ns, bin_sim_expected=True):
    """Runs the filter/sort checks for one namespace ({"collection":..}/{"pool":..})."""
    print(_color(f"\n  [{label}]", BOLD))

    # ── Function level: file tag filters AND is enriched onto the row ──────
    rows = _search_rows(
        "/api/function/search", dict(ns, file_user_tag=FILE_TAG, limit=50), "functions"
    )
    check(
        f"{label}: function search filters by file_user_tag",
        bool(rows),
        f"{len(rows)} row(s)",
    )
    if rows:
        # The bug this catches: the filter hits the func-level index while the
        # row's file_tags are enriched from the file doc, so the two can
        # disagree — searchable but invisible.
        check(
            f"{label}: filtered functions carry file_user_tags on the row",
            all(FILE_TAG in _tags_of(row, "file_user_tags") for row in rows),
            f"first row file_user_tags={rows[0].get('file_user_tags')}",
        )

    rows = _search_rows(
        "/api/function/search", dict(ns, user_tag=FUNC_TAG, limit=50), "functions"
    )
    check(
        f"{label}: function search filters by func user_tag",
        bool(rows),
        f"{len(rows)} row(s)",
    )
    if rows:
        check(
            f"{label}: function tagged on a tagged file also shows its file tags",
            all(FILE_TAG in _tags_of(row, "file_user_tags") for row in rows),
            f"first row file_user_tags={rows[0].get('file_user_tags')}",
        )

    # ── Similarity level: reached only by propagation ──────────────────────
    # min_score is pinned: the endpoint defaults it from config (0.9), so an
    # unpinned filter query and the unfiltered baseline could disagree on the
    # threshold and make a pass or fail meaningless. Note the response key here
    # is "pairs", not "results" like bin_sim.
    sim_params = dict(ns, min_score=0.0, limit=50)
    all_pairs = _search_rows("/api/similarity/search", sim_params, "pairs")
    if not all_pairs:
        vprint(f"     [skip] {label}: no similarity pairs above min_score")
    else:
        rows = _search_rows(
            "/api/similarity/search", dict(sim_params, func_user_tag=FUNC_TAG), "pairs"
        )
        check(
            f"{label}: similarity search filters by func_user_tag",
            bool(rows),
            f"{len(rows)} of {len(all_pairs)} pair(s)",
        )
        rows = _search_rows(
            "/api/similarity/search", dict(sim_params, file_user_tag=FILE_TAG), "pairs"
        )
        check(
            f"{label}: similarity search filters by file_user_tag",
            bool(rows),
            f"{len(rows)} of {len(all_pairs)} pair(s)",
        )

    # ── bin_sim level: denormalized copy, tagged after the build ───────────
    if not bin_sim_expected:
        return
    all_pairs = _search_rows("/api/bin_sim/search", dict(ns, limit=50), "results")
    if not all_pairs:
        vprint(f"     [skip] {label}: no bin_sim pairs built")
        return

    rows = _search_rows(
        "/api/bin_sim/search", dict(ns, file_tag=FILE_TAG, limit=50), "results"
    )
    check(
        f"{label}: bin_sim search filters by a file tag added after the build",
        bool(rows),
        f"{len(rows)} of {len(all_pairs)} pair(s)",
    )
    if rows:
        check(
            f"{label}: every filtered bin_sim pair really carries the tag",
            all(
                FILE_TAG in _tags_of(row, "file_user_tags_a", "file_user_tags_b")
                for row in rows
            ),
            f"first pair a={rows[0].get('file_user_tags_a')} b={rows[0].get('file_user_tags_b')}",
        )
        excluded = _search_rows(
            "/api/bin_sim/search",
            dict(ns, exclude_file_tag=FILE_TAG, limit=50),
            "results",
        )
        tagged = {row.get("_id") for row in rows}
        check(
            f"{label}: exclude_file_tag drops exactly the tagged pairs",
            not (tagged & {row.get("_id") for row in excluded})
            and len(excluded) == len(all_pairs) - len(rows),
            f"all={len(all_pairs)} tagged={len(rows)} excluded={len(excluded)}",
        )

        # ── Anchored search: the tagged file is itself the fixed `md5` side ──
        # file_md5 carries FILE_TAG. Excluding FILE_TAG must drop pairs whose
        # *other* side carries it, not every pair -- the anchor legitimately
        # carrying the excluded tag (e.g. browsing a packer:upx file's own
        # Similar tab with packer:upx excluded) must not wipe its own results.
        anchored = _search_rows(
            "/api/bin_sim/search", dict(ns, md5=file_md5, limit=50), "results"
        )
        if not anchored:
            vprint(f"     [skip] {label}: no bin_sim pairs anchored on file_md5")
        else:
            anchored_excluded = _search_rows(
                "/api/bin_sim/search",
                dict(ns, md5=file_md5, exclude_file_tag=FILE_TAG, limit=50),
                "results",
            )
            check(
                f"{label}: exclude_file_tag on an anchored search doesn't self-exclude",
                len(anchored_excluded) == len(anchored),
                f"anchored={len(anchored)} anchored+excluded={len(anchored_excluded)}",
            )


def test_search_filters_and_sorting():
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3c – Filtering and sorting, collection vs pool", BOLD))
    print(_color(f"{'='*60}", CYAN))

    collections_page = test_endpoint("GET", "/api/collection/search")
    if collections_page and collections_page.get("collections"):
        tlp = collections_page["collections"][0]["tlp"]
        tlp_page = test_endpoint("GET", "/api/collection/search", params={"tlp": tlp})
        check(
            "collection TLP filter keeps only matching rows",
            bool(tlp_page) and all(c["tlp"] == tlp for c in tlp_page["collections"]),
        )

    if not file_md5 or not func_id1:
        print(
            _color(
                "\n[SKIP] No file/function resolved – filter checks skipped.", YELLOW
            )
        )
        return

    axis_params = {
        "collection": COLLECTION,
        "min_score": 0,
        "max_score": 1,
        "limit": 50,
        "use_cache": "true",
    }
    overall = test_endpoint(
        "GET",
        "/api/similarity/search",
        params=axis_params,
        label="GET /api/similarity/search (overall metric)",
    )
    if overall:
        check("overall metric is echoed", overall.get("score_axis") == "overall")
        stale_algo = test_endpoint(
            "GET",
            "/api/similarity/search",
            params={**axis_params, "algo": "stale_ignored_algorithm"},
            label="GET /api/similarity/search (stale algo ignored)",
        )
        if stale_algo:
            check(
                "stale algo does not change resolved algorithm",
                stale_algo.get("algo") == overall.get("algo"),
            )
            check(
                "stale algo does not change results",
                stale_algo.get("total") == overall.get("total"),
            )
        overall_hit = test_endpoint(
            "GET",
            "/api/similarity/search",
            params=axis_params,
            label="GET /api/similarity/search (overall cache hit)",
        )
        if overall_hit:
            check(
                "overall results use their cache",
                overall_hit.get("cached_response") is True,
            )
        code = test_endpoint(
            "GET",
            "/api/similarity/search",
            params={**axis_params, "score_axis": "code"},
            label="GET /api/similarity/search (code metric)",
        )
        library = test_endpoint(
            "GET",
            "/api/similarity/search",
            params={**axis_params, "score_axis": "library"},
            label="GET /api/similarity/search (library metric)",
        )
        content = test_endpoint(
            "GET",
            "/api/similarity/search",
            params={**axis_params, "score_axis": "content"},
            label="GET /api/similarity/search (content metric)",
        )
        if code:
            check(
                "code axis has its own cache entry",
                code.get("cached_response") is False,
            )
            check(
                "code axis does not add pairs",
                code.get("total", 0) <= overall.get("total", 0),
            )
        if library:
            check("library axis is echoed", library.get("score_axis") == "library")
            check(
                "library axis does not add pairs",
                library.get("total", 0) <= overall.get("total", 0),
            )
        if content:
            check(
                "content axis returns no function pairs",
                content.get("total") == 0 and not content.get("pairs"),
            )

    file_entity_id = f"{COLLECTION}:file:{file_md5}"
    pool_created = False

    try:
        # ── Build bin_sim for the collection, BEFORE any tag exists ────────
        print(_color("\n  [Builds (no tags yet)]", BOLD))
        if file_md5_2:
            built = test_endpoint(
                "POST",
                "/api/bin_sim/build",
                data={"collection": COLLECTION, "algo": _suite_algo()},
                label="POST /api/bin_sim/build (collection)",
            )
            if isinstance(built, dict) and built.get("job_id"):
                wait_for_pipeline(
                    built["job_id"],
                    banner=" STEP 3c – Wait for collection bin_sim build",
                )
        else:
            print(
                _color("     [SKIP] one binary only – bin_sim checks skipped.", YELLOW)
            )

        # The full pool pipeline (sim + clustering + bin_sim), unlike step 3b:
        # here the pool's own bin_sim docs are the thing under test.
        pool = test_endpoint(
            "POST",
            "/api/pool",
            data={
                "pool_id": FILTER_POOL_ID,
                "name": "API Test Filter Pool",
                "collections": [COLLECTION],
                "config": {"only_cross_collection": False},
            },
            label="POST /api/pool (filter pool)",
        )
        if not isinstance(pool, dict) or not pool.get("pool_id"):
            check("filter pool created", False, str(pool)[:120])
            return
        pool_created = True
        wait_for_pipeline(pool.get("job_id"), banner=" STEP 3c – Wait for pool build")
        pool_sim = test_endpoint(
            "GET",
            "/api/similarity/search",
            params={
                "pool": FILTER_POOL_ID,
                "min_score": 0,
                "limit": 5,
                "algo": "stale_ignored_algorithm",
            },
            label="GET /api/similarity/search (pool algorithm resolution)",
        )
        if pool_sim:
            check(
                "pool response reports its configured algorithm",
                pool_sim.get("algo") == _suite_algo(),
            )

        # ── Tag AFTER both builds ─────────────────────────────────────────
        print(_color("\n  [Tags added after the builds]", BOLD))
        test_endpoint(
            "POST",
            "/api/tags/add",
            data={
                "collection": COLLECTION,
                "entity_type": "file",
                "entity_id": file_entity_id,
                "tag": FILE_TAG,
            },
            label=f"POST /api/tags/add (file, '{FILE_TAG}')",
        )
        test_endpoint(
            "POST",
            "/api/tags/add",
            data={
                "collection": COLLECTION,
                "entity_type": "function",
                "entity_id": func_id1,
                "tag": FUNC_TAG,
            },
            label=f"POST /api/tags/add (function, '{FUNC_TAG}')",
        )

        _check_namespace_filters(
            "collection", {"collection": COLLECTION}, bin_sim_expected=bool(file_md5_2)
        )
        # Pools serve bin_sim from an O(N) scan until reindexed; both paths are
        # separate implementations of the same filters, so both are checked.
        _check_namespace_filters(
            "pool (pre-reindex scan)",
            {"pool": FILTER_POOL_ID},
            bin_sim_expected=bool(file_md5_2),
        )

        # ── Broad filter/sort sweep across every searchable endpoint ───────
        _sweep_namespace("collection", {"collection": COLLECTION})
        _sweep_namespace("pool", {"pool": FILTER_POOL_ID})
        # Pools are global — swept once, not per namespace.
        print(_color("\n  [pools: filter/sort sweep]", BOLD))
        _sweep_sorts(POOLS_SPEC, {}, "global")
        _sweep_ranges(POOLS_SPEC, {}, "global")
        _sweep_substr(POOLS_SPEC, {}, "global")

        if file_md5_2:
            reindexed = test_endpoint(
                "POST",
                "/api/bin_sim/reindex",
                data={"pool_id": FILTER_POOL_ID, "algo": _suite_algo()},
                label="POST /api/bin_sim/reindex (pool)",
            )
            if isinstance(reindexed, dict) and reindexed.get("job_id"):
                wait_for_pipeline(
                    reindexed["job_id"],
                    banner=" STEP 3c – Wait for pool bin_sim reindex",
                )
            _check_namespace_filters(
                "pool (index-backed)", {"pool": FILTER_POOL_ID}, bin_sim_expected=True
            )

    finally:
        for entity_type, entity_id, tag in (
            ("file", file_entity_id, FILE_TAG),
            ("function", func_id1, FUNC_TAG),
        ):
            try:
                requests.post(
                    f"{BASE_URL}/api/tags/remove",
                    json={
                        "collection": COLLECTION,
                        "entity_type": entity_type,
                        "entity_id": entity_id,
                        "tag": tag,
                    },
                    timeout=30,
                )
            except Exception:
                pass
        if pool_created:
            try:
                from bsimvis.app.services.pool_service import pool_service

                pool_service.delete_pool(FILTER_POOL_ID)
                print(_color(f"\n  Pool {FILTER_POOL_ID} deleted.", DIM))
            except Exception as exc:
                print(_color(f"\n  Filter pool cleanup failed: {exc}", YELLOW))


# ---------------------------------------------------------------------------
# Step 3c-bis – /api/bin_sim/diff paging is cacheable
#
# get_bin_sim() keeps the hydrated diff doc in a process-local cache, because
# hydrating it costs ~2 kvrocks round trips per function and the UI re-requests
# the same pair on every filter/sort change. Two properties have to hold:
#   - a repeated request returns the IDENTICAL page, so nothing downstream
#     (paging, sorting) mutates the cached doc;
#   - swapping md5_a/md5_b returns the swapped orientation, even though the
#     first orientation is already cached — the doc is re-oriented in place by
#     _flip_diff_sides, so a shared cache entry would serve the wrong side.
# Runs after step 3c, which is what builds the collection's bin_sim docs.
# ---------------------------------------------------------------------------
# "all" is the union view the UI actually opens on, and the only one whose rows
# get a per-row `sid` written into them — the write that must not reach the cache.
DIFF_TABLES = ("all", "matched", "unique_to_a", "unique_to_b")


def _diff_page(md5_a, md5_b, table, sort_col="similarity"):
    """One page of /api/bin_sim/diff, or None if the request failed."""
    try:
        resp = requests.get(
            f"{BASE_URL}/api/bin_sim/diff",
            params={
                "collection": COLLECTION,
                "md5_a": md5_a,
                "md5_b": md5_b,
                "table": table,
                "sort_col": sort_col,
                "limit": 50,
            },
            timeout=60,
        )
        if resp.status_code != 200:
            vprint(f"     diff {table} -> HTTP {resp.status_code}")
            return None
        return resp.json()
    except Exception as exc:
        vprint(f"     diff {table} error: {exc}")
        return None


def _meta_md5(meta):
    """md5 out of a file_metadata_* block, whatever it calls the field."""
    if not isinstance(meta, dict):
        return None
    return meta.get("file_md5") or meta.get("md5") or meta.get("md5_a")


def test_bin_sim_diff_cache():
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3c-bis – bin_sim diff caching / orientation", BOLD))
    print(_color(f"{'='*60}", CYAN))

    if not file_md5 or not file_md5_2:
        print(_color("\n[SKIP] Need two binaries – diff cache checks skipped.", YELLOW))
        return

    first = {t: _diff_page(file_md5, file_md5_2, t) for t in DIFF_TABLES}
    if not check(
        "diff cache: pair is served",
        any(p is not None for p in first.values()),
        "no /api/bin_sim/diff page returned for the uploaded pair",
    ):
        return

    # A vacuous comparison of two empty pages would pass no matter what.
    check(
        "diff cache: pair has rows to compare",
        any((p or {}).get("total") for p in first.values()),
        ", ".join(f"{t}={(first[t] or {}).get('total')}" for t in DIFF_TABLES),
    )

    second = {t: _diff_page(file_md5, file_md5_2, t) for t in DIFF_TABLES}
    differing = [
        t
        for t in DIFF_TABLES
        if first[t] is not None
        and (
            second[t] is None
            or first[t].get("total") != second[t].get("total")
            or first[t].get("items") != second[t].get("items")
        )
    ]
    check(
        "diff cache: second request returns an identical page",
        not differing,
        f"differing tables: {differing}",
    )

    # Now the swapped orientation, with the first one already cached.
    flipped = _diff_page(file_md5_2, file_md5, "matched")
    check(
        "diff cache: swapped md5_a/md5_b returns side A = requested md5_a",
        _meta_md5((flipped or {}).get("file_metadata_a")) == file_md5_2,
        f"got {_meta_md5((flipped or {}).get('file_metadata_a'))}, want {file_md5_2}",
    )
    check(
        "diff cache: swapped md5_a/md5_b returns side B = requested md5_b",
        _meta_md5((flipped or {}).get("file_metadata_b")) == file_md5,
        f"got {_meta_md5((flipped or {}).get('file_metadata_b'))}, want {file_md5}",
    )

    # The flipped request must not have re-oriented the cached original.
    again = _diff_page(file_md5, file_md5_2, "matched")
    check(
        "diff cache: original orientation survives a flipped request",
        _meta_md5((again or {}).get("file_metadata_a")) == file_md5
        and (again or {}).get("items") == (first["matched"] or {}).get("items"),
        f"got {_meta_md5((again or {}).get('file_metadata_a'))}, want {file_md5}",
    )

    _check_diff_cache_expiry()
    _check_runtime_unweighted_matching()


def _nway(**params):
    """(status, body) of GET /api/bin_sim/nway for the uploaded pair, extra params merged."""
    base = {"collection": COLLECTION, "md5s": f"{file_md5},{file_md5_2}"}
    resp = requests.get(
        f"{BASE_URL}/api/bin_sim/nway", params={**base, **params}, timeout=60
    )
    try:
        return resp.status_code, resp.json()
    except ValueError:
        return resp.status_code, None


def _nway_rows(body):
    """A page of N-way rows as a set of function-id sets, comparable across modes."""
    rows = (body or {}).get("items", [])
    return {frozenset((r.get("files") or r["cells"]).values()) for r in rows}


def test_nway_roles():
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3c-roles – N-way triage roles, role grouping, overrides", BOLD))
    print(_color(f"{'='*60}", CYAN))
    if not file_md5 or not file_md5_2:
        print(_color("\n[SKIP] Need two binaries – role checks skipped.", YELLOW))
        return
    order = [
        "orchestrator",
        "entry",
        "logic",
        "compute",
        "leaf",
        "plumbing",
        "runtime",
        "library",
    ]
    st, body = _nway(tab="all", columns="files", scope="all")
    rows = (body or {}).get("items", [])
    check(
        "nway roles: every row carries a role from the rules",
        st == 200
        and rows
        and all(r.get("role") in order and r.get("role_src") == "rules" for r in rows),
        f"status {st}, roles {sorted({str(r.get('role')) for r in rows})}",
    )
    st, gb = _nway(
        tab="all", columns="files", scope="all", group="role", group_open="all"
    )
    kinds = [g.get("kind") for g in (gb or {}).get("groups", {}).values()]
    seen = [g["role"] for g in (gb or {}).get("groups", {}).values()]
    check(
        "nway group=role: role groups in reading order",
        st == 200
        and kinds
        and set(kinds) == {"role"}
        and seen == [k for k in order if k in seen],
        f"status {st}, groups {seen}",
    )
    # lens levels: every header fills the row columns (ranges, means, heat per column)
    for level, kind in (
        ("presence", "presence"),
        ("delta", "delta"),
        ("region", "region"),
    ):
        st, lb = _nway(
            tab="all", columns="files", scope="all", group=level, group_open="all"
        )
        gs = list((lb or {}).get("groups", {}).values())
        ncol = len((lb or {}).get("columns") or [])
        check(
            f"nway group={level}: {kind} headers carry span, features and heat",
            st == 200
            and gs
            and all(g.get("kind") == kind for g in gs)
            and all(
                "span_lo" in g and "w_lo" in g and len(g.get("heat") or []) == ncol
                for g in gs
            ),
            f"status {st}, kinds {sorted({str(g.get('kind')) for g in gs})}",
        )
        if level == "region":
            held = sum(g["units"] for g in gs)
            check(
                "nway group=region: the regions hold every row once",
                held == lb.get("total", 0) - len(gs),
                f"{held} units in {len(gs)} regions, total {lb.get('total')}",
            )
    # no lone function at the top level: every row sits in a group
    for level in ("lane", "prefix", "region"):
        st, nb = _nway(
            tab="all", columns="files", scope="all", group=level, group_open="all"
        )
        items = (nb or {}).get("items", [])
        check(
            f"nway group={level}: no row sits outside a group",
            st == 200 and items and all(it.get("g") for it in items),
            f"status {st}, {sum(1 for it in items if not it.get('g'))} top-level rows",
        )
    # nor beside sub-groups deeper down: a group holding sub-groups holds no row of its own
    for chain, extra in (
        ("lane,region", {"group_lane_tier": "0.8", "group_split_min": "0"}),
        ("presence,region", {"group_split_min": "0"}),
    ):
        st, nb = _nway(
            tab="all",
            columns="files",
            scope="all",
            group=chain,
            group_open="all",
            **extra,
        )
        gs = (nb or {}).get("groups", {})
        parents = {p for g in gs.values() for p in g["path"][:-1]}
        mixed = [
            it["g"]
            for it in (nb or {}).get("items", [])
            if not it.get("header") and it.get("g") in parents
        ]
        check(
            f"nway group={chain}: no row sits beside sub-groups",
            st == 200 and gs and not mixed,
            f"status {st}, rows beside sub-groups under {sorted(set(mixed))[:3]}",
        )
    st, pb = _nway(tab="all", columns="files", scope="all", group="presence")
    check(
        "nway group=presence: bands count files",
        st == 200
        and all("files" in g["label"] for g in (pb or {}).get("groups", {}).values()),
        str([g.get("label") for g in (pb or {}).get("groups", {}).values()]),
    )
    st, _ = _nway(tab="all", columns="files", group="region,role", group_split_min="x")
    check("nway group_split_min: not an integer is refused", st == 400, f"status {st}")
    st, lb = _nway(tab="all", columns="files", scope="all", lean="1")
    st2, fb = _nway(tab="all", columns="files", scope="all")
    check(
        "nway lean=1: same rows and counts",
        st == 200
        and st2 == 200
        and _nway_rows(lb) == _nway_rows(fb)
        and lb["counts"] == fb["counts"],
        f"status {st}/{st2}",
    )
    url = f"{BASE_URL}/api/bin_sim/nway/role"
    bad = requests.post(url, json={"func_ids": [], "role": "leaf"}, timeout=30)
    worse = requests.post(
        url, json={"func_ids": ["x:func:y:1"], "role": "boss"}, timeout=30
    )
    check(
        "nway role: missing functions and unknown roles are refused",
        bad.status_code == 400 and worse.status_code == 400,
        f"{bad.status_code} / {worse.status_code}",
    )
    if not rows:
        return
    row = rows[0]
    fids = [
        f for f in (row.get("files") or row["cells"]).values() if isinstance(f, str)
    ]
    key = frozenset(fids)
    pick = "compute" if row["role"] != "compute" else "leaf"

    def again():
        _, b = _nway(tab="all", columns="files", scope="all")
        return next(
            (
                r
                for r in (b or {}).get("items", [])
                if frozenset(
                    v
                    for v in (r.get("files") or r["cells"]).values()
                    if isinstance(v, str)
                )
                == key
            ),
            {},
        )

    set_r = requests.post(url, json={"func_ids": fids, "role": pick}, timeout=30)
    now = again()
    check(
        "nway role: an override wins over the rules and shows as the analyst's",
        set_r.status_code == 200
        and now.get("role") == pick
        and now.get("role_src") == "user",
        f"{set_r.status_code}, got {now.get('role')} / {now.get('role_src')}",
    )
    clear = requests.post(url, json={"func_ids": fids, "role": ""}, timeout=30)
    back = again()
    check(
        "nway role: clearing the override gives the rules back",
        clear.status_code == 200
        and back.get("role") == row["role"]
        and back.get("role_src") == "rules",
        f"{clear.status_code}, got {back.get('role')} / {back.get('role_src')}",
    )


def test_nway_indicators():
    print(_color(f"\n{'='*60}", CYAN))
    print(
        _color(" STEP 3c-sexies – N-way family stats, strings table, indicators", BOLD)
    )
    print(_color(f"{'='*60}", CYAN))
    if not file_md5 or not file_md5_2:
        print(_color("\n[SKIP] Need two binaries – indicator checks skipped.", YELLOW))
        return
    lane = f"{COLLECTION}:{file_md5}"
    st, body = _nway(family=lane, tab="all", columns="files")
    rows = (body or {}).get("items", [])
    check(
        "nway family: rows carry stats",
        st == 200 and rows and all("stats" in r for r in rows),
        f"HTTP {st}",
    )
    check(
        "nway family: family and contrast are the two files",
        st == 200
        and body["family"]["family"] == [lane]
        and len(body["family"]["contrast"]) == 1,
        str((body or {}).get("family")),
    )
    st, cb = _nway(calls="1", consts="1", columns="files", tab="all")
    crow = (cb or {}).get("items", [])
    check(
        "nway calls/consts: rows carry callers, callees and constants",
        st == 200
        and crow
        and all(
            {"callers", "callees"} <= set(x["calls"]) and "total" in x["consts"]
            for x in crow
        ),
        f"HTTP {st}",
    )
    st, gb = _nway(
        family=lane, tab="all", columns="files", group_merge="name,call", limit=500
    )
    check(
        "nway family: group_merge keeps the rows",
        st == 200 and gb["total"] > 0,
        f"HTTP {st} total {(gb or {}).get('total')} vs {len(rows)}",
    )
    check(
        "nway family: cover is a share of the family",
        all(
            0 <= r["stats"]["cover"] <= 1 and 0 <= r["stats"]["score"] <= 1
            for r in rows
        ),
    )
    st, sb = _nway(strings="1", columns="files", tab="all")
    check(
        "nway strings=1: every row carries its inline strings",
        st == 200
        and sb["items"]
        and all({"total", "top"} <= set(r.get("strings", {})) for r in sb["items"]),
        f"HTTP {st}",
    )
    resp = requests.get(
        f"{BASE_URL}/api/bin_sim/nway/strings",
        params={
            "collection": COLLECTION,
            "md5s": f"{file_md5},{file_md5_2}",
            "columns": "files",
            "group": "lane",
            "refs": "1",
            "group_open": "all",
        },
        timeout=60,
    )
    gb = resp.json() if resp.status_code == 200 else {}
    gitems = gb.get("items", [])
    check(
        "nway strings: group=lane gives headers, lane groups and refs",
        resp.status_code == 200
        and gb.get("groups")
        and any(x.get("header") for x in gitems)
        and all("refs" in x for x in gitems if not x.get("header")),
        f"HTTP {resp.status_code} {str(gb)[:120]}",
    )
    check(
        "nway strings: refs carry the functions and their metadata for the signature",
        all(
            f in gb.get("functions_metadata", {})
            for x in gitems
            if not x.get("header")
            for d in x["refs"]["direct"]
            for f in d["cells"].values()
        ),
    )
    check(
        "nway strings: a string lane names the functions that use its strings",
        all("fids" in g for g in gb.get("groups", {}).values()),
    )
    check(
        "nway strings: refs name the function rows using the string",
        any(x["refs"]["direct"] for x in gitems if not x.get("header")),
        "no string with a referencing function row",
    )
    sv = requests.get(
        f"{BASE_URL}/api/bin_sim/nway/strings",
        params={
            "collection": COLLECTION,
            "md5s": f"{file_md5},{file_md5_2}",
            "columns": "files",
            "refs": "1",
        },
        timeout=60,
    ).json()
    hit = next((x for x in sv.get("items", []) if x["refs"]["direct"]), None)
    if hit:
        st, qb = _nway(q=hit["name"], columns="files", tab="all", scope="all")
        names = {x["name"] for x in hit["refs"]["direct"]}
        check(
            "nway q: a string finds the functions that reference it",
            st == 200 and names <= {x.get("name") for x in qb["items"]},
            f"{names} not in {[x.get('name') for x in qb.get('items', [])][:6]}",
        )
    base_ex = {
        "collection": COLLECTION,
        "md5s": f"{file_md5},{file_md5_2}",
        "columns": "files",
    }
    if hit:
        resp = requests.get(
            f"{BASE_URL}/api/bin_sim/nway/expand",
            params={**base_ex, "kind": "string", "id": hit["id"]},
            timeout=60,
        )
        eb = resp.json() if resp.status_code == 200 else {}
        check(
            "nway expand: a string gives the function rows that reference it, with presence",
            resp.status_code == 200
            and eb["items"]
            and all(
                {"present", "total", "on"} <= set(c)
                for c in eb["items"][0]["cells"].values()
            ),
            f"HTTP {resp.status_code}",
        )
        fn = next(
            (
                x
                for x in _nway(columns="files", tab="all", scope="all")[1]["items"]
                if x["name"] in {d["name"] for d in hit["refs"]["direct"]}
            ),
            None,
        )
        if fn:
            resp = requests.get(
                f"{BASE_URL}/api/bin_sim/nway/expand",
                params={
                    **base_ex,
                    "kind": "function",
                    "cells": json.dumps(fn.get("files") or fn["cells"]),
                },
                timeout=60,
            )
            check(
                "nway expand: a function row gives the strings its functions reference",
                resp.status_code == 200
                and hit["name"] in {x["name"] for x in resp.json()["items"]},
                f"HTTP {resp.status_code}",
            )
            for kind in ("callers", "callees", "consts"):
                resp = requests.get(
                    f"{BASE_URL}/api/bin_sim/nway/expand",
                    params={
                        **base_ex,
                        "kind": kind,
                        "cells": json.dumps(fn.get("files") or fn["cells"]),
                    },
                    timeout=60,
                )
                body = resp.json() if resp.status_code == 200 else {}
                check(
                    f"nway expand: kind={kind} gives rows with per-column presence",
                    resp.status_code == 200
                    and all(
                        0 <= c["via"] <= c["present"] <= c["total"]
                        for x in body.get("items", [])
                        for c in x["cells"].values()
                    ),
                    f"HTTP {resp.status_code}",
                )
    if hit:
        eb = requests.get(
            f"{BASE_URL}/api/bin_sim/nway/expand",
            params={**base_ex, "kind": "string", "id": hit["id"]},
            timeout=60,
        ).json()
        check(
            "nway expand: via <= present <= total in every cell",
            all(
                0 <= c["via"] <= c["present"] <= c["total"]
                for x in eb["items"]
                for c in x["cells"].values()
            ),
        )
    if hit:
        # sub-rows are keyed by the columns of the same request, opened twin columns included
        opened = {"columns": "twins", "col_open": '["*"]'}
        cols = [
            c["id"]
            for c in requests.get(
                f"{BASE_URL}/api/bin_sim/nway",
                params={**base_ex, **opened, "limit": 1},
                timeout=60,
            ).json()["columns"]
        ]
        eb = requests.get(
            f"{BASE_URL}/api/bin_sim/nway/expand",
            params={**base_ex, **opened, "kind": "string", "id": hit["id"]},
            timeout=60,
        ).json()
        check(
            "nway expand: cells follow the opened columns of the table",
            eb["items"] and all(set(x["cells"]) == set(cols) for x in eb["items"]),
            f"{cols} vs {[list(x['cells']) for x in eb['items'][:1]]}",
        )
    resp = requests.get(
        f"{BASE_URL}/api/bin_sim/nway/expand",
        params={**base_ex, "kind": "bogus"},
        timeout=60,
    )
    check(
        "nway expand: bad kind is a 400",
        resp.status_code == 400,
        f"HTTP {resp.status_code}",
    )
    st, _ = _nway(family="nope:0", columns="files")
    check("nway family: unknown column is rejected", st == 400, f"HTTP {st}")
    st, ign = _nway(
        family=lane, ignore=f"{COLLECTION}:{file_md5_2}", columns="files", tab="all"
    )
    check(
        "nway family: ignored columns leave the contrast",
        st == 200 and ign["family"]["contrast"] == [] and ign["family"]["ignored"],
        str((ign or {}).get("family")),
    )
    base = {
        "collection": COLLECTION,
        "md5s": f"{file_md5},{file_md5_2}",
        "family": lane,
        "columns": "files",
    }
    resp = requests.get(f"{BASE_URL}/api/bin_sim/nway/strings", params=base, timeout=60)
    sb = resp.json() if resp.status_code == 200 else {}
    check(
        "nway strings: answers with rows and a family",
        resp.status_code == 200 and "items" in sb and "family" in sb,
        f"HTTP {resp.status_code}",
    )
    check(
        "nway strings: stats carry reach for each shown row",
        all(r["stats"]["reach"] is not None for r in sb.get("items", [])),
    )
    sc = [r["stats"]["score"] for r in sb.get("items", [])]
    check("nway strings: best score first", sc == sorted(sc, reverse=True), str(sc[:5]))
    resp = requests.get(
        f"{BASE_URL}/api/bin_sim/nway/indicators", params=base, timeout=60
    )
    ib = resp.json() if resp.status_code == 200 else {}
    sc = [x["stats"]["score"] for x in ib.get("items", [])]
    check(
        "nway indicators: ranked list",
        resp.status_code == 200 and sc == sorted(sc, reverse=True),
        f"HTTP {resp.status_code}",
    )
    resp = requests.get(
        f"{BASE_URL}/api/bin_sim/nway/indicators",
        params={k: v for k, v in base.items() if k != "family"},
        timeout=60,
    )
    check(
        "nway indicators: family is required",
        resp.status_code == 400,
        f"HTTP {resp.status_code}",
    )


def test_nway_column_groups():
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3c-quinquies – N-way column groups (col_by / col_set)", BOLD))
    print(_color(f"{'='*60}", CYAN))

    if not file_md5 or not file_md5_2:
        print(
            _color("\n[SKIP] Need two binaries – column group checks skipped.", YELLOW)
        )
        return
    ax = requests.get(
        f"{BASE_URL}/api/bin_sim/nway/column_axes",
        params={"collection": COLLECTION, "md5s": f"{file_md5},{file_md5_2}"},
        timeout=60,
    )
    check(
        "nway column_axes: lists keys",
        ax.status_code == 200 and isinstance(ax.json().get("axes"), list),
        f"HTTP {ax.status_code} {ax.text[:200]}",
    )

    axp = requests.post(
        f"{BASE_URL}/api/bin_sim/nway/column_axes",
        json={"md5s": [f"{COLLECTION}:{file_md5}", f"{COLLECTION}:{file_md5_2}"]},
        timeout=60,
    )
    check(
        "nway column_axes: POST body works and never offers a one-value key",
        axp.status_code == 200
        and "collection" not in [a["key"] for a in axp.json().get("axes", [])],
        f"HTTP {axp.status_code} {axp.text[:200]}",
    )

    st, _ = _nway(col_by="collection")
    check("nway col_by: one shared value is rejected", st == 400, f"HTTP {st}")
    st, body = _nway(col_by="file_name", tab="all")
    check(
        "nway col_by: a field with a value per file keeps the files as columns",
        st == 200 and body["columns_mode"] == "by" and len(body["columns"]) == 2,
        f"HTTP {st} {str((body or {}).get('columns_mode'))}",
    )
    n1, n2 = (c["label"] for c in body["columns"])
    st, pk = _nway(col_by="file_name", col_pick=json.dumps([n2]), tab="all")
    check(
        "nway col_pick: one picked value + the rest as other",
        st == 200 and [c["label"] for c in pk["columns"]] == [n2, "other"],
        f"HTTP {st} {[c['label'] for c in (pk or {}).get('columns', [])]}",
    )
    st, pk = _nway(col_by="file_name", col_pick=json.dumps([n2, n1]), tab="all")
    check(
        "nway col_pick: picked values keep the order given",
        st == 200 and [c["label"] for c in pk["columns"]] == [n2, n1],
        f"HTTP {st}",
    )
    st, _ = _nway(col_by="file_name", col_pick=json.dumps([n2]), col_rest="drop")
    check(
        "nway col_pick: one value with the rest dropped is rejected",
        st == 400,
        f"HTTP {st}",
    )
    st, _ = _nway(col_by="file_name", col_pick="not json")
    check("nway col_pick: bad JSON is rejected", st == 400, f"HTTP {st}")
    st, _ = _nway(col_by="file_name", col_presence="bogus")
    check("nway col_presence: bad value is rejected", st == 400, f"HTTP {st}")

    post = lambda groups: requests.post(
        f"{BASE_URL}/api/bin_sim/nway/columns",
        json={"collection": COLLECTION, "groups": groups},
        timeout=60,
    )
    pv = requests.post(
        f"{BASE_URL}/api/bin_sim/nway/columns",
        json={
            "collection": COLLECTION,
            "preview": True,
            "groups": [
                {
                    "label": "A",
                    "queries": [
                        {"md5": file_md5},
                        {"md5": file_md5_2},
                        {"md5": file_md5},
                    ],
                },
                {"label": "B", "queries": [{}]},
            ],
            "within": [f"{COLLECTION}:{file_md5}"],
        },
        timeout=60,
    )
    pvj = pv.json() if pv.status_code == 200 else {}
    check(
        "nway columns: preview unions queries, honours within, saves nothing",
        pv.status_code == 200
        and pvj.get("groups")
        == [{"label": "A", "files": 1}, {"label": "B", "files": 0}]
        and "id" not in pvj,
        f"HTTP {pv.status_code} {pv.text[:200]}",
    )
    smp = pvj.get("sample") or []
    check(
        "nway columns: preview lists the matched files with their groups",
        len(smp) == 1 and smp[0].get("groups") == [0] and smp[0].get("name"),
        str(smp)[:200],
    )
    vr = requests.get(
        f"{BASE_URL}/api/bin_sim/nway/values",
        params={"collection": COLLECTION, "field": "tag", "limit": 5},
        timeout=60,
    )
    vals = vr.json().get("values") if vr.status_code == 200 else None
    check(
        "nway values: tag autocomplete returns value/files rows",
        isinstance(vals, list) and all({"value", "files"} <= set(v) for v in vals),
        f"HTTP {vr.status_code} {vr.text[:200]}",
    )
    check(
        "nway values: unknown field is rejected",
        requests.get(
            f"{BASE_URL}/api/bin_sim/nway/values",
            params={"collection": COLLECTION, "field": "bogus"},
            timeout=60,
        ).status_code
        == 400,
    )
    check(
        "nway columns: one group is rejected",
        post([{"label": "A", "query": {"md5": file_md5}}]).status_code == 400,
    )
    check(
        "nway columns: an empty query is rejected",
        post(
            [
                {"label": "A", "query": {"md5": file_md5}},
                {"label": "B", "query": {"md5": "0" * 32}},
            ]
        ).status_code
        == 400,
    )
    res = post(
        [
            {"label": "A", "query": {"md5": file_md5}},
            {"label": "B", "query": {"md5": file_md5_2}},
        ]
    )
    ok = res.status_code == 200 and res.json().get("files") == 2
    check(
        "nway columns: two queries are saved",
        ok,
        f"HTTP {res.status_code} {res.text[:200]}",
    )
    if not ok:
        return
    sid = res.json()["id"]
    st, body = _nway_set(sid, tab="all", limit=1000)
    check(
        "nway col_set: two columns compared",
        st == 200 and body["columns_mode"] == "by" and len(body["columns"]) == 2,
        f"HTTP {st}",
    )
    check(
        "nway col_set: groups keep their order and labels",
        [c["label"] for c in body["columns"]] == ["A", "B"]
        and all(c["kind"] == "query" for c in body["columns"]),
        str([(c["label"], c["kind"]) for c in body["columns"]]),
    )
    _, only_a = _nway_set(sid, tab="unique", side="a", limit=1000)
    _, only_b = _nway_set(sid, tab="unique", side="b", limit=1000)
    _, both = _nway_set(sid, tab="core", limit=1000)
    total = len(only_a["items"]) + len(only_b["items"]) + len(both["items"])
    check(
        "nway col_set: both + A only + B only cover every row",
        total == body["total"],
        f"{total} vs {body['total']}",
    )
    st, _ = _nway_set("deadbeef0000")
    check("nway col_set: unknown id is 404", st == 404, f"HTTP {st}")


def _nway_set(sid, **params):
    resp = requests.get(
        f"{BASE_URL}/api/bin_sim/nway",
        params={"col_set": sid, **params},
        timeout=60,
    )
    try:
        return resp.status_code, resp.json()
    except ValueError:
        return resp.status_code, None


def test_nway_function_meta():
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3c-quater – N-way function set hero (meta endpoint)", BOLD))
    print(_color(f"{'='*60}", CYAN))

    if not file_md5 or not file_md5_2:
        print(_color("\n[SKIP] Need two binaries – meta checks skipped.", YELLOW))
        return
    # a fresh min_features forces a base load, which reports its progress
    st, _ = _nway(mode="virtual", min_features=7, progress_id="progtest00001")
    pr = requests.get(
        f"{BASE_URL}/api/bin_sim/nway/progress",
        params={"id": "progtest00001"},
        timeout=60,
    ).json()
    check(
        "nway progress: a base load reports fraction and label",
        st == 200 and 0 <= pr.get("fraction", -1) <= 1 and bool(pr.get("label")),
        f"status={st} progress={pr}",
    )
    _, core = _nway(tab="core", scope="all", limit=1000)
    row = next(iter((core or {}).get("items", [])), None)
    if not row:
        print(_color("\n[SKIP] No shared row – meta checks skipped.", YELLOW))
        return
    fids = [f for f in row["cells"].values() if isinstance(f, str)]
    url = f"{BASE_URL}/api/nway/function/meta"
    get = lambda **kw: requests.get(url, params=kw, timeout=60)

    r = get(fids=",".join(fids))
    m = r.json() if r.status_code == 200 else {}
    coh = m.get("cohesion") or {}
    n = len(fids)
    check(
        "nway meta: name, source, prototype, counts and links are served",
        r.status_code == 200
        and m.get("name_source") in ("analyst", "majority", "tag", "fallback")
        and m["counts"]["functions"] == n
        and m["counts"]["files"] == 2
        and m["prototype"]["return_type"]
        and m["links"]["kind"] == "set"
        and m["links"]["nway"]["files"] == 2,
        f"HTTP {r.status_code} {str(m)[:200]}",
    )
    check(
        "nway meta: cohesion reports min <= median <= max and counts unscored pairs",
        coh.get("total_pairs") == n * (n - 1) // 2
        and coh["scored_pairs"] <= coh["total_pairs"]
        and 0 <= coh["min"] <= coh["median"] <= coh["max"] <= 1,
        str(coh),
    )

    # Naming order: an analyst name outranks everything, and resetting drops it.
    rename = lambda name: requests.post(
        f"{BASE_URL}/api/notes/rename",
        json={"func_ids": fids, "name": name, "owner": "user"},
        timeout=30,
    )
    rename("meta_analyst_fn")
    named = get(fids=",".join(fids)).json()
    check(
        "nway meta: analyst name wins (name_source=analyst)",
        named.get("name") == "meta_analyst_fn"
        and named.get("name_source") == "analyst",
        str(named.get("name")),
    )
    rename("")
    again = get(fids=",".join(fids)).json()
    check(
        "nway meta: resetting the name falls back to a derived source",
        again.get("name") != "meta_analyst_fn"
        and again.get("name_source") != "analyst",
        str(again.get("name_source")),
    )

    # The URL never names the set: fx_name is ignored.
    forged = get(fids=",".join(fids), fx_name="<img src=x onerror=alert(1)>").json()
    check(
        "nway meta: a forged fx_name changes nothing",
        forged.get("name") == again.get("name"),
        str(forged.get("name")),
    )

    # A long list rides a short id.
    sid = requests.post(
        f"{BASE_URL}/api/nway/function/set", json={"fids": fids}, timeout=30
    ).json()
    via_set = get(set=sid.get("id", "")).json()
    check(
        "nway meta: set= resolves a stored function list",
        via_set.get("fids") == m.get("fids") and sid.get("ttl"),
        str(sid),
    )
    check("nway meta: unknown set is a 404", get(set="nope").status_code == 404)
    check(
        "nway meta: bad ref is a 400", get(ref="x:y", fids=fids[0]).status_code == 400
    )
    check(
        "nway meta: unknown function is a 404",
        get(fids=f"{COLLECTION}:func:{'a' * 32}:1").status_code == 404,
    )
    r = get(ref="nway:2:0", fids=",".join(fids))
    check(
        "nway meta: nway ref keeps the row's functions",
        r.status_code == 200 and r.json()["links"]["kind"] == "nway",
        f"HTTP {r.status_code}",
    )

    # One function: no pairs, cohesion is empty, the parent link is the file.
    one = get(fids=fids[0]).json()
    check(
        "nway meta: one function has no cohesion and one file",
        one.get("cohesion") is None and one["counts"]["files"] == 1,
        str(one)[:200],
    )
    # The graph of a one-file set: neighbors accept solo=1.
    r = requests.get(
        f"{BASE_URL}/api/bin_sim/nway/neighbors",
        params={
            "md5s": f"{COLLECTION}:{file_md5}",
            "solo": "1",
            "fids": fids[0],
            "role": "callees",
        },
        timeout=60,
    )
    check(
        "nway neighbors: solo=1 graphs a set in one file",
        r.status_code == 200 and "items" in r.json(),
        f"HTTP {r.status_code} {r.text[:120]}",
    )


def _check_lineage_tmove(base, url):
    """`tmove` places a node before another's day in the answer only: stored dates stay."""
    p = {**base, "order": "time", "tfield": "entry_date"}

    def get(**extra):
        r = requests.get(url, params={**p, **extra}, timeout=60)
        d = r.json() if r.status_code == 200 else {}
        return r.status_code, d, {x["id"]: x for x in d.get("nodes", [])}

    _, d0, n0 = get()
    first, last = sorted(n0, key=lambda k: n0[k]["rank"])[:2]
    check(
        "nway lineage time: every node has time_move and t_moved keys",
        n0
        and all("time_move" in x and x["t_moved"] is None for x in n0.values())
        and d0.get("tmove") == [],
        str(list(n0.values())[:1])[:300],
    )
    # by md5: any node id, member file id or md5 names a node
    code, d1, n1 = get(tmove=f"{last.rsplit(':', 1)[-1]},{first}")
    check(
        "nway lineage tmove: the moved node ranks first, echoed, own date kept",
        code == 200
        and n1[last]["rank"] == 0
        and n1[last]["t"] < n1[first]["t"]
        and d1.get("tmove") == [[last, first]]
        and n1[last]["t_moved"] == {"before": first, "t0": n0[last]["t"]}
        and n1[first]["t_moved"] is None,
        f"HTTP {code} {d1.get('tmove')} {[(k, x.get('rank'), x.get('t')) for k, x in n1.items()]}",
    )
    check("nway lineage tmove: stored dates unchanged", get()[1] == d0)
    for bad in (first, f"{first},{first}", f"{first},{'0' * 32}"):
        check(f"nway lineage tmove: {bad[:20]}... is a 400", get(tmove=bad)[0] == 400)


def _check_lineage_intel(base, url, first):
    """tsrc=intel reads the cached ext cards (stubs here, nothing is sent out)."""
    from bsimvis.app.services.index_service import parse_timestamp
    from bsimvis.app.services.redis_client import get_redis

    r = get_redis()
    second = f"{COLLECTION}:{file_md5_2}"
    keys = {
        f"{COLLECTION}:file:{file_md5_2}:ext:mb": {
            "source": "mb",
            "found": True,
            "first_seen": "2020-01-02 00:00:00",
        },
        # a VT date after our own upload is not a sighting
        f"{COLLECTION}:file:{file_md5}:ext:vt": {
            "source": "vt",
            "found": True,
            "first_seen": "2000-01-01 00:00:00",
            "submitted_at": parse_timestamp("1999-01-01"),
        },
    }
    for k, v in keys.items():
        r.set(k, json.dumps(v))
    try:
        p = {**base, "order": "time", "tfield": "first_seen"}
        res = requests.get(url, params={**p, "tsrc": "intel"}, timeout=60)
        t = res.json() if res.status_code == 200 else {}
        tn = {x["id"]: x for x in t.get("nodes", [])}
        check(
            "nway lineage tsrc=intel: card dates fill undated files, with their source",
            res.status_code == 200
            and t.get("tsrc") == "intel"
            and tn.get(second, {}).get("t") == parse_timestamp("2020-01-02 00:00:00")
            and tn[second]["t_src"] == "mb"
            and tn[first]["t_src"] == "meta"
            and file_md5 in t.get("files_by_coll", {}).get(COLLECTION, []),
            f"HTTP {res.status_code} {str(tn)[:300]}",
        )
        res = requests.get(url, params=p, timeout=60)
        tn = {x["id"]: x for x in res.json().get("nodes", [])}
        check(
            "nway lineage tsrc=meta (default): cards ignored",
            tn.get(second, {}).get("t") is None and "t_src" not in tn.get(second, {}),
        )
        res = requests.get(url, params={**p, "tsrc": "x"}, timeout=60)
        check("nway lineage: bad tsrc is a 400", res.status_code == 400)
    finally:
        r.delete(*keys)


def test_nway_lineage():
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3c-quater – N-way lineage tree", BOLD))
    print(_color(f"{'='*60}", CYAN))

    # The pure part (3+ files, MST, recall evidence) runs on synthetic input.
    from bsimvis.app.services import nway_lineage_service

    try:
        nway_lineage_service.demo()
        check("nway lineage: pure service demo", True)
    except AssertionError as e:
        check("nway lineage: pure service demo", False, repr(e))

    if not file_md5 or not file_md5_2:
        print(_color("\n[SKIP] Need two binaries – lineage endpoint skipped.", YELLOW))
        return
    base = {"collection": COLLECTION, "md5s": f"{file_md5},{file_md5_2}"}
    url = f"{BASE_URL}/api/bin_sim/nway/lineage"
    got = {}
    for order in ("tree", "chain", "star"):
        r = requests.get(url, params={**base, "order": order}, timeout=60)
        got[order] = r.json() if r.status_code == 200 else {}
        t = got[order]
        n = {x["id"]: x["functions"] for x in t.get("nodes", [])}
        check(
            f"nway lineage {order}: N-1 edges, connected, counts match nodes",
            r.status_code == 200
            and len(t["edges"]) == len(n) - 1 == 1
            and {e["child"] for e in t["edges"]} | {t["root"]} == set(n)
            and all(
                n[e["child"]] == e["shared"] + e["gained"]
                and n[e["parent"]] == e["shared"] + e["lost"]
                and e["recall_suspect"] <= e["gained"] + e["lost"]
                for e in t["edges"]
            ),
            f"HTTP {r.status_code} {str(t)[:200]}",
        )
    check(
        "nway lineage: the three orders share one edge shape",
        len({tuple(sorted(e)) for t in got.values() for e in t.get("edges", [])}) == 1,
    )
    try:
        for t in got.values():
            nway_lineage_service.check_invariants(t)
        ok = all(t["partitions"] and "core" in t for t in got.values())
    except (AssertionError, KeyError, TypeError) as e:
        ok = repr(e)
    check(
        "nway lineage: partitions and by_file add up for every order",
        ok is True,
        str(ok),
    )
    check(
        "nway lineage: reuse classes present (none for 2 files: always tree-connected)",
        all(
            "reuse" in t and t["reuse_total"] == 0 and not t["reuse_skipped"]
            for t in got.values()
        ),
    )
    r = requests.get(url, params={**base, "file": file_md5}, timeout=60)
    check(
        "nway lineage: file= is accepted",
        r.status_code == 200 and "by_file_for" in r.json(),
    )
    r = requests.get(url, params={**base, "root": file_md5_2}, timeout=60)
    check(
        "nway lineage: root= picks the root",
        r.status_code == 200 and r.json()["root"] == f"{COLLECTION}:{file_md5_2}",
    )
    r = requests.get(url, params={**base, "order": "bogus"}, timeout=60)
    check("nway lineage: bad order is a 400", r.status_code == 400)
    # order=time: parents rank before children, nodes carry the live date of tfield.
    # Only the first upload carries first_seen: the second file is undated and ranks last.
    from bsimvis.app.services.index_service import parse_timestamp

    first = f"{COLLECTION}:{file_md5}"
    want_t = {
        "first_seen": lambda tn: tn[first]["t"] == parse_timestamp(UPLOAD_FIRST_SEEN)
        and all(x["t"] is None for i, x in tn.items() if i != first)
        and tn[first]["rank"] == 0,
        "entry_date": lambda tn: all(isinstance(x["t"], int) for x in tn.values()),
    }
    for tf in ("first_seen", "entry_date"):
        r = requests.get(
            url, params={**base, "order": "time", "tfield": tf}, timeout=60
        )
        t = r.json() if r.status_code == 200 else {}
        tn = {x["id"]: x for x in t.get("nodes", [])}
        check(
            f"nway lineage time ({tf}): parents dated first, ranks 0..N-1, dates set",
            r.status_code == 200
            and t["order"] == "time"
            and t["tfield"] == tf
            and sorted(x["rank"] for x in tn.values()) == list(range(len(tn)))
            and all(
                tn[e["parent"]]["rank"] < tn[e["child"]]["rank"] for e in t["edges"]
            )
            and tn[t["root"]]["rank"] == 0
            and want_t[tf](tn)
            and all(x["time_inversion"] in (True, False) for x in tn.values()),
            f"HTTP {r.status_code} {str(t)[:300]}",
        )
        try:
            nway_lineage_service.check_invariants(t)
            ok = True
        except (AssertionError, KeyError, TypeError) as e:
            ok = repr(e)
        check(f"nway lineage time ({tf}): partitions add up", ok is True, str(ok))
    r = requests.get(url, params={**base, "order": "time", "tfield": "x"}, timeout=60)
    check("nway lineage: bad tfield is a 400", r.status_code == 400)
    _check_lineage_intel(base, url, first)
    _check_lineage_tmove(base, url)
    r = requests.get(url, params={**base, "root": "0" * 32}, timeout=60)
    check("nway lineage: unknown root is a 400", r.status_code == 400)
    r = requests.get(url, params={**base, "order": "tree"}, timeout=60)
    check(
        "nway lineage: read-only, repeat call answers the same",
        r.status_code == 200 and r.json() == got["tree"],
    )
    _check_lineage_rows(base, url, got["tree"])
    _check_lineage_groups(base, url, got["tree"])
    _check_lineage_twins(base, url, got["tree"])
    _check_nway_lineage_order(got["tree"])


def _check_lineage_rows(base, url, tree):
    """Lineage `rows` are every row; `match` is the /nway row filter of the same params."""
    rows = tree.get("rows") or {}
    n = rows.get("n", -1)
    vprint(
        "lineage sample:",
        json.dumps(
            {
                "rows": {
                    k: v[:3] if isinstance(v, list) else v for k, v in rows.items()
                },
                "regions": tree.get("regions"),
                "counts": tree.get("counts"),
                "nodes": tree.get("nodes"),
            }
        ),
    )
    keys = ("fid", "fids", "name", "mask", "role", "region", "library", "weight")
    check(
        "nway lineage rows: column-wise lists of n entries each",
        n > 0 and all(len(rows.get(k) or []) == n for k in keys + ("match",)),
        str({k: len(rows.get(k) or []) for k in keys})[:200],
    )
    # the lineage defaults to scope=code (library rows are not a node's code)
    _, every = _nway(tab="all", scope=base.get("scope", "code"), limit=1)
    check(
        "nway lineage rows: n is every row of the set (the tree ignores filters)",
        every and n == every["total"],
        f"{n} vs {every and every['total']}",
    )
    ids = [x["id"] for x in tree.get("nodes", [])]
    check(
        "nway lineage rows: mask is hex, bit i = nodes[i] holds the fids' file",
        n > 0
        and all(
            {ids[i] for i in range(len(ids)) if int(m, 16) >> i & 1}
            == {
                f"{f.partition(':func:')[0]}:{f.partition(':func:')[2].partition(':')[0]}"
                for f in fs
            }
            for m, fs in zip(rows["mask"], rows["fids"])
        )
        and all(f == fs[0] for f, fs in zip(rows["fid"], rows["fids"])),
        str(list(zip(rows.get("mask", []), rows.get("fid", [])))[:3]),
    )
    check(
        "nway lineage regions: every row region is described, with label and kind",
        all(g in tree.get("regions", {}) for g in rows.get("region", []) if g)
        and all(
            set(v) == {"label", "kind"} for v in (tree.get("regions") or {}).values()
        ),
        str(tree.get("regions"))[:200],
    )
    _, page = _nway(tab="core", scope="code", limit=1)
    check(
        "nway lineage counts: same tab counts as /nway",
        page and tree.get("counts") == page["counts"],
        f"{tree.get('counts')} vs {page and page['counts']}",
    )
    q = next((x[:3] for x in rows.get("name", []) if len(x) >= 3), "fun").lower()
    for params in (
        {},
        {"tab": "all", "scope": "all"},
        {"tab": "unique", "scope": "all", "q": q},
        {"tab": "all", "scope": "all", "feat_min": 10},
    ):
        r = requests.get(url, params={**base, **params}, timeout=60)
        _, page = _nway(limit=1, **params)
        got = r.json()["rows"]["match"] if r.status_code == 200 else None
        check(
            f"nway lineage rows: match counts the /nway filtered rows {params}",
            got is not None and page and sum(got) == page["total"],
            f"{got and sum(got)} vs {page and page.get('total')}",
        )


def _check_lineage_groups(base, url, tree):
    """`group=<lens preset>`: the /nway groups of the first level, rows.group = a row's deepest one."""
    check(
        "nway lineage groups: none without a group param",
        "groups" not in tree and "group" not in tree.get("rows", {}),
    )
    # the table's own grouping params (its client defaults)
    table = {
        "tab": "all",
        "scope": "code",
        "group_merge": "name,call",
        "group_sort": "lanes",
        "group_lane_link": 0.5,
        "group_lane_tier": 0.8,
        "group_lane_fold": 3,
    }
    q = next((x[:3] for x in tree["rows"]["name"] if len(x) >= 3), "fun").lower()
    for group in ("region,role", "lane,region", "presence,region", "role,region"):
        for extra in ({}, {"q": q}):
            params = {**table, **extra, "group": group}
            r = requests.get(url, params={**base, **params}, timeout=60)
            t = r.json() if r.status_code == 200 else {}
            _, page = _nway(**params, group_open="all", limit=0)
            listed, rows = t.get("groups") or [], t.get("rows") or {}
            idx, match = rows.get("group") or [], rows.get("match") or []
            ng = (page or {}).get("groups") or {}
            vprint(
                f"lineage groups {group} {extra}:",
                json.dumps([[g["id"], g.get("label"), g["rows"]] for g in listed]),
            )
            check(
                f"nway lineage groups {group} {extra}: the /nway groups, same meta",
                r.status_code == 200
                and t.get("group") == group
                and t.get("nfiles") == 2
                and listed
                and all(g == ng.get(g["id"]) for g in listed),
                f"HTTP {r.status_code} {[g['id'] for g in listed]} vs {list(ng)}",
            )
            check(
                f"nway lineage groups {group} {extra}: a matching row has a group, a filtered one none",
                len(idx) == rows.get("n")
                and all(
                    (i is not None) == bool(m) and (i is None or 0 <= i < len(listed))
                    for i, m in zip(idx, match)
                ),
            )
            first = {g["id"] for g in listed}
            check(
                f"nway lineage groups {group} {extra}: first level only, top groups split the matching rows",
                all(set(g["path"]) <= first for g in listed)
                and sum(g["rows"] for g in listed if len(g["path"]) == 1) == sum(match),
                str([(g["id"], g["rows"]) for g in listed]),
            )
            held = {listed[i]["id"] for i in idx if i is not None}
            kind = {g["id"]: g.get("kind") for g in listed}
            check(
                f"nway lineage groups {group} {extra}: a tier / fold never holds rows beside its own sub-groups",
                not any(
                    p in held and kind[p] in ("tier", "fold")
                    for g in listed
                    if g["id"] in held
                    for p in g["path"][:-1]
                ),
                str(sorted(held)),
            )
    r = requests.get(url, params={**base, "group": "bogus"}, timeout=60)
    check("nway lineage groups: a bad group is a 400", r.status_code == 400)


def _check_lineage_twins(base, url, tree):
    """columns=twins: nodes are twin columns with their member files."""
    r = requests.get(url, params={**base, "columns": "twins"}, timeout=60)
    check(
        "nway lineage twins: the fixture pair is one twin column, too few nodes -> 400",
        r.status_code == 400,
        f"HTTP {r.status_code}",
    )
    _, tw = _nway(tab="all", scope="all", limit=1, columns="twins")
    twin = (tw or {"columns": [{}]})["columns"][0].get("id")
    r = requests.get(
        url,
        params={**base, "columns": "twins", "col_open": json.dumps([twin])},
        timeout=60,
    )
    t = r.json() if r.status_code == 200 else {}
    check(
        "nway lineage twins: opened twin -> one node per file column, members set",
        t.get("columns_mode") == "twins"
        and len(t["nodes"]) == 2
        and all(x["id"].startswith(twin + "/") for x in t["nodes"])
        and sorted(m for x in t["nodes"] for m in x["members"])
        == sorted(x["id"] for x in tree["nodes"])
        and all(x["file_name"] for x in t["nodes"]),
        f"HTTP {r.status_code} {str(t.get('nodes'))[:300]}",
    )
    _, op = _nway(
        tab="all", scope="all", limit=1, columns="twins", col_open=json.dumps([twin])
    )
    check(
        "nway lineage twins: node path = its /nway column's path (same colours)",
        t
        and op
        and [x["path"] for x in t["nodes"]]
        == [c.get("path") or [] for c in op["columns"]]
        and t["nodes"][0]["path"],
        f"{[x.get('path') for x in t.get('nodes', [])]}",
    )
    check(
        "nway lineage twins: same edge counts as the file tree",
        t
        and [(e["gained"], e["lost"], e["shared"]) for e in t["edges"]]
        == [(e["gained"], e["lost"], e["shared"]) for e in tree["edges"]]
        and t["rows"]["n"] == tree["rows"]["n"],
        f"{t.get('edges')} vs {tree.get('edges')}",
    )
    check(
        "nway lineage files: a file node has members = [its id]",
        all(x["members"] == [x["id"]] for x in tree.get("nodes", [])),
    )


def _check_nway_lineage_order(tree):
    """/nway order=lineage: columns in lineage DFS order, column_parents, born groups."""
    st, body = _nway(tab="all", scope="all", limit=0, order="lineage")
    cols = [c["id"] for c in (body or {}).get("columns", [])]
    vprint("order=lineage sample:", cols, (body or {}).get("column_parents"))
    check(
        "nway order=lineage: root first, column_parents = the lineage tree",
        st == 200
        and body.get("order") == "lineage"
        and cols[0] == tree["root"]
        and body["column_parents"]
        == {
            tree["root"]: None,
            **{e["child"]: e["parent"] for e in tree["edges"]},
        },
        f"HTTP {st} {cols} {body and body.get('column_parents')}",
    )
    check(
        "nway order=lineage: row masks follow the new column order",
        body
        and all(
            {cols[i] for i in range(len(cols)) if x["mask"] >> i & 1} == set(x["cells"])
            for x in body["items"]
        ),
    )
    other = next(c for c in cols if c != tree["root"]) if len(cols) > 1 else None
    _, flip = _nway(tab="all", scope="all", limit=1, order="lineage", root=other)
    check(
        "nway order=lineage: root= puts that file first",
        flip and [c["id"] for c in flip["columns"]] == [other, tree["root"]],
        str(flip and [c["id"] for c in flip["columns"]]),
    )
    _, plain = _nway(tab="all", scope="all", limit=1)
    check(
        "nway order=lineage: absent by default (no column_parents, no order)",
        plain and "column_parents" not in plain and "order" not in plain,
    )
    check(
        "nway order=lineage: column base = its index in the default order",
        plain
        and body
        and [plain["columns"][c["base"]]["id"] for c in body["columns"]] == cols,
    )
    _, tw = _nway(tab="all", scope="all", limit=1, columns="twins", order="lineage")
    check(
        "nway order=lineage: a single twin column has no lineage to order by",
        tw and "column_parents" not in tw and len(tw["columns"]) == 1,
    )
    _, born = _nway(
        tab="all",
        scope="all",
        limit=0,
        order="lineage",
        group="delta",
        group_open="all",
    )
    gs = (born or {}).get("groups", {})
    rows = [x for x in (born or {}).get("items", []) if not x.get("header")]
    want = {
        f"born:{c}": sum(1 for x in rows if x["mask"] & -x["mask"] == 1 << i)
        for i, c in enumerate(cols)
    }
    check(
        "nway order=lineage group=delta: born groups, one per column, first holder wins",
        gs
        and all(g["kind"] == "born" for g in gs.values())
        and {g: m["rows"] for g, m in gs.items()}
        == {k: v for k, v in want.items() if v}
        and gs.get(f"born:{cols[0]}", {}).get("label", "").startswith("In the root, ")
        and all(
            m["label"].startswith("Born in ")
            for g, m in gs.items()
            if g != f"born:{cols[0]}"
        )
        and all(
            x["g"] == f"born:{cols[(x['mask'] & -x['mask']).bit_length() - 1]}"
            for x in rows
        ),
        str({g: (m["rows"], m["label"]) for g, m in gs.items()})[:300],
    )
    _, delta = _nway(tab="all", scope="all", limit=1, group="delta")
    check(
        "nway group=delta without order=lineage: unchanged delta groups",
        delta and all(g["kind"] == "delta" for g in delta["groups"].values()),
    )


def test_nway_diff():
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3c-ter – N-way file diff (stored path)", BOLD))
    print(_color(f"{'='*60}", CYAN))

    if not file_md5 or not file_md5_2:
        print(_color("\n[SKIP] Need two binaries – nway checks skipped.", YELLOW))
        return

    status, core = _nway(tab="core", scope="all", limit=1000)
    if not check("nway: pair is served", status == 200 and core, f"HTTP {status}"):
        return
    check(
        "nway: columns are the two requested files",
        [c["md5"] for c in core["columns"]] == [file_md5, file_md5_2],
        str(core["columns"]),
    )
    _nc = [i["name_conflict"] for i in core["items"] if i.get("name_conflict")]
    check(
        "nway name_conflict: 2+ Ghidra names, no FUN_, spread in (0, 1]",
        all(
            len(c["names"]) >= 2
            and not any(n.startswith(("FUN_", "FID_conflict")) for n, _ in c["names"])
            and 0 < c["spread"] <= 1
            for c in _nc
        ),
        str(_nc[:3]),
    )

    # An analyst rename survives re-matching and resets cleanly.
    _first = next(iter(core["items"]), None)
    if _first:
        _rf = [f for f in _first["cells"].values() if isinstance(f, str)]
        _rn = lambda name: requests.post(
            f"{BASE_URL}/api/notes/rename",
            json={"func_ids": _rf, "name": name, "owner": "llm"},
            timeout=30,
        )
        _rn_resp = _rn("analyst_renamed_fn")
        _, _rb = _nway(tab="core", scope="all", limit=1000)
        _hit = next(
            (i for i in _rb["items"] if i["cells"] == _first["cells"]),
            {},
        )
        check(
            "nway rename: row carries the analyst name",
            _rn_resp.status_code == 200
            and _hit.get("name") == "analyst_renamed_fn"
            and _hit.get("user_named") == "llm",
            f"HTTP {_rn_resp.status_code} {str(_hit)[:200]}",
        )
        check(
            "nway name_conflict: an analyst name is never a conflicting name",
            not any(
                n == "analyst_renamed_fn"
                for n, _ in (_hit.get("name_conflict") or {}).get("names", [])
            ),
            str(_hit.get("name_conflict")),
        )
        _rn("")
        _, _rb = _nway(tab="core", scope="all", limit=1000)
        _hit = next((i for i in _rb["items"] if i["cells"] == _first["cells"]), {})
        check(
            "nway rename: empty name resets to the derived one",
            _hit.get("name") != "analyst_renamed_fn" and not _hit.get("user_named"),
            str(_hit)[:200],
        )

    # AI suggest names the row's stripped neighbours first; that lookup never errors.
    if _first:
        _sg = lambda fids: requests.post(
            f"{BASE_URL}/api/notes/rename/suggest", json={"func_ids": fids}, timeout=180
        )
        _sg_none = _sg([f"{COLLECTION}:func:{'0' * 32}:00000000"])
        _sg_row = _sg(_rf)
        check(
            "rename suggest: unknown function is a 404, a real row a name or an LLM error",
            _sg_none.status_code == 404
            and (
                (_sg_row.status_code == 200 and _sg_row.json().get("name"))
                or _sg_row.status_code == 502
            ),
            f"HTTP {_sg_none.status_code} / {_sg_row.status_code} {_sg_row.text[:200]}",
        )

    # The name is searchable, batch-settable, and every change is kept in history.
    if _first:
        _bn = requests.post(
            f"{BASE_URL}/api/notes/rename",
            json={"renames": [{"func_ids": _rf, "name": "Analyst_Batch_Fn"}]},
            timeout=30,
        )
        _fsearch = lambda **kw: requests.get(
            f"{BASE_URL}/api/function/search",
            params={"collection": COLLECTION, "limit": 50, **kw},
            timeout=30,
        ).json()
        _by_user = _fsearch(user_name="analyst_batch_fn")
        _by_name = _fsearch(function_name="analyst_batch_fn")
        _got = lambda b: {f.get("function_id") for f in b.get("functions", [])}
        check(
            "function search: user_name and function_name find the analyst name",
            _bn.status_code == 200
            and _got(_by_user) >= {f for f in _rf if f.startswith(COLLECTION)}
            and _got(_by_name) == _got(_by_user),
            f"HTTP {_bn.status_code} {len(_got(_by_user))}/{len(_got(_by_name))}",
        )
        requests.post(
            f"{BASE_URL}/api/notes/rename",
            json={"func_ids": _rf, "name": ""},
            timeout=30,
        )
        check(
            "function search: clearing the name drops it from the index",
            not _got(_fsearch(user_name="analyst_batch_fn")),
        )

    # Call-graph neighbors of a row come back regrouped into rows.
    if _first:
        _fids = ",".join(f for f in _first["cells"].values() if isinstance(f, str))
        _base = {"collection": COLLECTION, "md5s": f"{file_md5},{file_md5_2}"}
        for _role in ("callees", "callers"):
            _r = requests.get(
                f"{BASE_URL}/api/bin_sim/nway/neighbors",
                params={**_base, "fids": _fids, "role": _role},
                timeout=60,
            )
            _b = _r.json() if _r.status_code == 200 else {}
            check(
                f"nway neighbors {_role}: items reach at most the row's files",
                _r.status_code == 200
                and all(1 <= i["support"] <= _b["of"] for i in _b["items"]),
                f"HTTP {_r.status_code} {str(_b)[:200]}",
            )
        _r = requests.get(
            f"{BASE_URL}/api/bin_sim/nway/neighbors",
            params={**_base, "fids": _fids, "role": "cocallers"},
            timeout=60,
        )
        _b = _r.json() if _r.status_code == 200 else {}
        _sh = [i["shared"] for i in _b.get("items", [])]
        check(
            "nway neighbors cocallers: ranked by shared callees, never the focus row",
            _r.status_code == 200
            and _sh == sorted(_sh, reverse=True)
            and all(
                i["parents"] and i["shared"] == len(i["parents"]) for i in _b["items"]
            )
            and all(i["cells"] != _first["cells"] for i in _b["items"] if "cells" in i)
            and isinstance(_b.get("hubs"), list),
            f"HTTP {_r.status_code} {str(_b)[:200]}",
        )
        _r = requests.get(
            f"{BASE_URL}/api/bin_sim/nway/neighbors",
            params={**_base, "fids": _fids, "role": "bogus"},
            timeout=30,
        )
        check("nway neighbors rejects unknown role", _r.status_code == 400)
        _r = requests.get(
            f"{BASE_URL}/api/bin_sim/nway/neighbors",
            params={**_base, "fids": _fids, "role": "callees", "depth": 3},
            timeout=60,
        )
        _b = _r.json() if _r.status_code == 200 else {}
        _lv = _b.get("levels", [])
        _seen = set()
        _ok = bool(_lv) and _b.get("items") == _lv[0]
        for _i, _level in enumerate(_lv):
            _keys = {i["key"] for i in _level}
            # every row first appears once, and its parents sit one hop earlier
            _ok = _ok and not (_keys & _seen) and all(i["parents"] for i in _level)
            _seen |= _keys
        check(
            "nway neighbors depth=3: levels are disjoint and capped",
            _r.status_code == 200
            and _ok
            and sum(map(len, _lv)) <= max(60, len(_lv[0])),
            f"HTTP {_r.status_code} levels={[len(x) for x in _lv]}",
        )
        _r = requests.get(
            f"{BASE_URL}/api/bin_sim/nway/neighbors",
            params={**_base, "fids": _fids, "depth": "x"},
            timeout=30,
        )
        check("nway neighbors rejects non-integer depth", _r.status_code == 400)

        # Inline function diff of the row: facets, matrix, consensus code.
        _fx = f"{BASE_URL}/api/bin_sim/nway/facets"
        _r = requests.get(_fx, params={**_base, "fids": _fids}, timeout=120)
        _b = _r.json() if _r.status_code == 200 else {}
        _nf = len(_fids.split(","))
        _cons = _b.get("consensus") or {}
        check(
            "nway facets: one function entry, matrix row and mask bit per function",
            _r.status_code == 200
            and len(_b["functions"]) == _nf
            and [f["letter"] for f in _b["functions"][:2]] == ["A", "B"][:_nf]
            and len(_b["similarity"]) == _nf
            and all(len(x) == _nf for x in _b["similarity"])
            and all(
                len(i["mask"]) == _nf and i["count"] == i["mask"].count("1")
                for f in _b["facets"]
                for i in f["items"]
            )
            and {"strings", "apis", "callees", "consts"}
            == {f["key"] for f in _b["facets"]},
            f"HTTP {_r.status_code} {str(_b)[:200]}",
        )
        _ref = _b.get("reference")
        check(
            "nway facets: every reference block has a state for every other function",
            _b.get("level") != "full"
            or (
                bool(_cons.get("blocks"))
                and all(
                    set(blk["cells"]) == {str(j) for j in range(_nf) if j != _ref}
                    and all(
                        c["st"] in ("same", "mod", "moved", "restr", "miss")
                        for c in blk["cells"].values()
                    )
                    for blk in _cons["blocks"]
                )
                and set(_cons.get("funcs", {}))
                == {str(j) for j in range(_nf) if j != _ref}
            ),
            str(_cons)[:200],
        )
        _ids = {blk["id"] for blk in _cons.get("blocks", [])}
        check(
            "nway facets: blocks carry hash counts; CFG nodes, edges and matches line up",
            _b.get("level") != "full"
            or (
                all(isinstance(blk.get("hashes"), int) for blk in _cons["blocks"])
                and isinstance(_cons.get("cfg"), dict)
                and all(
                    all(0 <= x < len(g["nodes"]) for e in g["edges"] for x in e)
                    and set(g["match"].values()) <= _ids
                    and all(isinstance(nd["bb"], list) for nd in g["nodes"])
                    for g in _cons["cfg"].values()
                )
                # a reference with a CFG labels every block with its Ghidra blocks
                and (str(_ref) in _cons["cfg"])
                == all("bb" in blk for blk in _cons["blocks"])
            ),
            str(_cons.get("cfg"))[:200],
        )
        _r = requests.get(
            _fx, params={**_base, "fids": _fids, "blocks": "x"}, timeout=30
        )
        check("nway facets: unknown blocks mode is a 400", _r.status_code == 400)
        # Function-set scope: the same fids with no file set.
        _r = requests.get(
            _fx, params={"scope": "functions", "fids": _fids}, timeout=120
        )
        _bf = _r.json() if _r.status_code == 200 else {}
        check(
            "nway facets scope=functions: fids alone give a full matrix and a medoid reference",
            _r.status_code == 200
            and len(_bf["functions"]) == _nf
            and len(_bf["similarity"]) == _nf
            and all(_bf["similarity"][i][i] == 1.0 for i in range(_nf))
            and 0 <= _bf["reference"] < _nf
            and all(f.get("collection") for f in _bf["functions"]),
            f"HTTP {_r.status_code} {str(_bf)[:200]}",
        )
        _r = requests.get(
            _fx,
            params={
                "scope": "functions",
                "fids": _fids.split(",")[0] + ",nope:func:" + "a" * 32 + ":1",
            },
            timeout=30,
        )
        check(
            "nway facets scope=functions: unknown function is a 404",
            _r.status_code == 404,
        )
        _r = requests.get(_fx, params={"scope": "x", "fids": _fids}, timeout=30)
        check("nway facets: unknown scope is a 400", _r.status_code == 400)
        if _b.get("level") == "full":
            _rt = requests.get(
                _fx, params={**_base, "fids": _fids, "blocks": "text"}, timeout=120
            )
            _bt = _rt.json() if _rt.status_code == 200 else {}
            check(
                "nway facets: blocks=text never carries a CFG",
                _rt.status_code == 200
                and _bt.get("blocks_mode") == "text"
                and not (_bt.get("consensus") or {}).get("cfg")
                and not any("bb" in blk for blk in _bt["consensus"]["blocks"]),
                str(_bt.get("blocks_mode")),
            )
            _rc = requests.get(
                _fx, params={**_base, "fids": _fids, "blocks": "cfg"}, timeout=120
            )
            _bc = _rc.json() if _rc.status_code == 200 else {}
            check(
                "nway facets: blocks=cfg answers blocks or names the functions without a CFG",
                _rc.status_code == 200
                and (bool(_bc.get("consensus")) != bool(_bc.get("blocks_error"))),
                str(_bc.get("blocks_error")),
            )
        _r = requests.get(_fx + "/titles", params={**_base, "fids": _fids}, timeout=60)
        _t = _r.json() if _r.status_code == 200 else {}
        check(
            "nway facets titles: answers at once with a status, never waits for the LLM",
            _r.status_code == 200
            and _t.get("status") in ("off", "pending", "ready", "failed")
            and isinstance(_t.get("titles"), dict),
            f"HTTP {_r.status_code} {str(_t)[:200]}",
        )
        _r = requests.get(
            _fx + "/explain",
            params={**_base, "fids": _fids, "block": "B1", "fn": 0},
            timeout=60,
        )
        _t = _r.json() if _r.status_code == 200 else {}
        check(
            "nway facets explain: answers at once with a status, never waits for the LLM",
            _r.status_code == 200
            and _t.get("status") in ("off", "pending", "ready", "failed"),
            f"HTTP {_r.status_code} {str(_t)[:200]}",
        )
        _r = requests.get(_fx + "/summaries", params={"fids": _fids}, timeout=60)
        _t = _r.json() if _r.status_code == 200 else {}
        check(
            "nway facets summaries: map of function id to one line",
            _r.status_code == 200 and isinstance(_t.get("summaries"), dict),
            f"HTTP {_r.status_code} {str(_t)[:200]}",
        )
        check(
            "nway facets: shape flags line up with the functions",
            all(len(s["values"]) == _nf == len(s["off"]) for s in _b.get("shape", [])),
        )
        _r = requests.get(
            _fx, params={**_base, "fids": _fids.split(",")[0]}, timeout=30
        )
        check("nway facets: one function is a 400", _r.status_code == 400)
        _r = requests.get(
            _fx,
            params={**_base, "fids": f"{_fids},{COLLECTION}:func:{'0' * 32}:0x0"},
            timeout=30,
        )
        check("nway facets: unknown function is a 404", _r.status_code == 404)

    # With two files the rows must be the pair diff's own matched / unique rows.
    matched = (_diff_page(file_md5, file_md5_2, "matched") or {}).get("total")
    uniq = sum(
        (_diff_page(file_md5, file_md5_2, t) or {}).get("total", 0)
        for t in ("unique_to_a", "unique_to_b")
    )
    check(
        "nway: core rows equal the pair diff's matched rows",
        core["total"] == matched,
        f"nway={core['total']} pair diff={matched}",
    )
    _, only = _nway(tab="unique", scope="all", limit=1000)
    check(
        "nway: unique rows equal the pair diff's unique rows",
        only and only["total"] == uniq,
        f"nway={only and only['total']} pair diff={uniq}",
    )
    check(
        "nway: pair has rows to compare",
        (only or {}).get("total", 0) + core["total"] > 0,
        f"core={core['total']} unique={(only or {}).get('total')}",
    )
    check(
        "nway: tab counts add up to the rows scope=all returns",
        sum(core["counts"]["core"].values()) == core["total"]
        and sum(only["counts"]["unique"].values()) == only["total"],
        str(core["counts"]),
    )
    check(
        "nway: every core row has a function in both files",
        all(len(r["cells"]) == 2 and r["span"] == 2 for r in core["items"]),
    )

    # Twin columns: files that hold the same shared rows share one column; tabs still count files.
    _, tw = _nway(tab="core", scope="all", limit=1000, columns="twins")
    check(
        "nway twins: the pair is one column holding both files",
        tw
        and tw["columns_mode"] == "twins"
        and len(tw["columns"]) == 1
        and sorted(tw["columns"][0]["members"])
        == sorted(c["id"] for c in tw["file_columns"]),
        str(tw and [tw["columns_mode"], tw["columns"]]),
    )
    check(
        "nway twins: core rows are the plain core rows",
        tw and tw["total"] == core["total"],
        f"{tw and tw['total']} vs {core['total']}",
    )
    # A twin column opens into its files (col_open), and folds back.
    _twin = (tw or {"columns": [{}]})["columns"][0]
    check(
        "nway twins: a twin column is expandable and has no parent",
        _twin.get("expandable") is True and _twin.get("path") == [],
        str(_twin)[:200],
    )
    _, tw_open = _nway(
        tab="core",
        scope="all",
        limit=1000,
        columns="twins",
        col_open=json.dumps([_twin.get("id")]),
    )
    check(
        "nway twins: col_open shows one column per file, under the twin as parent",
        tw_open
        and len(tw_open["columns"]) == len(tw["file_columns"])
        and all(
            c["kind"] == "file"
            and c["member_count"] == 1
            and not c["expandable"]
            and [p["id"] for p in c["path"]] == [_twin["id"]]
            for c in tw_open["columns"]
        ),
        str(tw_open and tw_open["columns"])[:300],
    )
    check(
        "nway twins: expanding keeps the rows and labels the columns with file names",
        tw_open
        and tw_open["total"] == tw["total"]
        and all(
            c["label"] in {f["file_name"] for f in tw_open["file_columns"]}
            for c in tw_open["columns"]
        )
        and all(len(r["cells"]) == len(tw_open["columns"]) for r in tw_open["items"]),
    )
    _st, _bad = _nway(columns="twins", col_open="not json")
    check("nway twins: a bad col_open is a 400", _st == 400)
    _, tw_deep = _nway(
        tab="core", scope="all", limit=1000, columns="twins", twin_depth=3
    )
    check(
        "nway twins: twin_depth keeps a lone twin column and the rows",
        tw_deep
        and tw_deep["columns_mode"] == "twins"
        and len(tw_deep["columns"]) == len(tw["columns"])
        and tw_deep["total"] == tw["total"],
    )
    _, _grp = _nway(
        tab="all",
        scope="all",
        limit=1000,
        columns="twins",
        col_open=json.dumps([_twin.get("id")]),
        group="lane",
        group_open="all",
    )
    check(
        "nway twins: lanes follow the expanded columns",
        _grp
        and all(len(m["union"]) == 2 for m in _grp["groups"].values())
        and {m["mask"] for m in _grp["groups"].values()} >= {"11"},
        str(_grp and [m["mask"] for m in _grp["groups"].values()]),
    )
    check(
        "nway group: fcover is one 0/1 per file column, no leaked internals",
        _grp
        and all(
            len(m["fcover"]) == len(_grp["file_columns"]) and "_held" not in m
            for m in _grp["groups"].values()
        ),
    )
    _, tw_u = _nway(tab="unique", scope="all", limit=1000, columns="twins")
    check(
        "nway twins: unique rows are the plain unique rows",
        tw_u and tw_u["total"] == only["total"],
        f"{tw_u and tw_u['total']} vs {only['total']}",
    )
    check(
        "nway twins: every row keeps its file span and the column's mask bit",
        tw and all(r["file_span"] == 2 and r["mask"] == 1 for r in tw["items"]),
    )
    _st, _both = _nway(
        tab="all",
        scope="all",
        limit=1000,
        columns="twins",
        group="lane",
        group_merge="name",
        group_min_link=0,  # the fixture's same-name rows share no edge
        group_open="all",
    )
    check(
        "nway twins: rows in different files of one column still merge",
        _both and any(m["kind"] == "same" for m in _both["groups"].values()),
    )
    check(
        "nway twins: merge and lane work on the twin columns",
        _st == 200
        and _both
        and all(len(m["union"]) == 1 for m in _both["groups"].values()),
        f"HTTP {_st}",
    )

    # Group by: rows come back in group order, each tagged with its group.
    _, flat = _nway(tab="all", scope="all", limit=1000)
    check("nway group: off by default", flat and flat["groups"] == {})
    for _mode, _extra in (
        ("lane", {}),
        ("tag", {"group_axis": "origin"}),
        ("tag", {"group_axis": "capa", "group_axis_b": "yara"}),
        ("", {"group_merge": "name"}),
        ("", {"group_merge": "name,call", "group_min_link": 0}),
        ("lane", {"group_merge": "name"}),
        ("lane,tag", {}),
        ("prefix", {}),
        ("prefix,lane", {}),
        ("prefix", {"group_merge": "name"}),
    ):
        _st, _g = _nway(
            tab="all", scope="all", limit=1000, group=_mode, group_open="all", **_extra
        )
        _label = f"nway group={_mode} {_extra}"
        if not check(f"{_label}: served", _st == 200 and _g, f"HTTP {_st}"):
            continue
        _items, _groups = _g["items"], _g["groups"]
        _rows = [i for i in _items if not i.get("header")]
        check(
            f"{_label}: every row names a group on the page (or none, at the top)",
            all(i.get("g") in _groups or i.get("g") == "" for i in _items),
        )
        _tops = [k for k, m in _groups.items() if len(m["path"]) == 1]
        check(
            f"{_label}: what no group takes sits in one Other group, listed last",
            all(m["kind"] != "other" for m in _groups.values())
            and ("rest" not in _tops or _tops[-1] == "rest"),
            str(_tops),
        )
        # Collapsed (the default): one header per group, no rows.
        _, _shut = _nway(tab="all", scope="all", limit=1000, group=_mode, **_extra)
        check(
            f"{_label}: groups start closed, headers only",
            _shut
            and _shut["items"]
            and all(i.get("header") or i.get("g") == "" for i in _shut["items"]),
            str(_shut and _shut["total"]),
        )
        # A group's rows are contiguous, so a client prints one header per group.
        # (rows no level placed are siblings of the groups and sit among them, with no group)
        # (with a merge, the rows with no partner follow the merged groups under the same parent)
        _seq = [i["g"] for i in _items if i["g"] != ""]
        _runs = [g for n, g in enumerate(_seq) if n == 0 or g != _seq[n - 1]]
        check(
            f"{_label}: a group's rows are contiguous",
            _extra.get("group_merge") or len(_runs) == len(set(_runs)),
        )
        # Only a tag row can repeat (once per tag); the other modes keep every row once.
        check(
            f"{_label}: total counts headers and rows",
            _g["total"] == len(_items)
            and (
                len(_rows) >= flat["total"]
                if "tag" in _mode
                else len(_rows) == flat["total"]
            ),
            f"{len(_rows)} rows vs flat {flat['total']}",
        )
        check(
            f"{_label}: group masks match the column count",
            all(len(m["union"]) == len(_g["columns"]) for m in _groups.values()),
        )
        if _extra.get("group_merge"):
            # Rows joined into one function never share a file.
            _masks = {}
            for i in _rows:
                _masks.setdefault(i["g"], []).append(i["mask"])
            check(
                f"{_label}: joined rows share no file",
                all(
                    sum(bin(m).count("1") for m in ms)
                    == bin(functools.reduce(operator.or_, ms)).count("1")
                    for g, ms in _masks.items()
                    if g in _groups and _groups[g]["kind"] == "same"
                ),
            )
    # Levels nest, and a merge comes first: merged functions are grouped by the lane of all their files.
    for _chain, _extra in (
        ("prefix,lane", {}),
        ("lane,prefix", {}),
        ("prefix,lane,tag", {}),
        ("prefix", {"group_merge": "name"}),
        ("lane,tag", {}),
        ("lane", {"group_merge": "name,call", "group_min_link": 0}),
        ("lane,tag", {"group_merge": "name"}),
        ("tag", {"group_merge": "name"}),
    ):
        _st, _n = _nway(
            tab="all", scope="all", limit=1000, group=_chain, group_open="all", **_extra
        )
        _label = f"nway group={_chain} {_extra}"
        if not check(f"{_label}: served", _st == 200 and _n, f"HTTP {_st}"):
            continue
        _depth = len(_chain.split(","))
        _leaf = [i for i in _n["items"] if not i.get("header")]
        _path = lambda g: _n["groups"][g]["path"] if g in _n["groups"] else []
        # a unit a level cannot place (no prefix, a set of files only it has) is a plain row
        # beside the groups and carries on to the next level, so depths differ
        check(
            f"{_label}: grouped rows sit under their groups",
            _leaf and max(len(_path(i["g"])) for i in _leaf) >= 1,
        )
        check(
            f"{_label}: a group's id extends its parent's",
            all(
                m["path"][-1] == gid
                and (len(m["path"]) == 1 or gid.startswith(m["path"][-2] + "/"))
                for gid, m in _n["groups"].items()
            ),
        )
        if "tag" not in _chain:
            check(
                f"{_label}: every row is listed once",
                len(_leaf) == flat["total"],
                f"{len(_leaf)} vs {flat['total']}",
            )
        _, _top = _nway(tab="all", scope="all", limit=1000, group=_chain, **_extra)
        check(
            f"{_label}: closed shows only the outer groups",
            _top and _top["items"]
            # (a function with no prefix is a plain row at the top, with no group)
            and all(
                len(_top["groups"][i["g"]]["path"]) == 1
                for i in _top["items"]
                if i["g"] in _top["groups"]
            ),
        )
    _, _pre = _nway(
        tab="all", scope="all", limit=1000, group="prefix", group_open="all"
    )
    _pgroups = [m for m in _pre["groups"].values() if m["kind"] == "prefix"]
    check(
        "nway group: prefix groups hold 2+ functions and name their prefix",
        _pgroups and all(m["rows"] >= 2 and m["label"].endswith("*") for m in _pgroups),
        str([(m["label"], m["rows"]) for m in _pgroups]),
    )
    # A merged function is ordered among the plain rows by the table sort, like one function.
    for _dir in ("desc", "asc"):
        _, _s = _nway(
            tab="all",
            scope="all",
            limit=1000,
            group="lane",
            group_merge="name",
            group_min_link=0,  # the fixture's same-name rows share no edge
            sort_col="weight",
            sort_dir=_dir,
            group_open="all",
        )
        _at = next(
            (
                n
                for n, i in enumerate(_s["items"])
                if i.get("header") and _s["groups"][i["g"]]["kind"] == "same"
            ),
            None,
        )
        if _at is None:
            check(f"nway sort {_dir}: a merged function is listed", False)
            continue
        _lane = _s["groups"][_s["items"][_at]["g"]]["path"][0]
        _plain = [
            n
            for n, i in enumerate(_s["items"])
            if i["g"] == _lane and not i.get("header")
        ]
        check(
            f"nway sort weight {_dir}: the merged function sorts among the plain rows",
            _plain and (_at < min(_plain) if _dir == "desc" else _at > max(_plain)),
            f"merged at {_at}, plain rows at {_plain[:3]}",
        )
    # Lanes need 2+ units; group_lane_min=1 gives every set of files a lane.
    _, _l2 = _nway(tab="all", scope="all", limit=1000, group="lane")
    _, _l1 = _nway(tab="all", scope="all", limit=1000, group="lane", group_lane_min=1)
    check(
        "nway group: lane_min=1 makes at least as many lanes, and none is subset-merged",
        _l2
        and _l1
        and len(_l1["groups"]) >= len(_l2["groups"])
        and all("subset" not in m for m in _l1["groups"].values()),
        f"{len(_l1['groups'])} vs {len(_l2['groups'])}",
    )
    # group_lane_depth nests lanes by containment; depth 1 is the flat lanes above.
    _, _ld = _nway(
        tab="all",
        scope="all",
        limit=1000,
        group="lane",
        group_lane_depth=3,
        group_open="all",
    )
    _, _l2 = _nway(tab="all", scope="all", limit=1000, group="lane", group_open="all")
    check(
        "nway group: group_lane_depth keeps every row and the same lane ids",
        _ld
        and _l2
        and _ld["total"] == _l2["total"]
        and {g["id"].rsplit("/", 1)[-1] for g in _ld["groups"].values()}
        == {g["id"] for g in _l2["groups"].values()},
        f"{_ld and len(_ld['groups'])} vs {_l2 and len(_l2['groups'])}",
    )
    # lane_fids: the functions of one lane of the table, and its call graph as one focus
    _lane_id = next(
        (
            g
            for g, m in (_ld or {"groups": {}})["groups"].items()
            if m.get("kind") == "lane"
        ),
        None,
    )
    check("nway lane_fids: the sample has a lane", _lane_id is not None)
    if _lane_id:
        _lp = {
            "collection": COLLECTION,
            "md5s": f"{file_md5},{file_md5_2}",
            "tab": "all",
            "scope": "all",
            "group": "lane",
            "group_lane_depth": 3,
            "lane": _lane_id,
        }
        _lf = requests.get(
            f"{BASE_URL}/api/bin_sim/nway/lane_fids", params=_lp, timeout=60
        )
        _lj = _lf.json() if _lf.status_code == 200 else {}
        check(
            "nway lane_fids: a lane's rows come back as function ids",
            _lf.status_code == 200
            and _lj.get("fids")
            and len(_lj["fids"]) == sum(map(len, _lj["rows"])),
            f"HTTP {_lf.status_code}",
        )
        _ln = requests.get(
            f"{BASE_URL}/api/bin_sim/nway/neighbors",
            params={**_lp, "role": "callees"},
            timeout=60,
        )
        check(
            "nway neighbors: lane= takes the lane's functions as the focus",
            _ln.status_code == 200 and _ln.json().get("of") == len(_lj.get("fids", [])),
            f"HTTP {_ln.status_code}",
        )
        check(
            "nway neighbors: a lane answers its members and the calls between them",
            _ln.status_code == 200
            and len(_ln.json().get("lane_rows", [])) == len(_lj.get("rows", []))
            and all(
                a != b and 0 <= a < len(_lj["rows"]) and 0 <= b < len(_lj["rows"])
                for a, b, _n in _ln.json().get("lane_edges", [])
            ),
        )
        check(
            "nway lane_fids: an unknown lane is a 404",
            requests.get(
                f"{BASE_URL}/api/bin_sim/nway/lane_fids",
                params={**_lp, "lane": "lane:nope"},
                timeout=60,
            ).status_code
            == 404,
        )
    _, _lk = _nway(
        tab="all",
        scope="all",
        limit=1000,
        group="lane",
        group_lane_depth=3,
        group_lane_link=0.2,
        group_open="all",
    )
    check(
        "nway group: group_lane_link keeps every row",
        _lk and _ld and _lk["total"] == _ld["total"],
    )
    check(
        "nway group: group_lane_link=2 is a 400",
        _nway(group="lane", group_lane_link=2)[0] == 400,
    )
    # tag facets: counts per level, and tags= is OR inside an axis, AND across axes
    _, _fb = _nway(tab="all", scope="all", limit=1000, facets=1)
    _fac = (_fb or {}).get("tag_facets") or {}
    check(
        "nway facets: facets=1 gives every axis as [level, parent, rows], parents listed",
        _fac
        and all(
            n > 0 and (not p or p in {x[0] for x in lv})
            for lv in _fac.values()
            for _, p, n in lv
        ),
        f"{list(_fac)}",
    )
    _ax = next((a for a, lv in _fac.items() if lv), None)
    if _ax:
        _id, _, _n = _fac[_ax][0]
        _, _tb = _nway(tab="all", scope="all", limit=1000, tags=_id)
        check(
            "nway facets: tags=<level> keeps exactly the rows its count says",
            _tb and _tb["total"] == _n,
            f"{_id}: {_tb and _tb['total']} vs {_n}",
        )
        _two = [x[0] for x in _fac[_ax][:2]]
        _, _ob = _nway(tab="all", scope="all", limit=1000, tags=",".join(_two))
        check(
            "nway facets: two levels of one axis are an OR",
            _ob and _ob["total"] >= _n,
        )
        _other = next((a for a in _fac if a != _ax and _fac[a]), None)
        if _other:
            _, _ab = _nway(
                tab="all", scope="all", limit=1000, tags=f"{_id},{_fac[_other][0][0]}"
            )
            check(
                "nway facets: levels of two axes are an AND",
                _ab and _ab["total"] <= min(_n, _fac[_other][0][2]),
            )
    check(
        "nway group: group_tag_depth=x is a 400",
        _nway(group="tag", group_tag_depth="x")[0] == 400,
    )
    _, _td = _nway(
        tab="all", scope="all", group="tag", group_tag_depth=1, group_open="all"
    )
    _st, _lt2 = _nway(
        tab="all", scope="all", group="lane,tag", group_tag_depth=1, group_open="all"
    )
    _lanes = {
        g
        for g, m in ((_lt2 or {}).get("groups") or {}).items()
        if m.get("kind") == "lane"
    }
    check(
        "nway group: lane,tag nests tag groups inside the lanes",
        _st == 200
        and (
            not _lanes
            or any(
                m["path"][0] in _lanes and len(m["path"]) > 1
                for m in _lt2["groups"].values()
                if m.get("kind") == "tag"
            )
        ),
        f"{_st}",
    )
    check(
        "nway group: group_tag_depth=1 nests one tag level",
        _td is not None and all(">" not in g for g in _td["groups"]),
        f"{_td and list(_td['groups'])[:5]}",
    )
    # tiers and folds only regroup: every row stays, tiers start open, folds closed
    _, _lt = _nway(
        tab="all",
        scope="all",
        limit=1000,
        group="lane",
        group_lane_depth=3,
        group_lane_tier=0.5,
        group_lane_fold=3,
        group_open="all",
    )
    check(
        "nway group: group_lane_tier wraps lanes in tier groups",
        _lt and {g.get("kind") for g in _lt["groups"].values()} >= {"tier", "lane"},
        f"{_lt and {g.get('kind') for g in _lt['groups'].values()}}",
    )
    check(
        "nway group: lane groups carry what names them (sample, fids, tags)",
        _lt
        and all(
            {"sample", "fids", "tags"} <= set(g)
            for g in _lt["groups"].values()
            if g.get("kind") == "lane"
        ),
    )
    check(
        "nway lane_names: bad body is a 400 (or off without an LLM)",
        requests.post(
            f"{BASE_URL}/api/bin_sim/nway/lane_names",
            json={"lanes": [{"id": "x"}]},
            timeout=30,
        ).status_code
        in (200, 400),
    )
    check(
        "nway group: group_lane_tier=2 is a 400",
        _nway(group="lane", group_lane_tier=2)[0] == 400,
    )
    check(
        "nway group: group_lane_fold=x is a 400",
        _nway(group="lane", group_lane_fold="x")[0] == 400,
    )
    check(
        "nway group: group_lane_depth=x is a 400",
        _nway(group="lane", group_lane_depth="x")[0] == 400,
    )
    # A unit missing a file of a bundle joins it when it has enough of its files (lane_fit).
    _, _near = _nway(
        tab="all",
        scope="all",
        limit=1000,
        group="lane",
        group_lane_min=7,
        group_lane_fit=0.5,
        group_open="all",
    )
    _subs = [i for i in (_near or {"items": []})["items"] if i.get("sub")]
    check(
        "nway group: lane_fit lets a unit missing a file join a bundle",
        _subs and all(i["sub"] == 1 and i["miss"].count("1") == 1 for i in _subs),
        f"{len(_subs)} rows",
    )
    _, _exact = _nway(
        tab="all",
        scope="all",
        limit=1000,
        group="lane",
        group_lane_min=7,
        group_open="all",
    )
    check(
        "nway group: at the default fit (0.9) a unit missing half its bundle stays plain",
        _exact and not any(i.get("sub") for i in _exact["items"]),
    )
    for _bad in ("bogus", "0", "1.5"):
        check(
            f"nway group: group_lane_fit={_bad} is a 400",
            _nway(group="lane", group_lane_fit=_bad)[0] == 400,
        )
    # Groups of every kind at one level are ordered together, file coverage first by default.
    for _chain in ("lane", "prefix", "prefix,lane"):
        _, _o = _nway(tab="all", scope="all", limit=1000, group=_chain)
        _tops = [
            m["files"]
            for m in _o["groups"].values()
            if len(m["path"]) == 1 and m["kind"] != "rest"
        ]
        check(
            f"nway group={_chain}: top groups are ordered by file coverage",
            _tops and _tops == sorted(_tops, reverse=True),
            str(_tops),
        )
    _, _w = _nway(tab="all", scope="all", limit=1000, group="lane", group_sort="weight")
    _ws = [m["weight"] for m in _w["groups"].values() if len(m["path"]) == 1]
    check(
        "nway group: group_sort=weight orders the groups by features",
        _ws and _ws == sorted(_ws, reverse=True),
        str(_ws),
    )
    # No lone row at the top: rows no lane takes sit in "Other functions", after the lanes.
    for _gs in ("weight", "files"):
        _, _mix = _nway(
            tab="all",
            scope="all",
            limit=1000,
            group="lane",
            group_lane_min=7,
            group_sort=_gs,
            group_open="all",
        )
        _its = _mix["items"]
        _plain = [
            n for n, i in enumerate(_its) if not i.get("header") and i["g"] == "rest"
        ]
        _wide = next(
            (
                n
                for n, i in enumerate(_its)
                if i.get("header") and _mix["groups"][i["g"]]["files"] == 2
            ),
            None,
        )
        check(
            f"nway group: rows no lane takes sit in Other functions, after the lanes (group_sort={_gs})",
            _plain and _wide is not None and min(_plain) > _wide,
            f"plain rows at {_plain[:3]}, 2-file lane at {_wide}",
        )
    check(
        "nway group: a lane holds 2+ rows by default",
        _l2 and all(m["rows"] >= 2 for m in _l2["groups"].values()),
    )
    check(
        "nway group: a level can be used once",
        _nway(group="lane,lane")[0] == 400,
    )
    check(
        "nway group: unknown level in a chain is a 400",
        _nway(group="lane,bogus")[0] == 400,
    )

    # Opening one closed group (group_flip) lists just that group's rows.
    _, _shut = _nway(tab="all", scope="all", limit=1000, group="lane")
    if _shut and _shut["items"]:
        _gid = _shut["items"][0]["g"]
        _, _one = _nway(
            tab="all",
            scope="all",
            limit=1000,
            group="lane",
            group_flip=json.dumps([_gid]),
        )
        _opened = [i for i in _one["items"] if not i.get("header")]
        check(
            "nway group: group_flip opens only that group",
            _opened
            and {i["g"] for i in _opened} == {_gid}
            and len(_one["items"]) == len(_shut["items"]) + len(_opened),
            f"{len(_opened)} rows",
        )
    check(
        "nway group: unknown group_open is a 400",
        _nway(group="lane", group_open="bogus")[0] == 400,
    )
    check(
        "nway group: bad group_flip is a 400",
        _nway(group="lane", group_flip="not json")[0] == 400,
    )
    check(
        "nway group: unknown mode is a 400",
        _nway(group="bogus")[0] == 400,
    )
    check(
        "nway group: unknown tag axis is a 400",
        _nway(group="tag", group_axis="bogus")[0] == 400,
    )
    check(
        "nway group: unknown group order is a 400",
        _nway(group="lane", group_sort="bogus")[0] == 400,
    )
    check(
        "nway group: unknown merge evidence is a 400",
        _nway(group_merge="bogus")[0] == 400,
    )
    check(
        "nway group: the old same level is gone (400)",
        _nway(group="same")[0] == 400,
    )

    # Paging, sorting, filtering.
    if core["total"] > 1:
        _, page = _nway(tab="core", scope="all", limit=1, offset=1)
        check(
            "nway: offset/limit slice the same total",
            page and len(page["items"]) == 1 and page["total"] == core["total"],
            str(page and (len(page["items"]), page["total"])),
        )
        _, asc = _nway(tab="core", scope="all", sort_col="weight", sort_dir="asc")
        weights = [r["weight"] for r in asc["items"]]
        check("nway: sort_dir=asc orders by weight", weights == sorted(weights))
    _, none = _nway(tab="core", scope="all", q="zz-no-such-function-zz")
    check(
        "nway: q filters rows out",
        none and none["total"] == 0 and none["counts"] == core["counts"],
        "counts must ignore filters so hidden rows stay visible",
    )

    # Same md5 twice is one column.
    _, dup = _nway(
        md5s=f"{file_md5},{file_md5_2},{COLLECTION}:{file_md5}",
        tab="core",
        scope="all",
    )
    check(
        "nway: duplicate members are dropped",
        dup and len(dup["columns"]) == 2 and dup["total"] == core["total"],
    )

    # All tab, column filter, focus mode.
    _, every = _nway(tab="all", scope="all", limit=1000)
    check(
        "nway: all tab is every row",
        every and every["total"] == core["total"] + only["total"],
        f"all={every and every['total']} core={core['total']} unique={only['total']}",
    )
    col_a, col_b = (c["id"] for c in core["columns"])
    _, in_a = _nway(tab="all", scope="all", column=col_a, limit=1000)
    check(
        "nway: column filter keeps rows with a function in that file",
        in_a and all(col_a in r["cells"] for r in in_a["items"]),
    )
    status, foc = _nway(tab="all", scope="all", focus=col_a, limit=1000)
    if check("nway: focus is served", status == 200 and foc, f"HTTP {status}"):
        check(
            "nway: focus splits into Focus and Rest columns",
            foc["columns_mode"] == "focus"
            and [c["id"] for c in foc["columns"]] == ["focus", "rest"],
            str(foc["columns"]),
        )
        _, foc_core = _nway(tab="core", scope="all", focus=col_a, limit=1000)
        _, foc_only = _nway(tab="unique", scope="all", focus=col_a, limit=1000)
        check(
            "nway: focus core / unique match the plain pair",
            foc_core["total"] == core["total"] and foc_only["total"] == only["total"],
            f"core={foc_core['total']}/{core['total']} unique={foc_only['total']}/{only['total']}",
        )
        _, side = _nway(tab="unique", scope="all", focus=col_a, side="focus")
        _, other = _nway(tab="unique", scope="all", focus=col_a, side="rest")
        check(
            "nway: side splits the unique tab",
            side["total"] + other["total"] == foc_only["total"],
            f"{side['total']} + {other['total']} != {foc_only['total']}",
        )
        _, strict = _nway(tab="all", scope="all", focus=col_a, focus_rule="all")
        check("nway: focus_rule=all is served", strict["total"] == foc["total"])
    check(
        "nway: focus of every file is a 400", _nway(focus=f"{col_a},{col_b}")[0] == 400
    )
    check(
        "nway: focus outside the set is a 400",
        _nway(focus=f"{COLLECTION}:{'0' * 32}")[0] == 400,
    )
    check("nway: bad focus_rule is a 400", _nway(focus=col_a, focus_rule="x")[0] == 400)
    check("nway: bad side is a 400", _nway(focus=col_a, side="x")[0] == 400)

    # Errors.
    check("nway: one file is a 400", _nway(md5s=file_md5)[0] == 400)
    check("nway: bad tab is a 400", _nway(tab="nope")[0] == 400)
    check("nway: bad mode is a 400", _nway(mode="nope")[0] == 400)
    check(
        "nway: virtual mode refuses minhash_lsh",
        _nway(mode="virtual", algo="minhash_lsh")[0] == 400,
    )
    # R1: a fresh collection of these two files, rebuilt from their vectors, must
    # find the rows the stored build found.
    status, virt = _nway(mode="virtual", tab="core", scope="all", limit=1000)
    if check("nway: virtual mode is served", status == 200 and virt, f"HTTP {status}"):
        _, virt_only = _nway(mode="virtual", tab="unique", scope="all", limit=1000)
        check(
            "nway: virtual rows equal the stored rows",
            _nway_rows(virt) == _nway_rows(core)
            and _nway_rows(virt_only) == _nway_rows(only),
            f"core virtual={virt['total']} stored={core['total']}; "
            f"unique virtual={(virt_only or {}).get('total')} stored={only['total']}",
        )
        check("nway: virtual body says so", virt["mode"] == "virtual")
    check(
        "nway: unknown file is a 404",
        _nway(md5s=f"{file_md5},{'0' * 32}")[0] == 404,
    )

    # batch_uuid= adds a batch's files to the set; an unknown batch is a 404.
    status, missing = _nway(batch_uuid="00000000-0000-0000-0000-000000000000")
    check(
        "nway: unknown batch is 404 unknown_batch",
        status == 404 and (missing or {}).get("error") == "unknown_batch",
        f"HTTP {status} {missing}",
    )
    listing = requests.get(
        f"{BASE_URL}/api/file/search",
        params={"collection": COLLECTION, "limit": 100},
        timeout=60,
    ).json()
    batch = next(
        (
            f.get("batch_uuid")
            for f in (listing or {}).get("files") or []
            if f.get("file_md5") == file_md5 and f.get("batch_uuid")
        ),
        None,
    )
    if batch:
        status, with_batch = _nway(
            md5s=file_md5_2, batch_uuid=batch, tab="core", scope="all", limit=1000
        )
        got = {c["md5"] for c in (with_batch or {}).get("columns", [])}
        check(
            "nway: batch files join the md5s (deduped)",
            status == 200 and {file_md5, file_md5_2} <= got,
            f"HTTP {status} columns={sorted(got)}",
        )
    else:
        print(_color("\n[SKIP] no batch uuid on the fixture file.", YELLOW))

    # The 413 cannot be forced over HTTP (caps live in server config); check the
    # cap logic itself.
    try:
        from bsimvis.app.services.nway_diff_service import TooLarge, check_caps
    except Exception as exc:
        print(_color(f"\n[SKIP] cap checks need the package: {exc}", YELLOW))
        return

    def raises(*args, **kwargs):
        try:
            check_caps(*args, **kwargs)
        except TooLarge:
            return True
        return False

    check(
        "nway caps: too many members and too many functions are refused",
        raises(3, max_members=2)
        and raises(2, 100, max_functions=50)
        and not raises(2, 50, max_members=2, max_functions=50),
    )


def test_nway_cluster_entry():
    """`cluster_uuid=`: a synthetic cluster tree over the two uploaded files.

    The fixture never forms binary clusters, so the node, its two child
    clusters and a second node (one child + one direct file) are written the
    way the hierarchical engine stores them, then removed.
    """
    from redis import Redis
    from bsimvis.app.services.config_service import config_service

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3c-quater – N-way file diff (cluster entry)", BOLD))
    print(_color(f"{'='*60}", CYAN))

    if not file_md5 or not file_md5_2:
        print(_color("\n[SKIP] Need two binaries – nway checks skipped.", YELLOW))
        return

    r = Redis(
        host=os.getenv("KVROCKS_HOST", "localhost"),
        port=int(os.getenv("KVROCKS_PORT", "6666")),
        decode_responses=True,
    )
    algo = _suite_algo()
    if config_service.get("clustering.bin_engine", "hierarchical_snn") == (
        "hierarchical_snn"
    ):
        algo += ":snn"
    base = f"{COLLECTION}:bin_cluster:{algo}"
    tag = uuid.uuid4().hex[:8]
    f1, f2 = (f"{COLLECTION}:file:{m}" for m in (file_md5, file_md5_2))
    # cid -> (members, parent); `root` is the synthetic global root real_links drops.
    tree = {
        f"nwp{tag}": ({f1, f2}, "root"),
        f"nwc1{tag}": ({f1}, f"nwp{tag}"),
        f"nwc2{tag}": ({f2}, f"nwp{tag}"),
        f"nwq{tag}": ({f1, f2}, "root"),
        f"nwc3{tag}": ({f1}, f"nwq{tag}"),
    }
    links_key = f"{COLLECTION}:bin_cluster:tree_links:{algo}"
    # the build lists every cluster here; the list route only scans when it is empty
    list_key = f"{COLLECTION}:bin_cluster:list:{algo}"
    old_links = r.get(links_key)
    try:
        r.sadd(list_key, *tree)
        for cid, (members, _) in tree.items():
            r.set(
                f"{base}:{cid}:meta",
                json.dumps(
                    {
                        "cluster_id": cid,
                        "cluster_uuid": f"uuid-{cid}",
                        "cluster_name": f"Cluster {cid}",
                        "member_count": len(members),
                    }
                ),
            )
            r.sadd(f"{base}:{cid}:members", *members)
            r.hset(f"{base}:uf:uuid", cid, f"uuid-{cid}")
        links = [{"child": c, "parent": p} for c, (_, p) in tree.items()]
        r.set(links_key, json.dumps(json.loads(old_links or "[]") + links))

        def nway(uuid_, **params):
            status, body = _nway(
                md5s=None,
                cluster_uuid=f"uuid-{uuid_}",
                algo=_suite_algo(),
                **params,
            )
            return status, body

        _, pair = _nway(tab="core", scope="all", limit=1000)
        _, pair_only = _nway(tab="unique", scope="all", limit=1000)

        status, files = nway(f"nwp{tag}", tab="core", scope="all", columns="files")
        check(
            "nway cluster: columns=files gives the node's two files",
            status == 200
            and files["columns_mode"] == "files"
            and sorted(c["md5"] for c in files["columns"])
            == sorted([file_md5, file_md5_2]),
            f"HTTP {status} {files and files.get('columns_mode')}",
        )
        check(
            "nway cluster: file columns equal the md5s= request",
            files and _nway_rows(files) == _nway_rows(pair),
        )

        status, kids = nway(f"nwp{tag}", tab="core", scope="all", columns="children")
        check(
            "nway cluster: columns=children gives one column per child cluster",
            status == 200
            and kids["columns_mode"] == "children"
            and sorted(c["kind"] for c in kids["columns"]) == ["child", "child"]
            and len(kids["file_columns"]) == 2,
            f"HTTP {status} {kids and kids['columns']}",
        )
        check(
            "nway cluster: core rows are the same function groups, now over children",
            kids
            and _nway_rows(kids) == _nway_rows(pair)
            and all(
                r["span"] == 2 and all(c["on"] for c in r["cells"].values())
                for r in kids["items"]
            ),
        )
        _, kids_only = nway(f"nwp{tag}", tab="unique", scope="all", columns="children")
        check(
            "nway cluster: unique tab stays per file under child columns",
            kids_only
            and _nway_rows(kids_only) == _nway_rows(pair_only)
            and all(
                r["file_span"] == 1 and r["files"] and len(r["files"]) == 1
                for r in kids_only["items"]
            ),
        )
        _, strict = nway(
            f"nwp{tag}",
            tab="core",
            scope="all",
            columns="children",
            child_presence="1",
        )
        check(
            "nway cluster: child_presence=1 keeps single-file children present",
            strict and strict["total"] == kids["total"],
        )

        status, direct = nway(f"nwq{tag}", tab="core", scope="all", columns="children")
        check(
            "nway cluster: files in no child become a direct-files column",
            status == 200
            and sorted(c["kind"] for c in direct["columns"]) == ["child", "direct"]
            and next(c for c in direct["columns"] if c["kind"] == "direct")["members"]
            == [f"{COLLECTION}:{file_md5_2}"],
            f"HTTP {status} {direct and direct['columns']}",
        )
        _, auto = nway(f"nwp{tag}", tab="core", scope="all")
        check(
            "nway cluster: auto uses file columns for a small node",
            auto and auto["columns_mode"] == "files",
        )
        _, one = nway(f"nwp{tag}", tab="unique", scope="all", columns="children")
        _, first = nway(
            f"nwp{tag}",
            tab="unique",
            scope="all",
            columns="children",
            column=f"uuid-nwc1{tag}",
        )
        check(
            "nway cluster: column filter keeps rows present in that child",
            one
            and first
            and all(r["cells"][f"uuid-nwc1{tag}"]["present"] for r in first["items"])
            and first["total"] <= one["total"],
        )
        check(
            "nway cluster: unknown child cluster is a 404",
            nway("no-such-cluster-0000")[0] == 404,
        )

        # Slice 5b: file columns carry coverage; centrality + medoid are read
        # from what the cluster build persists (seeded the way it writes them).
        check(
            "nway: file columns carry a coverage in [0,1] or null",
            files
            and all(
                c["coverage"] is None or 0.0 <= c["coverage"] <= 1.0
                for c in files["columns"]
            ),
            f"{files and [c.get('coverage') for c in files['columns']]}",
        )
        nwp = f"nwp{tag}"
        meta = json.loads(r.get(f"{base}:{nwp}:meta"))
        r.set(f"{base}:{nwp}:meta", json.dumps({**meta, "medoid": f2}))
        r.sadd(f"{base}:{nwp}:direct_members", f1, f2)
        r.hset(f"{base}:{nwp}:centrality", mapping={f1: 0.25, f2: 0.75})
        lst = test_endpoint(
            "GET",
            "/api/bin_cluster/list",
            params={
                "collection": COLLECTION,
                "algo": _suite_algo(),
                "cluster_uuid": f"uuid-{nwp}",
                "show_members": "true",
            },
        )
        row = next(
            (
                c
                for c in (lst or {}).get("results", [])
                if c.get("cluster_uuid") == f"uuid-{nwp}"
            ),
            {},
        )
        check(
            "bin_cluster/list carries medoid and per-member centrality",
            row.get("medoid") == f2
            and {m["id"]: m["centrality"] for m in row.get("direct_members", [])}
            == {f1: 0.25, f2: 0.75},
            f"{row.get('medoid')} {row.get('direct_members')}",
        )
        # The detail view loads its clusters through the slice path.
        sl = test_endpoint(
            "GET",
            "/api/bin_cluster/list",
            params={
                "collection": COLLECTION,
                "algo": _suite_algo(),
                "slice": f"uuid-{nwp}",
            },
        )
        check(
            "bin_cluster/list slice carries medoid",
            any(
                c.get("cluster_uuid") == f"uuid-{nwp}" and c.get("medoid") == f2
                for c in (sl or {}).get("results", [])
            ),
            f"{[(c.get('cluster_uuid'), c.get('medoid')) for c in (sl or {}).get('results', [])]}",
        )
        mem = test_endpoint(
            "GET",
            "/api/bin_cluster/members",
            params={
                "collection": COLLECTION,
                "algo": _suite_algo(),
                "cluster_id": nwp,
                "sort": "centrality",
            },
        )
        check(
            "bin_cluster/members sort=centrality ranks highest first, with medoid",
            mem
            and mem.get("medoid") == f2
            and [m["id"] for m in mem["results"]] == [f2, f1]
            and [m["centrality"] for m in mem["results"]] == [0.75, 0.25],
            f"{mem}",
        )
        old_row = next(
            (
                c
                for c in (
                    test_endpoint(
                        "GET",
                        "/api/bin_cluster/list",
                        params={
                            "collection": COLLECTION,
                            "algo": _suite_algo(),
                            "cluster_uuid": f"uuid-nwq{tag}",
                            "show_members": "true",
                        },
                    )
                    or {}
                ).get("results", [])
                if c.get("cluster_uuid") == f"uuid-nwq{tag}"
            ),
            {},
        )
        check(
            "bin_cluster/list: cluster without centrality reports null medoid",
            "medoid" in old_row and old_row["medoid"] is None,
            f"{old_row.get('medoid', 'missing')}",
        )
    finally:
        for cid in tree:
            r.delete(
                f"{base}:{cid}:meta",
                f"{base}:{cid}:members",
                f"{base}:{cid}:direct_members",
                f"{base}:{cid}:centrality",
            )
        r.hdel(f"{base}:uf:uuid", *tree)
        r.srem(list_key, *tree)
        if old_links is None:
            r.delete(links_key)
        else:
            r.set(links_key, old_links)

    check("nway: bad columns is a 400", _nway(columns="nope")[0] == 400)
    # the pair can form a real cluster (hierarchical_snn does on the fixture)
    shared = (_nway()[1] or {}).get("shared_cluster")
    status = _nway(columns="children")[0]
    check(
        "nway: columns=children without a cluster is a 400",
        status == (200 if shared else 400),
        f"HTTP {status}, shared cluster {shared}",
    )
    check(
        "nway: cluster_uuid without collection or pool is a 400",
        requests.get(
            f"{BASE_URL}/api/bin_sim/nway", params={"cluster_uuid": "x"}, timeout=30
        ).status_code
        == 400,
    )


def _runtime_doc(unweighted):
    """The runtime-greedy summary for the uploaded pair, or None."""
    params = {
        "collection": COLLECTION,
        "md5_a": file_md5,
        "md5_b": file_md5_2,
        "runtime": "greedy",
        "min_score": 0.0,
        "view": "sankey",
    }
    params["unweighted"] = "1" if unweighted else "0"
    try:
        resp = requests.get(f"{BASE_URL}/api/bin_sim/diff", params=params, timeout=120)
    except Exception as exc:
        vprint(f"     runtime greedy error: {exc}")
        return None
    if resp.status_code != 200:
        vprint(f"     runtime greedy -> HTTP {resp.status_code}")
        return None
    return resp.json()


def _stored_pair_doc():
    """The stored bin_sim doc for the uploaded pair, or None."""
    try:
        resp = requests.get(
            f"{BASE_URL}/api/bin_sim/diff",
            params={
                "collection": COLLECTION,
                "md5_a": file_md5,
                "md5_b": file_md5_2,
                "view": "sankey",
            },
            timeout=60,
        )
    except Exception as exc:
        vprint(f"     stored pair doc error: {exc}")
        return None
    return resp.json() if resp.status_code == 200 else None


def _check_runtime_unweighted_matching():
    """`unweighted=1` scores every accepted match as 1.0.

    Same greedy assignment, same matched count -- only the aggregation changes,
    so the unweighted score can never come out below the weighted one.
    """
    weighted = _runtime_doc(False)
    unweighted = _runtime_doc(True)
    if not check(
        "runtime greedy: both weightings are served",
        isinstance(weighted, dict) and isinstance(unweighted, dict),
        f"weighted={type(weighted).__name__}, unweighted={type(unweighted).__name__}",
    ):
        return

    check(
        "runtime greedy: unweighted mode is reported back",
        unweighted.get("unweighted_match") is True
        and not weighted.get("unweighted_match"),
        f"weighted={weighted.get('unweighted_match')!r}, "
        f"unweighted={unweighted.get('unweighted_match')!r}",
    )
    counts_w = weighted.get("counts") or {}
    counts_u = unweighted.get("counts") or {}
    check(
        "runtime greedy: unweighted keeps the same matching",
        counts_w == counts_u,
        f"{counts_w} vs {counts_u}",
    )
    stored = _stored_pair_doc()
    check(
        "stored pair doc records the weighting it was built with",
        isinstance((stored or {}).get("unweighted_match"), bool),
        f"unweighted_match={(stored or {}).get('unweighted_match')!r}",
    )
    score_w = float(weighted.get("score") or 0.0)
    score_u = float(unweighted.get("score") or 0.0)
    check(
        "runtime greedy: unweighted score is at least the weighted one",
        score_u >= score_w - 1e-9,
        f"weighted={score_w}, unweighted={score_u}",
    )


def test_nway_build_job():
    """A set over `nway.auto_build_max_members` is built by a NWAY_BUILD job only.

    Run in-process with the threshold patched to 1, so the two fixture files
    count as a large set: requests answer 428, the job runner builds once and
    keeps the doc in Redis, and later requests read it without touching Kvrocks.
    """
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3c-sext – N-way build job (large sets)", BOLD))
    print(_color(f"{'='*60}", CYAN))

    if not file_md5 or not file_md5_2:
        print(_color("\n[SKIP] Need two binaries – nway build checks skipped.", YELLOW))
        return
    from flask import Flask
    from bsimvis.app.routes import nway as nway_routes
    from bsimvis.app.services import nway_diff_service as nds
    from bsimvis.app.routes.bin_sim import job_service
    from bsimvis.app.services.redis_client import get_raw_queue_redis

    args = {"md5s": f"{file_md5},{file_md5_2}", "collection": COLLECTION}
    app = Flask(__name__)
    call = lambda fn: _unwrap(fn, app, args)
    real = (nds.auto_build_max, job_service.enqueue_job, nds._load_base)
    loads = []
    nds.auto_build_max = lambda: 1
    job_service.enqueue_job = lambda *a, **k: None  # the live worker must not race us
    nds.invalidate()
    key = jid = None
    try:
        body, status = call(nway_routes.get_nway)
        key = body.get("key")
        check(
            "nway build: a large set is refused with 428 needs_build",
            status == 428 and body.get("error") == "needs_build" and not body["job"],
            f"HTTP {status} {str(body)[:200]}",
        )
        if status != 428:
            return
        if key:
            get_raw_queue_redis().delete(f"nway:built:base:{key}")
        queued, status = call(nway_routes.post_nway_build)
        jid = queued.get("id")
        again, _ = call(nway_routes.get_nway)
        check(
            "nway build: the job is queued and /nway re-attaches to it",
            status == 202
            and jid
            and (again.get("job") or {}).get("id") == jid
            and (again.get("job") or {}).get("progress_id") == queued["progress_id"],
            f"HTTP {status} {queued} / {again.get('job')}",
        )
        payload = json.loads(job_service.r.hget(f"job:{jid}", "payload"))
        ok = nway_routes.run_build_job(payload, job_service, jid)
        job_service.complete_job(jid)
        check(
            "nway build: the job builds and keeps the base in Redis",
            ok and get_raw_queue_redis().exists(f"nway:built:base:{key}"),
            f"ok={ok}",
        )
        nds._load_base = lambda *a, **k: loads.append(1) or real[2](*a, **k)
        nds.invalidate()
        page, status = call(nway_routes.get_nway)
        ready, _ = call(nway_routes.post_nway_build)
        check(
            "nway build: once built, /nway serves it without reading Kvrocks again",
            status == 200 and page.get("total") is not None and not loads,
            f"HTTP {status} loads={len(loads)} {str(page)[:200]}",
        )
        check(
            "nway build: /nway/build answers ready for a built set",
            ready.get("status") == "ready",
            str(ready),
        )
        depths = body.get("depths") or []
        check(
            "nway build: the 428 offers build depths with estimates (2 files: Deep only)",
            [d["id"] for d in depths] == ["deep"]
            and depths[-1]["pair_k"] == 0
            and all(d["pairs"] >= 1 and d["secs"] >= 0 for d in depths)
            and body.get("functions", 0) > 0,
            str(depths)[:300],
        )
        deep, s_deep = _unwrap(nway_routes.get_nway, app, {**args, "pair_k": 0})
        sticky, s_sticky = call(nway_routes.get_nway)
        check(
            "nway build: a chosen depth sticks to the set for calls without pair_k",
            s_deep == 428
            and deep.get("pair_k") == 0
            and s_sticky == 428
            and sticky.get("key") == deep.get("key") != key,
            f"HTTP {s_deep}/{s_sticky} {deep.get('pair_k')} {sticky.get('pair_k')}",
        )
        back, s_back = _unwrap(
            nway_routes.get_nway, app, {**args, "pair_k": nds.pair_sample()[1]}
        )
        check(
            "nway build: picking the built depth again serves the built set",
            s_back == 200 and call(nway_routes.get_nway)[1] == 200,
            f"HTTP {s_back}",
        )
    finally:
        nds.auto_build_max, job_service.enqueue_job, nds._load_base = real
        nds.invalidate()
        if key:
            get_raw_queue_redis().delete(f"nway:built:base:{key}")
            get_raw_queue_redis().delete(f"nway:build_job:{key}")


def test_nway_bridges():
    """Sampled sets: bridges link files across pairs that were never read.

    In-process, with the pair sampler patched to read no pair, so the two
    fixture files can only be linked by bridges. Every bridged row must be a
    row of the full read (pair_k=0): a bridge recovers rows, never invents one.
    """
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3c-sept – N-way bridges (sampled sets)", BOLD))
    print(_color(f"{'='*60}", CYAN))

    if not file_md5 or not file_md5_2:
        print(
            _color("\n[SKIP] Need two binaries – nway bridge checks skipped.", YELLOW)
        )
        return
    from flask import Flask
    from bsimvis.app.routes import nway as nway_routes
    from bsimvis.app.services import nway_diff_service as nds

    status, _ = _nway(sample_above=1, bridges="fid,lsh")
    check("nway bridges: an unknown kind is a 400", status == 400, f"HTTP {status}")

    args = {
        "md5s": f"{file_md5},{file_md5_2}",
        "collection": COLLECTION,
        "tab": "all",
        "scope": "all",
        "limit": 0,
    }
    app = Flask(__name__)
    call = lambda **extra: _unwrap(nway_routes.get_nway, app, {**args, **extra})
    real = nds.nearest_pairs
    nds.nearest_pairs = lambda *a, **k: []
    nds.invalidate()
    try:
        full, s_full = call(pair_k=0)
        bare, s_bare = call(sample_above=1, bridges="none")
        bridged, s_br = call(sample_above=1, bridges="lane,fid,cluster")
    finally:
        nds.nearest_pairs = real
        nds.invalidate()

    multi = lambda body: [i for i in body.get("items", []) if i.get("span", 0) > 1]
    check(
        "nway bridges: with no pair read and no bridges, no row spans two files",
        s_bare == 200 and not multi(bare),
        f"HTTP {s_bare} rows={len(multi(bare))}",
    )
    rows = multi(bridged)
    check(
        "nway bridges: every two-file row of an unread pair is a bridged row",
        s_br == 200 and all(i.get("bridged") for i in rows),
        f"HTTP {s_br} {[i for i in rows if not i.get('bridged')][:2]}",
    )
    truth = {s for s in _nway_rows(full) if len(s) > 1}
    got = {s for s in _nway_rows({"items": rows})}
    wrong = got - truth
    print(
        f"  bridged rows: {len(got)} of {len(truth)} full-read rows, "
        f"{len(wrong)} not in the full read"
    )
    check(
        "nway bridges: bridges recover rows, and those agree with the full read (>= 95%)",
        s_full == 200 and truth and got and len(wrong) <= 0.05 * len(got),
        f"HTTP {s_full} {len(wrong)}/{len(got)} of {len(truth)} e.g. {list(wrong)[:2]}",
    )
    check(
        "nway bridges: the warning reports the bridges",
        any("Bridges over unread pairs" in w for w in bridged.get("warnings") or []),
        str(bridged.get("warnings")),
    )


def _unwrap(fn, app, args):
    """(body, status) of a route function run in a synthetic request."""
    with app.test_request_context(query_string=args):
        res = fn()
    return res if isinstance(res, tuple) else (res, 200)


def test_llm_pair_analysis_job():
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3c-bis-2 – LLM pair analysis job contract", BOLD))
    print(_color(f"{'='*60}", CYAN))

    missing = requests.post(
        f"{BASE_URL}/api/llm/pair_analysis",
        json={"collection": COLLECTION, "md5_a": file_md5},
        timeout=30,
    )
    check(
        "pair analysis rejects a missing second file",
        missing.status_code == 400,
        f"HTTP {missing.status_code}: {missing.text[:120]}",
    )
    invalid = requests.post(
        f"{BASE_URL}/api/llm/pair_analysis",
        json={
            "collection": COLLECTION,
            "md5_a": file_md5,
            "md5_b": file_md5_2,
            "threshold": 1.2,
        },
        timeout=30,
    )
    check(
        "pair analysis validates the similarity threshold",
        invalid.status_code == 400,
        f"HTTP {invalid.status_code}: {invalid.text[:120]}",
    )

    paused = test_endpoint("POST", "/api/jobs/pause", label="POST /api/jobs/pause")
    if not check(
        "worker fleet paused before pair enqueue",
        bool((paused or {}).get("paused")),
        str(paused),
    ):
        test_endpoint("DELETE", "/api/jobs/pause", label="DELETE /api/jobs/pause")
        return

    job_id = None
    try:
        started = test_endpoint(
            "POST",
            "/api/llm/pair_analysis",
            data={
                "collection": COLLECTION,
                "md5_a": file_md5,
                "md5_b": file_md5_2,
                "threshold": 0.9,
                "include_unique": True,
                "include_unchanged": False,
                "actions": ["notes", "tags"],
                "max_functions": 2,
            },
        )
        # A 5xx body is a string; record it as a failed check, not a crash.
        started = started if isinstance(started, dict) else {}
        job_id = started.get("job_id")
        check(
            "pair analysis enqueues candidates",
            bool(job_id)
            and int((started or {}).get("total") or 0) > 0
            and int((started or {}).get("total") or 0) <= 2,
            str(started),
        )
        if job_id:
            job = test_endpoint("GET", f"/api/jobs/{job_id}")
            payload = (job or {}).get("payload") or {}
            check(
                "pair job preserves exact pair and analysis settings",
                (job or {}).get("type") == "llm_pair_analysis"
                and payload.get("md5_a") == file_md5
                and payload.get("md5_b") == file_md5_2
                and payload.get("max_functions") == 2
                and payload.get("threshold") == 0.9
                and payload.get("sid") == (started or {}).get("sid"),
                str(job)[:300],
            )
            test_endpoint("POST", f"/api/jobs/{job_id}/cancel")
    finally:
        test_endpoint("DELETE", "/api/jobs/pause", label="DELETE /api/jobs/pause")


def test_search_job():
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3c-bis-2b – persisted search job contract", BOLD))
    print(_color(f"{'='*60}", CYAN))

    if not file_md5:
        print(
            _color("\n[SKIP] Need an uploaded binary – search checks skipped.", YELLOW)
        )
        return

    missing = requests.post(
        f"{BASE_URL}/api/searches",
        json={"collection": COLLECTION, "scope": {"type": "file", "md5": file_md5}},
        timeout=30,
    )
    check(
        "search rejects a missing query",
        missing.status_code == 400,
        f"HTTP {missing.status_code}: {missing.text[:120]}",
    )
    bad_scope = requests.post(
        f"{BASE_URL}/api/searches",
        json={"collection": COLLECTION, "query": "x", "scope": {"type": "nope"}},
        timeout=30,
    )
    check(
        "search validates scope.type",
        bad_scope.status_code == 400,
        f"HTTP {bad_scope.status_code}: {bad_scope.text[:120]}",
    )

    paused = test_endpoint("POST", "/api/jobs/pause", label="POST /api/jobs/pause")
    if not check(
        "worker fleet paused before search enqueue",
        bool((paused or {}).get("paused")),
        str(paused),
    ):
        test_endpoint("DELETE", "/api/jobs/pause", label="DELETE /api/jobs/pause")
        return

    search_id = None
    job_id = None
    try:
        started = test_endpoint(
            "POST",
            "/api/searches",
            data={
                "collection": COLLECTION,
                "query": "the function that decrypts the embedded configuration",
                "scope": {"type": "file", "md5": file_md5},
            },
        )
        search_id = (started or {}).get("search_id")
        job_id = (started or {}).get("job_id")
        check(
            "search enqueues a classification job",
            bool(search_id)
            and bool(job_id)
            and int((started or {}).get("total") or 0) > 0,
            str(started),
        )
        if job_id:
            job = test_endpoint("GET", f"/api/jobs/{job_id}")
            payload = (job or {}).get("payload") or {}
            check(
                "search job carries the search_id and query",
                (job or {}).get("type") == "search_classify"
                and payload.get("search_id") == search_id
                and payload.get("query")
                == "the function that decrypts the embedded configuration"
                and len(payload.get("func_ids") or []) > 0,
                str(job)[:300],
            )

        if search_id:
            listed = test_endpoint("GET", "/api/searches", label="GET /api/searches")
            check(
                "new search appears in the list",
                any(
                    s.get("id") == search_id
                    for s in (listed or {}).get("searches") or []
                ),
                str(listed)[:200],
            )

            detail = test_endpoint("GET", f"/api/searches/{search_id}")
            check(
                "search detail preserves scope and query",
                (detail or {}).get("query")
                == "the function that decrypts the embedded configuration"
                and (detail or {}).get("scope", {}).get("type") == "file",
                str(detail)[:300],
            )

            results = test_endpoint("GET", f"/api/searches/{search_id}/results")
            check(
                "results endpoint returns the paginated shape even with no hits yet",
                isinstance((results or {}).get("results"), list)
                and "total" in (results or {}),
                str(results)[:200],
            )

            # apply_tag is synchronous and independent of classification having
            # run -- it must work against the search's own resolved functions.
            func_id = (job.get("payload") or {}).get("func_ids", [None])[0]
            if func_id:
                tagged = test_endpoint(
                    "POST",
                    f"/api/searches/{search_id}/apply_tag",
                    data={"func_ids": [func_id], "tag": "search-triage-test"},
                )
                check(
                    "apply_tag tags the selected function directly",
                    func_id in ((tagged or {}).get("applied") or []),
                    str(tagged),
                )
                test_endpoint(
                    "POST",
                    "/api/tags/remove",
                    data={
                        "collection": COLLECTION,
                        "entity_type": "function",
                        "entity_id": func_id,
                        "tag": "search-triage-test",
                    },
                    label="POST /api/tags/remove (search-triage-test, cleanup)",
                )

            analyzed = test_endpoint(
                "POST",
                f"/api/searches/{search_id}/analyze",
                data={"func_ids": [func_id] if func_id else []},
            )
            handoff_job_id = (analyzed or {}).get("job_id")
            check(
                "analyze hands the selection to a normal contextual-batch job",
                bool(handoff_job_id),
                str(analyzed),
            )
            if handoff_job_id:
                handoff_job = test_endpoint("GET", f"/api/jobs/{handoff_job_id}")
                check(
                    "handoff job defaults custom_prompt to the search query",
                    (handoff_job or {}).get("type") == "llm_contextual_batch"
                    and (handoff_job or {}).get("payload", {}).get("custom_prompt")
                    == "the function that decrypts the embedded configuration",
                    str(handoff_job)[:300],
                )
                test_endpoint("POST", f"/api/jobs/{handoff_job_id}/cancel")

            test_endpoint("POST", f"/api/jobs/{job_id}/cancel")

            deleted = test_endpoint("DELETE", f"/api/searches/{search_id}")
            check(
                "delete search reports success",
                (deleted or {}).get("status") == "success",
                str(deleted),
            )
            gone = requests.get(f"{BASE_URL}/api/searches/{search_id}", timeout=30)
            check(
                "deleted search is gone",
                gone.status_code == 404,
                f"HTTP {gone.status_code}: {gone.text[:120]}",
            )
    finally:
        test_endpoint("DELETE", "/api/jobs/pause", label="DELETE /api/jobs/pause")


def test_bin_sim_notes_and_tags():
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3c-bis-3 – Bin_sim pair notes and tags", BOLD))
    print(_color(f"{'='*60}", CYAN))

    if not file_md5 or not file_md5_2:
        print(
            _color(
                "\n[SKIP] Need two binaries – bin_sim notes/tags checks skipped.",
                YELLOW,
            )
        )
        return

    # The plain (no `table`) diff response is the full doc, sid included.
    diff = test_endpoint(
        "GET",
        "/api/bin_sim/diff",
        params={"collection": COLLECTION, "md5_a": file_md5, "md5_b": file_md5_2},
        label="GET /api/bin_sim/diff (full doc, for sid)",
    )
    sid = (diff or {}).get("sid")
    if not check("bin_sim diff doc carries its own sid", bool(sid), str(diff)[:200]):
        return

    # --- tags: plain tag, then bookmark/ignore, all through the generic
    # tag_service entity_type path bin_sim now shares with file/function ---
    add_tag_resp = test_endpoint(
        "POST",
        "/api/tags/add",
        data={
            "collection": COLLECTION,
            "entity_type": "bin_sim",
            "entity_id": sid,
            "tag": "reviewed",
        },
        label="POST /api/tags/add (bin_sim)",
    )
    check(
        "bin_sim tag add reports success",
        (add_tag_resp or {}).get("status") == "success",
        str(add_tag_resp),
    )

    for special in ("bookmark", "ignore"):
        resp = test_endpoint(
            "POST",
            "/api/tags/add",
            data={
                "collection": COLLECTION,
                "entity_type": "bin_sim",
                "entity_id": sid,
                "tag": special,
            },
            label=f"POST /api/tags/add (bin_sim {special})",
        )
        check(
            f"bin_sim {special} tag add reports success",
            (resp or {}).get("status") == "success",
            str(resp),
        )

    diff2 = test_endpoint(
        "GET",
        "/api/bin_sim/diff",
        params={"collection": COLLECTION, "md5_a": file_md5, "md5_b": file_md5_2},
        label="GET /api/bin_sim/diff (after tagging)",
    )
    pair_user_tags = (diff2 or {}).get("user_tags") or []
    check(
        "bin_sim pair doc reflects added tags",
        all(t in pair_user_tags for t in ("reviewed", "bookmark", "ignore")),
        f"user_tags={pair_user_tags}",
    )

    search_after_tag = test_endpoint(
        "GET",
        "/api/bin_sim/search",
        params={"collection": COLLECTION},
        label="GET /api/bin_sim/search (after tagging)",
    )
    matching = [
        r for r in (search_after_tag or {}).get("results", []) if r.get("_id") == sid
    ]
    check(
        "bin_sim search result exposes sid as _id",
        bool(matching),
        f"sid={sid}, ids={[r.get('_id') for r in (search_after_tag or {}).get('results', [])][:5]}",
    )
    if matching:
        check(
            "bin_sim search result carries the pair's own user_tags",
            "reviewed" in (matching[0].get("user_tags") or []),
            str(matching[0].get("user_tags")),
        )

    remove_tag_resp = test_endpoint(
        "POST",
        "/api/tags/remove",
        data={
            "collection": COLLECTION,
            "entity_type": "bin_sim",
            "entity_id": sid,
            "tag": "reviewed",
        },
        label="POST /api/tags/remove (bin_sim)",
    )
    check(
        "bin_sim tag remove reports success",
        (remove_tag_resp or {}).get("status") == "success",
        str(remove_tag_resp),
    )

    # --- notes: add / update / remove against the pair's own note family ---
    add_note_resp = test_endpoint(
        "POST",
        "/api/notes/bin_sim/add",
        data={"sid": sid, "text": "Confirmed same malware family.", "owner": "user"},
        label="POST /api/notes/bin_sim/add",
    )
    note = (add_note_resp or {}).get("note") or {}
    check(
        "bin_sim note add reports success with a note id",
        (add_note_resp or {}).get("status") == "success" and bool(note.get("id")),
        str(add_note_resp),
    )
    note_id = note.get("id")

    list_notes_resp = test_endpoint(
        "GET",
        "/api/notes/bin_sim/list",
        params={"sid": sid},
        label="GET /api/notes/bin_sim/list",
    )
    check(
        "bin_sim note appears in list",
        any(n.get("id") == note_id for n in (list_notes_resp or {}).get("notes", [])),
        str(list_notes_resp)[:200],
    )

    search_after_note = test_endpoint(
        "GET",
        "/api/bin_sim/search",
        params={"collection": COLLECTION},
        label="GET /api/bin_sim/search (after note)",
    )
    matching = [
        row
        for row in (search_after_note or {}).get("results", [])
        if row.get("_id") == sid
    ]
    check(
        "bin_sim search omits note content but carries the note badge",
        bool(matching)
        and "notes" not in matching[0]
        and "user" in (matching[0].get("note_owners") or [])
        and matching[0].get("note_count", 0) >= 1,
        str(matching[0] if matching else None)[:200],
    )

    # The comparison view is built from the compact `view=sankey` projection,
    # not the full doc, and addresses the pair's notes by sid. Drop sid from
    # that projection and the view has no way to reach the notes it just wrote.
    sankey = test_endpoint(
        "GET",
        "/api/bin_sim/diff",
        params={
            "collection": COLLECTION,
            "md5_a": file_md5,
            "md5_b": file_md5_2,
            "view": "sankey",
        },
        label="GET /api/bin_sim/diff (view=sankey, pair identity)",
    )
    check(
        "sankey projection carries the pair's sid",
        (sankey or {}).get("sid") == sid,
        f"sid={sid}, got={(sankey or {}).get('sid')}",
    )
    check(
        "sankey projection carries the pair's note badge",
        "user" in ((sankey or {}).get("note_owners") or [])
        and (sankey or {}).get("note_count", 0) >= 1,
        f"note_owners={(sankey or {}).get('note_owners')}, note_count={(sankey or {}).get('note_count')}",
    )

    if note_id:
        update_resp = test_endpoint(
            "PUT",
            "/api/notes/bin_sim/update",
            data={
                "sid": sid,
                "note_id": note_id,
                "text": "Updated: same malware family, high confidence.",
            },
            label="PUT /api/notes/bin_sim/update",
        )
        check(
            "bin_sim note update reports success",
            (update_resp or {}).get("status") == "success",
            str(update_resp),
        )

        # test_endpoint's DELETE branch doesn't forward a body, and this route
        # needs one -- go straight through requests, like the other note
        # cleanup calls in this file do.
        remove_note_http = requests.delete(
            f"{BASE_URL}/api/notes/bin_sim/remove",
            json={"sid": sid, "note_id": note_id},
            timeout=30,
        )
        try:
            remove_note_resp = remove_note_http.json()
        except Exception:
            remove_note_resp = None
        check(
            "bin_sim note remove reports success",
            remove_note_http.status_code == 200
            and (remove_note_resp or {}).get("status") == "success",
            f"HTTP {remove_note_http.status_code}: {remove_note_resp}",
        )

    # Cleanup: drop the bookmark/ignore tags this test added so it doesn't
    # leak state into whatever runs after it against the same pair.
    for special in ("bookmark", "ignore"):
        test_endpoint(
            "POST",
            "/api/tags/remove",
            data={
                "collection": COLLECTION,
                "entity_type": "bin_sim",
                "entity_id": sid,
                "tag": special,
            },
            label=f"POST /api/tags/remove (bin_sim {special}, cleanup)",
        )


def test_exact_pair_resplit():
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3c-bis-2 – exact pair tag resplit", BOLD))
    print(_color(f"{'='*60}", CYAN))

    if not file_md5 or not file_md5_2:
        print(_color("\n[SKIP] Need two binaries – resplit check skipped.", YELLOW))
        return

    before = {table: _diff_page(file_md5, file_md5_2, table) for table in DIFF_TABLES}
    md5_a, md5_b = sorted((file_md5, file_md5_2))
    sid = f"{COLLECTION}:bin_sim:{_suite_algo()}:{md5_a}::{md5_b}"
    started = test_endpoint(
        "POST",
        "/api/bin_sim/resplit",
        data={
            "collection": COLLECTION,
            "algo": _suite_algo(),
            "sid": sid,
        },
        label="POST /api/bin_sim/resplit (exact sid)",
    )
    completed = isinstance(started, dict) and wait_for_pipeline(
        started.get("job_id"), banner=" STEP 3c – Wait for exact pair resplit"
    )
    check("exact pair resplit job completes", completed, str(started))
    after = {table: _diff_page(file_md5, file_md5_2, table) for table in DIFF_TABLES}
    check(
        "exact pair resplit preserves similarity diff rows",
        before == after,
        "paged diff changed after tag-only resplit",
    )


def test_diff_injection_score():
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3c-ter – unique function injection ranking", BOLD))
    print(_color(f"{'='*60}", CYAN))
    _check_diff_injection_ranking()


def _check_diff_injection_ranking():
    """Unique rows expose the ranking used by comparison analysis."""
    page = _diff_page(file_md5, file_md5_2, "unique_to_a", "injection_score")
    rows = (page or {}).get("items") or []
    if not check(
        "diff ranking: fixture has unique functions",
        bool(rows),
        "unique_to_a returned no rows",
    ):
        return

    ref_graph = test_endpoint(
        "GET",
        "/api/file/call_graph",
        params={"collection": COLLECTION, "file_md5": file_md5_2},
        label="GET /api/file/call_graph (reference maximum for diff ranking)",
    )
    ref_addrs = [
        int(n["entrypoint"], 16)
        for n in (ref_graph or {}).get("nodes", [])
        if n.get("entrypoint")
    ]
    if not check(
        "diff ranking: reference graph has comparable addresses",
        bool(ref_addrs),
        "reference graph returned no function addresses",
    ):
        return

    ref_max = max(ref_addrs)
    expected = []
    flags_ok = True
    fields_ok = True
    for row in rows:
        fields_ok &= "appended" in row and "injection_score" in row
        addr = int(row["func_id"].rsplit(":", 1)[-1], 16)
        appended = addr > ref_max
        flags_ok &= row.get("appended") is appended
        expected.append(
            float(row.get("avg_features") or 0)
            * float(row.get("sim_rarity") or 0)
            * (2 if appended else 1)
        )

    check(
        "diff ranking: unique rows expose appended and injection_score",
        fields_ok,
        f"first row: {rows[0]}",
    )
    check(
        "diff ranking: appended is relative to the reference file maximum",
        flags_ok,
        f"reference max: {ref_max:x}",
    )
    actual = [float(row["injection_score"]) for row in rows]
    check(
        "diff ranking: score follows the documented formula",
        all(abs(a - e) < 1e-9 for a, e in zip(actual, expected)),
        f"actual={actual[:5]} expected={expected[:5]}",
    )
    check(
        "diff ranking: sort_col=injection_score orders descending",
        actual == sorted(actual, reverse=True),
        f"scores={actual[:10]}",
    )


def test_retained_call_graph():
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3c-quater – retained unique call graph", BOLD))
    print(_color(f"{'='*60}", CYAN))

    diff_a = test_endpoint(
        "GET",
        "/api/diff",
        params={
            "collection_a": COLLECTION,
            "md5_a": file_md5,
            "md5_b": file_md5_2,
            "table": "unique_to_a",
            "limit": 0,
        },
        label="GET /api/diff unique_to_a (retained graph source)",
    )
    expected_a = {row["func_id"] for row in (diff_a or {}).get("items", [])}
    if not check(
        "retained graph: fixture has unique target functions",
        bool(expected_a),
        "unique_to_a returned no functions",
    ):
        return

    graph = test_endpoint(
        "GET",
        "/api/file/call_graph",
        params={
            "collection": COLLECTION,
            "file_md5": file_md5,
            "retain": file_md5_2,
        },
        label="GET /api/file/call_graph?retain=reference",
    )
    nodes = (graph or {}).get("nodes", [])
    edges = (graph or {}).get("edges", [])
    node_ids = [node["id"] for node in nodes]
    check(
        "retained graph: nodes equal the target unique set",
        set(node_ids) == expected_a,
        f"missing={list(expected_a - set(node_ids))[:3]} extra={list(set(node_ids) - expected_a)[:3]}",
    )
    check(
        "retained graph: every edge is induced within the unique set",
        all(
            e.get("source") in expected_a and e.get("target") in expected_a
            for e in edges
        ),
        f"bad edges: {[e for e in edges if e.get('source') not in expected_a or e.get('target') not in expected_a][:3]}",
    )

    degree = {fid: 0 for fid in expected_a}
    for edge in edges:
        degree[edge["source"]] += 1
        degree[edge["target"]] += 1
    check(
        "retained graph: unique_degree matches returned edges",
        all(node.get("unique_degree") == degree[node["id"]] for node in nodes),
        f"first rows: {nodes[:3]}",
    )
    expected_order = sorted(
        nodes,
        key=lambda n: (
            -degree[n["id"]],
            -int(n.get("features_count") or 0),
            n["id"],
        ),
    )
    check(
        "retained graph: nodes are ranked by degree then features",
        node_ids == [node["id"] for node in expected_order]
        and [node.get("rank") for node in nodes] == list(range(1, len(nodes) + 1)),
        f"first ids: {node_ids[:5]}",
    )

    limited = test_endpoint(
        "GET",
        "/api/file/call_graph",
        params={
            "collection": COLLECTION,
            "file_md5": file_md5,
            "retain": file_md5_2,
            "max_nodes": 2,
        },
        label="GET /api/file/call_graph?retain=reference&max_nodes=2",
    )
    limited_nodes = (limited or {}).get("nodes", [])
    limited_ids = {node["id"] for node in limited_nodes}
    check(
        "retained graph: max_nodes keeps the ranked prefix",
        [node["id"] for node in limited_nodes] == node_ids[:2],
        f"got={[node['id'] for node in limited_nodes]} want={node_ids[:2]}",
    )
    check(
        "retained graph: truncated edges remain induced",
        all(
            e.get("source") in limited_ids and e.get("target") in limited_ids
            for e in (limited or {}).get("edges", [])
        ),
        f"limited edges: {(limited or {}).get('edges', [])}",
    )

    diff_b = test_endpoint(
        "GET",
        "/api/diff",
        params={
            "collection_a": COLLECTION,
            "md5_a": file_md5,
            "md5_b": file_md5_2,
            "table": "unique_to_b",
            "limit": 0,
        },
        label="GET /api/diff unique_to_b (reverse retained graph source)",
    )
    expected_b = {row["func_id"] for row in (diff_b or {}).get("items", [])}
    reverse = test_endpoint(
        "GET",
        "/api/file/call_graph",
        params={
            "collection": COLLECTION,
            "file_md5": file_md5_2,
            "retain": file_md5,
        },
        label="GET /api/file/call_graph?retain=reference (reversed)",
    )
    check(
        "retained graph: reversing the pair selects the opposite unique side",
        {node["id"] for node in (reverse or {}).get("nodes", [])} == expected_b,
        f"expected {len(expected_b)} reverse nodes",
    )


def _check_diff_cache_expiry():
    """Sliding-idle / hard-ceiling expiry, driven directly rather than by sleeping.

    This runs in the test process, so it touches its own import of the module and
    never the cache the live app is using. Timestamps are rewritten in place: a
    real 60s idle wait or a 600s ceiling wait has no business in the suite.
    """
    try:
        from bsimvis.app.routes import bin_sim as bs
    except ImportError as exc:
        print(
            _color(
                f"\n[SKIP] bsimvis not importable ({exc}) – expiry checks skipped.",
                YELLOW,
            )
        )
        return

    def seed(key, age, idle):
        """Put `key` in the cache, hydrated `age`s ago and last read `idle`s ago."""
        doc = {"key": key}
        bs._diff_cache_put((key,), doc)
        now = time.time()
        with bs._DIFF_CACHE_LOCK:
            bs._DIFF_CACHE[(key,)] = (now - age, now - idle, doc)
        return doc

    fresh = seed("ttl-fresh", age=0, idle=0)
    check(
        "diff cache: fresh entry is a hit",
        bs._diff_cache_get(("ttl-fresh",)) is fresh,
        "freshly stored doc was not returned",
    )

    seed("ttl-idle", age=0, idle=bs._DIFF_IDLE_TTL + 1)
    check(
        "diff cache: entry idle past the TTL is dropped",
        bs._diff_cache_get(("ttl-idle",)) is None,
        f"idle > {bs._DIFF_IDLE_TTL}s survived",
    )

    # The point of the sliding window: older than the idle TTL by hydration age,
    # but read recently, so it stays — and the read pushes the idle clock forward.
    slid = seed("ttl-slide", age=bs._DIFF_IDLE_TTL * 2, idle=1)
    hit = bs._diff_cache_get(("ttl-slide",))
    with bs._DIFF_CACHE_LOCK:
        entry = bs._DIFF_CACHE.get(("ttl-slide",))
    check(
        "diff cache: continued use slides the idle window",
        hit is slid and entry is not None and time.time() - entry[1] < 1,
        f"hit={hit is slid}, entry={'missing' if entry is None else round(time.time() - entry[1], 3)}",
    )

    seed("ttl-ceiling", age=bs._DIFF_MAX_AGE + 1, idle=0)
    check(
        "diff cache: entry past the max age is dropped even when in use",
        bs._diff_cache_get(("ttl-ceiling",)) is None,
        f"age > {bs._DIFF_MAX_AGE}s survived a recent read",
    )

    with bs._DIFF_CACHE_LOCK:
        for k in ("ttl-fresh", "ttl-slide"):
            bs._DIFF_CACHE.pop((k,), None)


# ---------------------------------------------------------------------------
# Step 3d – Pool/collection equivalence (absorbed from test_pools.py)
#
# The invariant: how binaries are grouped must not change the analysis. Two
# binaries in ONE collection, built the normal way, must produce exactly what
# the SAME two binaries produce when split across two collections joined by a
# pool. The pool path is a separate implementation end to end — its own sim
# build, its own clustering, its own bin_sim — so this is what stops the two
# from silently diverging.
#
# Compares four things: the bin_sim score, the bin_sim doc (matched/unique
# cluster diff), function similarity (pairs, scores, docs) and function
# clusters (membership + metadata).
#
# All tuning params are omitted everywhere on purpose: both sides then fall
# back to the same config defaults and are compared on equal footing.
# ---------------------------------------------------------------------------
EQ_ARM = "./data/test/v01_arm_x64"
EQ_LINUX = "./data/test/v01_linux_x64"
EQ_ALGO = _suite_algo()


def _clean_fid(fid):
    """{coll}:func:{md5}:{addr} -> {md5}:{addr}. The two sides live in different
    collections, so ids only compare after the prefix is dropped."""
    fid = fid.decode() if isinstance(fid, bytes) else str(fid)
    i = fid.find(":func:")
    return fid[i + 6 :] if i != -1 else fid


def _build_canonical_map(single_pairs, md5_a):
    """Maps interchangeable functions onto one representative.

    Identical functions (same similarity profile) are tie-broken arbitrarily by
    each build, so single and pool can pick different-but-equivalent partners.
    Without this, those ties read as mismatches. Group A functions by their
    profile of (partner, score), then group B functions by their profile of
    (canonical A, score), and elect min() of each group.
    """
    from collections import defaultdict

    profile_a = defaultdict(list)
    for f1, f2, score in single_pairs:
        f1_in_a, f2_in_a = md5_a in f1, md5_a in f2
        if f1_in_a != f2_in_a:  # cross-binary only
            fa, fb = (f1, f2) if f1_in_a else (f2, f1)
            profile_a[fa].append((fb, round(score, 4)))

    groups = defaultdict(list)
    for fa, prof in profile_a.items():
        groups[tuple(sorted(prof))].append(fa)
    canonical = {}
    for _, funcs in groups.items():
        rep = min(funcs)
        for f in funcs:
            canonical[f] = rep

    profile_b = defaultdict(list)
    for f1, f2, score in single_pairs:
        f1_in_a, f2_in_a = md5_a in f1, md5_a in f2
        if f1_in_a != f2_in_a:
            fa, fb = (f1, f2) if f1_in_a else (f2, f1)
            profile_b[fb].append((canonical.get(fa, fa), round(score, 4)))

    groups = defaultdict(list)
    for fb, prof in profile_b.items():
        groups[tuple(sorted(prof))].append(fb)
    for _, funcs in groups.items():
        rep = min(funcs)
        for f in funcs:
            canonical[f] = rep
    return canonical


def _upload_eq(path, collection):
    with open(path, "rb") as fh:
        raw = fh.read()
    resp = requests.post(
        f"{BASE_URL}/api/file/upload",
        params={
            "collection": collection,
            "file_name": os.path.basename(path),
            "batch_name": "Equivalence Run",
            "profile": "fast",
            "min_func_len": 10,
            "skip_sim": "false",
        },
        data=raw,
        headers={"Content-Type": "application/octet-stream"},
        timeout=60,
    )
    resp.raise_for_status()
    return resp.json()


def _wait_all(job_ids, what):
    """Polls several jobs to completion. Quiet: one line per batch, not per poll."""
    pending = {j for j in job_ids if j}
    if not pending:
        return
    print(f"     waiting for {what} ({len(pending)} job(s)) …", end="", flush=True)
    deadline = time.time() + POLL_TIMEOUT
    while pending and time.time() < deadline:
        time.sleep(POLL_INTERVAL)
        for j in list(pending):
            try:
                resp = requests.get(f"{BASE_URL}/api/jobs/{j}", timeout=10)
                if resp.status_code == 200:
                    if str(resp.json().get("status", "")).lower() in (
                        "completed",
                        "failed",
                        "cancelled",
                    ):
                        pending.discard(j)
            except Exception:
                pass
    print(" done." if not pending else _color(" TIMEOUT", RED))


def test_tag_vocabulary_and_llm_batch():
    """Tag vocabulary CRUD (/api/tags/list|create|delete|llm) and LLM batch jobs.

    The LLM itself (Ollama) may not be reachable in a test environment, so the
    batch checks cover job acceptance, selection resolution, the size cap and
    cancellation — not the generated content.
    """
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3d – Tag vocabulary + LLM batch", BOLD))
    print(_color(f"{'='*60}", CYAN))

    if not file_md5 or not func_id1:
        print(
            _color("\n[SKIP] No uploaded file – tag/LLM batch checks skipped.", YELLOW)
        )
        return

    vocab_tag = f"vocab_{uuid.uuid4().hex[:6]}"

    # --- vocabulary entry with no members ---
    test_endpoint(
        "POST",
        "/api/tags/create",
        data={
            "collection": COLLECTION,
            "tag": vocab_tag,
            "color": "#ff00ff",
            "llm": True,
        },
        label="POST /api/tags/create",
    )
    listing = test_endpoint(
        "GET", "/api/tags/list", params={"collection": COLLECTION, "q": vocab_tag}
    )
    row = next(
        (i for i in (listing or {}).get("items", []) if i.get("tag") == vocab_tag), None
    )
    check("tags/list returns the created tag", row is not None, str(row))
    if row:
        check(
            "created tag is flagged for LLM",
            row.get("llm") is True,
            str(row.get("llm")),
        )
        check(
            "created tag has no members",
            row.get("total_count") == 0,
            str(row.get("total_count")),
        )

    # Duplicate creation is refused rather than silently resetting the metadata.
    dup = test_endpoint(
        "POST",
        "/api/tags/create",
        data={"collection": COLLECTION, "tag": vocab_tag},
        expected_ok=False,
        label="POST /api/tags/create (duplicate)",
    )
    check("duplicate tag creation refused", "error" in (dup or {}), str(dup))

    # --- llm flag toggle ---
    test_endpoint(
        "POST",
        "/api/tags/llm",
        data={"collection": COLLECTION, "tag": vocab_tag, "llm": False},
        label="POST /api/tags/llm",
    )
    listing = test_endpoint(
        "GET",
        "/api/tags/list",
        params={"collection": COLLECTION, "q": vocab_tag},
        label="GET /api/tags/list (after llm toggle)",
    )
    row = next(
        (i for i in (listing or {}).get("items", []) if i.get("tag") == vocab_tag), None
    )
    check("llm flag cleared", row is not None and row.get("llm") is False, str(row))

    # --- delete strips the tag from entities, not just the vocabulary ---
    test_endpoint(
        "POST",
        "/api/tags/add",
        data={
            "collection": COLLECTION,
            "entity_type": "function",
            "entity_id": func_id1,
            "tag": vocab_tag,
        },
        label="POST /api/tags/add (before delete)",
    )
    deleted = test_endpoint(
        "POST",
        "/api/tags/delete",
        data={"collection": COLLECTION, "tag": vocab_tag},
        label="POST /api/tags/delete",
    )
    check(
        "delete reports the function it was stripped from",
        (deleted or {}).get("removed", {}).get("function", 0) >= 1,
        str((deleted or {}).get("removed")),
    )
    listing = test_endpoint(
        "GET",
        "/api/tags/list",
        params={"collection": COLLECTION, "q": vocab_tag},
        label="GET /api/tags/list (after delete)",
    )
    check(
        "deleted tag gone from vocabulary",
        not [i for i in (listing or {}).get("items", []) if i.get("tag") == vocab_tag],
        str(listing),
    )
    resp = requests.get(
        f"{BASE_URL}/api/function/search",
        params={"collection": COLLECTION, "user_tag": vocab_tag, "limit": 5},
        timeout=30,
    )
    remaining = resp.json().get("functions", []) if resp.status_code == 200 else []
    check("deleted tag stripped from functions", not remaining, str(len(remaining)))

    # --- batch: explicit ids ---
    started = test_endpoint(
        "POST",
        "/api/llm/batch",
        data={
            "collection": COLLECTION,
            "func_ids": [func_id1],
            "actions": ["notes", "tags"],
        },
        label="POST /api/llm/batch (func_ids)",
    )
    job_id = (started or {}).get("job_id")
    check("batch job created", bool(job_id), str(started))
    check(
        "batch total matches selection", (started or {}).get("total") == 1, str(started)
    )

    if job_id:
        status = test_endpoint("GET", f"/api/llm/batch/{job_id}")
        check(
            "batch status exposes counts and errors",
            isinstance(status, dict) and "counts" in status and "errors" in status,
            str(status)[:200],
        )
        cancelled = test_endpoint(
            "POST",
            f"/api/llm/batch/{job_id}/cancel",
            label="POST /api/llm/batch/<id>/cancel",
        )
        check(
            "batch cancel accepted",
            (cancelled or {}).get("status") == "cancelled",
            str(cancelled),
        )

    # --- batch: filter-based selection resolves server-side ---
    filtered = test_endpoint(
        "POST",
        "/api/llm/batch",
        data={
            "collection": COLLECTION,
            "filters": f"file_md5={file_md5}",
            "actions": ["notes"],
        },
        label="POST /api/llm/batch (filters)",
    )
    check(
        "filter selection resolved to functions",
        (filtered or {}).get("total", 0) > 0,
        str(filtered),
    )
    if (filtered or {}).get("job_id"):
        test_endpoint(
            "POST",
            f"/api/llm/batch/{filtered['job_id']}/cancel",
            label="POST /api/llm/batch/<id>/cancel (filters)",
        )

    # --- batch: the size cap guards filter-resolved sets, not an explicit list.
    #     A caller who named every id already knows how many there are. ---
    from bsimvis.app.services.llm_batch_service import max_batch_size

    over = max_batch_size() + 1
    oversized = test_endpoint(
        "POST",
        "/api/llm/batch",
        data={
            "collection": COLLECTION,
            "func_ids": [f"{COLLECTION}:func:{file_md5}:{i:08x}" for i in range(over)],
            "actions": ["notes"],
        },
        label="POST /api/llm/batch (explicit selection over cap)",
    )
    check(
        "explicit oversized batch accepted",
        (oversized or {}).get("total") == over,
        str(oversized)[:200],
    )
    if (oversized or {}).get("job_id"):
        test_endpoint(
            "POST",
            f"/api/llm/batch/{oversized['job_id']}/cancel",
            label="POST /api/llm/batch/<id>/cancel (over cap)",
        )

    # --- invalid action is rejected ---
    bad = test_endpoint(
        "POST",
        "/api/llm/batch",
        data={"collection": COLLECTION, "func_ids": [func_id1], "actions": ["bogus"]},
        expected_ok=False,
        label="POST /api/llm/batch (invalid action)",
    )
    check("invalid action refused", "error" in (bad or {}), str(bad))


def test_llm_agentic_analysis():
    """Agentic LLM analysis module: chat sessions and context-aware batch
    tagging (/api/llm/chat/*, /api/llm/contextual_batch*).

    Ollama may not be reachable in a test environment, so -- same split as
    test_tag_vocabulary_and_llm_batch -- this covers session/job plumbing
    (creation, lookup, validation, cancellation), not generated content.
    """
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3d – Agentic LLM analysis (chat + contextual batch)", BOLD))
    print(_color(f"{'='*60}", CYAN))

    if not file_md5 or not func_id1:
        print(
            _color(
                "\n[SKIP] No uploaded file – agentic analysis checks skipped.", YELLOW
            )
        )
        return

    # --- chat session lifecycle (no message sent: that needs a live Ollama) ---
    started = test_endpoint(
        "POST",
        "/api/llm/chat/session",
        data={"collection": COLLECTION},
        label="POST /api/llm/chat/session",
    )
    session_id = (started or {}).get("session_id")
    check("chat session created", bool(session_id), str(started))

    if session_id:
        got = test_endpoint(
            "GET",
            f"/api/llm/chat/session/{session_id}",
            label="GET /api/llm/chat/session/<id>",
        )
        check(
            "fresh session has no analyst-facing messages yet",
            isinstance(got, dict) and got.get("messages") == [],
            str(got),
        )

    missing = test_endpoint(
        "GET",
        "/api/llm/chat/session/not-a-real-session",
        expected_ok=False,
        label="GET /api/llm/chat/session/<id> (unknown)",
    )
    check("unknown session id returns error", "error" in (missing or {}), str(missing))

    no_collection = test_endpoint(
        "POST",
        "/api/llm/chat/session",
        data={},
        expected_ok=False,
        label="POST /api/llm/chat/session (missing collection)",
    )
    check(
        "chat session without collection refused",
        "error" in (no_collection or {}),
        str(no_collection),
    )

    # --- contextual batch: explicit ids ---
    ctx_started = test_endpoint(
        "POST",
        "/api/llm/contextual_batch",
        data={
            "collection": COLLECTION,
            "func_ids": [func_id1],
            "actions": ["notes", "tags"],
        },
        label="POST /api/llm/contextual_batch (func_ids)",
    )
    ctx_job_id = (ctx_started or {}).get("job_id")
    check("contextual batch job created", bool(ctx_job_id), str(ctx_started))
    check(
        "contextual batch total matches selection",
        (ctx_started or {}).get("total") == 1,
        str(ctx_started),
    )

    if ctx_job_id:
        status = test_endpoint("GET", f"/api/llm/contextual_batch/{ctx_job_id}")
        check(
            "contextual batch status exposes counts and errors",
            isinstance(status, dict) and "counts" in status and "errors" in status,
            str(status)[:200],
        )
        cancelled = test_endpoint(
            "POST",
            f"/api/llm/contextual_batch/{ctx_job_id}/cancel",
            label="POST /api/llm/contextual_batch/<id>/cancel",
        )
        check(
            "contextual batch cancel accepted",
            (cancelled or {}).get("status") == "cancelled",
            str(cancelled),
        )

    # --- contextual batch: filter-based selection resolves server-side ---
    ctx_filtered = test_endpoint(
        "POST",
        "/api/llm/contextual_batch",
        data={
            "collection": COLLECTION,
            "filters": f"file_md5={file_md5}",
            "actions": ["notes"],
        },
        label="POST /api/llm/contextual_batch (filters)",
    )
    check(
        "contextual batch filter selection resolved to functions",
        (ctx_filtered or {}).get("total", 0) > 0,
        str(ctx_filtered),
    )
    if (ctx_filtered or {}).get("job_id"):
        test_endpoint(
            "POST",
            f"/api/llm/contextual_batch/{ctx_filtered['job_id']}/cancel",
            label="POST /api/llm/contextual_batch/<id>/cancel (filters)",
        )

    # --- empty selection is refused rather than starting a vacuous job ---
    empty = test_endpoint(
        "POST",
        "/api/llm/contextual_batch",
        data={"collection": COLLECTION, "func_ids": []},
        expected_ok=False,
        label="POST /api/llm/contextual_batch (no func_ids or filters)",
    )
    check("empty selection refused", "error" in (empty or {}), str(empty))


def test_pool_collection_equivalence():
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 3d – Pool vs collection equivalence", BOLD))
    print(_color(f"{'='*60}", CYAN))

    for p in (EQ_ARM, EQ_LINUX):
        if not os.path.isfile(p):
            print(_color(f"\n[SKIP] {p} missing – equivalence checks skipped.", YELLOW))
            return

    import json as _json
    from bsimvis.app.services.pool_service import pool_service
    from bsimvis.app.services.redis_client import get_redis

    run = uuid.uuid4().hex[:6]
    single = f"eq_single_{run}"
    sep_arm, sep_linux = f"eq_arm_{run}", f"eq_linux_{run}"
    eq_pool = f"eq_pool_{run}"
    r = get_redis()

    try:
        # ── Ingest: same two binaries, grouped two different ways ─────────
        print(_color("\n  [Ingest]", BOLD))
        jobs, md5_arm, md5_linux = [], None, None
        for path, coll in (
            (EQ_ARM, single),
            (EQ_LINUX, single),
            (EQ_ARM, sep_arm),
            (EQ_LINUX, sep_linux),
        ):
            body = _upload_eq(path, coll)
            jobs.append(body.get("pipeline_id"))
            if path == EQ_ARM:
                md5_arm = body.get("file_md5")
            else:
                md5_linux = body.get("file_md5")
        _wait_all(jobs, "ingestion")
        if not check(
            "equivalence: both binaries ingested", bool(md5_arm and md5_linux)
        ):
            return

        # ── Path A: one collection, the normal build ──────────────────────
        print(_color("\n  [Collection build]", BOLD))
        for path, payload in (
            (
                "/api/similarity/build",
                {"collection": single, "all": True, "algo": EQ_ALGO, "top_k": 1000},
            ),
            ("/api/cluster/build", {"collection": single}),
            ("/api/bin_sim/build", {"collection": single}),
            ("/api/bin_cluster/build", {"collection": single}),
        ):
            resp = requests.post(f"{BASE_URL}{path}", json=payload, timeout=10)
            resp.raise_for_status()
            _wait_all([resp.json().get("job_id")], path.rsplit("/", 2)[-2])

        # ── Path B: two collections joined by a pool ──────────────────────
        # The single collection follows clustering.bin_engine; the pool must
        # use the same engine or their cluster keys can't be compared.
        from bsimvis.app.services.config_service import config_service

        bin_engine = config_service.get("clustering.bin_engine", "hierarchical_snn")
        bin_ns = f"{EQ_ALGO}:snn" if bin_engine == "hierarchical_snn" else EQ_ALGO
        print(_color("\n  [Pool build]", BOLD))
        ok, msg = pool_service.create_pool(
            eq_pool,
            "Equivalence Pool",
            [sep_arm, sep_linux],
            {
                "only_cross_collection": False,
                "func_sim_params": {},
                "func_cluster_params": {},
                "file_sim_params": {"enabled": True},
                "file_cluster_params": {"cluster_algo": bin_engine},
            },
        )
        if not check("equivalence: pool created over the split collections", ok, msg):
            return
        for path in (f"/api/pool/{eq_pool}/build", f"/api/pool/{eq_pool}/cluster"):
            resp = requests.post(f"{BASE_URL}{path}", timeout=10)
            resp.raise_for_status()
            _wait_all([resp.json().get("job_id")], path.rsplit("/", 1)[-1])
            if path.endswith("/build"):
                build_job = resp.json().get("job_id")

        # Fan-out: every pair has a doc, and the pipeline holds tile group + finalizer.
        n_bins = 2
        check(
            "pool bin_sim: built set holds N*(N-1)/2 pairs",
            r.scard(f"global:pool:{eq_pool}:bin_sim:built:{EQ_ALGO}")
            == n_bins * (n_bins - 1) // 2,
        )
        from bsimvis.app.services.job_service import JobService

        jr = JobService().r  # jobs live in Redis, not Kvrocks
        kids = [
            jr.hgetall(f"job:{t}")
            for t in _json.loads(jr.hget(f"job:{build_job}", "task_ids") or "[]")
        ]
        check(
            "pool bin_sim: tile group and finalizer spliced into pipeline",
            any(k.get("type") == "group" for k in kids)
            and any(
                k.get("type") == "build_pool_bin_sim"
                and _json.loads(k.get("payload", "{}")).get("finalize")
                for k in kids
            ),
        )

        # ── Canonical map, from the single collection's cross-binary sims ──
        single_scores = r.zrange(
            f"{single}:sim:score:{EQ_ALGO}", 0, -1, withscores=True
        )
        pool_scores = r.zrange(
            f"global:pool:{eq_pool}:sim:score", 0, -1, withscores=True
        )

        single_pairs = []
        for sid_b, score in single_scores:
            sid = sid_b.decode() if isinstance(sid_b, bytes) else str(sid_b)
            parts = sid.split(f":sim:{EQ_ALGO}:")
            if len(parts) == 2:
                ids = parts[1].split("::")
                if len(ids) == 2:
                    single_pairs.append((_clean_fid(ids[0]), _clean_fid(ids[1]), score))
        canonical = _build_canonical_map(single_pairs, md5_arm)

        def canon(fid):
            c = _clean_fid(fid)
            return canonical.get(c, c)

        def parse_sid(sid_b, marker):
            sid = sid_b.decode() if isinstance(sid_b, bytes) else str(sid_b)
            parts = sid.split(marker)
            if len(parts) == 2:
                ids = parts[1].split("::")
                if len(ids) == 2:
                    return tuple(sorted([canon(i) for i in ids]))
            return None

        print(_color("\n  [Equivalence]", BOLD))

        # ── 1. bin_sim score ──────────────────────────────────────────────
        m1, m2 = sorted([md5_arm, md5_linux])
        single_bs_key = f"{single}:bin_sim:{EQ_ALGO}:{m1}::{m2}"
        s_score = r.zscore(f"{single}:bin_sim:score:{EQ_ALGO}", single_bs_key)

        b1, b2 = sorted([(sep_arm, md5_arm), (sep_linux, md5_linux)])
        pool_bs_key = (
            f"global:pool:{eq_pool}:bin_sim:{EQ_ALGO}:{b1[0]}:{b1[1]}::{b2[0]}:{b2[1]}"
        )
        p_score = r.zscore(
            f"global:pool:{eq_pool}:bin_sim:score:{EQ_ALGO}", pool_bs_key
        )

        if s_score is None or p_score is None:
            check(
                "equivalence: bin_sim score exists on both sides",
                False,
                f"single={s_score} pool={p_score}",
            )
        else:
            check(
                "equivalence: bin_sim scores match",
                abs(round(s_score, 3) - round(p_score, 3)) < 1e-5,
                f"single={s_score:.6f} pool={p_score:.6f}",
            )

        # ── 2. bin_sim doc (the cluster diff) ─────────────────────────────
        s_doc = _json.loads(r.get(single_bs_key) or "null")
        if s_doc:
            # a compact collection (storage.compact) derives unique_to_* on read
            from bsimvis.app.services.bin_sim_service import fill_unique

            fill_unique(r, single, s_doc)
        p_doc = _json.loads(r.get(pool_bs_key) or "null")

        def norm_diff(diff):
            """Drop namespace-local ids/rarities, canonicalize func ids, sort."""
            if not diff:
                return diff
            out = {}
            for key in (
                "matched",
                "unique_to_a",
                "unique_to_b",
                "unclustered_a",
                "unclustered_b",
            ):
                if key not in diff:
                    continue
                items = []
                for item in diff[key]:
                    norm = {
                        k: v
                        for k, v in item.items()
                        if k
                        not in (
                            "cluster_uuid",
                            "cluster_id",
                            "sim_rarity",
                            "collection_rarity",
                            "avg_features",
                        )
                    }
                    for fk in ("funcs_a", "funcs_b", "funcs"):
                        if norm.get(fk):
                            norm[fk] = sorted(canon(f) for f in norm[fk])
                    for fk in ("func_a", "func_b", "func_id"):
                        if norm.get(fk):
                            norm[fk] = canon(norm[fk])
                    items.append(norm)
                if key == "matched":
                    items.sort(key=lambda x: (x.get("func_a", ""), x.get("func_b", "")))
                elif key in ("unique_to_a", "unique_to_b"):
                    items.sort(key=lambda x: x.get("func_id", ""))
                out[key] = items
            return out

        if not s_doc or not p_doc:
            check(
                "equivalence: bin_sim doc exists on both sides",
                False,
                f"single={bool(s_doc)} pool={bool(p_doc)}",
            )
        else:
            # Pool and collection bin_sim docs use the same field names, so every
            # shared field has to agree — not just the score and the diff.
            floats = (
                "score",
                "coverage_a",
                "coverage_b",
            )
            keep = (
                "md5_a",
                "md5_b",
                "algo",
                "diff",
                "shared_clusters",
                "unique_clusters_a",
                "unique_clusters_b",
            ) + floats
            n_s = {k: v for k, v in s_doc.items() if k in keep}
            n_p = {k: v for k, v in p_doc.items() if k in keep}
            n_s["diff"] = norm_diff(s_doc.get("diff"))
            n_p["diff"] = norm_diff(p_doc.get("diff"))
            for d in (n_s, n_p):
                for f in floats:
                    if d.get(f) is not None:
                        d[f] = round(d[f], 3)
            check(
                "equivalence: bin_sim docs match (matched/unique cluster diff)",
                n_s == n_p,
                (
                    ""
                    if n_s == n_p
                    else f"single={_json.dumps(n_s)[:200]} pool={_json.dumps(n_p)[:200]}"
                ),
            )

        # ── 2b. N-way: the same two files, three ways ─────────────────────
        # Stored rows of the real collection are the reference. Virtual mode must
        # reproduce them for the same collection, and for the files split over two
        # collections (no pool: the mixed-collection path); the pool's stored docs
        # must too.
        from bsimvis.app.services.collection_config import get_collection_params

        locked = get_collection_params(single)
        vparams = {
            "algo": EQ_ALGO,
            "min_score": locked["min_score"]["value"],
            "min_features": locked["min_features"]["value"],
        }

        def nway_rows(**params):
            out = {}
            for tab in ("core", "unique"):
                resp = requests.get(
                    f"{BASE_URL}/api/bin_sim/nway",
                    params={"scope": "all", "limit": 1000, "tab": tab, **params},
                    timeout=120,
                )
                if resp.status_code != 200:
                    return resp.status_code, None
                body = resp.json()
                out[tab] = {
                    frozenset(canon(f) for f in row["cells"].values())
                    for row in body["items"]
                }
                out["mode"], out["warnings"] = body["mode"], body["warnings"]
            return 200, out

        both = f"{md5_arm},{md5_linux}"
        split = f"{sep_arm}:{md5_arm},{sep_linux}:{md5_linux}"
        ref_status, ref = nway_rows(collection=single, md5s=both)
        if check(
            "nway equivalence: stored reference served", ref_status == 200, ref_status
        ):
            for label, params in (
                (
                    "virtual on the same collection",
                    dict(collection=single, md5s=both, mode="virtual", **vparams),
                ),
                ("virtual over split collections", dict(md5s=split, **vparams)),
                ("stored over the pool", dict(pool=eq_pool, md5s=split)),
            ):
                status, got = nway_rows(**params)
                check(
                    f"nway equivalence: {label} equals the stored collection rows",
                    status == 200
                    and got["core"] == ref["core"]
                    and got["unique"] == ref["unique"],
                    f"HTTP {status}; core {len((got or {}).get('core', ()))}/{len(ref['core'])}"
                    f" unique {len((got or {}).get('unique', ()))}/{len(ref['unique'])}",
                )
            _, mixed = nway_rows(md5s=split, **vparams)
            check(
                "nway equivalence: split collections run in virtual mode",
                (mixed or {}).get("mode") == "virtual",
            )

        if p_doc:
            paused = test_endpoint("POST", "/api/jobs/pause")
            job_id = None
            try:
                if check(
                    "pool pair analysis: worker fleet paused",
                    bool((paused or {}).get("paused")),
                    str(paused),
                ):
                    started = test_endpoint(
                        "POST",
                        "/api/llm/pair_analysis",
                        data={
                            "collection": sep_arm,
                            "coll_b": sep_linux,
                            "md5_a": md5_arm,
                            "md5_b": md5_linux,
                            "pool_id": eq_pool,
                            "algo": EQ_ALGO,
                            "threshold": 0.9,
                            "include_unique": True,
                            "include_unchanged": True,
                            "skip_fid_tagged": False,
                            "actions": ["notes"],
                        },
                    )
                    job_id = (started or {}).get("job_id")
                    check(
                        "pool pair analysis: cross-collection pair enqueued",
                        bool(job_id)
                        and int((started or {}).get("total") or 0) > 0
                        and (started or {}).get("sid") == pool_bs_key,
                        str(started),
                    )
                    if job_id:
                        job = test_endpoint("GET", f"/api/jobs/{job_id}")
                        payload = (job or {}).get("payload") or {}
                        check(
                            "pool pair analysis: namespace and origins preserved",
                            (job or {}).get("type") == "llm_pair_analysis"
                            and payload.get("collection") == sep_arm
                            and payload.get("coll_b") == sep_linux
                            and payload.get("pool_id") == eq_pool
                            and payload.get("sid") == pool_bs_key
                            and payload.get("pair_collection")
                            == f"global:pool:{eq_pool}",
                            str(job)[:400],
                        )
                        test_endpoint("POST", f"/api/jobs/{job_id}/cancel")
            finally:
                test_endpoint("DELETE", "/api/jobs/pause")

        # ── 3. function similarity: pairs, scores, docs ───────────────────
        single_map, single_sids = {}, {}
        for sid_b, score in single_scores:
            k = parse_sid(sid_b, f":sim:{EQ_ALGO}:")
            if k:
                single_map[k] = round(score, 4)
                single_sids[k] = (
                    sid_b.decode() if isinstance(sid_b, bytes) else str(sid_b)
                )
        pool_map, pool_sids = {}, {}
        for sid_b, score in pool_scores:
            k = parse_sid(sid_b, ":sim:")
            if k:
                pool_map[k] = round(score, 4)
                pool_sids[k] = (
                    sid_b.decode() if isinstance(sid_b, bytes) else str(sid_b)
                )

        s_keys, p_keys = set(single_map), set(pool_map)
        check(
            "equivalence: function similarity pairs match",
            s_keys == p_keys,
            f"{len(s_keys)} single / {len(p_keys)} pool; only-single={list(s_keys - p_keys)[:3]} only-pool={list(p_keys - s_keys)[:3]}",
        )
        mismatched = [
            k for k in s_keys & p_keys if abs(single_map[k] - pool_map[k]) > 1e-4
        ]
        check(
            "equivalence: function similarity scores match",
            not mismatched,
            f"{len(mismatched)} mismatch(es), e.g. {mismatched[:2]}",
        )

        doc_mismatch = []
        for k in s_keys & p_keys:
            drop_s = ("collection", "entry_date", "id1", "id2")
            drop_p = drop_s + ("coll_1", "coll_2")
            d_s = _json.loads(r.get(single_sids[k]) or "{}")
            d_p = _json.loads(r.get(pool_sids[k]) or "{}")
            n_s = {a: b for a, b in d_s.items() if a not in drop_s}
            n_p = {a: b for a, b in d_p.items() if a not in drop_p}
            for d in (n_s, n_p):
                if "score" in d:
                    d["score"] = round(d["score"], 4)
            if n_s != n_p:
                doc_mismatch.append(k)
        check(
            "equivalence: detailed function similarity docs match",
            not doc_mismatch,
            f"{len(doc_mismatch)} mismatch(es), e.g. {doc_mismatch[:2]}",
        )

        # ── 4. function clusters: membership + metadata ───────────────────
        def norm_meta(meta):
            out = {
                k: v
                for k, v in meta.items()
                if k
                not in ("collection", "id", "created_at", "cluster_uuid", "cluster_id")
            }
            if "sample_functions" in out:
                samples = [
                    {
                        k: v
                        for k, v in f.items()
                        if k not in ("function_id", "collection")
                    }
                    for f in out["sample_functions"]
                ]
                samples.sort(
                    key=lambda x: (
                        x.get("entrypoint_address", ""),
                        x.get("file_md5", ""),
                    )
                )
                out["sample_functions"] = samples
            # The two ingestion layouts create different batch UUIDs.
            out["batch_uuid_distribution"] = sorted(
                (row["count"], row["percent"])
                for row in out.get("batch_uuid_distribution", [])
            )
            return out

        def clusters_of(list_key, member_fmt, meta_fmt):
            out = {}
            for cid_b in r.smembers(list_key):
                cid = cid_b.decode() if isinstance(cid_b, bytes) else str(cid_b)
                members = tuple(
                    sorted(canon(m) for m in r.smembers(member_fmt.format(cid=cid)))
                )
                out[members] = norm_meta(
                    _json.loads(r.get(meta_fmt.format(cid=cid)) or "{}")
                )
            return out

        s_clusters = clusters_of(
            f"{single}:cluster:list:{EQ_ALGO}",
            f"{single}:cluster:{EQ_ALGO}:{{cid}}:members",
            f"{single}:cluster:{EQ_ALGO}:{{cid}}:meta",
        )
        p_clusters = clusters_of(
            f"global:pool:{eq_pool}:cluster:list",
            f"global:pool:{eq_pool}:cluster:{EQ_ALGO}:{{cid}}:members",
            f"global:pool:{eq_pool}:cluster:{EQ_ALGO}:{{cid}}:meta",
        )
        check(
            "equivalence: function cluster membership matches",
            set(s_clusters) == set(p_clusters),
            f"{len(s_clusters)} single / {len(p_clusters)} pool cluster(s)",
        )
        meta_mismatch = [
            k
            for k in set(s_clusters) & set(p_clusters)
            if s_clusters[k] != p_clusters[k]
        ]
        check(
            "equivalence: function cluster metadata matches",
            not meta_mismatch,
            f"{len(meta_mismatch)} mismatch(es)"
            + "".join(
                f"; {f}: {str(s_clusters[k].get(f))[:160]} != {str(p_clusters[k].get(f))[:160]}"
                for k in meta_mismatch[:1]
                for f in sorted(set(s_clusters[k]) | set(p_clusters[k]))
                if s_clusters[k].get(f) != p_clusters[k].get(f)
            ),
        )

        # ── 5. binary clusters: membership + metadata ────────────────────────
        def bin_clusters_of(list_key, member_fmt, meta_fmt):
            out = {}
            for cid_b in r.smembers(list_key):
                cid = cid_b.decode() if isinstance(cid_b, bytes) else str(cid_b)
                # {coll}:file:{md5} (collection) and {coll}:{md5} (pool) -> {md5}
                members = tuple(
                    sorted(
                        (m.decode() if isinstance(m, bytes) else str(m)).rsplit(":", 1)[
                            -1
                        ]
                        for m in r.smembers(member_fmt.format(cid=cid))
                    )
                )
                meta = norm_meta(_json.loads(r.get(meta_fmt.format(cid=cid)) or "{}"))
                # File ids embed the namespace; the fallback name embeds one too.
                for sample in meta.get("sample_members", []):
                    sample["id"] = sample["id"].rsplit(":", 1)[-1]
                for f in ("cluster_name", "medoid"):
                    if meta.get(f):
                        meta[f] = meta[f].rsplit(":", 1)[-1]
                # Dates are the two ingests' upload times; keep the counts.
                meta["timeline"] = {
                    f: (s or {}).get("n")
                    for f, s in (meta.get("timeline") or {}).items()
                }
                out[members] = meta
            return out

        s_bin_clusters = bin_clusters_of(
            f"{single}:bin_cluster:list:{bin_ns}",
            f"{single}:bin_cluster:{bin_ns}:{{cid}}:members",
            f"{single}:bin_cluster:{bin_ns}:{{cid}}:meta",
        )
        p_bin_clusters = bin_clusters_of(
            f"global:pool:{eq_pool}:bin_cluster:list:{bin_ns}",
            f"global:pool:{eq_pool}:bin_cluster:{bin_ns}:{{cid}}:members",
            f"global:pool:{eq_pool}:bin_cluster:{bin_ns}:{{cid}}:meta",
        )
        check(
            "equivalence: binary cluster membership matches",
            set(s_bin_clusters) == set(p_bin_clusters),
            f"{bin_engine}: {len(s_bin_clusters)} single / "
            f"{len(p_bin_clusters)} pool cluster(s); only-single="
            f"{list(set(s_bin_clusters) - set(p_bin_clusters))[:2]} only-pool="
            f"{list(set(p_bin_clusters) - set(s_bin_clusters))[:2]}",
        )
        bin_meta_mismatch = [
            k
            for k in set(s_bin_clusters) & set(p_bin_clusters)
            if s_bin_clusters[k] != p_bin_clusters[k]
        ]
        check(
            "equivalence: binary cluster metadata matches",
            not bin_meta_mismatch,
            f"{len(bin_meta_mismatch)} mismatch(es)"
            + "".join(
                f"; {f}: {s_bin_clusters[k].get(f)!r} != {p_bin_clusters[k].get(f)!r}"
                for k in bin_meta_mismatch[:1]
                for f in sorted(set(s_bin_clusters[k]) | set(p_bin_clusters[k]))
                if s_bin_clusters[k].get(f) != p_bin_clusters[k].get(f)
            ),
        )

    finally:
        # test_pools.py left these behind (its cleanup was commented out), so
        # every run leaked three collections and a pool.
        print(_color("\n  [Cleanup]", DIM))
        del_jobs = []
        for coll in (single, sep_arm, sep_linux):
            try:
                resp = requests.post(
                    f"{BASE_URL}/api/collection/delete",
                    json={"collection": coll},
                    timeout=10,
                )
                if resp.status_code == 200:
                    del_jobs.append(resp.json().get("job_id"))
            except Exception as exc:
                vprint(f"     cleanup of {coll} failed: {exc}")
        _wait_all(del_jobs, "collection cleanup")
        try:
            pool_service.delete_pool(eq_pool)
        except Exception as exc:
            vprint(f"     pool cleanup failed: {exc}")


# ---------------------------------------------------------------------------
# Step 4b2 – Container similarity: child scores roll up the containment edges
#
# An APK holds no code of its own, so build_bin_sim leaves it out of the pair
# sweep. The rollup that runs after it is what lets two containers be compared
# at all, and its whole claim is that the container says exactly what its
# children say, weighted by function count. One container per binary makes that
# claim checkable to the digit: with a single matched child and nothing else in
# either container, the container score must BE the child score.
# ---------------------------------------------------------------------------
def test_container_similarity():
    import hashlib
    import io
    import zipfile

    if not (os.path.isfile(TEST_BINARY) and os.path.isfile(SECOND_BINARY)):
        print(_color("\n[SKIP] container similarity needs both test binaries.", YELLOW))
        return

    coll = f"{COLLECTION}_contsim"
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 4b2 – Container similarity", BOLD))
    print(_color(f"{'='*60}", CYAN))

    def zip_of(path, inner):
        buf = io.BytesIO()
        with open(path, "rb") as fh:
            payload = fh.read()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr(inner, payload)
        return buf.getvalue(), hashlib.md5(payload).hexdigest()

    zip_a, bin_a = zip_of(TEST_BINARY, "lib/one.so")
    zip_b, bin_b = zip_of(SECOND_BINARY, "lib/two.so")
    apk_a = hashlib.md5(zip_a).hexdigest()
    apk_b = hashlib.md5(zip_b).hexdigest()

    pipelines = []
    for name, blob in (("first.apk", zip_a), ("second.apk", zip_b)):
        body = test_endpoint(
            "POST",
            "/api/file/upload",
            params={"collection": coll, "file_name": name},
            raw_body=blob,
            label=f"POST /api/file/upload ({name})",
        )
        pipelines += (body or {}).get("pipeline_ids") or (
            [body.get("pipeline_id")]
            if isinstance(body, dict) and body.get("pipeline_id")
            else []
        )

    ok = True
    for pid in pipelines:
        ok = (
            wait_for_pipeline(
                pid, banner=" STEP 4b2 – Wait for container member analysis"
            )
            and ok
        )
    if not ok:
        check("container members analysed", False, "pipeline did not complete")
        return

    # Every score below is cluster-derived, and an upload now seals its own
    # wave (3cba696): the id it hands back is the master pipeline whose tail
    # clusters, builds bin_sim and rolls the child pairs up the containment
    # edges. Waiting on those tails above is therefore the whole setup, and it
    # is lane-serialised, so the second upload's tail sees both apks.
    #
    # This used to fire /api/bin_sim/build here as well. That endpoint does not
    # go through the collection lane, so once uploads started sealing their own
    # waves it could run while a tail was still writing pair docs -- two
    # sweeps interleaving, and build_container_sims rolling up from a partial
    # pair_scores. Under the full suite's load that surfaced as a container
    # pair listing itself among its own children.

    def pair_with(md5, other, params=None):
        body = test_endpoint(
            "GET",
            "/api/bin_sim/list",
            params={"collection": coll, "md5": md5, "limit": 50, **(params or {})},
            label=f"GET /api/bin_sim/list (md5={md5[:8]}{' grouped' if params else ''})",
        )
        rows = (body or {}).get("results") or []
        return (
            next(
                (row for row in rows if other in (row.get("md5_a"), row.get("md5_b"))),
                None,
            ),
            rows,
        )

    child, _ = pair_with(bin_a, bin_b)
    check(
        "the two container members are scored against each other",
        isinstance(child, dict) and (child.get("score") or 0) > 0,
        str(child)[:200],
    )
    if not child:
        return

    container, _ = pair_with(apk_a, apk_b)
    check(
        "two containers holding matching code are scored against each other",
        isinstance(container, dict) and container.get("is_container_pair") is True,
        str(container)[:250],
    )
    if not container:
        return

    # The exactness claim. One child on each side and no unmatched mass, so the
    # weighting has nothing to dilute: any drift here means the rollup is
    # weighting, orienting or matching differently than it says it does.
    check(
        "a container with one matched child scores exactly what that child scored",
        abs((container.get("score") or 0) - (child.get("score") or 0)) < 1e-6,
        f"container={container.get('score')} child={child.get('score')}",
    )

    def side(row, md5, field):
        return (
            row.get(f"{field}_a") if row.get("md5_a") == md5 else row.get(f"{field}_b")
        )

    check(
        "container coverage is its child's coverage when the child is all it holds",
        abs(
            (side(container, apk_a, "coverage") or 0)
            - (side(child, bin_a, "coverage") or 0)
        )
        < 1e-6,
        f"container={side(container, apk_a, 'coverage')} child={side(child, bin_a, 'coverage')}",
    )
    check(
        "the container pair reports how many children it weighed",
        (side(container, apk_a, "child_count") or 0) == 1
        and (side(container, apk_a, "functions_count") or 0) > 0,
        str(container)[:250],
    )

    # Cross-level: the loose binary and the container that holds its twin are
    # the same similarity question asked at two altitudes, so both must answer.
    cross, _ = pair_with(bin_a, apk_b)
    check(
        "a standalone binary is scored against a container holding its match",
        isinstance(cross, dict) and (cross.get("score") or 0) > 0,
        str(cross)[:200],
    )

    # The containers filter reads the live lineage set, so each mode must cut a
    # different slice out of the same pairs: two containers, two loose binaries,
    # and one of each are all present in this collection.
    def searched(mode):
        body = test_endpoint(
            "GET",
            "/api/bin_sim/search",
            params={"collection": coll, "limit": 100, "containers": mode},
            label=f"GET /api/bin_sim/search (containers={mode})",
        )
        return (body or {}).get("results") or []

    def has_pair(rows, x, y):
        return any({row.get("md5_a"), row.get("md5_b")} == {x, y} for row in rows)

    rows = searched("both")
    check(
        "containers=both keeps only container-to-container pairs",
        has_pair(rows, apk_a, apk_b)
        and not has_pair(rows, bin_a, apk_b)
        and not has_pair(rows, bin_a, bin_b),
        f"{len(rows)} row(s)",
    )
    rows = searched("any")
    check(
        "containers=any keeps every pair with at least one container side",
        has_pair(rows, apk_a, apk_b)
        and has_pair(rows, bin_a, apk_b)
        and not has_pair(rows, bin_a, bin_b),
        f"{len(rows)} row(s)",
    )
    rows = searched("none")
    check(
        "containers=none keeps only pairs of plain files",
        has_pair(rows, bin_a, bin_b)
        and not has_pair(rows, apk_a, apk_b)
        and not has_pair(rows, bin_a, apk_b),
        f"{len(rows)} row(s)",
    )

    # Grouping: the match inside second.apk stops being a loose row and becomes
    # evidence hanging off the container's row.
    grouped_row, grouped_rows = pair_with(bin_a, apk_b, {"group": "container"})
    kids = (grouped_row or {}).get("children") or []
    check(
        "grouping folds a match into the container it was extracted from",
        bool(kids) and any(bin_b in (k.get("md5_a"), k.get("md5_b")) for k in kids),
        str(grouped_row)[:300],
    )
    check(
        "a folded match is not also listed loose",
        not any(
            bin_b in (row.get("md5_a"), row.get("md5_b"))
            and not row.get("is_container_pair")
            for row in grouped_rows
        ),
        str([r.get("md5_b") for r in grouped_rows])[:250],
    )

    # The diff view pages child pairs where it pages functions for a normal pair.
    page = test_endpoint(
        "GET",
        "/api/diff",
        params={
            "collection_a": coll,
            "md5_a": apk_a,
            "md5_b": apk_b,
            "table": "all",
            "limit": 20,
        },
        label="GET /api/diff (container pair, child rows)",
    )
    items = (page or {}).get("items") or []
    matched = next((i for i in items if i.get("state") == "matched"), None)
    check(
        "a container pair pages its child files, with the path each sat at",
        isinstance(page, dict)
        and page.get("is_container_pair") is True
        and isinstance(matched, dict)
        and matched.get("path_in_parent_a") == "lib/one.so"
        and (matched.get("similarity") or 0) > 0,
        str(matched)[:250],
    )
    check(
        "child rows carry file metadata, not function metadata",
        isinstance(page, dict) and bool(page.get("files_metadata")),
        str((page or {}).get("files_metadata"))[:200],
    )

    requests.post(
        f"{BASE_URL}/api/collection/delete", json={"collection": coll}, timeout=60
    )


# ---------------------------------------------------------------------------
# Step 4c – Library tags roll up from functions to their file
#
# Tagging a function `lib:uclibc:0.9.30.1:xdrmem_getint32` means the binary
# contains uClibc, so the file must carry `lib:uclibc` -- without the version,
# which one matched function does not establish for the whole binary.
# Seeded synthetically because the roll-up rules have to hold whether or not
# Ghidra's Function ID databases happen to match anything in the test corpus;
# the uploaded collection is then checked for consistency on top.
# ---------------------------------------------------------------------------
def test_lib_tag_rollup():
    import subprocess
    from bsimvis.app.services.redis_client import get_redis
    from backfill_lib_file_tags import file_lib_tags

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 4c – Function library tags roll up to the file", BOLD))
    print(_color(f"{'='*60}", CYAN))

    r = get_redis()
    coll = f"{COLLECTION}_libtag"
    md5 = "0" * 32
    file_id = f"{coll}:file:{md5}"

    seeded = {
        "00401000": ["origin:lib:uclibc:0.9.30.1:xdrmem_getint32"],
        # `ambiguous` is still evidence the library is present, and a second
        # library in the same file must not shadow the first.
        "00401100": ["origin:lib:uclibc:0.9.30.1:ambiguous", "origin:lib:musl:1.2.4"],
        # A library the analyzer could not version still rolls up -- it names a
        # library the binary contains. A plain tag is not a library at all.
        "00401200": ["origin:lib:zlib:unknown:deflate", "crypto"],
    }
    expected = {"origin:lib:uclibc", "origin:lib:musl", "origin:lib:zlib"}

    try:
        r.set(
            f"{file_id}:meta",
            json.dumps(
                {
                    "file_md5": md5,
                    "file_name": "synthetic_libtag",
                    "type": "file",
                    "collection": coll,
                    "file_id": file_id,
                    "tags": ["preexisting"],
                }
            ),
        )
        r.sadd(f"{coll}:all_files", file_id)
        for addr, tags in seeded.items():
            func_id = f"{coll}:func:{md5}:{addr}"
            r.set(
                f"{func_id}:meta",
                json.dumps({"function_name": f"f_{addr}", "tags": tags}),
            )
            r.sadd(f"{coll}:idx:file:functions:{md5}", func_id)

        check(
            "derives unversioned lib: tags from function tags",
            file_lib_tags(r, coll, md5) == expected,
            f"got {sorted(file_lib_tags(r, coll, md5))}, want {sorted(expected)}",
        )

        # The shape a fresh upload writes: the detector is the namespace and the
        # matched symbol is a detail tail. Seeded beside the legacy ids above,
        # because a collection is migrated in pieces and both shapes have to roll
        # up during the overlap.
        modern = {
            "00401300": ["fid:uclibc:0.9.30.1#xdrmem_getint32"],
            "00401400": ["fid:musl:1.2.4#ambiguous", "bsim:openssl:3.0.2#EVP_new"],
            # No version at all -- a shorter id, not an `unknown` placeholder.
            "00401500": ["fid:zlib#deflate", "user:crypto"],
        }
        for addr, tags in modern.items():
            func_id = f"{coll}:func:{md5}:{addr}"
            r.set(
                f"{func_id}:meta",
                json.dumps({"function_name": f"f_{addr}", "tags": tags}),
            )
            r.sadd(f"{coll}:idx:file:functions:{md5}", func_id)

        both = expected | {"fid:uclibc", "fid:musl", "bsim:openssl", "fid:zlib"}
        got = file_lib_tags(r, coll, md5)
        check(
            "rolls up detector-namespaced tags alongside legacy origin: ids",
            got == both,
            f"got {sorted(got)}, want {sorted(both)}",
        )
        check(
            "a detail tail never becomes a file-level library",
            not any("#" in t for t in got),
            f"got {sorted(t for t in got if '#' in t)}",
        )

        script = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "backfill_lib_file_tags.py"
        )
        proc = subprocess.run(
            [sys.executable, script, "--collection", coll],
            capture_output=True,
            text=True,
            timeout=120,
        )
        check(
            "backfill script exits cleanly",
            proc.returncode == 0,
            (proc.stderr or proc.stdout)[-400:],
        )

        doc = r.get(f"{file_id}:meta")
        tags = json.loads(doc.decode() if isinstance(doc, bytes) else doc).get("tags")
        check(
            "backfill adds the library tags to the file doc",
            expected <= set(tags or []),
            f"file tags: {tags}",
        )
        check(
            "backfill keeps the file's pre-existing tags",
            "preexisting" in (tags or []),
            f"file tags: {tags}",
        )
        check(
            "backfill rolls up neither versions nor non-lib tags",
            not (
                {
                    "origin:lib:uclibc:0.9.30.1",
                    "origin:lib:zlib:unknown:deflate",
                    "crypto",
                }
                & set(tags or [])
            ),
            f"file tags: {tags}",
        )
        check(
            "rolled-up tag is searchable at the file level",
            r.sismember(f"{coll}:idx:file:tags:origin:lib:uclibc", file_id),
            f"{coll}:idx:file:tags:origin:lib:uclibc",
        )

        # Idempotent: a second run must not duplicate anything.
        subprocess.run(
            [sys.executable, script, "--collection", coll],
            capture_output=True,
            text=True,
            timeout=120,
        )
        doc2 = r.get(f"{file_id}:meta")
        tags2 = json.loads(doc2.decode() if isinstance(doc2, bytes) else doc2).get(
            "tags"
        )
        check(
            "backfill is idempotent",
            tags2 == tags,
            f"first: {tags} / second: {tags2}",
        )

        # Ingest path: INDEX_FUNCTIONS accumulates, INDEX_FEATURES folds in.
        # Driven directly because Ghidra's Function ID databases match nothing
        # in the test corpus, so an upload alone never exercises this.
        from bsimvis.app.services.processing_service import ProcessingService

        ing_md5 = "1" * 32
        ing_id = f"{coll}:file:{ing_md5}"
        r.set(
            f"{ing_id}:meta",
            json.dumps({"file_md5": ing_md5, "type": "file", "file_id": ing_id}),
        )
        r.sadd(f"{coll}:all_files", ing_id)
        svc = ProcessingService(r)
        svc.index_functions(
            coll,
            None,
            functions_list=[
                {
                    "function_metadata": {
                        "function_name": f"f_{addr}",
                        "full_id": f"{ing_md5}:#{ing_md5}::f_{addr}:@{addr}",
                        "tags": tags,
                    }
                }
                for addr, tags in seeded.items()
            ],
            file_meta={"file_md5": ing_md5},
            file_md5=ing_md5,
        )
        check(
            "INDEX_FUNCTIONS accumulates the library tags of its chunk",
            {
                _s_tag.decode() if isinstance(_s_tag, bytes) else _s_tag
                for _s_tag in r.smembers(f"{ing_id}:lib_tags")
            }
            == expected,
            f"{ing_id}:lib_tags",
        )
        svc.rollup_lib_tags(coll, ing_md5)
        ing_doc = r.get(f"{ing_id}:meta")
        ing_tags = json.loads(
            ing_doc.decode() if isinstance(ing_doc, bytes) else ing_doc
        ).get("tags")
        check(
            "ingest path tags the file with its functions' libraries",
            set(ing_tags or []) == expected,
            f"file tags: {ing_tags}",
        )

        # And the real uploaded collection must already satisfy the same rule
        # through the ingest path (no-op when Function ID matched nothing).
        missing = []
        found_any = False
        for raw_fid in r.smembers(f"{COLLECTION}:all_files"):
            fid = raw_fid.decode() if isinstance(raw_fid, bytes) else raw_fid
            f_md5 = fid.split(":")[-1]
            derived = file_lib_tags(r, COLLECTION, f_md5)
            if not derived:
                continue
            found_any = True
            f_doc = r.get(f"{fid}:meta")
            if not f_doc:
                continue
            f_tags = set(
                json.loads(f_doc.decode() if isinstance(f_doc, bytes) else f_doc).get(
                    "tags"
                )
                or []
            )
            if derived - f_tags:
                missing.append(f"{f_md5}: {sorted(derived - f_tags)}")
        check(
            "uploaded collection: every function library tag reached its file",
            not missing,
            (
                "; ".join(missing)
                if missing
                else (
                    "checked live files" if found_any else "no Function ID lib matches"
                )
            ),
        )
    finally:
        keys = list(r.scan_iter(match=f"{coll}:*", count=1000))
        if keys:
            r.delete(*keys)


def test_boilerplate_backfill():
    """backfill_boilerplate_tags replays the name rules over stored functions."""
    import subprocess
    from bsimvis.app.services.redis_client import get_redis

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 4d – Boilerplate backfill retags stored names", BOLD))
    print(_color(f"{'='*60}", CYAN))

    r = get_redis()
    coll = f"{COLLECTION}_bpfill"
    script = os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "backfill_boilerplate_tags.py"
    )
    stale = "boilerplate:runtime:elf:startup#entry"
    new_tag = "boilerplate:runtime:libc:rpc#xdr_callhdr"

    def s(v):
        return v.decode() if isinstance(v, bytes) else v

    def seed(md5, funcs):
        r.set(
            f"{coll}:file:{md5}:meta",
            json.dumps({"file_md5": md5, "type": "file", "tags": []}),
        )
        r.sadd(f"{coll}:all_files", f"{coll}:file:{md5}")
        for i, (name, tags) in enumerate(funcs):
            fid = f"{coll}:func:{md5}:{0x401000 + i * 16:08x}"
            r.set(f"{fid}:meta", json.dumps({"function_name": name, "tags": tags}))
            r.sadd(f"{coll}:idx:file:functions:{md5}", fid)
            for t in tags:
                r.sadd(f"{coll}:idx:func:tags:{t.lower()}", fid)
        return fid

    def fmeta(md5, i):
        raw = r.get(f"{coll}:func:{md5}:{0x401000 + i * 16:08x}:meta")
        return json.loads(s(raw))

    def bucket(tag):
        return {s(x) for x in r.smembers(f"{coll}:idx:func:tags:{tag.lower()}")}

    def run(*extra):
        return subprocess.run(
            [sys.executable, script, "--collection", coll, *extra],
            capture_output=True,
            text=True,
            timeout=120,
        )

    elf, go = "2" * 32, "3" * 32
    try:
        funcs = [(f"_dl_fn{i}", []) for i in range(25)]
        funcs += [
            ("xdr_callhdr", ["keep:me"]),
            ("main", []),
            ("attack_udp", []),
            ("entry", [stale]),
            ("FUN_fid", ["fid:zlib#deflate"]),
        ]
        seed(elf, funcs)
        seed(
            go,
            [(f"runtime.f{i}", []) for i in range(10)]
            + [("net.Dial", []), ("main.beacon", [])],
        )
        xdr, ent, main_i = 25, 28, 26
        fidfn = 29

        p = run("--dry-run")
        check(
            "dry-run exits cleanly and reports counts",
            p.returncode == 0 and "would change" in (p.stderr + p.stdout),
            (p.stderr or p.stdout)[-400:],
        )
        check(
            "dry-run writes nothing",
            new_tag not in fmeta(elf, xdr)["tags"]
            and stale in fmeta(elf, ent)["tags"]
            and not bucket(new_tag),
            str(fmeta(elf, xdr)),
        )

        p = run()
        check(
            "backfill exits cleanly",
            p.returncode == 0,
            (p.stderr or p.stdout)[-400:],
        )
        check(
            "untagged libc name gains its tag in meta and index",
            new_tag in fmeta(elf, xdr)["tags"]
            and "keep:me" in fmeta(elf, xdr)["tags"]
            and any(x.endswith(f":{0x401000 + xdr * 16:08x}") for x in bucket(new_tag)),
            str(fmeta(elf, xdr)),
        )
        check(
            "stale entry tag is removed from meta and index",
            stale not in fmeta(elf, ent)["tags"] and not bucket(stale),
            str(fmeta(elf, ent)),
        )
        check(
            "application names stay untagged",
            fmeta(elf, main_i)["tags"] == [] and fmeta(elf, 27)["tags"] == [],
            f"{fmeta(elf, main_i)} {fmeta(elf, 27)}",
        )
        check(
            "non-boilerplate tags survive",
            fmeta(elf, fidfn)["tags"] == ["fid:zlib#deflate"],
            str(fmeta(elf, fidfn)),
        )
        doc = json.loads(s(r.get(f"{coll}:file:{elf}:meta")))
        check(
            "file gains the boilerplate:runtime rollup",
            "boilerplate:runtime" in (doc.get("tags") or []),
            str(doc.get("tags")),
        )
        check(
            "Go stdlib name is tagged, application name is not",
            any(t.startswith("boilerplate:") for t in fmeta(go, 10)["tags"])
            and fmeta(go, 11)["tags"] == [],
            f"{fmeta(go, 10)} {fmeta(go, 11)}",
        )

        p = run()
        check(
            "second run changes nothing",
            "+0 / -0" in (p.stderr + p.stdout),
            (p.stderr or p.stdout)[-400:],
        )
    finally:
        keys = list(r.scan_iter(match=f"{coll}:*", count=1000))
        if keys:
            r.delete(*keys)


def test_fid_backfill():
    """backfill_function_id_tags drops legacy origin:lib tags, keeps only fid:."""
    from bsimvis.app.services.redis_client import get_redis
    from backfill_function_id_tags import backfill

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 4d2 – FID backfill replaces legacy origin:lib tags", BOLD))
    print(_color(f"{'='*60}", CYAN))

    r = get_redis()
    coll = f"{COLLECTION}_fidfill"
    md5 = "4" * 32
    hit = "a" * 16
    amb = "b" * 16
    tagbox = "boilerplate:runtime:libc:rpc#xdr_callhdr"
    db = {hit: ["fid:libc:2.31#memcpy"], amb: ["fid:libc:2.31#ambiguous"]}

    def s(v):
        return v.decode() if isinstance(v, bytes) else v

    try:
        r.set(
            f"{coll}:file:{md5}:meta",
            json.dumps({"file_md5": md5, "tags": ["origin:lib:libc", "keep"]}),
        )
        r.sadd(f"{coll}:all_files", f"{coll}:file:{md5}")
        seeded = [
            ("memcpy", hit, ["origin:lib:libc:2.31:memcpy", tagbox]),
            ("FUN_x", amb, ["origin:lib:libc:2.31:memcpy"]),
            ("wrong", "c" * 16, ["origin:lib:libc:2.31:memcpy"]),
        ]
        ids = []
        for i, (name, h, tags) in enumerate(seeded):
            fid = f"{coll}:func:{md5}:{0x401000 + i * 16:08x}"
            ids.append(fid)
            r.set(
                f"{fid}:meta",
                json.dumps(
                    {
                        "function_name": name,
                        "function_id_hash": h,
                        "instruction_count": 40,
                        "language_id": "x86:LE:64:default",
                        "file_md5": md5,
                        "tags": tags,
                    }
                ),
            )
            r.sadd(f"{coll}:all_functions", fid)
            r.sadd(f"{coll}:idx:file:functions:{md5}", fid)

        lookup = lambda lang, h: db.get(h, [])
        backfill(r, coll, lookup, apply=False)
        check(
            "preview writes nothing",
            "origin:lib:libc:2.31:memcpy"
            in json.loads(s(r.get(f"{ids[0]}:meta")))["tags"],
        )
        backfill(r, coll, lookup, apply=True)
        got = [json.loads(s(r.get(f"{f}:meta")))["tags"] for f in ids]
        check(
            "legacy tag replaced by its fid: rematch, boilerplate kept",
            got[0] == [tagbox, "fid:libc:2.31#memcpy"],
            str(got[0]),
        )
        check(
            "multi-match keeps #ambiguous",
            got[1] == ["fid:libc:2.31#ambiguous"],
            str(got[1]),
        )
        check("unmatched legacy tag is deleted", got[2] == [], str(got[2]))
        ftags = json.loads(s(r.get(f"{coll}:file:{md5}:meta")))["tags"]
        check(
            "file rollup uses fid: only",
            "keep" in ftags
            and "fid:libc" in ftags
            and not any(t.startswith("origin:lib") for t in ftags),
            str(ftags),
        )
    finally:
        keys = list(r.scan_iter(match=f"{coll}:*", count=1000))
        if keys:
            r.delete(*keys)


def test_scan_mode():
    """A scan answers the similarity question without ingesting the sample.

    Three things are worth proving and nothing else can prove them: the scan
    returns a real BSimVis file score, the sample is scanned rather than
    ingested (no new Kvrocks key), and the rows behind the score are pageable.

    The scanned bytes are `TEST_BINARY`, which the prelude already uploaded, so
    the collection contains the same md5 -- the scan must find itself at 1.0.
    That is the strongest available check that the in-memory discovery path
    reproduces what the indexed build produced.
    """
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 4e - Fast scan mode", BOLD))
    print(_color(f"{'='*60}", CYAN))

    if not (os.path.isfile(TEST_BINARY) and file_md5):
        print(_color("\n[SKIP] No analysed test binary.", YELLOW))
        return

    from bsimvis.app.services.redis_client import get_redis

    r = get_redis()

    defaults = test_endpoint("GET", "/api/scan/defaults")
    check(
        "scan defaults report top_files and the lean module list",
        isinstance(defaults, dict)
        and "top_files" in defaults
        and isinstance(defaults.get("modules"), list),
        str(defaults),
    )

    with open(TEST_BINARY, "rb") as fh:
        raw = fh.read()

    before = r.dbsize()
    started = test_endpoint(
        "POST",
        "/api/scan",
        params={
            "collection": COLLECTION,
            "file_name": os.path.basename(TEST_BINARY),
        },
        raw_body=raw,
        headers={"Content-Type": "application/octet-stream"},
        label="POST /api/scan",
    )
    if not isinstance(started, dict) or not started.get("scan_id"):
        check("scan accepted", False, str(started))
        return

    scan_id = started["scan_id"]
    check(
        "scan is queued lean (no capa/yara unless asked)",
        started.get("modules") == defaults.get("modules"),
        f"{started.get('modules')} vs {defaults.get('modules')}",
    )

    doc = {}
    deadline = time.time() + 900
    while time.time() < deadline:
        time.sleep(POLL_INTERVAL)
        doc = requests.get(f"{BASE_URL}/api/scan/{scan_id}", timeout=30).json()
        if doc.get("status") in ("completed", "failed"):
            break
        if doc.get("job_status") == "failed":
            break

    check(
        "scan completes",
        doc.get("status") == "completed",
        f"{doc.get('status')} / {doc.get('error', '')}",
    )
    if doc.get("status") != "completed":
        return

    after = r.dbsize()
    # The point of scan mode. DBSIZE rather than KEYS: the database holds
    # millions of keys and must never be enumerated.
    check(
        "scan writes no Kvrocks key",
        after == before,
        f"dbsize {before} -> {after}",
    )

    scopes = doc.get("scanned") or []
    check("scan reports the requested scope", len(scopes) == 1, str(len(scopes)))
    if not scopes:
        return
    files = scopes[0].get("files") or []
    check("scan finds at least one matching file", bool(files), str(len(files)))
    if not files:
        return

    check(
        "every file score is a similarity in [0, 1]",
        all(0.0 <= float(f.get("score", -1)) <= 1.0 for f in files),
        str([f.get("score") for f in files]),
    )

    self_row = next((f for f in files if f["file_md5"] == file_md5), None)
    check(
        "the scanned md5 matches itself at 1.0",
        self_row is not None and float(self_row["score"]) > 0.99,
        str(self_row.get("score") if self_row else "no self row"),
    )
    check(
        "already_present names the collection holding the same md5",
        COLLECTION in (doc.get("already_present") or []),
        str(doc.get("already_present")),
    )

    # A scan is not allowed a second scoring path: its file score must be the
    # number build_bin_sim persists for the same pair. This is the regression
    # guard for the scan/bin_sim divergence -- a scan that drops
    # `similarity.unweighted_match`, skips the discovery pass, or is analysed
    # with a different module set than the upload path scores visibly below the
    # stored doc.
    other = next((f for f in files if f["file_md5"] != file_md5), None)
    if other is None:
        check("scan scored a second file to compare with bin_sim", False, "self only")
    else:
        stored = requests.get(
            f"{BASE_URL}/api/bin_sim/search",
            params={"collection": COLLECTION, "md5": file_md5, "limit": 100},
            timeout=30,
        ).json()
        pair = next(
            (
                row
                for row in (stored.get("results") or [])
                if other["file_md5"] in (row.get("md5_a"), row.get("md5_b"))
            ),
            None,
        )
        check(
            "the scan's file score equals the stored bin_sim pair's",
            pair is not None
            and abs(float(pair["score"]) - float(other["score"])) <= 0.01,
            f"scan {other.get('score')} vs stored {(pair or {}).get('score')}",
        )

    page = test_endpoint(
        "GET",
        f"/api/scan/{scan_id}/diff",
        params={
            "collection": COLLECTION,
            "md5": file_md5,
            "table": "matched",
            "limit": 5,
            "sort_col": "similarity",
        },
        label="GET /api/scan/{id}/diff?table=matched",
    )
    matched = (page or {}).get("matched") or {}
    check(
        "diff rows are paged server-side",
        isinstance(matched.get("rows"), list)
        and len(matched["rows"]) <= 5
        and matched.get("total", 0) >= len(matched.get("rows", [])),
        str({k: v for k, v in matched.items() if k != "rows"}),
    )
    check(
        "matched rows carry the cluster verdict",
        all(
            "would_join" in row and "is_clustered" in row
            for row in matched.get("rows", [])
        ),
        str(sorted(matched["rows"][0].keys()) if matched.get("rows") else "no rows"),
    )

    scan_strings = test_endpoint(
        "GET",
        f"/api/scan/{scan_id}/strings",
        params={"limit": 5},
        label="GET /api/scan/{id}/strings",
    )
    check(
        "scan caches the file's strings (and wrote none to Kvrocks)",
        (scan_strings or {}).get("total", 0) > 0 and after == before,
        str((scan_strings or {}).get("total")),
    )
    doc["_scan_string_total"] = (scan_strings or {}).get("total")

    _check_scan_commit(scan_id, doc)

    test_endpoint("DELETE", f"/api/scan/{scan_id}", label="DELETE /api/scan/{id}")
    gone = requests.get(f"{BASE_URL}/api/scan/{scan_id}", timeout=10)
    check("a deleted scan is gone", gone.status_code == 404, str(gone.status_code))


def test_scan_multi_upload():
    """A multipart POST queues one scan per part, errors reported per file.

    The parts are deliberately tiny: this step checks the request fan-out and
    the listing summary, not the analysis, so both scans are dropped again as
    soon as they are queued.
    """
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 4g - Multi-file scan upload", BOLD))
    print(_color(f"{'='*60}", CYAN))

    body = test_endpoint(
        "POST",
        "/api/scan",
        params={"collection": COLLECTION, "unpack": "false"},
        files={"file": ("one.bin", b"\x7fELF" + b"\x00" * 64)},
        label="POST /api/scan (multipart, 1 part)",
    )
    check(
        "a single multipart part answers like a raw-body scan",
        isinstance(body, dict) and bool(body.get("scan_id")),
        str(body),
    )
    if isinstance(body, dict) and body.get("scan_id"):
        test_endpoint("DELETE", f"/api/scan/{body['scan_id']}", label="cleanup")

    multi = requests.post(
        f"{BASE_URL}/api/scan",
        params={"collection": COLLECTION, "unpack": "false"},
        files=[
            ("file", ("two_a.bin", b"\x7fELF" + b"\x01" * 64)),
            ("file", ("two_b.bin", b"\x7fELF" + b"\x02" * 64)),
        ],
        timeout=60,
    ).json()
    scans = multi.get("scans") or []
    check(
        "two parts queue two independent scans",
        multi.get("queued") == 2
        and len({s.get("scan_id") for s in scans}) == 2
        and {s.get("file_name") for s in scans} == {"two_a.bin", "two_b.bin"},
        str(multi),
    )

    listing = test_endpoint(
        "GET", "/api/scan", params={"limit": 50}, label="GET /api/scan"
    )
    rows = (listing or {}).get("scans") or []
    ids = {s.get("scan_id") for s in scans}
    check(
        "the listing carries the summary fields the table sorts on",
        any(
            row.get("scan_id") in ids
            and "scopes" in row
            and "function_count" in row
            and "created_at" in row
            for row in rows
        ),
        str(rows[:1]),
    )

    for scan in scans:
        if scan.get("scan_id"):
            requests.delete(f"{BASE_URL}/api/scan/{scan['scan_id']}", timeout=10)


def test_scan_container():
    """A scanned archive is unpacked, its children scanned, and rolled up.

    The zip holds TEST_BINARY, which the prelude already uploaded into
    COLLECTION as a standalone file. So the container has exactly one child
    and the collection side has exactly one leaf with no unmatched mass --
    the roll-up has nothing to dilute, and the container score must BE the
    child's self-match. Anything else means the aggregation is weighting or
    orienting differently than container_sim_service says it does.

    Nothing here may touch Kvrocks either: unpacking happens in memory and the
    children are cached in Redis like any other scan.
    """
    import hashlib
    import io
    import zipfile

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 4e3 - Scan mode, containers", BOLD))
    print(_color(f"{'='*60}", CYAN))

    if not (os.path.isfile(TEST_BINARY) and file_md5):
        print(_color("\n[SKIP] No analysed test binary.", YELLOW))
        return

    from bsimvis.app.services.redis_client import get_redis

    r = get_redis()

    with open(TEST_BINARY, "rb") as fh:
        payload = fh.read()
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("lib/one.so", payload)
    blob = buf.getvalue()
    inner_md5 = hashlib.md5(payload).hexdigest()

    before = r.dbsize()
    started = test_endpoint(
        "POST",
        "/api/scan",
        params={"collection": COLLECTION, "file_name": "container.apk"},
        raw_body=blob,
        headers={"Content-Type": "application/octet-stream"},
        label="POST /api/scan (archive)",
    )
    if not isinstance(started, dict) or not started.get("scan_id"):
        check("container scan accepted", False, str(started)[:300])
        return

    scan_id = started["scan_id"]
    children = started.get("children") or []
    check(
        "an archive is unpacked into one scan per code file",
        started.get("container") is True
        and len(children) == 1
        and children[0]["file_md5"] == inner_md5,
        str(started)[:300],
    )

    doc = {}
    deadline = time.time() + 900
    while time.time() < deadline:
        time.sleep(POLL_INTERVAL)
        doc = requests.get(f"{BASE_URL}/api/scan/{scan_id}", timeout=30).json()
        if doc.get("status") in ("completed", "failed"):
            break
        if doc.get("job_status") == "failed":
            break

    check(
        "the container scan completes",
        doc.get("status") == "completed",
        f"{doc.get('status')} / {doc.get('error', '')}",
    )
    if doc.get("status") != "completed":
        return

    check(
        "unpacking and scanning a container writes no Kvrocks key",
        r.dbsize() == before,
        f"dbsize {before} -> {r.dbsize()}",
    )

    scopes = doc.get("scanned") or []
    files = (scopes[0].get("files") if scopes else []) or []
    self_row = next((f for f in files if f["file_md5"] == file_md5), None)
    check(
        "the container is scored against the file holding its only child",
        self_row is not None and self_row.get("is_container_pair") is True,
        str(self_row)[:250] if self_row else str(files)[:250],
    )
    if not self_row:
        return

    # One child on each side, nothing unmatched: the roll-up has nothing to
    # weigh against, so it must reproduce the child's own score exactly.
    check(
        "a container with one matched child scores exactly what that child scored",
        abs(float(self_row.get("score") or 0) - 1.0) < 1e-6,
        f"container={self_row.get('score')}",
    )

    page = test_endpoint(
        "GET",
        f"/api/scan/{scan_id}/diff",
        params={"collection": COLLECTION, "md5": file_md5, "table": "matched"},
        label="GET /api/scan/{id}/diff (container children)",
    )
    rows = ((page or {}).get("matched") or {}).get("rows") or []
    check(
        "the container's rows are its child pairs, paged the same way",
        len(rows) == 1 and rows[0].get("md5_a") == inner_md5,
        str(rows)[:250],
    )

    refused = test_endpoint(
        "POST",
        f"/api/scan/{scan_id}/commit",
        params={"collection": f"{COLLECTION}_contscan"},
        expected_ok=False,
        label="POST /api/scan/{id}/commit (container, expect 409)",
    )
    check(
        "a container has no analysis of its own to commit",
        isinstance(refused, dict)
        and refused.get("children") == [children[0]["scan_id"]],
        str(refused)[:250],
    )

    test_endpoint("DELETE", f"/api/scan/{scan_id}", label="DELETE /api/scan/{id}")
    child_gone = requests.get(
        f"{BASE_URL}/api/scan/{children[0]['scan_id']}", timeout=10
    )
    check(
        "deleting a container drops its children's caches too",
        child_gone.status_code == 404,
        str(child_gone.status_code),
    )


def _check_scan_commit(scan_id, doc):
    """Promoting a scan must ingest it without ever re-running Ghidra.

    The commit goes into a throwaway collection: the scanned md5 is already in
    COLLECTION, and committing a duplicate is refused on purpose. `topup=false`
    keeps the check honest -- the only reason a GHIDRA_ANALYZE could appear for
    this md5 is the analysis being repeated, which is exactly what the cached
    chunks exist to avoid.
    """
    coll = f"{COLLECTION}_commit"
    try:
        refused = test_endpoint(
            "POST",
            f"/api/scan/{scan_id}/commit",
            params={"collection": COLLECTION},
            expected_ok=False,
            label="POST /api/scan/{id}/commit (duplicate, expect 409)",
        )
        check(
            "committing a file the collection already holds is refused",
            isinstance(refused, dict) and "error" in refused,
            str(refused)[:200],
        )

        result = test_endpoint(
            "POST",
            f"/api/scan/{scan_id}/commit",
            params={
                "collection": coll,
                "batch_name": "scan commit",
                "topup": "false",
            },
            label="POST /api/scan/{id}/commit",
        )
        if not isinstance(result, dict) or not result.get("pipeline_id"):
            check("scan commit accepted", False, str(result)[:300])
            return
        check(
            "commit replays the cached chunks, not a new analysis",
            result.get("chunks", 0) > 0
            and result.get("function_count", 0) == doc.get("function_count"),
            f"{result.get('chunks')} chunks, "
            f"{result.get('function_count')} vs {doc.get('function_count')} functions",
        )
        check(
            "topup=false queues no second Ghidra run",
            result.get("topup_job") is None,
            str(result.get("topup_job")),
        )

        ok = wait_for_pipeline(
            result["pipeline_id"], banner=" STEP 4e2 - Wait for the scan commit"
        )
        check("the commit pipeline completes", ok, str(ok))

        details = test_endpoint(
            "GET",
            f"/api/file/details/{doc['file_md5']}",
            params={"collection": coll},
            label="GET /api/file/details (committed scan)",
        )
        check(
            "the committed file carries the scan's own function count",
            isinstance(details, dict)
            and int((details.get("file") or details).get("function_count", 0))
            == doc.get("function_count"),
            str(details)[:300],
        )

        committed = test_endpoint(
            "GET",
            "/api/strings/file",
            params={"collection": coll, "md5": doc["file_md5"], "limit": 1},
            label="GET /api/strings/file (committed scan)",
        )
        check(
            "commit copies the scan's strings",
            (committed or {}).get("total", -1) == doc.get("_scan_string_total"),
            f"{(committed or {}).get('total')} vs {doc.get('_scan_string_total')}",
        )

        jobs = (
            test_endpoint(
                "GET",
                "/api/jobs",
                params={
                    "collection": coll,
                    "type": "ghidra_analyze",
                    "limit": 50,
                    "offset": 0,
                },
                label="GET /api/jobs?type=ghidra_analyze (committed collection)",
            )
            or {}
        )
        check(
            "no Ghidra analysis ran for the committed file",
            not (jobs.get("items") or []),
            str([j.get("id") for j in (jobs.get("items") or [])]),
        )
    finally:
        requests.post(
            f"{BASE_URL}/api/collection/delete", json={"collection": coll}, timeout=120
        )


def test_skip_modules_payload():
    """`enable=` must reach the queued GHIDRA_ANALYZE job, in both directions.

    A real upload rarely has FID/capa matches in this corpus (see
    test_lib_tag_rollup), so asserting on resulting tags would prove nothing.
    What can be checked without a live Ghidra/capa run is that the flag
    actually threads from the query string into the job payload the worker
    will read -- and that unnamed modules follow the instance defaults.
    """
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" STEP 4d – enable=capa/rulezet reach the job payload", BOLD))
    print(_color(f"{'='*60}", CYAN))

    if not os.path.isfile(TEST_BINARY):
        print(_color("\n[SKIP] No test binary.", YELLOW))
        return

    from bsimvis.app.services.config_service import config_service

    default_modules = set(config_service.get("analysis_modules.enabled", []))

    with open(TEST_BINARY, "rb") as fh:
        # enqueue=false means this never reaches a worker, so the bytes never
        # need to parse as a real binary -- only their md5 has to be new, since
        # the server dedupes uploads by content hash regardless of file_name.
        raw = fh.read() + uuid.uuid4().bytes

    body = test_endpoint(
        "POST",
        "/api/file/upload",
        params={
            "collection": COLLECTION,
            "file_name": "skip_modules_test_bin",
            "batch_name": "skip modules test",
            "skip_sim": "true",
            "enqueue": "false",
            "enable": ["capa", "rulezet"],
        },
        raw_body=raw,
        headers={"Content-Type": "application/octet-stream"},
        label="POST /api/file/upload?enable=capa&enable=rulezet",
    )
    if not body:
        return

    job = requests.get(
        f"{BASE_URL}/api/jobs/{body.get('pipeline_id')}", timeout=10
    ).json()
    payload = _analyze_payload(job)
    check(
        "enable=capa clears skip_capa on the queued job",
        payload.get("skip_capa") is False,
        f"payload: {payload}",
    )
    check(
        "enable=rulezet clears skip_rulezet on the queued job",
        payload.get("skip_rulezet") is False,
        f"payload: {payload}",
    )
    check(
        "unnamed FunctionID follows the instance default",
        payload.get("skip_function_id") is ("FunctionID" not in default_modules),
        f"payload: {payload}",
    )
    check(
        "unnamed yara follows the instance default",
        payload.get("skip_yara") is ("yara" not in default_modules),
        f"payload: {payload}",
    )

    # `disable` must win over `enable` for the same module -- it's the escape
    # hatch for a module the instance config turns on by default.
    with open(TEST_BINARY, "rb") as fh:
        raw2 = fh.read() + uuid.uuid4().bytes

    body2 = test_endpoint(
        "POST",
        "/api/file/upload",
        params={
            "collection": COLLECTION,
            "file_name": "skip_modules_test_bin_2",
            "batch_name": "skip modules test",
            "skip_sim": "true",
            "enqueue": "false",
            "enable": ["capa", "rulezet"],
            "disable": ["capa"],
        },
        raw_body=raw2,
        headers={"Content-Type": "application/octet-stream"},
        label="POST /api/file/upload?enable=capa&enable=rulezet&disable=capa",
    )
    if body2:
        job2 = requests.get(
            f"{BASE_URL}/api/jobs/{body2.get('pipeline_id')}", timeout=10
        ).json()
        payload2 = _analyze_payload(job2)
        check(
            "disable=capa wins over enable=capa",
            payload2.get("skip_capa") is True,
            f"payload: {payload2}",
        )
        check(
            "enable=rulezet still applies alongside disable=capa",
            payload2.get("skip_rulezet") is False,
            f"payload: {payload2}",
        )


# ---------------------------------------------------------------------------
# Step 5 – Print summary
# ---------------------------------------------------------------------------
def print_summary():
    total = len(results)
    passed = sum(1 for r in results if r["success"])
    failed = total - passed

    print(_color(f"\n{'='*60}", CYAN))
    print(_color(" SUMMARY", BOLD))
    print(_color(f"{'='*60}", CYAN))
    print(f"  Total : {total}")
    print(f"  {_color('Passed', GREEN)} : {passed}")
    print(f"  {_color('Failed', RED)} : {failed}")

    if failed:
        print(_color("\n  Failed endpoints:", RED))
        for r in results:
            if not r["success"]:
                print(f"    {_color('✗', RED)} [{r['status']}] {r['label']}")
                if r["body_preview"]:
                    print(f"      {DIM}{r['body_preview']}{RESET}")

    # Save report
    report_path = "api_test_report.json"
    with open(report_path, "w") as fh:
        json.dump(results, fh, indent=2)
    print(f"\n  Report saved → {_color(report_path, CYAN)}")
    return failed


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    print(_color(f"\n{'='*60}", CYAN))
    print(_color(f"  BSimVis API Test Suite", BOLD))
    print(_color(f"  Target: {BASE_URL}", DIM))
    print(_color(f"  Collection: {COLLECTION}", DIM))
    print(_color(f"  Pool: {POOL_ID}", DIM))
    print(_color(f"  Verbose: {VERBOSE}", DIM))
    print(_color(f"{'='*60}", CYAN))

    # run_all_tests() stays last: it deletes the collection on its way out.
    STEPS = [
        test_call_edge_id_dedup,
        test_strings,
        test_yara_editor,
        test_branch_badge,
        test_maintenance_remove_validation,
        test_maintenance_remove_file,
        test_pool_member_removal,
        test_pool_hierarchical_axis_fanout,
        test_cluster_tags,
        test_cluster_rename,
        test_entrypoint_backfill,
        test_sha256,
        test_file_overview,
        test_function_context,
        test_ext_intel,
        test_incremental_hierarchical_cluster_equivalence,
        test_bin_cluster_uuid_history,
        test_function_search_unindexed_cluster,
        test_function_live_discovery,
        test_cluster_response_contract,
        test_cluster_timeline,
        test_pool_annotation_propagation,
        test_search_filters_and_sorting,
        test_cluster_expansion_and_bin_sim_cluster_filter,
        test_tag_vocabulary_and_llm_batch,
        test_llm_agentic_analysis,
        test_bin_sim_diff_cache,
        test_nway_diff,
        test_nway_column_groups,
        test_nway_indicators,
        test_nway_roles,
        test_nway_function_meta,
        test_nway_lineage,
        test_nway_cluster_entry,
        test_nway_build_job,
        test_nway_bridges,
        test_llm_pair_analysis_job,
        test_search_job,
        test_bin_sim_notes_and_tags,
        test_exact_pair_resplit,
        test_pool_collection_equivalence,
        test_diff_injection_score,
        test_retained_call_graph,
        test_archive_upload,
        test_file_download,
        test_unpack_upload,
        test_lineage,
        test_archive_paths,
        test_container_similarity,
        test_lib_tag_rollup,
        test_boilerplate_backfill,
        test_fid_backfill,
        test_skip_modules_payload,
        test_scan_mode,
        test_scan_multi_upload,
        test_scan_container,
        run_all_tests,
    ]

    # Not every step is self-contained: some read state an earlier one creates.
    # --only pulls those in, because a filter that reports a failure the full run
    # does not have is worse than no filter. A step that passes in a full run but
    # fails under --only means its entry here is missing.
    STEP_DEPS = {
        # Issues the /api/bin_sim/build whose doc the diff cache step reads.
        "test_bin_sim_diff_cache": ["test_search_filters_and_sorting"],
        "test_nway_diff": ["test_search_filters_and_sorting"],
        "test_nway_column_groups": ["test_search_filters_and_sorting"],
        "test_nway_indicators": ["test_search_filters_and_sorting"],
        "test_nway_roles": ["test_search_filters_and_sorting"],
        "test_nway_function_meta": ["test_search_filters_and_sorting"],
        "test_nway_lineage": ["test_search_filters_and_sorting"],
        "test_nway_cluster_entry": ["test_search_filters_and_sorting"],
        "test_nway_build_job": ["test_search_filters_and_sorting"],
        "test_nway_bridges": ["test_search_filters_and_sorting"],
        "test_llm_pair_analysis_job": ["test_search_filters_and_sorting"],
        "test_search_job": ["test_search_filters_and_sorting"],
        "test_bin_sim_notes_and_tags": ["test_search_filters_and_sorting"],
        "test_exact_pair_resplit": ["test_search_filters_and_sorting"],
        "test_retained_call_graph": ["test_search_filters_and_sorting"],
        "test_diff_injection_score": ["test_search_filters_and_sorting"],
    }

    # Resolved before the prelude: a mistyped --only should fail now, not after
    # several minutes of uploading and analysing binaries.
    steps = STEPS
    if ONLY:
        picked = {s.__name__ for s in STEPS if ONLY in s.__name__}
        if not picked:
            print(_color(f"\n  No step matches --only {ONLY!r}. Available:", RED))
            for s in STEPS:
                print(f"    {s.__name__}")
            sys.exit(2)

        pending = list(picked)
        while pending:
            for dep in STEP_DEPS.get(pending.pop(), []):
                if dep not in picked:
                    picked.add(dep)
                    pending.append(dep)

        # Declaration order, so run_all_tests still deletes the collection last.
        steps = [s for s in STEPS if s.__name__ in picked]
        print(
            _color(f"  --only {ONLY!r} → {', '.join(s.__name__ for s in steps)}", CYAN)
        )

    uploaded = upload_and_start()
    if uploaded:
        wait_for_pipeline()
        test_duplicate_upload()
        upload_second_binary()

    resolve_ids()

    for step in steps:
        step()
    sys.exit(1 if print_summary() else 0)
