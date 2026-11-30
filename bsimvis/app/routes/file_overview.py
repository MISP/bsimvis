"""File Overview tab: what a file is made of, in one read-only call.

Counts the file's function tags (origin / severity mix, a few notable
functions) and picks its notable strings. Reads only; no Ghidra, no external
lookups.
"""

import json
import re

from flask import request

from bsimvis.app.services import string_service
from bsimvis.app.services.bin_sim_tags import (
    AXIS_ORIGIN,
    AXIS_SEVERITY,
    is_library_tag,
    tag_axis,
)
from bsimvis.app.services.redis_client import get_redis

SEVERITIES = ("none", "low", "medium", "high")
MAX_FUNCS = 20000  # ponytail: containers / giant files get no mix, add paging if needed
NOTABLE = 5

# Most telling first: the first pattern a string matches names its kind.
STRING_KINDS = (
    ("url", re.compile(r"^[a-z][a-z0-9+.-]*://", re.I)),
    ("ip", re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b")),
    ("registry", re.compile(r"^(HKEY_|HK[LCU]M?\\|SOFTWARE\\)", re.I)),
    (
        "cmd",
        re.compile(
            r"(/bin/|/usr/bin/|cmd\.exe|powershell|\bwget\b|\bcurl\b|\bchmod\b)", re.I
        ),
    ),
    ("path", re.compile(r"^(/[\w.-]+){2,}|^[A-Za-z]:\\")),
)


def _origin_kind(tags):
    """library > bundle > original, the same priority the bin_sim split uses."""
    origin = [t for t in tags if tag_axis(t) == AXIS_ORIGIN]
    if any(is_library_tag(t) for t in origin):
        return "library"
    if any(t.startswith(("malware:", "origin:bundle:")) for t in origin):
        return "bundle"
    return "original"


def _severity(tags):
    best = None
    for t in tags:
        if tag_axis(t) != AXIS_SEVERITY:
            continue
        name = t.split(":", 1)[-1]
        if name in SEVERITIES and (
            best is None or SEVERITIES.index(name) > SEVERITIES.index(best)
        ):
            best = name
    return best or "none"


def composition(r, collection, md5):
    ids = [
        i.decode() if isinstance(i, bytes) else i
        for i in r.smembers(f"{collection}:idx:file:functions:{md5}")
    ]
    if not ids or len(ids) > MAX_FUNCS:
        return None
    pipe = r.pipeline(transaction=False)
    for fid in ids:
        pipe.get(fid if fid.endswith(":meta") else f"{fid}:meta")
    origin = {"library": 0, "bundle": 0, "original": 0}
    severity = dict.fromkeys(SEVERITIES, 0)
    notable = []
    for fid, raw in zip(ids, pipe.execute()):
        if not raw:
            continue
        meta = json.loads(raw)
        tags = list(meta.get("tags") or []) + list(meta.get("user_tags") or [])
        origin[_origin_kind(tags)] += 1
        sev = _severity(tags)
        severity[sev] += 1
        if sev in ("high", "medium"):
            addr = fid.removesuffix(":meta").rsplit(":", 1)[-1]
            notable.append(
                (SEVERITIES.index(sev), meta.get("function_name") or addr, addr, sev)
            )
    notable.sort(key=lambda x: (-x[0], x[1]))
    return {
        "total": sum(origin.values()),
        "origin": origin,
        "severity": severity,
        "notable": [
            {"name": n, "address": a, "severity": s} for _, n, a, s in notable[:NOTABLE]
        ],
    }


def string_kind(value):
    for kind, pat in STRING_KINDS:
        if pat.search(value):
            return kind
    return None


def notable_strings(r, collection, md5):
    page = string_service.file_strings(
        r, collection, md5, min_length=6, sort_by="length", sort_order="desc", limit=0
    )
    out = []
    for s in page["strings"]:
        kind = string_kind(s["value"])
        # A string a YARA rule hit is notable even with no recognisable shape.
        if kind or s.get("rules"):
            out.append(
                {"value": s["value"][:120], "kind": kind or "rule", "addr": s["addr"]}
            )
    # one per kind first, so five urls do not hide the one ip
    seen = set()
    first = [s for s in out if not (s["kind"] in seen or seen.add(s["kind"]))]
    rest = [s for s in out if s not in first]
    return (first + rest)[:NOTABLE], len(out)


def get_file_overview(file_md5):
    collection = request.args.get("collection", "main")
    r = get_redis()
    if not r.exists(f"{collection}:file:{file_md5}:meta"):
        return {"error": "File not found"}, 404
    strings, strings_total = notable_strings(r, collection, file_md5)
    return {
        "composition": composition(r, collection, file_md5),
        "strings": strings,
        "strings_notable_total": strings_total,
    }
