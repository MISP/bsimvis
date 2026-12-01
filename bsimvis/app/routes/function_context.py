"""Function page context cards: where the function sits in time and in libraries.

Read-only. The timeline is computed on read from the member files of one
function cluster (function clusters store no `timeline`, unlike file clusters);
the origin is the function's FunctionID bucket and its origin tags.
"""

import json

from flask import request

from bsimvis.app.routes.file_overview import _origin_kind
from bsimvis.app.services.cluster_utils import timeline_stats
from bsimvis.app.services.collection_config import resolve_collection_algo
from bsimvis.app.services.redis_client import get_redis

# ponytail: a sample past this many members; the best cluster is the deepest one, so it is rarely hit
MAX_MEMBERS = 20000
DATE_FIELDS = ("entry_date", "first_seen", "last_seen")


def _s(v):
    return v.decode() if isinstance(v, bytes) else v


def _file_of(fid):
    """`coll:func:md5:addr` -> (`coll`, `md5`)."""
    coll, rest = fid.split(":func:", 1)
    return coll, rest.split(":", 1)[0]


def cluster_file_timeline(r, members, this_file=None):
    """timeline_stats over the distinct member files, and this file's own dates."""
    member_files = {_file_of(m) for m in members if ":func:" in m}
    files = sorted(member_files | ({this_file} if this_file else set()))
    pipe = r.pipeline(transaction=False)
    for coll, md5 in files:
        pipe.get(f"{coll}:file:{md5}:meta")
    dates = {}
    for f, raw in zip(files, pipe.execute()):
        m = json.loads(raw) if raw else {}
        dates[f] = {k: m.get(k) for k in DATE_FIELDS}
    return {
        "files": len(member_files),
        "timeline": timeline_stats([dates[f] for f in member_files]),
        "file": timeline_stats([dates[this_file]]) if this_file else {},
    }


def get_function_context():
    collection = request.args.get("collection", "main")
    md5 = request.args.get("md5", "").strip()
    addr = request.args.get("address", "").strip()
    cluster_id = request.args.get("cluster_id", "").strip()
    pool = request.args.get("pool", "").strip()
    if not md5 or not addr:
        return {"error": "md5 and address are required"}, 400
    r = get_redis()
    fid = f"{collection}:func:{md5}:{addr}"
    out = {"function_id": fid}

    raw = r.get(f"{fid}:meta")
    meta = json.loads(raw) if raw else {}
    fid_hash = _s(r.get(f"{fid}:funcid"))
    out["origin"] = {
        "kind": _origin_kind((meta.get("tags") or []) + (meta.get("user_tags") or [])),
        "funcid_hash": fid_hash,
        # same-hash functions in this collection, this one included
        "funcid_bucket": (
            r.scard(f"{collection}:funcid:{fid_hash}") if fid_hash else 0
        ),
    }

    if cluster_id:
        algo = resolve_collection_algo(collection, request.args.get("algo"))
        base = (
            f"global:pool:{pool}:cluster:{algo}"
            if pool
            else f"{collection}:cluster:{algo}"
        )
        key = f"{base}:{cluster_id}:members"
        n = r.scard(key)
        sampled = n > MAX_MEMBERS
        members = [
            _s(m)
            for m in (r.srandmember(key, MAX_MEMBERS) if sampled else r.smembers(key))
        ]
        out["cluster"] = {
            "cluster_id": cluster_id,
            "members": n,
            "sampled": sampled,
            **cluster_file_timeline(r, members, (collection, md5)),
        }
    return out


def get_file_dates():
    """md5 -> first_seen, else entry_date (ms), for the member tables of a function cluster."""
    collection = request.args.get("collection", "main")
    md5s = [m for m in request.args.get("md5s", "").split(",") if m][:1000]
    r = get_redis()
    pipe = r.pipeline(transaction=False)
    for md5 in md5s:
        pipe.get(f"{collection}:file:{md5}:meta")
    out = {}
    for md5, raw in zip(md5s, pipe.execute()):
        m = json.loads(raw) if raw else {}
        seen = [x for x in [m.get("first_seen")] if x]
        seen = [y for x in seen for y in (x if isinstance(x, list) else [x])]
        out[md5] = (seen[0] if seen else None) or m.get("entry_date")
    return {"dates": out}


if __name__ == "__main__":

    class FakeRedis:
        def __init__(self, metas):
            self.metas = metas

        def pipeline(self, transaction=False):
            outer, calls = self, []

            class P:
                def get(self, k):
                    calls.append(k)

                def execute(self):
                    return [outer.metas.get(k) for k in calls]

            return P()

    day, t0 = 86400000, 20000 * 86400000  # ms; small numbers read as seconds
    metas = {
        "c:file:a:meta": json.dumps(
            {"entry_date": t0 + 10 * day, "first_seen": t0 + 1 * day}
        ),
        "c:file:b:meta": json.dumps(
            {"entry_date": t0 + 20 * day, "first_seen": t0 + 5 * day}
        ),
        "c:file:z:meta": json.dumps(
            {"entry_date": t0 + 30 * day, "first_seen": t0 + 40 * day}
        ),
    }
    res = cluster_file_timeline(
        FakeRedis(metas),
        ["c:func:a:0x1", "c:func:a:0x2", "c:func:b:0x1"],
        ("c", "z"),
    )
    assert res["files"] == 2, res
    # one point per file, not per function; this file only gets its own dates
    assert res["timeline"]["first_seen"]["n"] == 2, res
    assert res["timeline"]["first_seen"]["first"] == t0 + 1 * day, res
    assert res["file"]["first_seen"]["first"] == t0 + 40 * day, res
    assert _file_of("p:x:func:m:0x10") == ("p:x", "m")
    print("function_context self-check ok")
