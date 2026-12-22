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
from bsimvis.app.services.index_service import normalize_timestamp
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


def emergence(dates, holders, born=0.25, adopt=0.5, gone=0.25, bins=24):
    """When a function cluster shows up in a file cluster, and how widely since.

    dates: {file: ms or None} for every file of the file cluster; holders: files
    holding a member of the function cluster. Dated files in date order:
    - `first` / `last`: dates of the first / last holder;
    - `before`: files older than the first holder; `after`: first holder onwards,
      `share_after` the share of those holding it;
    - `since_last`: files newer than the last holder (none hold it);
    - `strip`: share of holders per date bucket, to draw the cluster's files in time.
    """
    dated = sorted((d, f) for f, d in dates.items() if d)
    held = [d for d, f in dated if f in holders]
    n = sum(1 for f in dates if f in holders)
    out = {"files": len(dates), "dated": len(dated), "holders": n}
    if not n:
        return {**out, "verdict": "none"}
    if not held:
        return {**out, "verdict": "undated"}
    first, last = held[0], held[-1]
    after = [f for d, f in dated if d >= first]
    out.update(
        first=first,
        last=last,
        before=len(dated) - len(after),
        after=len(after),
        share_after=sum(f in holders for f in after) / len(after),
        since_last=sum(1 for d, _ in dated if d > last),
    )
    k = min(bins, len(dated))
    step = max(1, len(held) // 300)
    out["held"] = held[::step]
    lack = [d for d, f in dated if f not in holders]
    out["lack"] = lack[:: max(1, len(lack) // 300)]
    out["all"] = [d for d, _ in dated][:: max(1, len(dated) // 300)]
    out["t0"], out["t1"] = dated[0][0], dated[-1][0]
    # Compare complete UTC days; a batch of same-day builds must stay together.
    by_day = []
    for d, f in dated:
        day = d // 86400000
        if not by_day or by_day[-1][0] != day:
            by_day.append([day, 0, 0])
        by_day[-1][1] += f in holders
        by_day[-1][2] += 1
    # shortcut: a file cluster is a lineage proxy; use predecessor edges to distinguish branch changes.
    best = None
    left_h = left_n = 0
    for i, (day, h, count) in enumerate(by_day[:-1]):
        left_h += h
        left_n += count
        right_n = len(dated) - left_n
        if i < 1 or len(by_day) - i < 3 or min(left_n, right_n) < 4:
            continue
        right_h = len(held) - left_h
        before, after = left_h / left_n, right_h / right_n
        if not (
            (before <= 0.25 and after >= 0.75) or (before >= 0.75 and after <= 0.25)
        ):
            continue
        strength = abs(after - before) * min(1, min(left_n, right_n) / 8)
        delta = abs(after - before)
        if best is None or (strength, delta) > best[:2]:
            best = (
                strength,
                delta,
                {
                    "at": by_day[i + 1][0] * 86400000,
                    "before": [left_h, left_n],
                    "after": [right_h, right_n],
                    "kind": "gain" if after > before else "loss",
                },
            )
    if best:
        out["change"] = best[2]
        out["change"]["strength"] = round(best[0], 3)
    out["strip"] = [
        round(
            sum(
                f in holders
                for _, f in dated[i * len(dated) // k : (i + 1) * len(dated) // k]
            )
            / max(1, (i + 1) * len(dated) // k - i * len(dated) // k),
            2,
        )
        for i in range(k)
    ]
    # ponytail: counts files, not time; a burst of one day weighs as many files
    if len(dated) < 4:
        out["verdict"] = "unknown"
    elif out["before"] / len(dated) >= born and out["share_after"] >= adopt:
        out["verdict"] = "emerging"
    elif out["since_last"] / len(dated) >= gone:
        out["verdict"] = "gone"
    else:
        out["verdict"] = "stable"
    return out


def _first_date(meta):
    for k in ("first_seen", "entry_date"):
        v = meta.get(k)
        v = [y for y in (v if isinstance(v, list) else [v]) if y]
        if v:
            return normalize_timestamp(v, min)
    return None


MAX_FILES = 5000  # files read per family; a bigger family is sampled
MAX_SPLIT_FILES = 1000


# how deep the kept clusters nest (cluster_display.prune depth): one lane per top family .. fine splits
LEVELS = {"coarse": 1, "medium": 3, "fine": 6}


def _best_branch_split(children, members, holders, dates, strict=True):
    """Find sibling file clusters with contrasting function coverage and dates.

    `strict` False is the fallback: any two dated sibling clusters, best contrast first.
    """
    lo, gap_min, day = (3, 0.5, 86400000) if strict else (1, 0, 0)
    best = None
    for parent, kids in children.items():
        for i, a in enumerate(kids):
            fa = members.get(a, set())
            if len(fa) < lo:
                continue
            da = sorted(dates[f] for f in fa if dates.get(f))
            if len(da) < lo:
                continue
            for b in kids[i + 1 :]:
                fb = members.get(b, set())
                if len(fb) < lo:
                    continue
                db = sorted(dates[f] for f in fb if dates.get(f))
                if len(db) < lo or abs(da[len(da) // 2] - db[len(db) // 2]) < day:
                    continue
                gap = abs(len(fa & holders) / len(fa) - len(fb & holders) / len(fb))
                if gap < gap_min:
                    continue
                rank = (gap * min(len(fa), len(fb)), gap)
                if best is None or rank > best[0]:
                    best = (rank, parent, a, b)
    return best


def _split_events(files, holders, dates, t0, t1):
    buckets = {}
    for f in files:
        d = dates.get(f)
        if not d:
            continue
        k = min(11, (d - t0) * 12 // (t1 - t0 + 1))
        v = buckets.setdefault(k, {"first": d, "last": d, "held": 0, "files": 0})
        v["first"] = min(v["first"], d)
        v["last"] = max(v["last"], d)
        v["held"] += f in holders
        v["files"] += 1
    return [buckets[k] for k in sorted(buckets)]


def _branch_divergence(
    r, collection, algo, rows, dates_by_cluster, holders, strict=True
):
    """One compact split, searched inside bounded mixed holder-bearing families."""
    from bsimvis.app.services.cluster_utils import get_tree_links

    candidates = [
        x
        for x in rows
        if x["bin_cluster_id"] in dates_by_cluster
        and x["scope"]["files"] <= MAX_SPLIT_FILES
        and (
            not strict
            or (
                x["scope"]["files"] >= 6
                and min(
                    x["scope"]["holders"], x["scope"]["files"] - x["scope"]["holders"]
                )
                >= 3
            )
        )
    ]
    if not candidates:
        return None
    candidates.sort(
        key=lambda x: (
            bool(x["scope"].get("change")),
            min(x["scope"]["holders"], x["scope"]["files"] - x["scope"]["holders"]),
            x["relevance"],
        ),
        reverse=True,
    )
    _, children = get_tree_links(r, collection, algo, "bin_cluster")
    base = f"{collection}:bin_cluster:{algo}:"
    best = None
    for row in candidates[:3]:
        if best and best[0][0] and not row["scope"].get("change"):
            break
        root = row["bin_cluster_id"]
        dates = dates_by_cluster[root]
        stack, ids, local = [root], set(), {}
        while stack and len(ids) <= 2 * MAX_SPLIT_FILES:
            parent = stack.pop()
            if parent in ids:
                continue
            ids.add(parent)
            local[parent] = children.get(parent, [])
            stack.extend(local[parent])
        if stack or len(ids) > 2 * MAX_SPLIT_FILES:
            continue
        pipe = r.pipeline(transaction=False)
        ordered = sorted(ids)
        for node in ordered:
            pipe.smembers(f"{base}{node}:members")
        node_files = {
            node: {
                f if ":file:" in f else f"{collection}:file:{f}" for f in map(_s, raw)
            }
            & dates.keys()
            for node, raw in zip(ordered, pipe.execute())
        }
        found = _best_branch_split(local, node_files, holders, dates, strict)
        rank = (bool(row["scope"].get("change")), found[0]) if found else None
        if rank and (best is None or rank > best[0]):
            best = (rank, found, node_files, dates)
    if not best:
        return None
    _, (_, parent, a, b), node_files, dates = best
    ordered = [a, b]

    def median(node):
        dated = sorted(dates[f] for f in node_files[node] if dates.get(f))
        return dated[len(dated) // 2]

    ordered.sort(key=median)
    all_dates = [dates[f] for node in ordered for f in node_files[node] if dates.get(f)]
    t0, t1 = min(all_dates), max(all_dates)
    pipe = r.pipeline(transaction=False)
    for node in [parent, *ordered]:
        pipe.get(f"{base}{node}:meta")
    metas = [json.loads(raw) if raw else {} for raw in pipe.execute()]
    branches = []
    for node, meta in zip(ordered, metas[1:]):
        files = node_files[node]
        branches.append(
            {
                "cluster_id": node,
                "cluster_uuid": meta.get("cluster_uuid"),
                "name": meta.get("cluster_name"),
                "files": len(files),
                "holders": len(files & holders),
                "undated": sum(not dates.get(f) for f in files),
                "events": _split_events(files, holders, dates, t0, t1),
            }
        )
    parent_files = node_files[parent]
    return {
        "parent": {
            "cluster_id": parent,
            "cluster_uuid": metas[0].get("cluster_uuid"),
            "name": metas[0].get("cluster_name"),
            "files": len(parent_files),
        },
        "branches": branches,
        "other": len(parent_files - node_files[a] - node_files[b]),
        "t0": t0,
        "t1": t1,
        "change": emergence({f: dates[f] for f in parent_files}, holders).get("change"),
    }


def get_emerging():
    """Every family holding function cluster `cluster_id`.

    Families are the clusters the file search keeps (`cluster_display`), at a
    `level` of coarse / medium / fine. A holder file belongs to its deepest kept
    cluster, so the existing growth charts count it once. `scope` covers the
    entire kept cluster for the dated coverage chart, including its descendants.
    """
    collection = request.args.get("collection", "main")
    cid = request.args.get("cluster_id", "").strip()
    if not cid:
        return {"error": "cluster_id is required"}, 400
    level = request.args.get("level", "medium")
    if level not in LEVELS:
        return {"error": "level is coarse, medium or fine"}, 400
    algo = resolve_collection_algo(collection, request.args.get("algo"))
    from bsimvis.app.routes.bin_cluster import bin_cluster_algo
    from bsimvis.app.services.cluster_display import load_display_tree, score
    from bsimvis.app.services.redis_client import get_queue_redis

    bin_algo = bin_cluster_algo(collection, request.args.get("algo"))
    r = get_redis()
    holders = {
        f"{c}:file:{m}"
        for c, m in {
            _file_of(_s(x))
            for x in r.smembers(f"{collection}:cluster:{algo}:{cid}:members")
        }
    }
    tree = load_display_tree(
        r, collection, bin_algo, get_queue_redis(), depth=LEVELS[level]
    )
    mine = sorted(h for h in holders if h.startswith(f"{collection}:file:"))
    pipe = r.pipeline(transaction=False)
    for h in mine:
        pipe.smembers(f"{h}:bin_clusters:{bin_algo}")
    cands = {_s(c) for got in pipe.execute() for c in got} & set(tree)
    kids = {}
    for c, v in tree.items():
        kids.setdefault(v.get("parent"), []).append(c)
    rows, placed, dates_by_cluster = [], set(), {}
    for bc in sorted(cands):
        base = f"{collection}:bin_cluster:{bin_algo}"
        files = sorted(_s(x) for x in r.smembers(f"{base}:{bc}:members"))
        if len(files) > MAX_FILES:
            files = files[:: len(files) // MAX_FILES + 1]
        files = [f if ":file:" in f else f"{collection}:file:{f}" for f in files]
        if not holders & set(files):
            continue
        pipe = r.pipeline(transaction=False)
        for f in files:
            pipe.get(f"{f}:meta")
        dates = {
            f: _first_date(json.loads(raw) if raw else {})
            for f, raw in zip(files, pipe.execute())
        }
        if len(dates) <= MAX_SPLIT_FILES:
            dates_by_cluster[bc] = dates
        # Existing growth charts use disjoint groups; the change chart needs the
        # whole lineage so descendants supply both holders and absent files.
        own = {
            _s(x)
            for x in r.sdiff(
                f"{base}:{bc}:members",
                *[f"{base}:{k}:members" for k in kids.get(bc, [])],
            )
        }
        own = {f if ":file:" in f else f"{collection}:file:{f}" for f in own}
        raw = r.get(f"{base}:{bc}:meta")
        meta = json.loads(raw) if raw else {}
        placed |= holders & own
        v = tree[bc]
        rows.append(
            {
                "bin_cluster_id": bc,
                "cluster_uuid": meta.get("cluster_uuid"),
                "name": meta.get("cluster_name"),
                "members": v["n"],
                "relevance": round(score(v["n"], v["coh"]), 3),
                "parent": v.get("parent"),
                "scope": emergence(dates, holders),
                **emergence({f: d for f, d in dates.items() if f in own}, holders),
            }
        )
    rows.sort(key=lambda x: -x["relevance"])
    return {
        "cluster_id": cid,
        "level": level,
        "holders": len(holders),
        "in_family": len(placed),
        "clusters": rows,
        "split": _branch_divergence(
            r, collection, bin_algo, rows, dates_by_cluster, holders
        )
        or _branch_divergence(
            r, collection, bin_algo, rows, dates_by_cluster, holders, False
        ),
    }


def get_file_locations():
    """md5 -> [{archive_md5, archive, path}]: every place a file has in an archive."""
    from bsimvis.app.services.lineage_service import locations

    collection = request.args.get("collection", "main")
    md5s = [m for m in request.args.get("md5s", "").split(",") if m][:1000]
    found = locations([(collection, m) for m in md5s])
    return {"locations": {md5: rows for (_, md5), rows in found.items()}}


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
    assert _first_date({"first_seen": [t0 + 5 * day, t0 + day]}) == t0 + day
    dates = {f"f{i}": t0 + i * day for i in range(10)}
    e = emergence(dates, {"f6", "f7", "f8", "f9"})
    assert e["verdict"] == "emerging" and e["before"] == 6 and e["share_after"] == 1, e
    assert e["change"]["before"] == [0, 6] and e["change"]["after"] == [4, 4], e
    assert emergence(dates, {"f0", "f1", "f2"})["verdict"] == "gone"
    assert emergence(dates, {"f0", "f1", "f2", "f3"})["change"]["kind"] == "loss"
    same_day = {f"f{i}": t0 + (i // 2) * day for i in range(12)}
    assert (
        emergence(same_day, {f"f{i}" for i in range(6, 12)})["change"]["at"]
        == t0 + 3 * day
    )
    assert emergence(dates, set(dates))["verdict"] == "stable"
    assert emergence(dates, set())["verdict"] == "none"
    assert emergence({"a": t0}, {"a"})["verdict"] == "unknown"
    assert emergence({"a": None}, {"a"})["verdict"] == "undated"
    old = {f"o{i}" for i in range(20)}
    late = {f"l{i}" for i in range(2)}
    separate = {f"s{i}" for i in range(8)}
    split_dates = {f: t0 + i * day for i, f in enumerate(sorted(old))}
    split_dates.update(
        {f: t0 + (90 + i) * day for i, f in enumerate(sorted(separate | late))}
    )
    split_members = {
        "p": old | late | separate,
        "a": old | late,
        "b": separate,
        "a1": old,
        "a2": late,
    }
    found = _best_branch_split(
        {"p": ["a", "b"], "a": ["a1", "a2"]}, split_members, old, split_dates
    )
    assert found[1:] == ("p", "a", "b"), found
    events = _split_events(
        old | late,
        old,
        split_dates,
        min(split_dates.values()),
        max(split_dates.values()),
    )
    assert (
        sum(e["files"] for e in events) == 22 and sum(e["held"] for e in events) == 20
    ), events
    print("function_context self-check ok")
