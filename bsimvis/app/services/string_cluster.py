"""Cluster strings: one table of the distinct strings held by a cluster's members.

A file cluster's members are files, a function cluster's are functions. Nothing
is stored per cluster: the aggregate is counted from the per-file string tables
and cached in the queue Redis, keyed by the member set so a rebuild invalidates
it by itself. Reads are O(members x strings per member); a cluster over
`strings.cluster_max_members` raises `TooBig` (the route answers 428).

Aggregate: {n, members, rows: [{id, value, length, kind, tags, rules, holders,
first}]}, `holders` = indexes into `members`, `first` = earliest holder date.
"""

import fnmatch
import hashlib
import json
import pickle
import zlib

from bsimvis.app.services.config_service import config_service
from bsimvis.app.services.index_service import normalize_timestamp
from bsimvis.app.services.redis_client import get_raw_queue_redis
from bsimvis.app.services.string_kinds import KINDS, NOISE_IP, string_kind
from bsimvis.app.services.string_service import _loads, _txt, file_key, func_key

CACHE_TTL = 3600
CACHE_VERSION = 2  # bump when the aggregate row shape changes
NOTABLE = 6
MIN_KIND_LEN = 6  # shorter strings are never classified, as in the file card
RANK = {k: i for i, k in enumerate(KINDS)}


class TooBig(Exception):
    def __init__(self, n, cap):
        super().__init__(f"{n} members, over the {cap} cap")
        self.n, self.cap = n, cap


def max_members():
    return int(config_service.get("strings.cluster_max_members", 2000))


def kind_of(rec):
    """Shape kind of a record; `rule` when only a YARA rule makes it notable."""
    v = rec["value"]
    kind = string_kind(v) if rec["length"] >= MIN_KIND_LEN else None
    if kind == "ip" and NOISE_IP.search(v):
        kind = None
    return kind or ("rule" if rec.get("rules") else None)


def _date(raw):
    """Earliest first_seen, else entry_date, of a file meta JSON (ms), or None."""
    meta = _loads(raw) or {}
    for k in ("first_seen", "entry_date"):
        v = meta.get(k)
        v = [y for y in (v if isinstance(v, list) else [v]) if y]
        if v:
            return normalize_timestamp(v, min)
    return None


def members_of(r, collection, kind, bin_algo, algo, cid):
    """Sorted member ids: md5s for `file`, `{coll}:func:{md5}:{addr}` for `func`."""
    if kind == "file":
        key = f"{collection}:bin_cluster:{bin_algo}:{cid}:members"
        ids = [_txt(x) for x in r.smembers(key)]
        return sorted(i.rsplit(":", 1)[-1] for i in ids)
    key = f"{collection}:cluster:{algo}:{cid}:members"
    return sorted(_txt(x) for x in r.smembers(key))


def _split_fid(fid):
    coll, rest = fid.split(":func:", 1)
    md5, addr = rest.split(":", 1)
    return coll, md5, addr


def _tables(r, collection, md5s):
    """md5 -> {addr: record} for whole files."""
    pipe = r.pipeline(transaction=False)
    for md5 in md5s:
        pipe.hgetall(file_key(collection, md5))
        pipe.get(f"{collection}:file:{md5}:meta")
    out, dates = {}, {}
    got = pipe.execute()
    for md5, table, meta in zip(md5s, got[0::2], got[1::2]):
        out[md5] = {
            _txt(a): rec for a, v in table.items() if (rec := _loads(v)) is not None
        }
        dates[md5] = _date(meta)
    return out, dates


def _collect(rows, rec, idx):
    g = rows.get(rec["id"])
    if g is None:
        g = rows[rec["id"]] = {
            "id": rec["id"],
            "value": rec["value"],
            "length": rec["length"],
            "kind": kind_of(rec),
            "tags": set(),
            "rules": set(),
            "holders": set(),
            "fset": set(),  # (member, function addr): dropped once counted
        }
    g["fset"].update((idx, a) for a in rec.get("funcs") or [])
    g["tags"].update(rec.get("tags") or [])
    g["rules"].update(rec.get("rules") or [])
    g["holders"].add(idx)


def _build(r, collection, kind, members):
    rows, dates = {}, {}
    if kind == "file":
        tables, dates = _tables(r, collection, members)
        file_of = {i: m for i, m in enumerate(members)}
        for i, md5 in file_of.items():
            for rec in tables[md5].values():
                _collect(rows, rec, i)
        holder_date = lambda h: dates[file_of[h]]
        holder_file = lambda h: file_of[h]
    else:
        parts = [_split_fid(m) for m in members]
        pipe = r.pipeline(transaction=False)
        for coll, md5, addr in parts:
            pipe.smembers(func_key(coll, md5, addr))
        addrs = [{_txt(a) for a in got} for got in pipe.execute()]
        md5s = sorted({md5 for (_, md5, _), a in zip(parts, addrs) if a})
        tables, dates = _tables(r, collection, md5s)
        for i, ((_, md5, _), want) in enumerate(zip(parts, addrs)):
            for a in want:
                rec = tables.get(md5, {}).get(a)
                if rec:
                    _collect(rows, rec, i)
        holder_date = lambda h: dates.get(parts[h][1])
        holder_file = lambda h: parts[h][1]
    out = []
    for g in rows.values():
        seen = [d for d in map(holder_date, g["holders"]) if d]
        g["first"] = min(seen) if seen else None
        # functions / files of the cluster that reference the string
        if kind == "file":
            g["funcs"], g["files"] = len(g["fset"]), len(g["holders"])
        else:
            g["funcs"], g["files"] = len(g["holders"]), len(
                {holder_file(h) for h in g["holders"]}
            )
        del g["fset"]
        g["holders"] = sorted(g["holders"])
        g["tags"], g["rules"] = sorted(g["tags"]), sorted(g["rules"])
        out.append(g)
    return {"n": len(members), "members": members, "rows": out}


def aggregate(r, collection, kind, cid, members):
    """The cached aggregate of `members` (build it on a miss)."""
    cap = max_members()
    if len(members) > cap:
        raise TooBig(len(members), cap)
    digest = hashlib.sha1("\n".join(members).encode()).hexdigest()[:12]
    key = f"strings:cluster:v{CACHE_VERSION}:{collection}:{kind}:{cid}:{digest}"
    cache = get_raw_queue_redis()
    raw = cache.get(key)
    if raw:
        try:
            return pickle.loads(zlib.decompress(raw))
        except Exception:  # a stale or foreign value: rebuild
            pass
    agg = _build(r, collection, kind, members)
    cache.setex(key, CACHE_TTL, zlib.compress(pickle.dumps(agg), 3))
    return agg


def totals(r, collection, ids):
    """id -> (functions, files) of the whole collection that reference the string."""
    if not ids:
        return {}
    pipe = r.pipeline(transaction=False)
    pipe.hmget(f"{collection}:idx:string:func_count", ids)
    pipe.hmget(f"{collection}:idx:string:file_count", ids)
    funcs, files = pipe.execute()
    return {i: (int(f or 0), int(x or 0)) for i, f, x in zip(ids, funcs, files)}


def refs(r, collection, kind, algo, cid, sid, entity, scope, members=None):
    """Sorted ids referencing string `sid`: `functions` -> `{coll}:func:{md5}:{addr}`,
    `files` -> `{coll}:file:{md5}`. scope `all` = the collection; `cluster` = the
    cluster's members (`members` from `members_of`; function clusters intersect
    server side). Needs no aggregate, so no size cap."""
    fkey = f"{collection}:idx:string:value:{sid}"
    if entity == "functions":
        if scope == "all":
            ids = {_txt(x) for x in r.smembers(fkey)}
        elif kind == "func":
            key = f"{collection}:cluster:{algo}:{cid}:members"
            ids = {_txt(x) for x in r.sinter(fkey, key)}
        else:
            want = set(members)
            ids = {x for x in map(_txt, r.smembers(fkey)) if _split_fid(x)[1] in want}
    else:
        key = f"{collection}:idx:string:file:{sid}"
        if scope == "all":
            ids = {_txt(x) for x in r.smembers(key)}
        elif kind == "file":
            want = set(members)
            ids = {
                x for x in map(_txt, r.smembers(key)) if x.rsplit(":", 1)[-1] in want
            }
        else:
            key = f"{collection}:cluster:{algo}:{cid}:members"
            ids = {
                f"{collection}:file:{_split_fid(_txt(x))[1]}"
                for x in r.sinter(fkey, key)
            }
    return sorted(ids)


def band_of(held, n):
    if held == 1 and n > 1:
        return "unique"
    return "common" if held == n else "partial"


def query(
    agg,
    q=None,
    kind=None,
    band=None,
    min_held=0,
    max_held=0,
    a=None,
    b=None,
    since=None,
    side=None,
    sort_by="held",
    sort_order="desc",
    offset=0,
    limit=100,
):
    """Filter, sort and page an aggregate.

    `kind` is a comma list of kinds or `notable` (any classified row); counts
    per kind and band are taken before the kind / band filter so the chips
    stay stable. `a` / `b` are member ids: each row gets `in` (a, b, both, none)
    and `side` (a / b / both) keeps one kind of row. `since` (ms) keeps strings first seen
    on or after it."""
    n, members = agg["n"], agg["members"]
    needle = (q or "").lower()
    idx = {m: i for i, m in enumerate(members)}
    ia, ib = idx.get(a), idx.get(b)

    def base(s):
        if needle:
            hay = s["value"].lower()
            if "*" in needle:
                if not fnmatch.fnmatchcase(hay, needle):
                    return False
            elif needle not in hay:
                return False
        held = len(s["holders"])
        if held < min_held or (max_held and held > max_held):
            return False
        return not since or (s["first"] or 0) >= since

    def mark(s):
        if ia is None and ib is None:
            return None
        has_a, has_b = ia in s["holders"], ib in s["holders"]
        return "both" if has_a and has_b else "a" if has_a else "b" if has_b else "none"

    rows = [s for s in agg["rows"] if base(s)]
    kinds, bands = {}, {}
    for s in rows:
        if s["kind"]:
            kinds[s["kind"]] = kinds.get(s["kind"], 0) + 1
        bd = band_of(len(s["holders"]), n)
        bands[bd] = bands.get(bd, 0) + 1
    want = None if not kind else set(kind.split(","))
    if want:
        rows = [
            s for s in rows if s["kind"] and ("notable" in want or s["kind"] in want)
        ]
    if band:
        rows = [s for s in rows if band_of(len(s["holders"]), n) == band]
    diff = a is not None and b is not None
    if diff:
        rows = [s for s in rows if mark(s) != "none" and side in (None, mark(s))]

    sorts = {
        "held": lambda s: len(s["holders"]),
        "length": lambda s: s["length"],
        "value": lambda s: s["value"].lower(),
        "kind": lambda s: RANK.get(s["kind"], len(KINDS) + 1),
        "first": lambda s: s["first"] or 0,
    }
    rows.sort(
        key=lambda s: (sorts.get(sort_by, sorts["held"])(s), s["value"]),
        reverse=sort_order == "desc",
    )
    notable, notable_total = _notable(rows, n)
    page = rows[offset : offset + limit] if limit else rows[offset:]
    out = []
    for s in page:
        d = {k: v for k, v in s.items() if k != "holders"}
        d |= {"held": len(s["holders"]), "of": n, "band": band_of(len(s["holders"]), n)}
        if diff:
            d["in"] = mark(s)
        out.append(d)
    return {
        "n": n,
        "total": len(rows),
        "offset": offset,
        "limit": limit,
        "strings": out,
        "kinds": kinds,
        "bands": bands,
        "notable": notable,
        "notable_total": notable_total,
    }


def _notable(rows, n):
    """Most telling kind first, one per kind, then the rest; ties: most held."""
    hits = [s for s in rows if s["kind"]]
    hits.sort(
        key=lambda s: (RANK.get(s["kind"], len(KINDS)), -len(s["holders"]), s["value"])
    )
    seen = set()
    first = [s for s in hits if not (s["kind"] in seen or seen.add(s["kind"]))]
    rest = [s for s in hits if s not in first]
    top = [
        {
            "id": s["id"],
            "value": " ".join(s["value"].split())[:140],
            "kind": s["kind"],
            "held": len(s["holders"]),
            "of": n,
        }
        for s in (first + rest)[:NOTABLE]
    ]
    return top, len(hits)


def holders(agg, sid):
    """Member ids holding string `sid`."""
    for s in agg["rows"]:
        if s["id"] == sid:
            return [agg["members"][i] for i in s["holders"]]
    return []


if __name__ == "__main__":

    def rec(value, **kw):
        return {"id": value, "value": value, "length": len(value), **kw}

    rows = {}
    for i, vals in enumerate(
        [
            ["http://a.example/x", "hello world"],
            ["http://a.example/x", "114.114.114.114"],
            ["http://a.example/x"],
        ]
    ):
        for v in vals:
            _collect(rows, rec(v), i)
    for g in rows.values():
        g["kind"] = kind_of(rec(g["value"]))
        g["first"] = None
        g["holders"] = sorted(g["holders"])
    agg = {"n": 3, "members": ["m0", "m1", "m2"], "rows": list(rows.values())}
    out = query(agg)
    assert out["strings"][0]["value"] == "http://a.example/x"
    assert out["strings"][0]["band"] == "common" and out["bands"]["unique"] == 2
    assert out["kinds"] == {"url": 1, "ip": 1} and out["notable"][0]["kind"] == "url"
    assert query(agg, kind="ip")["total"] == 1
    assert query(agg, kind="notable")["total"] == 2
    assert query(agg, band="unique", kind="notable")["strings"][0]["kind"] == "ip"
    d = query(agg, a="m0", b="m1")
    assert {s["in"] for s in d["strings"]} == {"a", "b", "both"} and d["total"] == 3
    assert [s["value"] for s in query(agg, a="m0", b="m2")["strings"]] == [
        "http://a.example/x",
        "hello world",
    ]
    assert [s["value"] for s in query(agg, a="m0", b="m1", side="b")["strings"]] == [
        "114.114.114.114"
    ]
    assert holders(agg, "114.114.114.114") == ["m1"] and max_members() > 0

    class Fake:
        def __init__(self, data):
            self.data = data

        def pipeline(self, transaction=False):
            outer, calls = self, []

            class P:
                def __getattr__(self, name):
                    def call(key):
                        calls.append((name, key))

                    return call

                def execute(self):
                    return [outer.data.get(k) for _, k in calls]

            return P()

    meta = lambda d: json.dumps({"first_seen": d})
    table = lambda *vals, funcs=(): {
        f"a{i}": json.dumps(rec(v, id=v, addr=f"a{i}", funcs=list(funcs)))
        for i, v in enumerate(vals)
    }
    fake = Fake(
        {
            "c:file:m0:strings": table(
                "http://a.example/x", "only m0 here", funcs=["10", "20"]
            ),
            "c:file:m1:strings": table("http://a.example/x", funcs=["10"]),
            "c:file:m0:meta": meta(2000),
            "c:file:m1:meta": meta(1000),
            "c:func:m0:10:strings": {"a0"},
            "c:func:m1:20:strings": {"a0"},
        }
    )
    built = _build(fake, "c", "file", ["m0", "m1"])
    by = {g["value"]: g for g in built["rows"]}
    assert by["http://a.example/x"]["holders"] == [0, 1]
    assert by["http://a.example/x"]["first"] == normalize_timestamp([1000], min)
    assert (by["http://a.example/x"]["funcs"], by["http://a.example/x"]["files"]) == (
        3,
        2,
    )
    assert "fset" not in by["only m0 here"]
    assert by["only m0 here"]["holders"] == [0] and by["only m0 here"]["kind"] is None
    fn = _build(fake, "c", "func", ["c:func:m0:10", "c:func:m1:20"])
    assert [g["holders"] for g in fn["rows"]] == [[0, 1]] and fn["n"] == 2
    assert (fn["rows"][0]["funcs"], fn["rows"][0]["files"]) == (2, 2)
    print("ok")
