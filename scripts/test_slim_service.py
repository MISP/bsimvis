"""SLIM_COLLECTION: a legacy collection converts in place, reads back identical,
a second run is a no-op, a function that does not round-trip is left alone, a dry run
writes nothing (fake Redis, no server)."""

import json

from bsimvis.app.services import blob_store, slim_service


class Pipe:
    def __init__(self, r):
        self.r, self.ops = r, []

    def __getattr__(self, name):
        def call(*a, **k):
            self.ops.append((name, a, k))
            return self

        return call

    def execute(self):
        out = [getattr(self.r, n)(*a, **k) for n, a, k in self.ops]
        self.ops = []
        return out


class Redis:
    def __init__(self):
        self.kv, self.sets = {}, {}

    def pipeline(self, transaction=False):
        return Pipe(self)

    def get(self, k):
        return self.kv.get(k)

    def set(self, k, v):
        self.kv[k] = v

    def delete(self, *ks):
        for k in ks:
            self.kv.pop(k, None)

    def exists(self, k):
        return int(k in self.kv)

    def hset(self, k, f, v):
        self.kv[(k, f)] = v

    def sscan(self, key, cursor=0, count=10):
        items = sorted(self.sets.get(key, ()))
        nxt = int(cursor) + count
        return (nxt if nxt < len(items) else 0), items[int(cursor) : nxt]


def make_function(r, coll, name, tweak=False):
    toks = [
        {
            "t": "int",
            "type": "type",
            "line": 0,
            "addr": "10",
            "pcode_time": 1,
            "seq": "(ram, 0x10, 1, 0)",
        },
        {
            "t": "x",
            "type": "var",
            "line": 1,
            "addr": "10",
            "pcode_time": 1,
            "seq": "(ram, 0x10, 1, 0)",
        },
        {
            "t": ";",
            "type": "syntax",
            "line": 1,
            "addr": "14",
            "pcode_time": 2,
            "seq": None,
        },
    ]
    m = blob_store.derive_maps(toks)
    src = {"c_lines": ["int", "x;"], "c_tokens": toks, **m}
    if tweak:  # a map the tokens do not give back: must not be converted
        src["line_to_addr"] = {"0": ["zz"]}
    block = {"op": "COPY", "args": ["a"]}
    items = []
    for h, a, s in (("h1", "10", "(ram, 0x10, 1, 0)"), ("h2", "14", None)):
        items.append(
            {
                "hash": h,
                "addr": a,
                "seq": s,
                "pcode_block": block,
                "line_idx": sorted(m["addr_to_line"].get(a, [])),
                "seq_to_token_idx": m["seq_to_token"].get(s, []) if s else [],
                "addr_to_token_idx": m["addr_to_token"].get(a, []),
            }
        )
    fid = f"{coll}:function:{name}:10"
    r.set(f"{fid}:source", json.dumps(src))
    r.set(f"{fid}:vec:meta", json.dumps(items))
    r.set(f"{fid}:vec:raw", json.dumps(["h1", "h2"]))
    r.sets.setdefault(f"{coll}:all_functions", set()).add(fid)
    r.set(f"{coll}:feature:h1:meta", "x")
    r.sets.setdefault(f"{coll}:all_features", set()).add(f"{coll}:feature:h1")
    return fid


def run(r, coll, dry):
    state = {"dry_run": dry}
    for _ in range(20):
        state, done = slim_service.slim_step(r, coll, state)
        if done:
            return state
    raise AssertionError("did not finish")


def test_roundtrip():
    slim_service.CHUNK.update(functions=1, features=1, bin_sim=1)  # force many chunks
    r = Redis()
    ok = make_function(r, "c", "a")
    bad = make_function(r, "c", "b", tweak=True)
    before = {k: r.get(k) for k in (f"{ok}:source", f"{ok}:vec:meta", f"{bad}:source")}

    dry = run(r, "c", True)
    assert dry["stats"]["converted"] == 1 and dry["stats"]["mismatch"] == 1, dry
    assert (
        r.get(f"{ok}:source") == before[f"{ok}:source"]
        and ("global:collection:c:meta", "compact_storage") not in r.kv
    )

    st = run(r, "c", False)["stats"]
    assert (
        st["converted"] == 1 and st["mismatch"] == 1 and st["vec_raw_deleted"] == 1
    ), st
    assert r.get(f"{ok}:vec:raw") is None and r.get(f"{bad}:vec:raw") is not None
    assert (
        r.get(f"{bad}:source") == before[f"{bad}:source"]
    ), "mismatch must stay untouched"
    assert r.get("c:feature:h1:meta") is None
    assert r.kv[("global:collection:c:meta", "compact_storage")] == "1"

    # reads back identical through the readers
    src0 = json.loads(before[f"{ok}:source"])
    src1 = blob_store.src_full(json.loads(r.get(f"{ok}:source")))
    assert slim_service._norm_src(src1) == slim_service._norm_src(src0)
    items0 = json.loads(before[f"{ok}:vec:meta"])
    items1 = blob_store.vec_unpack(r.get(f"{ok}:vec:meta"), src1)
    assert slim_service._norm_items(items1) == slim_service._norm_items(items0)
    assert len(r.get(f"{ok}:source")) < len(before[f"{ok}:source"])

    again = run(r, "c", False)["stats"]
    assert again.get("converted", 0) == 0 and again["already"] == 1, again  # idempotent


if __name__ == "__main__":
    test_roundtrip()
    print("slim_service self-check: OK")
