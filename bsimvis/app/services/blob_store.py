"""Compact per-function blobs (collection param `compact_storage`).

Every field dropped here is an exact duplicate or is rebuilt exactly from data that stays:

- S1 `feature:{h}:meta` HASH is not written: an occurrence is the last `vec:meta` item
  with that hash plus `function_id` (`occurrences`).
- S2 `pcode_block` is stored once per distinct block in the function's `blocks` table;
  an item holds the table index.
- S4 `:source` loses the five token maps; they are rebuilt from `c_tokens` (`src_full`).
- S5 `vec:meta` items lose `line_idx` / `seq_to_token_idx` / `addr_to_token_idx`; they are
  read back from the source maps by the item's `addr` / `seq` (`vec_unpack(raw, src)`).
- S6 `vec:raw` is not written: it is the item hashes.

Readers call `src_full` / `vec_unpack` on whatever they read; both pass legacy
(already full) blobs through unchanged, so one collection may hold both layouts.
"""

import json

SRC_MAPS = (
    "addr_to_line",
    "addr_to_token",
    "seq_to_token",
    "line_to_token",
    "line_to_addr",
)
IDX_FIELDS = ("line_idx", "seq_to_token_idx", "addr_to_token_idx")


def _text(raw):
    return raw.decode() if isinstance(raw, (bytes, bytearray)) else raw


def is_packed(raw):
    """True for a compact `vec:meta` doc (a JSON object; the legacy blob is a list)."""
    return bool(raw) and _text(raw[:1]) == "{"


def derive_maps(tokens):
    a2l, a2t, s2t, l2t, l2a = {}, {}, {}, {}, {}
    for k, t in enumerate(tokens):
        if (
            t.get("type") is None
            and t.get("addr") is None
            and t.get("seq") is None
            and not t["t"].strip()
        ):
            continue  # indent token: never in a map
        if t.get("seq"):
            s2t.setdefault(t["seq"], []).append(k)
        line = t["line"]
        l2t.setdefault(str(line), []).append(k)
        a = t.get("addr")
        if a:
            a2l.setdefault(a, set()).add(line)
            a2t.setdefault(a, []).append(k)
            la = l2a.setdefault(str(line), [])
            if a not in la:
                la.append(a)
    return {
        "addr_to_line": {a: sorted(v) for a, v in a2l.items()},
        "addr_to_token": a2t,
        "seq_to_token": s2t,
        "line_to_token": l2t,
        "line_to_addr": l2a,
    }


def src_compact(src):
    return {k: v for k, v in src.items() if k not in SRC_MAPS}


def src_full(src):
    """The source with its five token maps; a source that already has them is returned as is."""
    if not isinstance(src, dict) or "addr_to_line" in src or "c_tokens" not in src:
        return src
    return {**src, **derive_maps(src["c_tokens"])}


def vec_pack(items):
    """vec:meta items -> compact doc. Items are not modified."""
    blocks, seen, out = [], {}, []
    for it in items:
        it = {k: v for k, v in it.items() if k not in IDX_FIELDS}
        pb = it.get("pcode_block")
        if isinstance(pb, dict) and pb:
            key = json.dumps(pb)  # order-sensitive: the table keeps the first copy
            if key not in seen:
                seen[key] = len(blocks)
                blocks.append(pb)
            it["pcode_block"] = seen[key]
        out.append(it)
    return {"v": 2, "items": out, "blocks": blocks}


def vec_unpack(raw, src=None):
    """vec:meta (JSON text, or already parsed) -> the full item list.

    A compact doc needs the full `src` (`src_full`) to give its items the index fields back;
    without `src` they stay absent, so a reader that uses them must pass it.
    """
    doc = json.loads(_text(raw)) if isinstance(raw, (str, bytes, bytearray)) else raw
    if isinstance(doc, list) and len(doc) == 1 and isinstance(doc[0], list):
        doc = doc[0]
    if not isinstance(doc, dict):
        return doc
    blocks = doc.get("blocks", [])
    maps = src_full(src) if src else None
    out = []
    for it in doc["items"]:
        pb = it.get("pcode_block")
        full = {}
        for k, v in it.items():
            if k == "addr" and maps:
                a, s = v, it.get("seq")
                full["line_idx"] = list(maps["addr_to_line"].get(a, [])) if a else []
                full["seq_to_token_idx"] = (
                    list(maps["seq_to_token"].get(s, [])) if s else []
                )
                full["addr_to_token_idx"] = (
                    list(maps["addr_to_token"].get(a, [])) if a else []
                )
            full[k] = blocks[v] if k == "pcode_block" and isinstance(v, int) else v
        if "addr" not in it and maps:
            full.update(line_idx=[], seq_to_token_idx=[], addr_to_token_idx=[])
        out.append(full)
    return out


def vec_hashes(items):
    return [it.get("hash") for it in items]


def occurrence(items, h, fid):
    """The `feature:{h}:meta` value of one function: its last item with that hash."""
    hit = None
    for it in items:
        if it.get("hash") == h:
            hit = it
    return None if hit is None else {**hit, "function_id": fid}


def occurrences(r, h, fids, index=True):
    """{fid: occurrence} for the functions holding feature `h` (one pipelined read)."""
    pipe = r.pipeline(transaction=False)
    for fid in fids:
        pipe.get(f"{fid}:vec:meta")
        if index:
            pipe.get(f"{fid}:source")
    res = pipe.execute()
    step = 2 if index else 1
    out = {}
    for i, fid in enumerate(fids):
        raw = res[i * step]
        if not raw:
            continue
        src = json.loads(res[i * step + 1]) if index and res[i * step + 1] else None
        occ = occurrence(vec_unpack(raw, src), h, fid)
        if occ is not None:
            out[fid] = occ
    return out


def demo():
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
            "t": "  ",
            "type": None,
            "line": 1,
            "addr": None,
            "pcode_time": None,
            "seq": None,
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
    src = {"c_lines": ["int", "  x;"], "c_tokens": toks, **derive_maps(toks)}
    assert src_full(src_compact(src)) == src and src_full(src) is src
    blk = {"(ram, 0x10, 1, 0)": "a COPY b"}
    items = []
    for h, a, s in (
        ("h1", "10", "(ram, 0x10, 1, 0)"),
        ("h2", "14", None),
        ("h1", "10", None),
        ("h3", None, None),
    ):
        items.append(
            {
                "hash": h,
                "line_idx": list(src["addr_to_line"].get(a, [])) if a else [],
                "seq_to_token_idx": src["seq_to_token"].get(s, []) if s else [],
                "addr_to_token_idx": src["addr_to_token"].get(a, []) if a else [],
                "addr": a,
                "seq": s,
                "pcode_block": dict(blk) if a else [],
            }
        )
    doc = vec_pack(items)
    assert len(doc["blocks"]) == 1 and all("line_idx" not in i for i in doc["items"])
    assert vec_unpack(json.dumps(doc), src_compact(src)) == items
    assert vec_unpack(json.dumps(items)) == items  # legacy blob passes through
    assert vec_hashes(items) == ["h1", "h2", "h1", "h3"]
    assert occurrence(items, "h1", "f")["seq"] is None  # the last item with the hash
    assert occurrence(items, "zz", "f") is None
    print("blob_store ok")


if __name__ == "__main__":
    demo()
