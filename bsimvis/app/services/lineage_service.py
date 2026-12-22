"""Containment lineage -- which file came out of which container.

Issue MISP/bsimvis#32 section 3. The relation lives in edge sets rather than in
fields on the file document, because the same child turns up in more than one
container (one `classes.dex`, two APKs) and a scalar field cannot hold that
without teaching the flat index layer about nested records. The edge also
carries the child's path inside its container, which the file name alone does
not give for every format.

The scalar fields stay exactly as they were -- `parent_md5` /
`parent_file_name` are what search, func/sim propagation and the bin_sim
denormalisation already read -- and `root_md5` joins them so "every function
under this upload" stays a single existing query rather than a graph walk.

Keys, per collection:

    {coll}:lineage:children:{md5}   SET   "{child_md5}|{path_in_parent}"
    {coll}:lineage:parents:{md5}    SET   "{parent_md5}|{path_in_parent}"
    {coll}:lineage:containers       SET   md5 of every file that is a container
    {coll}:lineage:funcs:{md5}      HASH  descendant md5 -> its function count
"""

import json
import logging

from bsimvis.app.services.index_service import _index_tag, _unindex_tag, save_file
from bsimvis.app.services.redis_client import get_redis

# ponytail: unpacking stops at unpack_service.MAX_DEPTH, so a real walk is two
# hops. This bound only stops a hand-declared parent cycle from spinning.
MAX_WALK = 16


def _txt(v):
    return v.decode() if isinstance(v, bytes) else str(v)


def _key(coll, kind, md5):
    return f"{coll}:lineage:{kind}:{md5}"


# ---------------------------------------------------------------------------
# Edges
# ---------------------------------------------------------------------------


def record(coll, parent_md5, child_md5, path="", r=None):
    """Record one containment edge. Idempotent; a self-edge is dropped.

    Called even when the child itself failed to ingest as a duplicate: the file
    was already known, but *this* container holding it is new information.
    """
    if not parent_md5 or not child_md5 or parent_md5 == child_md5:
        return
    r = r or get_redis()
    pipe = r.pipeline(transaction=False)
    pipe.sadd(_key(coll, "children", parent_md5), f"{child_md5}|{path}")
    pipe.sadd(_key(coll, "parents", child_md5), f"{parent_md5}|{path}")
    pipe.execute()


def _path_rank(path):
    """How much a path says about where the file sat. Deeper and longer wins."""
    return (path.count("/"), len(path))


def _edges(key, r):
    """One edge per related file, however many spellings the set holds.

    The same containment is recorded from two places: the unpack route knows
    the full archive path (`lib/armeabi/libfoo.so`), the indexer only ever has
    the file name (`libfoo.so`). Both land in the set as separate members, so
    without this the same child is listed -- and counted -- twice. The most
    specific path wins; the rest are the same edge said less precisely.
    """
    best = {}
    for m in r.smembers(key):
        md5, _, path = _txt(m).partition("|")
        if not md5:
            continue
        if md5 not in best or _path_rank(path) > _path_rank(best[md5]):
            best[md5] = path
    return sorted(
        ({"md5": md5, "path": path} for md5, path in best.items()),
        key=lambda e: (e["path"], e["md5"]),
    )


def count_members(members):
    """Distinct related files in a raw children/parents set.

    For callers that pulled the set through a pipeline and only want its size:
    SCARD would count the duplicate spellings that _edges() collapses.
    """
    return len({_txt(m).partition("|")[0] for m in (members or ())})


def _clean(path):
    """Archive path as indexed and shown: no leading `./` (tar) or `/`."""
    while path.startswith(("./", "/")):
        path = path[2:] if path[0] == "." else path[1:]
    return path


def _paths_by_parent(members):
    """{parent md5: [paths]} of a raw parents set, best path first.

    Unlike _edges() this keeps every folder: one file can sit in several.
    ponytail: a path without a folder is dropped next to one with a folder (it
    is the indexer's short spelling), so a copy at the archive root is not told.
    """
    out = {}
    for m in members or ():
        md5, _, path = _txt(m).partition("|")
        if md5:
            out.setdefault(md5, set()).add(_clean(path))
    for md5, paths in out.items():
        full = [p for p in paths if "/" in p] or [p for p in paths if p]
        out[md5] = sorted(full)
    return out


def locations(files, r=None, _depth=0):
    """{(coll, md5): [{archive_md5, archive, path}]} for files out of an archive.

    What an unpacker made of a packed file is reported in the archive that held
    the packed file: its path keeps that folder.
    """
    r = r or get_redis()
    files = list(dict.fromkeys(files))
    pipe = r.pipeline(transaction=False)
    for coll, md5 in files:
        pipe.smembers(_key(coll, "parents", md5))
    found = {f: _paths_by_parent(raw) for f, raw in zip(files, pipe.execute()) if raw}
    held = {(c, p) for (c, _), by in found.items() for p in by}
    if not held:
        return {}

    boxes = {c: container_md5s(c, r) for c in {c for c, _ in held}}
    packed = [(c, p) for c, p in held if p not in boxes[c]]
    above = locations(packed, r, _depth + 1) if packed and _depth < 4 else {}

    pipe = r.pipeline(transaction=False)
    held = list(held)
    for c, p in held:
        pipe.get(f"{c}:file:{p}:meta")
    names = {}
    for k, raw in zip(held, pipe.execute()):
        try:
            names[k] = (json.loads(raw) if raw else {}).get("file_name") or k[1]
        except (ValueError, TypeError, AttributeError):
            names[k] = k[1]

    out = {}
    for (c, md5), by in found.items():
        rows = []
        for p, paths in sorted(by.items()):
            up = above.get((c, p))
            box = (
                {k: up[0][k] for k in ("archive_md5", "archive")}
                if up
                else {"archive_md5": p, "archive": names[(c, p)]}
            )
            rows += [{**box, "path": path} for path in paths]
        if rows:
            out[(c, md5)] = rows
    return out


def folders(files, r=None):
    """{(coll, md5): {(archive md5, folder)}}: two files share a folder when these meet."""
    return {
        f: {(x["archive_md5"], x["path"].rpartition("/")[0]) for x in rows}
        for f, rows in locations(files, r).items()
    }


def archive_paths(coll, md5, r=None):
    """Every path of `md5` in the archives holding it, for the `archive_paths` index."""
    r = r or get_redis()
    by = _paths_by_parent(r.smembers(_key(coll, "parents", md5)))
    return sorted({p for paths in by.values() for p in paths})


def sync_paths(coll, md5, r=None):
    """Store and index `archive_paths` on an existing file document. True if it changed."""
    r = r or get_redis()
    key = f"{coll}:file:{md5}:meta"
    raw = r.get(key)
    paths = archive_paths(coll, md5, r)
    if not raw or not paths:
        return False
    meta = json.loads(raw)
    old = meta.get("archive_paths") or []
    if old == paths:
        return False
    meta["archive_paths"] = paths
    doc_id = f"{coll}:file:{md5}"
    pipe = r.pipeline(transaction=False)
    pipe.set(key, json.dumps(meta))
    _unindex_tag(pipe, coll, "file", "archive_paths", old, doc_id, remaining=paths)
    _index_tag(pipe, coll, "file", "archive_paths", paths, doc_id)
    pipe.execute()
    return True


def children(coll, md5, r=None):
    """Files extracted directly out of `md5`."""
    r = r or get_redis()
    return _edges(_key(coll, "children", md5), r)


def parents(coll, md5, r=None):
    """Containers `md5` was extracted from, one entry per container."""
    r = r or get_redis()
    return _edges(_key(coll, "parents", md5), r)


def _walk(coll, md5, kind, r):
    """Breadth-first walk in one direction, nearest first, cycle-safe."""
    r = r or get_redis()
    seen, frontier, out = {md5}, [md5], []
    for _ in range(MAX_WALK):
        nxt = []
        for m in frontier:
            for edge in _edges(_key(coll, kind, m), r):
                if edge["md5"] in seen:
                    continue
                seen.add(edge["md5"])
                out.append(edge)
                nxt.append(edge["md5"])
        if not nxt:
            break
        frontier = nxt
    return out


def ancestors(coll, md5, r=None):
    """Every container above `md5`, nearest first."""
    return _walk(coll, md5, "parents", r or get_redis())


def descendants(coll, md5, r=None):
    """Everything extracted out of `md5`, at any depth, nearest first."""
    return _walk(coll, md5, "children", r or get_redis())


def forget(coll, md5, r=None):
    """Drop every edge touching `md5`. For file deletion and backfill resets."""
    r = r or get_redis()
    former_parents = parents(coll, md5, r)
    pipe = r.pipeline(transaction=False)

    # Every stored spelling has to go, not just the one _edges() picked, or the
    # losing member survives as an edge to a file that no longer exists.
    def drop_from(key):
        for m in r.smembers(key):
            if _txt(m).partition("|")[0] == md5:
                pipe.srem(key, _txt(m))

    for edge in children(coll, md5, r):
        drop_from(_key(coll, "parents", edge["md5"]))
    for edge in former_parents:
        drop_from(_key(coll, "children", edge["md5"]))
        pipe.hdel(_key(coll, "funcs", edge["md5"]), md5)
    pipe.delete(_key(coll, "children", md5))
    pipe.delete(_key(coll, "parents", md5))
    pipe.delete(_key(coll, "funcs", md5))
    pipe.srem(f"{coll}:lineage:containers", md5)
    pipe.execute()

    # The containers above it were just told to forget this file's functions;
    # their stated count is wrong until it is summed again.
    for edge in former_parents:
        if is_container(coll, edge["md5"], r):
            _restate_container_count(coll, edge["md5"], r)


# ---------------------------------------------------------------------------
# Containers
# ---------------------------------------------------------------------------


def mark_container(coll, md5, r=None):
    """Flag `md5` as a container: it holds code but is not code itself."""
    (r or get_redis()).sadd(f"{coll}:lineage:containers", md5)


def is_container(coll, md5, r=None):
    return bool((r or get_redis()).sismember(f"{coll}:lineage:containers", md5))


def container_md5s(coll, r=None):
    """Every container md5 in the collection, as a set of str."""
    return {_txt(m) for m in (r or get_redis()).smembers(f"{coll}:lineage:containers")}


# ---------------------------------------------------------------------------
# Rolled-up function counts
# ---------------------------------------------------------------------------


def subtree_function_count(coll, md5, r=None):
    r = r or get_redis()
    total = 0
    for v in r.hvals(_key(coll, "funcs", md5)):
        try:
            total += int(_txt(v))
        except ValueError:
            continue
    return total


def record_function_count(coll, md5, count, r=None):
    """Roll this file's function count up into every container above it.

    Stored per contributing descendant rather than incremented, so re-indexing
    the same file cannot double-count it. Only containers are restated: a
    packed executable is a real binary whose own `function_count` must keep
    meaning "functions in this file", or sorting and collection totals lie.
    """
    r = r or get_redis()
    for edge in ancestors(coll, md5, r):
        if not is_container(coll, edge["md5"], r):
            continue
        r.hset(_key(coll, "funcs", edge["md5"]), md5, int(count or 0))
        _restate_container_count(coll, edge["md5"], r)


def _restate_container_count(coll, md5, r):
    """Write the summed subtree count onto the container's own document.

    ponytail: read-sum-write, so two children of one container finishing at the
    same instant can leave the stated total one child behind. The per-child
    hash stays correct either way, so the next child to land -- or a backfill
    run -- restates it. Make this a Lua sum-and-set if that ever shows.
    """
    meta_key = f"{coll}:file:{md5}:meta"
    raw = r.get(meta_key)
    if not raw:
        # A declared parent we were never given the bytes of has no document;
        # the edges still stand, there is just nothing to restate.
        return
    try:
        meta = json.loads(raw)
    except (ValueError, TypeError):
        logging.warning(f"[-] lineage: unreadable meta for container {md5}")
        return
    meta["function_count"] = subtree_function_count(coll, md5, r)
    pipe = r.pipeline(transaction=False)
    pipe.set(meta_key, json.dumps(meta))
    save_file(pipe, coll, md5, meta)
    pipe.execute()


def demo():
    """Self-check against a live Kvrocks, in a throwaway collection."""
    coll = "lineage_demo"
    r = get_redis()
    apk, dex, so, nested = "a" * 32, "d" * 32, "s" * 32, "n" * 32

    for m in (apk, dex, so, nested):
        forget(coll, m, r)

    record(coll, apk, dex, "classes.dex", r)
    record(coll, apk, so, "lib/arm64-v8a/libfoo.so", r)
    record(coll, so, nested, "libfoo.so.unpacked", r)
    record(coll, apk, apk, "self", r)  # self-edge, must be ignored

    assert [e["md5"] for e in children(coll, apk, r)] == [dex, so], children(
        coll, apk, r
    )
    assert children(coll, apk, r)[0]["path"] == "classes.dex"
    assert [e["md5"] for e in parents(coll, nested, r)] == [so]
    assert {e["md5"] for e in descendants(coll, apk, r)} == {dex, so, nested}
    assert [e["md5"] for e in ancestors(coll, nested, r)] == [so, apk]

    # A second container holding the same child: multi-parent must survive.
    other = "b" * 32
    record(coll, other, dex, "classes.dex", r)
    assert {e["md5"] for e in parents(coll, dex, r)} == {apk, other}

    # The same edge recorded again under a less specific path is still one
    # edge, and it keeps the path that says the most.
    record(coll, apk, so, "libfoo.so", r)
    assert [e["md5"] for e in children(coll, apk, r)] == [dex, so], children(
        coll, apk, r
    )
    assert [e["path"] for e in children(coll, apk, r) if e["md5"] == so] == [
        "lib/arm64-v8a/libfoo.so"
    ]
    assert count_members(r.smembers(_key(coll, "children", apk))) == 2
    assert [e["md5"] for e in parents(coll, so, r)] == [apk]

    # Forgetting a twice-recorded child takes every spelling with it, or the
    # loser survives as an edge pointing at a file that is gone.
    twin = "t" * 32
    record(coll, apk, twin, "res/twin.so", r)
    record(coll, apk, twin, "twin.so", r)
    assert count_members(r.smembers(_key(coll, "children", apk))) == 3
    forget(coll, twin, r)
    assert not [
        m for m in r.smembers(_key(coll, "children", apk)) if _txt(m).startswith(twin)
    ]
    assert count_members(r.smembers(_key(coll, "children", apk))) == 2

    # One file in two folders of one archive, and what upx made of it: both
    # folders are kept, and the unpacked file sits in the archive too.
    mark_container(coll, apk, r)
    dup, unp = "e" * 32, "f" * 32
    forget(coll, dup, r)
    forget(coll, unp, r)
    record(coll, apk, dup, "./g1/evil", r)
    record(coll, apk, dup, "g2/evil", r)
    record(coll, apk, dup, "evil", r)
    record(coll, dup, unp, "g1/evil.unpacked", r)
    assert archive_paths(coll, dup, r) == ["g1/evil", "g2/evil"]
    fold = folders([(coll, dup), (coll, unp), (coll, apk)], r)
    assert fold[(coll, dup)] == {(apk, "g1"), (apk, "g2")}, fold
    assert fold[(coll, unp)] == {(apk, "g1")}, fold
    assert (coll, apk) not in fold
    forget(coll, unp, r)
    forget(coll, dup, r)

    # Counts roll up only into containers, and re-recording does not double.
    mark_container(coll, apk, r)
    record_function_count(coll, dex, 10, r)
    record_function_count(coll, nested, 5, r)
    record_function_count(coll, nested, 5, r)
    assert subtree_function_count(coll, apk, r) == 15, subtree_function_count(
        coll, apk, r
    )
    assert subtree_function_count(coll, so, r) == 0  # not a container, not restated

    for m in (apk, other, dex, so, nested):
        forget(coll, m, r)
    assert children(coll, apk, r) == []
    print("lineage_service demo OK")


if __name__ == "__main__":
    demo()
