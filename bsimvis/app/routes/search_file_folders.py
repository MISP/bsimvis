"""File search grouped by archive folder, with the clusters each folder's files are in.

The folders are the `archive_paths` buckets the `dir` filter uses (one per file path
and one per folder above it), so equal paths of two archives are one folder here too.
A file found in two folders counts in both. Clusters are those of the file search
(`cluster_display`): the deepest kept cluster that holds the file.

The cost is the filter pass, one read of the path registry and one SMEMBERS per folder
of the level shown.
"""

import json
import logging
from collections import Counter, defaultdict

from flask import request

from bsimvis.app.routes.bin_cluster import bin_cluster_algo
from bsimvis.app.routes.search_file import filters_from_args, query_files_advanced
from bsimvis.app.routes.search_file_clusters import _page_of
from bsimvis.app.services.cluster_display import _load, display_assignment
from bsimvis.app.services.cluster_utils import get_cluster_metas, name_fields
from bsimvis.app.services.lineage_service import container_md5s
from bsimvis.app.services.redis_client import get_queue_redis, get_redis

DEFAULT_FOLDERS = 50
DEFAULT_FILES = 50
SHARED_MAX = 5  # folders named in "shares code with"
_META_FIELDS = ("cluster_id", "cluster_uuid", "cluster_name", "cohesion_score")


def _s(v):
    return v.decode() if isinstance(v, bytes) else str(v)


def folder_tree(paths):
    """Registry paths (files and folders, lower case) -> (child folders, own file paths),
    both keyed by the folder path, '' being the top."""
    split = lambda p: p.rpartition("/")[0]
    dirs = {split(p) for p in paths if "/" in p}
    kids, own = defaultdict(list), defaultdict(list)
    for p in sorted(paths):
        (kids if p in dirs else own)[split(p)].append(p)
    return kids, own


def base_of(kids, own):
    """The first level worth listing: past wrapper folders that are alone."""
    base = ""
    while len(kids.get(base, ())) == 1 and not (base and own.get(base)):
        child = kids[base][0]
        if not kids.get(child):
            break
        base = child
    return base


def folder_rows(members, where):
    """{folder: file ids} and {file: cluster} -> one row per folder."""
    counts = {d: Counter(where.get(f) for f in fs) for d, fs in members.items()}
    holders = defaultdict(set)
    for d, c in counts.items():
        for cid in c:
            if cid is not None:
                holders[cid].add(d)
    rows = []
    for d, c in counts.items():
        shared = Counter(o for cid in c if cid is not None for o in holders[cid] - {d})
        rows.append(
            {
                "dir": d,
                "n": len(members[d]),
                "unclustered": c.pop(None, 0),
                "clusters": [
                    {"cid": k, "n": n}
                    for k, n in sorted(c.items(), key=lambda x: (-x[1], x[0]))
                ],
                "shared_total": len(shared),
                "shared": [
                    {"dir": o, "clusters": n}
                    for o, n in sorted(shared.items(), key=lambda x: (-x[1], x[0]))
                ][:SHARED_MAX],
            }
        )
    return rows


def _real_case(r, rows, members):
    """The registry is lower case: read each shown folder's spelling off one of its files."""
    want = {}
    for row in rows:
        want.setdefault(row["dir"], next(iter(members[row["dir"]]), None))
        for s in row["shared"]:
            want.setdefault(s["dir"], next(iter(members[s["dir"]]), None))
    dirs = [d for d, f in want.items() if f]
    pipe = r.pipeline(transaction=False)
    for d in dirs:
        pipe.get(f"{want[d]}:meta")
    names = {}
    for d, raw in zip(dirs, pipe.execute()):
        for p in (json.loads(raw) if raw else {}).get("archive_paths") or []:
            if p.lower().startswith(d + "/"):
                names[d] = p[: len(d)]
                break
    for row in rows:
        row["dir"], row["key"] = names.get(row["dir"], row["dir"]), row["dir"]
        for s in row["shared"]:
            s["dir"] = names.get(s["dir"], s["dir"])


def search_files_by_folder():
    try:
        col = request.args.get("collection")
        if not col:
            return {"error": "No collection specified"}, 400
        if request.args.get("pool"):
            return {"error": "Folder grouping is not available for pools yet"}, 400

        r = get_redis()
        axis = request.args.get("axis", "overall").strip().lower()
        algo = bin_cluster_algo(col, request.args.get("algo"), axis, "file")
        offset = int(request.args.get("offset", 0))
        under = request.args.get("under", "").strip("/").lower()
        loose = request.args.get("loose")

        cand = {_s(i) for i in query_files_advanced(r, col, filters_from_args())}
        prefix = f"{col}:idx:file:archive_paths:"
        paths = {
            _s(k)[len(prefix) :] for k in r.smembers(f"{col}:reg:file:archive_paths")
        }
        kids, own = folder_tree(paths)

        def files_in(keys):
            """{path: matching file ids} of path buckets."""
            pipe = r.pipeline(transaction=False)
            for p in keys:
                pipe.smembers(prefix + p)
            return {
                p: {_s(m) for m in ms} & cand for p, ms in zip(keys, pipe.execute())
            }

        def files_page(ids):
            limit = int(request.args.get("limit", DEFAULT_FILES))
            files, cmap = _page_of(ids, r, col, None, offset, limit)
            return {"files_total": len(ids), "files": files, "bin_cluster_map": cmap}

        # An archive's own document is no file here: its content is the folders.
        cand -= {f"{col}:file:{m}" for m in container_md5s(col, r)}
        out = {"collection": col, "algo": algo}
        if loose or not under:
            rest = cand - set().union(*files_in(kids.get("", [])).values())
            if loose:
                return {**out, **files_page(rest)}

        base = under or base_of(kids, own)
        members = {}
        if not request.args.get("own"):
            members = {d: fs for d, fs in files_in(kids.get(base, [])).items() if fs}
        direct = set().union(*files_in(own.get(base, [])).values()) if base else set()

        tree, tag = _load(r, col, algo, get_queue_redis())
        held = set().union(*members.values())
        where = display_assignment(r, col, algo, tree, tag, only=held) if tree else {}
        rows = folder_rows(members, where)
        by = request.args.get("folder_sort", "size")
        rows.sort(
            key={
                "name": lambda x: x["dir"],
                "shared": lambda x: (-x["shared_total"], -x["n"], x["dir"]),
            }.get(by, lambda x: (-x["n"], x["dir"]))
        )
        out.update(base=base, total=len(rows))
        if under:
            out.update(files_page(direct))
        else:
            limit = int(request.args.get("limit", DEFAULT_FOLDERS))
            rows = rows[offset : offset + limit]
            out.update(loose_total=len(rest), own_total=len(direct))
        for row in rows:
            row["folders"] = len(kids.get(row["dir"], ()))
        _real_case(r, rows, members)

        cids = sorted({c["cid"] for row in rows for c in row["clusters"]})
        metas = get_cluster_metas(r, col, algo, cids, "bin_cluster")
        out["clusters_map"] = {
            c: {
                **{k: metas.get(c, {}).get(k) for k in _META_FIELDS},
                "member_count": tree[c]["n"],
                "axis": axis,
                **name_fields(metas.get(c)),
            }
            for c in cids
        }
        out["items"] = rows
        return out
    except Exception as e:
        logging.error(f"Error in search_files_by_folder: {e}", exc_info=True)
        return {"error": str(e)}, 500


def _demo():
    paths = {"s", "s/a", "s/a/1", "s/a/sub", "s/a/sub/2", "s/b", "s/b/3"}
    kids, own = folder_tree(paths)
    assert (
        kids[""] == ["s"] and kids["s"] == ["s/a", "s/b"] and kids["s/a"] == ["s/a/sub"]
    )
    assert own["s/a"] == ["s/a/1"] and base_of(kids, own) == "s"
    # one folder without subfolders is listed, not walked into; a file on top is loose
    assert base_of(*folder_tree({"m", "m/1", "m/2"})) == ""
    assert folder_tree({"x"})[1][""] == ["x"] and base_of(*folder_tree(set())) == ""
    rows = {
        x["dir"]: x
        for x in folder_rows({"a": {1, 2, 3}, "b": {4}}, {1: "C", 2: "C", 4: "C"})
    }
    assert (
        rows["a"]["clusters"] == [{"cid": "C", "n": 2}]
        and rows["a"]["unclustered"] == 1
    )
    assert rows["a"]["shared"] == [{"dir": "b", "clusters": 1}] and rows["b"]["n"] == 1
    print("search_file_folders demo OK")


if __name__ == "__main__":
    _demo()
