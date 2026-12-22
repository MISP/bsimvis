# Plan: show, search and filter the archive folder of a file

Branch `worktree-archive-path-ui`, from `dev` (b194597c). Status: built. Line numbers are those of that commit.

Built differently from the text below:

- The indexed field is `archive_paths`, a list of every path of the file, not the scalar `path_in_parent`. The open point is settled: a file in two folders is found under both, and its row shows the first with `+1`.
- No list payload carries the path. `GET /api/file/locations` returns it and `renderFileName` looks it up itself, in batches.
- A folder link sends `dir` only: `root_md5` would hide a file shared by two archives.
- The job is `BACKFILL_ARCHIVE_PATHS`, the command `bsimvis metadata backfill-archive-paths`, the sort `sort_by=path`.

## Goal

A file that came out of an archive shows its folder wherever its name is listed. The folder can be searched, filtered and grouped on. The reference question: are the members of a cluster from the same folder?

Reference case, `RansomLookSamples`, code cluster `dd23f63b88b9`: 4 members in 4 different folders of `RansomSample-main.zip` (`tengu`, `lockbit5`, `dragonforce`, `kittykatkrew`). The Members tab shows only four sha256 names, so this is invisible today.

## What exists today

- The full path is already stored: `path_in_parent` on the file document, and on the edges `{coll}:lineage:parents|children:{md5}`. All 73 extracted files of the reference collection have it, so the display needs no backfill there.
- `GET /api/file/search` and the lineage route already return it. The Files tree (`file_tree.js`), the lineage rows and the container diff table already draw it.
- It is not in `INDEX_CONFIG`, so no route can filter on it.
- Every other list drops it: cluster `direct_members`, function search, similarity search, binary similarity search, N-way columns, strings.

Three ingest gaps in `routes/file.py`:

- `_ingest_raw_binary` (line 827) sets `path_in_parent = file_name` after a CSV row may have renamed the file. The folder is then lost on the document, but kept on the edge. The `path_in_parent` request parameter of an out-of-band upload is lost the same way.
- `_ingest_container` (line 920) never sets it, so an archive inside an archive has no path on its document.
- A file already in the collection is refused as a duplicate. Its new edge is recorded, but the document keeps the first path only.

## Design

**One indexed field, two parameters.** Add `"path_in_parent": ["file"]` to `INDEX_CONFIG["file"]` and `"path_in_parent": ["/"]` to `HIERARCHY_SEPARATORS`. `_index_tag` then creates one bucket per file path and one per folder above it, with no new index code. Delete and pool merge follow the config.

| Parameter | `q` term | Meaning | Match |
|:--- |:--- |:--- |:--- |
| `dir=RansomSample-main/lockbit5` | `dir:` | everything under this folder | exact, one bucket |
| `path=lockbit5` | `path:` | the path contains this text, `*` allowed | substring |

Both read the same field. The field stays out of `SUBSTRING_FIELDS` and `EXACT_FIELDS`, so the `default_kind` argument of `resolve_targets` picks the mode. A bare `q` word does not search paths: a root folder name would match the whole archive.

**A folder is (container, directory).** Two archives can both hold `bin/`. Grouping and "same folder" compare `parent_md5` plus the directory, never the directory text alone. A folder link sends `dir` and `root_md5`.

**No copy on functions or pairs.** Function and pair rows get the path at read time from the file documents of the page (few distinct files per page). Function search joins from the file level, as `_paths_for_source` already allows. Pair search resolves through the file index, as `bin_cluster_uuid` does today. No function or similarity reindex.

**One renderer.** `EntityRenderer.renderFileName` takes `options.path` and draws the last folder, dim, before the name: `lockbit5/ 9dc03bf8...`. The tooltip holds `archive › full path`. A click on the folder opens the Files list filtered on it. The folder keeps its width and the name is the part that gets cut, because names are often hashes. Without a path the output is the same as today. The split helper `_split` of `file_tree.js` moves to `utils.js` and is shared.

## Steps

### 1. Display, no index change

- `routes/bin_cluster.py`: add `path_in_parent`, `parent_md5`, `parent_file_name` to `direct_members` (line 938) and to the member files payload (line 1439).
- `entity_renderer.js`, `utils.js`, `components.css`, `doc/ui/components.html`: the folder part of `renderFileName`.
- `cluster_detail_view.js`: pass the path in `memberRows`, and keep it in the mapping of `renderFlatMembers`, which drops it today.
- Members tab: add **Folder** to the Group by switch (Cluster | Folder | None), file clusters only. Group rows are folders with their file count, over the same request as None. The count reads `4 files · 4 folders`. Over 1000 members it says the folders cover the first 1000.

This step alone answers the reference question.

### 2. Index, filters, backfill

- `index_config.py`: the two entries above.
- `routes/file.py`: fix the three gaps. Keep the path before the CSV rename, honour the request parameter, set it on containers, and index the extra path of a duplicate on the existing document's buckets (see Open point).
- `search_file.py`: `dir` and `path` in `filters_from_args` and `query_files_advanced`. The cluster-grouped file search uses the same filters.
- `search_file.py`, `_sort_by_tag_index`: allow `sort_by=path_in_parent`, and skip buckets that are a folder of another bucket. Without the skip, the root folder bucket returns every file first, in random order.
- `query_syntax.py`: `dir` and `path` in `Q_ALIASES`, for files and functions.
- `search_function.py`, `search_similarity.py`: the same two parameters, joined from the file level.
- `search_bin_sim.py`: the same two parameters. A pair matches when either file does; `same_dir=true` keeps pairs from one folder, `same_dir=false` pairs across folders.
- `BACKFILL_ARCHIVE_PATH` and `bsimvis metadata backfill-path`, copied from the sha256 backfill: take the path from the document, else from the best parent edge, then store and index it. Chunked. Pools need an index merge afterwards.
- `swagger.py`: document the parameters.

### 3. The other lists

- Files view: a Path input in the File column's filter cell, with autocomplete on `path_in_parent` (it suggests folders as well as files), and its chip in the filter box. The flat list also shows the folder at depth 0.
- Add the path to the payload and pass it to the renderer: function search, function similarity, binary similarity list and pair header, N-way columns and lineage nodes, collection overview, cluster overview, strings, YARA workbench, function and diff pages. One small server helper adds it to rows that hold a collection and a `file_md5`.
- N-way column heads are narrow: folder in the tooltip and column card, not in the head.
- `nway_compare_draft.js` line 15: allow `dir` and `path`, so an N-way set can be built from a folder.
- `llm_tools.py`: return the path from `get_file_info` and function search.
- `AGENTS.md` and `doc/kvrocks_database_structure.md`: the field, the two parameters, the renderer option.

## Checks

- `scripts/test_api_endpoints.py`, next to `test_lineage`: upload a zip holding `a/x`, `a/b/y` and `c/z`. `dir=a` gives 2 files, `dir=a/b` gives 1, `path=b/` gives 1, `dir=b` gives 0. Same through `q=dir:a`. Function search with `dir=a/b` returns only functions of `y`. Sort by path is ordered. Deleting a file empties its folder buckets.
- A nested zip and a CSV-renamed member both keep their folder.
- Backfill: remove the field from one document, run it, and the filter finds the file again.
- UI: `node --check`, `test_xss_escaping.js` (an archive path is attacker-controlled text) and `test_ui_components.js`, then the reference cluster in a browser through `wt-attach.sh`.

## Cost and risk

- Storage: one bucket per extracted file and one per folder, close to what `sha256` costs. Nothing on functions or similarities.
- `dir` is one lookup. `path` scans the path registry, like a file name filter.
- Tar members can start with `./`. Strip it when the path is written, or a `.` folder appears.
- Paths are matched in lower case, like every other field. The display keeps the original case.

## Open point

One file can sit in two folders, for example a payload shared by two groups. Proposed: the filter finds it under both folders, and the row shows the first one with a `+1` whose tooltip lists the others. The edges already hold every path, but `lineage_service._edges` keeps one per container, so this needs a second reader, and `delete_file` must also clear the extra buckets. The alternative is to keep only the first path, which is simpler but hides exactly the shared samples.

## Not included

- Folder statistics stored on clusters. The Folder grouping computes them on read.
- A merged path across nested archives. The path is relative to the direct container, whose name is in the tooltip.
