# Lite instance and read tier: diagnosis and plan

Date: 2026-12-15. Measured on the local `dev` stack (Kvrocks :6667, Redis :6380, app :5001). Target: about 100 binaries a day, collections of thousands of files, many concurrent read-only users. Part 1 is a configurable lite mode for storage and jobs. Part 2 is a lightweight read tier.

## 0. Diagnosis

### 0.1 What the instance holds

| Measure | Value |
|:--- |:--- |
| Kvrocks on disk | 92 GB (lz4), 18.4M keys, ~501M ZSET members |
| Content | 416 collections, 13,948 files, 1.36M functions |
| Disk per function, all included | ~68 KB |
| Logical (uncompressed) per function, mirai7 | ~203 KB |

`scripts/storage_profile.py` gives the per-family split (prefix SCAN, sampled sizes, nothing identifying printed). mirai7, 174 files, 34.5k functions, 2.29M keys, ~7 GB logical:

| Key family | Keys | Logical | Share | Note |
|:--- |---:|---:|---:|:--- |
| `func:*:source` | 34.5k | 1.97 GB | 28% | 83% of each doc is `c_tokens`; five index maps derivable from it |
| `func:*:vec:meta` | 34.5k | 1.91 GB | 27% | per-occurrence feature context, `pcode_block` the biggest field |
| `feature:{h}:meta` | 172k | 1.54 GB | 22% | HASH func_id -> context: a strict subset of `vec:meta`, stored twice |
| `sim:{algo}:{a}::{b}` | 1.49M | 0.62 GB | 9% | ~418 B doc; ids repeated from the key |
| `bin_sim:{algo}:{a}::{b}` | 15,051 | 0.54 GB | 8% | every file pair (174*173/2); 99% of the doc is `diff` |
| `sim:involves:func/file` | 30k + 172 | 0.19 GB | 3% | SETs of sim ids |
| rest (vec:tf, raw, clusters, idx) | | <0.2 GB | | |

### 0.2 The quadratic parts

1. **bin_sim stores every file pair.** `bin_sim_service.py:1011` loops over all pairs, `:996` over batch x all. There is no candidate filter and no score gate before `pipe.set` (`:1261`). The doc carries the full diff (`matched` + `unique_to_a/b`, about (|A|+|B|) x 90 B). Sample of 400 mirai7 pairs: **44.5% have zero matched functions, 92.5% score < 0.1, 3.75% score >= 0.5.** more_mirai_yara (448 files) holds 97,683 of 100,128 possible pairs. Projection at 45 KB/pair: 1,000 files = 22 GB, 5,000 files = 560 GB logical.
2. **bin_sim build time is quadratic too.** Measured ~100 pairs / 55 s, one thread. 100 new files a day into an N-file collection = 100 x N pairs: N = 1,000 is ~15 h, N = 1,550 saturates a whole day. This is the first wall the 100-a-day target hits.
3. **The FunctionID bucket path is uncapped.** `similarity_service.py:1258` ("No size cap") gives every small function a 1.0 edge to every cross-binary member of `{coll}:funcid:{hash}`, so a stub cloned into N files makes N(N-1)/2 edges, outside `top_k`. mirai_unpacked_and_renamed3 (260 files, 7.1M function edges): 39k buckets, up to 1.92M pairwise edges; one bucket over 1,000 members alone is ~500k.
4. **Function edges per function grow with family size.** 43 per function in mirai7, 63 in mirai_unpacked_and_renamed3, 8.1M edges in more_mirai_yara. Each edge is written to ~9 structures (doc, `sim:score`, two `score_axis`, four `involves` SADDs, `min_features`, `is_cross_binary`, `idx:sim:*`).
5. **Second algo.** more_mirai_yara has jaccard and unweighted_cosine both built, which doubles every sim and bin_sim structure.

### 0.3 Jobs

| Stage | Measured | 100 files/day |
|:--- |:--- |:--- |
| `ghidra_analyze` | p50 41 s, p95 151 s | ~20 min on 4 workers: fine |
| `build_sim` | one job 2-2.5 fn/s; 8 crc32 shards with hiredis ~24 fn/s (2026-11-17); auto-sharded above 5000 unbuilt per batch | 20-50k functions: 2-7 h unsharded, ~30 min sharded |
| `build_bin_sim` | ~1.8 pairs/s, single-threaded | 100 x N pairs: see 0.2 item 2 |

### 0.4 Serving and reads

- `app.py:15` runs `app.run(debug=True)`: Werkzeug dev server, one process, reloader, interactive debugger. 4 parallel similarity searches take 3.2x one (0.39 s to 1.26 s); the earlier bench saw ~14 req/s flat from 1 to 16 clients. The debugger also runs arbitrary Python for anyone holding the PIN, and worktree stacks bind `0.0.0.0`.
- App RSS reached 11.5 GB after 23 h. All in-process caches are bounded by entry count, not bytes (N-way `_DOC_CACHE` 8, `_MATCH_CACHE` 4, facets 16, groups 8, `_DIFF_CACHE` 2 of "hundreds of MB"), `home._CACHE` and `cluster_utils._UUID_MAPS` are never evicted, nothing returns freed arenas.
- Slow or fat reads, measured one at a time:

| Endpoint | Collection | Time | Payload |
|:--- |:--- |---:|---:|
| `/api/cluster/list?limit=50` | more_mirai_yara | 11.1 s | 166 KB |
| `/api/similarity/search?limit=50` | more_mirai_yara | 4.7 s | 219 KB |
| `/api/index/home/insights` | instance | 3.2 s | 11 KB |
| `/api/index/home/stats` (uncached) | instance | 0.74 s | 17 KB |
| `/api/bin_cluster/list?limit=50` | more_mirai_yara | 0.15 s | **4.3 MB** |
| `/api/file/search?limit=50` | more_mirai_yara | 0.93 s | **1.1 MB** (22 KB/row) |
| `/api/bin_sim/search?limit=50` | more_mirai_yara | 0.46 s | **1.0 MB** (GETs the 45 KB doc per row) |

- Whole-collection loads per request: `bin_cluster/list` and `cluster/list` read every id, meta and the tree, then sort in Python; filtered `bin_sim/search` does `ZRANGE 0 -1` over all pairs (O(n_files^2)); `file/search` SMEMBERS `all_files` and sorts them; `/api/function/features` copies full token rows per feature, uncapped (it crashed the host at 8 parallel calls).
- Lua (`search_function.lua` with filters, `search_similarity.lua` on a cache miss) runs under Kvrocks' global EVAL lock, so concurrent searches serialise across all users.
- GET requests that write to Kvrocks: `cache:search:sim:*` (SETEX/EXPIRE), the lazy `cluster_display` hash, `uuid2cid` HSET. These block a read-only replica.
- Auth on: 2-3 Kvrocks round trips per request (`SMEMBERS global:collections`, user, HMGET per scope), uncached.
- Already there: `BSIMVIS_READONLY=1` (refuses non-GET except 5 POSTs), `[auth] anonymous` + `ANON_DENY`, gunicorn in `pyproject.toml` and the Dockerfile (`-w 1 --threads 16`, one worker because of the in-process caches). Gap: N-way facet titles and lane names start LLM threads from GET, outside `ANON_DENY`.

## Part 1. Lite instance

One switch, `[profile] mode = "lite"` in `bsimvis_config.toml`, sets the defaults below. Each knob stays individually overridable. The storage knobs are **locked per collection at first build** through `collection_config.resolve_and_lock`, the same way `min_features` is, so a collection never mixes layouts. Existing collections keep `full` unless migrated (L9).

Ranked by gain per line of code:

| # | Change | Where | Gain | Cost / risk |
|:--- |:--- |:--- |:--- |:--- |
| L1 | **Rejected 2026-12-15 (drops data or changes compression; lossless changes only).** **bin_sim on candidate pairs only, top-k per file.** Candidates must come from per-file discovery, not stored edges (measured: stored edges miss pairs that score up to 0.95, see "Precision of the cheaper options"). Keep the `bin_sim.max_partners` (default 50) best by shared edges, plus every pair above `bin_sim.keep_score`. | `bin_sim_service.py:990-1017` | pairs O(n^2) to O(n*k); ~92% of mirai7 pairs gone; 100 files/day = 5k pairs = ~45 min at any N | bin clustering sees a kNN graph (`hierarchical_snn` is kNN-based anyway: verify cluster agreement on mirai7 / more_mirai_yara); N-way already reads k-nearest pairs |
| L2 | **bin_sim doc = summary only.** Store score, coverage and cluster counts; build the diff on read. `get_bin_sim` already falls back to `cached_pair_from_stored_sims` (`routes/bin_sim.py:710`) and `_DIFF_CACHE`. Intermediate option: keep `matched`, drop `unique_to_*` (derivable). | `bin_sim_tags.py:986`, `bin_sim_service.py:1261` | 45 KB to <1 KB per pair; list endpoints shrink with it | diff page pays hydration once per pair view (cached) |
| L3 | **Rejected 2026-12-15 (drops data or changes compression; lossless changes only).** **Cap FunctionID buckets.** `similarity.funcid_max_bucket` (default 32): above it, edge each member to the bucket's first K members only (a star, not a clique). The bucket SET already is the clone group for any reader that wants all of it. | `similarity_service.py:1258` | removes the N^2 edges from stub buckets (up to 1.9M of 7.1M on mirai_unpacked_and_renamed3) | small-function matches that bin_sim counts by SINTER drop for the biggest buckets: compare file scores before/after |
| L4 | **Drop `feature:{h}:meta`.** Readers (`search_feature.py:94` uses only `res[0]`; `:551` occurrences page; `feature_service.py:561` HLEN) move to `feature:{h}:functions` (ZCARD / ZRANGE page) + GET `vec:meta` filtered by hash. | `feature_service.py:78,189` + 3 readers | -22% logical | occurrences page does N GETs per page instead of one HVALS |
| L5 | **Rejected 2026-12-15 (drops data or changes compression; lossless changes only).** **Kvrocks zstd.** `rocksdb.compression zstd` (bottommost at least), then a manual compaction off-hours. Config only. | `kvrocks.conf` | text families compress ~1.5-2x better than lz4; measure on a copy first | compaction CPU/IO once |
| L6 | **Slim the per-function blobs** (only if L5 is not enough). One codec helper (`blob_get` / `blob_set`) for `:source` and `:vec:meta`: drop the derivable index maps (`addr_to_line`, `addr_to_token`, `seq_to_token`, `line_to_token`, `line_to_addr`, and `line_idx` / `*_to_token_idx` in vec:meta), rebuild them on read, zlib the rest. | `processing_service.py:372,381` + readers listed in 0.1 | another ~2-4x on 55% of the data | every reader must go through the helper: grep all `:source` / `:vec:meta` GETs (function_service, feature_service, search_feature, yara_edit_service, nway_facets/indicator, file export) |
| L7 | **Drop `vec:raw`** (equals the hashes in vec:meta; only file export reads it). | `processing_service.py:386`, `routes/file.py:278` | small | none |
| L8 | **One algo, no score axes, `index_depth=minimal`** in lite. `similarity.score_axes = false` skips `score_axis:*` and `bin_sim:score_code/library`. Refuse a second `algo` build unless asked explicitly. | `similarity_axis_index.py:38`, `bin_sim_service.py:494`, `routes/similarity.py:144` | ~3-4 fewer writes per edge | UI score-axis filters hidden in lite |
| L9 | **Jobs.** `build_sim` sharding already exists (`worker._plan_build_shards`, 97079942: `similarity.build_shards` 8 jobs by `in_shard` crc32 above `similarity.shard_min_functions` 5000 unbuilt, batch builds inside a pipeline only). Lite: lower the threshold (~1000) so daily small batches shard too, and size shards to the free workers. `build_bin_sim` has no sharding: split its pair list by crc32(pair) % n into a group of shard jobs, then one finalize step (scoreboards, clustering) after the group. With L1 + L3 the per-batch work becomes linear. | `worker.py:459`, `bin_sim_service.py:990-1261`, `job_service.splice_group` | 100 files/day end to end < 2 h on 4 workers | parallelism = free workers, not shard count; partition by `crc32 % n`, never by list position |
| L10 | **Migration** for existing collections: a `SLIM_COLLECTION` job that applies L2/L4/L7 to stored data (prune bin_sim diff, delete `feature:*:meta`, `vec:raw`). L1/L3 apply on the next rebuild. | new job type in `JobType` | reclaims existing disk | destructive on derived data only; dry-run count first; user approval per collection |

### Lossless storage diet (implemented 2026-12-15, `storage.compact`)

Decision: only changes that drop nothing. Every row is a duplicate or is rebuilt exactly from data that stays. Implemented as the per-collection flag `compact_storage` (`collection_config.compact_storage_enabled`, locked at the first function write from `storage.compact`, default false; a collection that already holds indexed functions locks to false). The helper is `services/blob_store.py`; every reader rebuilds through it and passes legacy blobs unchanged, so the flag only changes what new writes store.

Sizes are stored bytes measured on the whole mirai7 copy (34,503 functions, 1.54 M feature entries, 15,051 `bin_sim` pairs). Percentages are of the mirai7 database, about 8.3 GB logical (storage profile, lite function edges already applied).

| # | Change | Rebuilt from | Verified | Saved on mirai7 | % of mirai7 DB |
|:--- |:--- |:--- |:--- |--:|--:|
| S1 | no `feature:{h}:meta` HASH | last `vec:meta` item with that hash + `function_id` (`blob_store.occurrences`) | 40 feature-detail pages, 2 feature searches, enrich stats identical on rapperbot A/B | 1,540 MB | 18.6% |
| S2 | `pcode_block` stored once per distinct block per function (`vec:meta` becomes `{v, items, blocks}`) | the function's block table | 34,862 function blobs round-trip exactly | 888 MB | 10.7% |
| S3 | `bin_sim` doc without `unique_to_a/b` (marker `unique_derived`) | `sorted(file functions - matched)`, weight `bsim_features_count`, 1.0 when not above 0 (`bin_sim_service.fill_unique`) | 1,176 / 1,176 rapperbot pairs and 150 / 150 mirai7 pairs: rows, order and weights identical | 434 MB | 5.2% |
| S4 | `:source` without the five token maps | `c_tokens` (`blob_store.src_full`) | all functions identical | 281 MB | 3.4% |
| S5 | `vec:meta` items without `line_idx`, `seq_to_token_idx`, `addr_to_token_idx` | the source maps by the item's `addr` / `seq` | all functions identical | 243 MB | 2.9% |
| S6 | no `vec:raw` | item hashes | all functions identical | 30 MB | 0.4% |
| S7 | not done: `bin_sim:score_code` ZSET | | | 2 MB | 0.02% |
| | **S1-S6** | | | **3,416 MB** | **41.2%** |

S7 is skipped on purpose. The ZSET equals `score` only while no pair has a library split; a collection could gain library pairs later, and every `score_code` reader (the clustering axes) would then need an overlay of two ZSETs. It saves 0.02% of mirai7, so it is not worth that risk; revisit when a collection has millions of pairs.

Two points where "identical" needs a qualifier. `addr_to_line` lists come back sorted; the builder wrote them in Python set order, which is arbitrary, so they are equal as sets. A feature search that lists one example occurrence per feature takes the feature's first function by posting order instead of the first function id (the HASH order); the example differs, the feature and its counts do not.

**End-to-end A/B on rapperbot (49 files, 6,815 functions)** through the same ingest pipeline: `rapperbot_ctrl` (flag off) vs `rapperbot_compact` (flag on), each built with function similarity, `bin_sim` and clustering.

| Check | Result |
|:--- |:--- |
| Logical size | 1,427 MB to 819 MB: saved 608 MB, 42.6% of the collection |
| By item | S1 305 MB (21.4%), S2+S5 213 MB (14.9%), S4 57 MB (4.0%), S3 28 MB (1.9%), S6 6 MB (0.4%) |
| Keys | 355,611 to 282,340 (20.6% fewer) |
| Function edges, `bin_sim` scores | 51,408 and 1,176 identical, 0 score differences |
| `/function/code` (300), `/function/features` (150), `/function/diff` (40), `/feature/details` (40), `/feature/search` (2), `/bin_sim/diff` with `table=unique_to_a` and `table=all` (50), file export blob (15) | all equal; list order and per-build ids ignored |
| `/bin_sim/diff` whole doc | 22 / 25 equal; the 3 others differ only in the order of equal-weight tags and in the 13th decimal of a float sum, over all 1,176 docs the string leaves are identical and the worst numeric difference is 9e-13 |
| File `inferred_tags` | differ for 16 of 49 files compact vs control, and 15 of 49 between two control builds: run-to-run noise, not this change |

The API suite passes with the flag off (401 / 401 on `--only bin_sim`) and, with `storage.compact = true`, passes every assertion except one that also fails with the flag on or off ("the successor lists the retired cluster as a predecessor", a cluster-history check). One test read a raw `bin_sim` doc and now reads it through `fill_unique`.

Instance level: 92 GB on disk is compressed (lz4), and the removed text (repeated blocks, key names) compresses well, so the on-disk saving will be smaller than the logical percentage. It is not measured; measure it on a compacted copy before quoting it.

Existing collections are not migrated by the flag. Optional S8 (a format change, not compression): `c_tokens` as arrays instead of objects; the repeated key names are 851 MB of 1,691 MB (10.3% of mirai7).

### Function-edge diet (decided 2026-12-15)

Function similarity *search* is unused; function *clustering* (names, tags) stays; `bin_sim` docs keep their diff details. Function edges: 48.2M in collections + 59.0M in pools = 107M, each stored ~10 times (doc, `sim:score`, `sim:min_features`, `sim:is_cross_binary`, 2x `involves:func`, 2x `involves:file`, ~2.7x `idx:sim`), ~335 B/edge on disk with lz4 (mirai7 sample), ~36 GB of 92 GB.

What reads what: function clustering streams `sim:score` and parses ids from the edge key, plus `{fid}:meta` for the feature floor (`sim_edges.py:70-125`); incremental clustering reads `involves:func` of the new functions (`cluster_service.py:1439,2295`); the `bin_sim` build SINTERs `involves:file` of the two files, then GETs each edge doc only for `id1`/`id2`/`score` (`bin_sim_service.py:804,1142`). N-way reads stored `bin_sim` docs, not function edges.

| Step | Remove | Code change | Gain |
|:--- |:--- |:--- |:--- |
| E1 | `idx:sim:*`, `reg:sim:*`, `sim:min_features`, `sim:is_cross_binary:*`, function `score_axis:*`, `cache:search:sim:*` | `_persist_and_index_batch` (`similarity_service.py:1480-1572`), `similarity_axis_index.add_pair` | ~41% of edge storage |
| E2 | `sim:involves:func` | incremental clustering reads the new files' `involves:file` instead; tag propagation to the `sim` level dropped (`tag_service.py:969`) | ~13% |
| E3 | edge doc `sim:{algo}:a::b` | `bin_sim` build, `stored_sim_edges`, `nway_diff_service` fallback: ids from the key, score from `ZMSCORE sim:score` | ~21%; one ZMSCORE per file pair instead of one GET per edge |
| Kept | `sim:score:{algo}` + `sim:involves:file:*` (~83 B/edge, ~9 GB) | | clustering and `bin_sim` unchanged |

E1-E3 together: ~75% of edge storage, ~27 GB on today's data, writes per edge ~10 to ~3. Same layout for pools (`global:pool:{id}:sim:*`). Lost: `/api/similarity/search` and the function-list similarity filters, user tags on edges, "Save selected as edges". The function page's Similar tab and the similarity graphs move to `/api/similarity/discover` (live, read-only, exists). Existing data: a per-collection cleanup job (prefix SCAN + delete), run only on approval per collection.

**A/B on rapperbot (2026-12-15), implemented as `function_search` locked per collection (`collection_config.function_search_enabled`):** two copies of main's rapperbot (51 files, 7,134 functions) without derived data (`bsimvis transfer --skip-sim`), rebuilt in parallel in a worktree stack, `rapperbot_full` (flag on) vs `rapperbot_lite` (off).

| Check | Result |
|:--- |:--- |
| Function edges | 55,417 vs 55,417, same set, 0 score differences |
| Function clusters | 3,732 vs 3,732, same membership, same names |
| Binary clusters (overall / code / library, + containers) | 43 vs 43 each, same membership, same names |
| bin_sim pairs | 1,207 vs 1,207, same scores; all docs identical after list order / float rounding (tag summary children come out in a different order) |
| Edge storage (logical, set/ZSET members counted as entries) | 171.9 MB / 812,066 entries vs 39.5 MB / 212,052: -77% |
| Keys in the collection | 444,276 vs 383,923 |
| Job time (parallel runs, small set) | build_sim 162 s vs 111 s, index_sim 19 s vs 0, bin_sim 32 s vs 30 s, function clustering 17 s vs 19 s |
| Clear one file / remove one file / incremental rebuild of a batch + incremental clustering | same edges, clusters and bin_sim afterwards, no stray `sim:score` or `involves:file` refs |
| Similar tab | lite search answers `function_search: false`; live discovery returns the same partners and scores as the stored search on full |

Known gaps in lite: functions under `min_features` (FunctionID-hash matches only) show no partners in the Similar tab; user tags on edges and "Save selected as edges" do nothing useful. Found on the way, not caused by this: `idx:file:inferred_tags` (FID library tag chosen per file from binary clusters) changes between two plain reruns of `rebuild_all` on the same data (12 buckets), so it is a nondeterministic tie-break.

`shared_clusters` on `bin_sim` docs is not cluster-based (`bin_sim_tags.py:1049`: `len(diff_matched)`, the matched-function count): one integer and one pair-level index, not heavy. Kept; the UI label "Shared Clusters" should read "Matched functions".

Not proposed: storing no function edges at all (clustering needs them), dropping `:source` (the function view needs it), Milvus or another store, moving discovery back to Lua.

Projected footprint for lite, before L6: per function ~203 KB logical to ~110 KB (L4, L7, slimmer sim), bin_sim from O(n^2 x 45 KB) to O(n x 50 x 1 KB). For a 5,000-file collection that is ~250 MB of bin_sim instead of ~560 GB.

### N-way on mirai7 (measured 2026-12-15)

Copy of mirai7 (174 files, 34,503 functions) rebuilt in a worktree stack, one `nway_build` job per depth, then the table, page 2 and lineage. Same numbers on `dev` and on `worktree-fn-emerging` (its only N-way change persists sets of 50 files or fewer for 1 h).

| Depth | Build job | Worker peak | Table (first / page 2) | Lineage | App RSS after |
|:--- |--:|--:|:--- |:--- |--:|
| default | 4 s | 297 MB | 1.3-1.5 s / 0.05 s, 83 KB | 0.2 s, 3.8 MB | 51-57 to 143-148 MB |
| `pair_k=64` | 7 s | 342 MB | 1.6-1.8 s / 0.04 s | 0.2-0.4 s, 3.7 MB | 227-230 MB |
| every pair (`pair_k=0`) | 8 s | 325 MB | 1.9 s / 0.04 s | 0.2 s, 3.7 MB | 326-330 MB |

Stored builds in queue Redis: 3.1-6.7 MB zlib pickles per set. The app keeps about 85-100 MB per opened 174-file set and never gives it back: `_DOC_CACHE` (8) and `_MATCH_CACHE` (4) alone hold about 0.8 GB at this size, and the caches are counted in entries, not bytes. So the job side is cheap at this size; the cost is app memory per distinct set, which R2 and R1 address. The lineage answer (3.8 MB JSON per call) is the biggest payload. Found on the way: a full `bin_sim` rebuild stopped after its first 10,000 pairs (JSON tuple -> list), fixed in `2d3a3793`.

### Precision of the cheaper options (mirai7, measured 2026-12-15)

**N-way depth.** Rows of each depth against the every-pair build (`pair_k=0`), B-cubed precision / recall over the 34,503 functions (share of a function's row-mates that are also its row-mates in the reference, and the reverse), plus reference rows of 2+ files reproduced exactly.

| Depth | Rows | B-cubed P / R | Multi-file rows exact |
|:--- |--:|:--- |--:|
| every pair (reference) | 3,167 | 1 / 1 | 1,717 / 1,717 |
| `pair_k=64` | 3,178 | 0.978 / 0.976 | 1,529 |
| `pair_k=16` (config default above `sample_above` = 100 files) | 3,457 | 0.875 / 0.854 | 1,056 |

The default depth splits about 9% more rows and gets 38% of the multi-file rows wrong at 174 files; 64 nearest pairs is within about 2%. A set without `pair_k` reads the depth it was last built at (`nway:depth:{set}`), so "default" is whatever someone asked for last.

**L1: keep fewer `bin_sim` pairs.** Simulated on the test copy: drop pairs from the `bin_sim:score*` ZSETs, re-run binary clustering (overall + code), compare with the full build (173 nested clusters over 174 files). Restored afterwards, back to 173/173 exact.

| Pairs kept | Pairs | Clusters exactly reproduced | Mean best Jaccard | Leaf B-cubed P / R | Files clustered |
|:--- |--:|--:|--:|:--- |--:|
| all (reference) | 15,051 | 173 | 1 | 1 / 1 | 174 |
| score > 0 | 13,698 | 173 | 1 | 1 / 1 | 174 |
| 50 best per file, by score | 5,857 | 173 | 1 | 1 / 1 | 174 |
| 20 best per file, by score | 2,302 | 163 | 0.971 | 0.973 / 0.983 | 174 |
| 10 best per file, by score | 1,150 | 158 | 0.958 | 0.959 / 0.966 | 174 |
| score >= 0.1 | 6,676 | 169 | 0.998 | 1 / 0.989 | 172 |
| pairs sharing a stored function edge (the plan's candidate rule) | 6,142 | 146 | 0.952 | 0.966 / 0.970 | 172 |
| same, 10 best per file | 1,041 | 134 | 0.914 | 0.931 / 0.940 | 172 |

Storing only the 50 best pairs per file loses nothing on mirai7 (-61% pairs); 20 best is still close. The loss is in the candidate rule: `bin_sim` runs its own discovery per pair (`discovery: True` on the doc) and finds matches that never became stored edges, because the edge build keeps each function's nearest partners only. 1,088 pairs with no shared stored edge score >= 0.1, up to 0.948 (20 functions matched at 0.89 in one). Candidates from stored edges drop the top of the tree (the all-files root: top-level B-cubed recall 0.59) and leave 2 files unclustered. So L1 must find candidates from the same discovery `bin_sim` runs (per file, not per pair), not from stored edges; keeping the top 50 per file is safe for storage either way.

## Part 2. Read tier for many users

| # | Change | Gain | Note |
|:--- |:--- |:--- |:--- |
| R0 | **`debug` off by default.** `app.run(debug=os.getenv("FLASK_DEBUG") == "1")`. | closes the Werkzeug debugger RCE, drops the reloader process | do now, independent of the rest |
| R1 | **Serve with gunicorn**, several workers: `gunicorn -w 4 --threads 8 --timeout 120 --max-requests 500 --max-requests-jitter 50`. `--max-requests` recycles workers, which bounds the RSS creep without hunting each leak. Wire it in `launch_tmux.sh` / `launch.sh` behind `APP_SERVER=gunicorn`. | parallel requests across processes; RSS bounded | needs R2 first, because caches are per process and memory multiplies by `-w` |
| R2 | **Cache budget.** Heavy caches (N-way docs, match rows, facets, `_DIFF_CACHE`) live in queue Redis as zlib pickles (the `nway:built:*` pattern already exists); the in-process layer keeps at most a few small entries. Add TTL eviction to `home._CACHE` and `cluster_utils._UUID_MAPS`. | shared by all workers, RSS flat | |
| R3 | **Heavy-route gate.** A per-process semaphore decorator on N-way, lineage, `/api/function/features`, `/api/bin_sim/diff`, LLM routes and filtered Lua searches: when it is full, answer 503 with `Retry-After`. Cap `/api/function/features` (features x lines). | one heavy user cannot starve the light pages | later, if needed: a separate heavy gunicorn pool behind the proxy |
| R4 | **No Kvrocks writes on GET.** `cache:search:sim:*` to queue Redis; build `cluster_display` and `uuid2cid` in the cluster job, not lazily on read; under `BSIMVIS_READONLY` the lazy paths read only. | enables R5 | |
| R5 | **Read replica.** Kvrocks `replicaof` the primary; a read-only app (`BSIMVIS_READONLY=1`, `[auth] anonymous` or local accounts with read roles) points at the replica and its own queue Redis, with no workers. Users get the read app; analysts with write roles get the primary. | reads never touch the build node | needs R4; scans and LLM stay on the primary |
| R6 | **Endpoint diet.** `bin_cluster/list` and `cluster/list`: page from the list SET/ZSET, no tree in the list payload, cache the sorted index in Redis per (coll, algo), invalidated by the build. `file/search`: slim default row (22 KB to ~1 KB), full doc only on the entity page. `bin_sim/search`: read the score ZSET and summary only (L2 makes it ~1 KB per row). `home/stats`: 10 s cache. Auth: cache collection `tlp`/`acl` per process for 5 s. | 4.3 MB / 1.1 MB pages to tens of KB; 11 s to sub-second | the bin_sim diff tables already page server-side: keep that |
| R7 | **Anonymous gap.** Deny the LLM title / lane-name threads to `anonymous` (serve cached titles only). | no LLM cost from anonymous readers | |
| R8 | **Static files from the proxy** (nginx/caddy in front of gunicorn), long cache headers on versioned `/js` and `/css`. | app workers serve only the API | the proxy already sits in front when auth is on |

## Order of work

1. **Baseline (half a day).** `scripts/storage_profile.py` on mirai7, more_mirai_yara, stdlib-ref; a load script with 1, 8 and 32 clients over ten endpoints (p50/p95, app RSS before/after); one 100-file batch timed end to end per stage. Save under `data/bench_results/`.
2. **R0** (one line) and **L5** (config, measured on a copy).
3. **L1 + L2**: the biggest disk and job-time win; measure bin cluster agreement before/after on a copy of mirai7.
4. **L3, L4, L7, L8** behind `[profile] mode = "lite"`, locked per collection.
5. **R2, R1, R3, R6**: then rerun the load baseline.
6. **L9** sharded jobs, then **R4, R5** replica, **L10** migration, **L6** only if the disk is still the limit.

## Targets

- Disk: ~68 KB/function on disk to <= 25 KB; bin_sim pairs <= 50 x files.
- Ingest: 100 files into a 2,000-file collection, end to end < 2 h on 4 workers.
- Reads: 50 concurrent readers, p95 < 1 s on list and entity pages, app RSS flat over 24 h.

## Open decisions

- L2: drop the stored diff entirely, or keep `matched` rows? Recommended: drop for lite, keep for full.
- L1 defaults: `max_partners` 50 and `keep_score` 0.5? (3.75% of mirai7 pairs are >= 0.5.)
- L10: migrate existing collections, or lite only for new ones? Recommended: new ones first, migrate per collection on request.
- R5: one box (gunicorn + caches) may be enough for the user count. Is a replica wanted, or only R0-R3 + R6?
