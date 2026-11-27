# Plan: migrate the UI to the navigation and page layout rules

Handoff plan for a fresh session. Branch `worktree-multi-user-acl`, worktree
`.claude/worktrees/multi-user-acl`. The rules are decided and written in `AGENTS.md`
("UI components" and "Navigation and page layout", commit 978b402a). This plan is how to
apply them. Do not re-open the decisions; if something in the code makes a rule impossible,
stop and ask.

Decision pages (private, for reference): components round
https://claude.ai/artifact/LbEq1m6NUrW94cjsZssP54, navigation round
https://claude.ai/artifact/NKrc61PwTULBMZBDEosr5J. User picked A everywhere, TLP = A+.

## What the user cares about

- **Vertical space first.** A list spends at most three rows before its first data row:
  top bar, tabs row, column heads. Never propose or build something that adds a row or puts
  two search boxes on screen. Check alignment and dead space on every screenshot: the user
  rejected earlier drafts for imperfect alignment and lost space.
- Only components from `components.css`; no inline colours/borders/radii (`style=""` is for
  layout only). Short text: labels 1-3 words, explanations in `title=""` or `.ui-info`.
- When the user dislikes a placement, move it; never silently delete the feature.
- Minimal code change, never destroy a feature while restyling (AGENTS.md "Contributions").

## Current layout (inventory, 2026-11-27)

Paths relative to `bsimvis/app/static/`.

**Top bar** `#breadcrumbs-container` (`index.html:94-163`, all inline style). Left:
`#sidebar-container` (global menu, `ui_components.js:257-273`), `#breadcrumbs-list`. Right:
`#search-settings-container` (dead: never shown, only `dashboard.js:2211` hides it again),
Refresh, `#export-dropdown-container` (shown when `route.api`, `dashboard.js:1739-1746`;
**not hidden by `hideDashboardActions`**, leaks onto module views), `#header-clear-btn`
(Filters + chevron: Clear all / NOT ignore, 134-152), `#collapse-header-btn` ("Search"
toggle, 153), `#header-settings-btn` (gear, 157). `hideDashboardActions` `dashboard.js:590`,
`showDashboardActions` `:604`. Dead: `updateNavVisibility` `dashboard.js:3969`.

**Breadcrumbs** `breadcrumbs.js`. Scope prefix 58-93 (pool: Pools > pool > [coll];
collection: Collections > coll). Per-viewKey cases through the file; render 572-600: line 579
drops segments whose URL is an entity-tab path, so on a list page the collection crumb gets
`.current`; call_graph has no leaf (ends at "Functions"). CSS `style.css:123-185`
(max-width 250px, current 400px). Unused second renderer `UI.Breadcrumb` `ui_components.js:295`.

**Entity tabs** `#entity-tabs` (`index.html:165`, `ui_components.js:78-172`): Overview,
Batches, Files, Similarities, Clusters, Functions, Features, Strings, Func sims, Func
clusters, Searches, [Tags, Jobs hidden], Upload pinned right. Counts refetched <= 15s.
`body.has-entity-tabs` hides the h1: `dashboard.css:3377`. Pools use `/pools/<id>` and only
get files/functions/sims/clusters counts.

**List views (dashboard)** `index.html:168-175`: `.header > .header-top > h1#view-title`
(set `dashboard.js:1732`) + `#search-area` (filled `dashboard.js:2186-2210`, one branch per
path, `.search-input-wrapper`; files uses the `.fb-qbar` chip bar from `file_tree.js:197`).
`placeSearchArea` (`dashboard.js:665`, CSS `dashboard.css:3396-3403`) moves the search box
absolutely into the card band for function-similarity, binary-similarity, bin-clusters,
strings. `#grid-header` bands: collections hero (`renderHeroHeader` :1420), pools create
form (`renderPoolCreationForm` :5386), tags form (`tag_manager.js:124`), jobs toolbar (:834),
bin-sim hero + filter cards (:864), bin-clusters cards (:1012), func-sim pills (:991),
strings band (:986). Filter rows: `<tr class="filter-row">` built per path around
`dashboard.js:2100-2140` (collections at :2128, now with an empty TLP cell), re-synced on
same-path updates around :2260-2280; hidden by `filters-collapsed` (`toggleFilters`,
`dashboard.css:1396`). `toggleHeader` `dashboard.js:202` collapses `.header`
(`body.header-collapsed`). Route table `routes` starts `dashboard.js:234`.

**Ctrl+K palette** `search_palette.js:42-55` (overlay, scope pill collection / All at
276-279, Tab switches, `/api/search/unified`). Fake palette cards: `home_view.js:153`,
`collection_detail_view.js:657`.

**Page titles** (all inline sizes 1.05-2.6rem, h1/h2 mixed): collection detail
`collection_detail_view.js:630-655` (h1 + `#coll-tlp-slot` + `<code>` name + copy, `hdr-btn`
+ MoreMenu), pool detail `pool_detail_view.js:192-220`, file `file_view.js:141-147`
(`.bin-sim-strip`, injected `<style>` at :74), function `function_view.js:76` +
`metadata.js:200-240`, diff `diff_view.js:68-90`, bin_sim `binary_similarity.js:142-185`
(strip injected again at :408), clusters `cluster_detail_view.js:353-360` / `:984-995`,
search `search_view.js:113-116` / `:171-192`, scan `scan_view.js:170-178` / `:563-582`,
yara `yara_view.js:181-195` (own `yw-btn`), nway `nway_view.js:511`, upload `upload.js:166-170`
(duplicates `#view-title`), feature / function_features (`feature_view.js:196`,
`function_features_view.js:127`: reuse `.header`, so they vanish when the Search toggle
was left off), users `users_view.js:18` (only `.ui-page-head` user).

**Detail-page searches**: file Strings tab `file_view.js:286` (bare 320px input), file
Similar `:301, 343-364`, function Similar `function_view.js:101, 158-181`, cluster metadata
`cluster_detail_view.js:1053`, scan list filter `scan_view.js:353`, nway panel
`nway_panel.js:734`, lineage `nway_lineage.js:973` and `:1444`.

**Other bugs found**: duplicate id `diff-queue-status` (`index.html:239`, `diff_view.js:81`);
crumbs use `/pool/` or `/pools/` depending on the path while tabs always use `/pools/`.

## Steps

One commit per step, each verified with screenshots (see "Checks"). Do the steps in order;
step 1 is the big one and sets the pattern.

### Step 1: top bar, one search box, tabs row tools, filter box (lists)

1. `components.css` + `doc/ui/components.html`: add `.ui-search` (30px, icon left, clear x,
   scope chip at the start, optional `field:value` chips inside, `kbd` hint) and
   `.ui-filterbox` (bordered group: filter chips then a chevron button with
   `aria-expanded`; open = accent border + light accent fill, chevron rotated; empty =
   "Filters" + chevron). Mock CSS for both is in the navigation artifact (`.srch.scoped`,
   `.ui-filterbox`, `.fxbtn`): copy the look, write it as real components.
2. Top bar: remove `#search-settings-container`, `#export-dropdown-container`,
   `#header-clear-btn`, `#collapse-header-btn` from `index.html`; put the `.ui-search` box
   between the breadcrumbs and Refresh. Delete `toggleHeader` / `header-collapsed` and the
   dead `updateNavVisibility`. Keep the "Clear all filters" and "NOT ignore" actions: they
   move into the filter box (a chip-less menu item or the box's own menu), do not drop them.
3. Scoped search: the top-bar box reuses `search_palette.js` (do not write a second search
   path; AGENTS.md "Homepage and unified search"). Add a scope "this list" before the
   existing collection / All. On a list view the scope chip names the list, Enter writes the
   list's `q` param and calls the view's existing apply function (the `applyFn` mapping at
   `dashboard.js:1845`), the dropdown shows the unified results below. Ctrl+K focuses the box
   instead of opening the overlay; Tab cycles scope. Files keeps its `field:value` chip
   parsing (`file_tree.js` `.fb-qbar` logic moves into the box, not duplicated).
4. Remove every `#search-area` input from list views (`dashboard.js:2186-2210`) and
   `placeSearchArea`. Remove the `#view-title` h1 row on lists (the crumb names the page) and
   the `has-entity-tabs` hide rule that compensated for it. Collections, Pools, global Jobs
   and Tags have no tabs: their tools row is a slim row in place of the tabs (same
   component, same height), not a page head.
5. Tabs row: list tools on its right: `.ui-filterbox`, count (from the footer total), export
   (the existing export dropdown, as a `.ui-button.icon` `.more-menu`). Upload stays pinned
   right in the tabs. Card bands (`#grid-header` filter cards for bin-sim, bin-clusters,
   func-sim, strings) fold behind the filter box: opening it shows the filter row and the
   band. Collections hero text + Upload button: drop the hero paragraph (short-text rule),
   Upload becomes the tabs-row primary action. Pools create form and Tags create form move
   to a `<dialog class="ui-dialog">` opened from a tools-row button.
6. Filter row: hidden by default; open/closed per view in localStorage
   (`ui.filters.<view>`), never in the URL. Every active filter param shows as a chip in the
   filter box (label = column name, value; x removes the param and re-applies). A filtered
   column head gets the accent colour. Remove filter cells that duplicate the search box
   (Name on collections and pools; md5/name where `q` covers it, per AGENTS.md
   `BARE_Q_FIELDS`). Add a TLP select in the collections TLP filter cell (server param
   `tlp`, filter in `routes/search_collection.py`).
7. Migrate in this order, screenshot each: Collections, Files, Functions, Function
   similarities, Binary similarity, Clusters, Bin clusters, Features, Strings, Batches,
   Jobs, Pools, Tags.

### Step 2: TLP in navigation

- Top-bar chip (`tlpChip`) right of the breadcrumbs, left of the search box, on every page
  inside a collection whose TLP is AMBER or RED; nothing for CLEAR / GREEN; nothing with
  `[auth] enabled = false` (`authMe()` gives `auth`).
- RED: a 3px `var(--danger)` line across the top of the app (`body[data-tlp=red]` rule in
  `components.css`, set where the scope is resolved).
- Pool: strictest member TLP; `title` names the collections that set it. Needs the members'
  TLP: `/api/collection/search` rows already carry `tlp` (search_collection.py); reuse the
  entity tabs' fetch (`EntityTabs.load`, `ui_components.js:164`) instead of a new call.
- Leave the collections table TLP column, the collection page head chip and the Access card
  as they are.

### Step 3: breadcrumbs

- Last crumb = the current page, always: remove the entity-tab filter at `breadcrumbs.js:579`.
- Add the missing leaves (call_graph "Call graph"; check every viewKey case for one).
- One prefix for pools (`/pools/`), matching the tabs.
- Delete the unused `UI.Breadcrumb` (`ui_components.js:295`).

### Step 4: page heads and entity pages

- `.ui-page-head` gets a one-row variant: icon, h2 title, chips, dim meta, actions right
  (one `.primary`, rest in `.more-menu`), meta wraps under the title only when narrow.
- Collection and pool detail: one row; remove the second `<code>` name chip (copy goes in the
  menu); remove the fake "Search this collection" card (the top-bar box does it). Same for
  the home page card (`home_view.js:153`).
- File, function, diff, bin_sim, cluster, bin-cluster: replace the header cards
  (`.bin-sim-strip`, meta card, hero) with the one-row head and an Overview tab holding the
  details. Hide the collection tabs on these pages. Remove the injected `<style>` blocks
  (`file_view.js:74`, `binary_similarity.js:408`, `function_view.js:56`).
- Search detail, scan detail, scan form, yara, upload, feature, function_features: one-row
  head; feature pages stop reusing `.header`.
- Tabs inside detail pages that list things (file Strings / Similar, function Similar,
  cluster metadata): no own search input; the top-bar box scopes to the open tab, the tab
  bar carries count and filter box on its right.
- Global menu: Jobs always = all jobs (`ui_components.js:218` scopes it today).
- Fix the duplicate `diff-queue-status` id.

## Checks (every step)

- `node --check` on each touched JS file, `node scripts/test_xss_escaping.js`,
  `node scripts/test_ui_components.js` (counts only go down; run with `--update` after a
  file improves and commit the baseline).
- Python touched (step 1.6 TLP filter, step 2 if any): `./scripts/wt-test.sh --only
  <substring>` with `bsimvis_config.toml` moved aside first (the demo config enables local
  auth), require `Failed : 0`, show the output, then put the config back.
- Screenshots of every migrated view in dark and light, at 1400px and 720px wide:
  `scripts/ui_shots.js` (header comment has usage). Look at them: alignment, equal control
  heights (30px top bar, 28px row tools), nothing wraps to a second line at 1400px, no
  empty bands, row count before data = 3.
- Host memory: check `MemAvailable` > 10 GB before launching Chrome; always inside
  `systemd-run --user --scope -q -p MemoryMax=2500M -p MemorySwapMax=0`; one browser at a
  time.

## Demo stack

tmux session `bsimvis-multi-user-acl`, app :5120 (redis 6920, kvrocks 7420), local auth
(`[auth] mode = "local"` in the untracked `bsimvis_config.toml`). Restart the app after
Python changes: `tmux respawn-window -k -t bsimvis-multi-user-acl:app`. Static files need
their `?v=` bumped in `index.html` when changed. Admin login: user `admin`; the password is
not in the repo; if unknown, `uv run bsimvis user reset admin` prints a new one (tell the
user). Two collections exist: `workshop-shared` (GREEN) and `secret-red` (RED).

## Not in scope

No push, no PR (commit locally, report branch + sha). No database structure changes. Never
read `data/kvrocks/` or `hs_err_pid*.log`.
