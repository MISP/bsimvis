/**
 * Function View Module
 * Extracted from function/index.html
 */

window.FunctionView = {
    container: null,
    params: null,
    scrollEl: null,
    vHeightEl: null,
    vContentEl: null,
    tooltipEl: null,
    funcRows: [],
    funcTips: {},
    rowH: 24,
    OVERSCAN: 20,
    id: '',
    neighborsLoaded: false,
    tab: 'overview',
    railOn: true,
    meta: null,
    neighborsDebounceTimer: null,
    callGraphLoaded: false,
    graphController: null,

    async init(params, containerId) {
        this.params = params;
        const urlParams = new URLSearchParams(window.location.search);
        if (urlParams.has('algo')) {
            urlParams.delete('algo');
            const query = urlParams.toString();
            window.history.replaceState(window.history.state, '', window.location.pathname + (query ? `?${query}` : '') + window.location.hash);
        }
        this.container = document.getElementById(containerId);

        const collection = params.collection || '';
        const file_md5 = params.md5 || params.file_md5;
        const address = params.address;

        if (!file_md5 || !address) {
            this.container.innerHTML = '<div style="padding:20px; color:#f92672;">Error: Missing file MD5 or function address.</div>';
            return;
        }

        this.id = `idx:${collection}:func:${file_md5}:${address}`;
        window.currentFuncId = `${collection}:func:${file_md5}:${address}`;
        this.neighborsLoaded = false;
        this.nbrLive = false;
        this.callGraphLoaded = false;
        this.stringsLoaded = false;
        if (this.graphController) {
            this.graphController.destroy();
            this.graphController = null;
        }

        // Build initial layout
        this.container.innerHTML = `
            <div style="display:flex; flex-direction:column; flex:1; overflow:hidden; height:100%;">
                <div id="function-loader" style="text-align:center; padding:50px; color:var(--dim); font-size:1.2rem;">
                    <i class="fa-solid fa-spinner fa-spin"></i> Loading Function Code...
                </div>
                <div id="function-content" style="display:none; flex:1; flex-direction:column; overflow:hidden; height:100%;">
                    <div class="ui-page-head one-row" style="margin-bottom:8px;"><i class="fa-solid fa-code"></i><h2 id="function-page-name" class="fn-head-sig">Function</h2><span id="function-page-chips" class="fo-chips" style="flex:none;"></span><span id="function-page-file" class="ui-muted" style="min-width:0;"></span>
                        <span class="end">
                            <button type="button" class="ui-button sm" onclick="FunctionView.copyFunctionCode(this)" title="Copy code with colours">Copy</button>
                            <button type="button" class="ui-button sm" onclick="FunctionView.addToDiff()" title="Queue for the function diff">Diff</button>
                            <button type="button" class="ui-button sm primary" onclick="FunctionView.switchTab('neighbors')" title="Similar functions">Similar</button>
                            <details class="more-menu"><summary class="ui-button sm icon ghost" title="More"><i class="fa-solid fa-ellipsis"></i></summary>
                                <div class="more-menu-list" onclick="this.closest('details').removeAttribute('open')">
                                    <button type="button" onclick="navigateToFeatures(window.currentFuncId, event)">Features</button>
                                    <button type="button" onclick="window.showNotes && showNotes(window.currentFuncId, true)">Notes</button>
                                    <button type="button" onclick="FunctionView.openFile(event)">Open file</button>
                                </div></details>
                        </span></div>
                    <div class="bsim-tabbar" id="function-view-tabs">
                        <button class="bsim-tab active" id="function-tab-btn-overview" onclick="FunctionView.switchTab('overview')">Overview</button>
                        <button class="bsim-tab" id="function-tab-btn-code" onclick="FunctionView.switchTab('code')">Code</button>
                        <button class="bsim-tab" id="function-tab-btn-neighbors" onclick="FunctionView.switchTab('neighbors')">Similar<span id="fn-nbr-count-wrap" style="display:none;"> (<span id="fn-nbr-count">0</span>)</span></button>
                        <button class="bsim-tab" id="function-tab-btn-callgraph" onclick="FunctionView.switchTab('callgraph')">Calls</button>
                        <button class="bsim-tab" id="function-tab-btn-cfg" onclick="FunctionView.switchTab('cfg')">CFG</button>
                        <button class="bsim-tab" id="function-tab-btn-strings" onclick="FunctionView.switchTab('strings')">Strings<span id="fn-str-count-wrap" style="display:none;"> (<span id="fn-str-count">0</span>)</span></button>
                        <div class="ui-tools" id="fn-tools-rail"><button type="button" class="ui-button sm" id="fn-rail-btn" aria-pressed="true" onclick="FunctionView.toggleRail()" title="Show or hide the facts rail">Rail</button></div>
                    </div>

                    <div id="fn-body" style="display:flex; flex:1; min-height:0; gap:12px;">
                    <div id="fn-panels" style="flex:1; min-width:0; display:flex; flex-direction:column; min-height:0;">
                    <div id="function-panel-overview" class="function-view-panel" style="display:block; flex:1; overflow:auto; padding:12px 0 0;">
                        <div class="fn-main" style="display:flex; flex-direction:column; gap:12px;">
                            <div class="ui-panel" id="fn-ov-code"></div>
                            <div class="fn-cards">
                                <div class="ui-panel" id="fn-ov-tree"></div><div class="ui-panel" id="fn-ov-timeline"></div>
                                <div class="ui-panel" id="fn-ov-similar"></div><div class="ui-panel" id="fn-ov-spread"></div>
                                <div class="ui-panel" id="fn-ov-origin"></div><div class="ui-panel" id="fn-ov-strings"></div>
                                <div class="ui-panel" id="fn-ov-caps"></div><div class="ui-panel" id="fn-ov-features"></div>
                            </div>
                        </div>
                    </div>
                    <div id="function-panel-code" class="function-view-panel" style="display:none; flex-direction:column; flex:1; overflow:hidden;">
                        <div id="code-scroll" style="flex: 1; position: relative; overflow-y: auto; background: var(--card-bg);">
                            <div id="v-height" style="position: absolute; width: 1px; top: 0; left: 0; z-index: -1;"></div>
                            <div id="v-content" class="c-code-container" style="position: sticky; top: 0; width: 100%;"></div>
                            <button id="copy-code-btn" class="floating-copy-btn" title="Copy code with colors" onclick="FunctionView.copyFunctionCode(this)">
                                <i class="fas fa-copy"></i>
                            </button>
                        </div>
                    </div>

                    <div id="function-panel-cfg" class="function-view-panel" style="display:none; flex:1; overflow:auto; padding:6px;"></div>

                    <div id="function-panel-neighbors" class="function-view-panel" style="display:none; flex:1; overflow-y:auto;">
                        <div class="card" style="background: var(--card-bg); border: 1px solid var(--border); border-radius: 8px; padding: 20px; display: flex; flex-direction: column; gap: 15px;">
                            <div class="filter-bar" style="gap:20px; padding:0;">
                                <div class="search-input-wrapper">
                                    <input type="text" id="fn-nbr-q" placeholder="Search similar functions by keywords..." oninput="FunctionView.debounceNeighborsSearch()">
                                    <i class="fa-solid fa-magnifying-glass search-icon-btn" onclick="FunctionView.searchNeighbors()" title="Search"></i>
                                </div>
                                <span class="ui-filterbox" id="fn-nbr-fbox"></span>
                            </div>
                            <div style="display:flex; gap:20px; flex-wrap:wrap;">
                                <div class="home-card" style="padding:16px; min-width:160px;">
                                    <h3 style="margin:0 0 12px 0; font-size:0.9rem; color:var(--text);">Scope</h3>
                                    <input type="hidden" id="fn-nbr-scope" value="collection">
                                    <div id="fn-nbr-scope-pills" style="display:flex; flex-wrap:wrap; gap:8px;"></div>
                                </div>
                                <div class="home-card" style="padding:16px; min-width:220px;">
                                    <h3 style="margin:0 0 12px 0; font-size:0.9rem; color:var(--text);">Scoring Metric</h3>
                                    <input type="hidden" id="fn-nbr-score-axis" value="${escapeAttr(this.params.score_axis || 'overall')}">
                                    <div id="fn-nbr-score-axis-pills" style="display:flex; flex-wrap:wrap; gap:8px;"></div>
                                </div>
                                <div class="home-card" style="padding:16px; min-width:220px;">
                                    <h3 style="margin:0 0 12px 0; font-size:0.9rem; color:var(--text);">Cross Binary</h3>
                                    <input type="hidden" id="fn-nbr-cross-binary" value="">
                                    <div id="fn-nbr-cross-binary-pills" style="display:flex; flex-wrap:wrap; gap:8px;"></div>
                                </div>
                                <div class="home-card" style="padding:16px; min-width:100px;">
                                    <h3 style="margin:0 0 12px 0; font-size:0.9rem; color:var(--text);">Limit</h3>
                                    <input type="number" id="fn-nbr-limit" value="50" min="1" max="1000" style="width:70px; font-size:0.8rem; background:var(--bg); color:var(--text); border:1px solid var(--border); border-radius:4px; padding:5px;" oninput="FunctionView.debounceNeighborsSearch()">
                                </div>
                                <div class="home-card" style="padding:16px; min-width:220px;">
                                    <h3 style="margin:0 0 12px 0; font-size:0.9rem; color:var(--text);">Source</h3>
                                    <input type="hidden" id="fn-nbr-source" value="stored">
                                    <div id="fn-nbr-source-pills" style="display:flex; flex-wrap:wrap; gap:8px;"></div>
                                </div>
                            </div>
                            <div id="fn-nbr-live-bar" style="display:none; align-items:center; gap:12px; flex-wrap:wrap;">
                                <span id="fn-nbr-live-status" style="font-size:0.75rem; color:var(--dim);"></span>
                                <span style="font-size:0.75rem; color:var(--dim);"><i class="fa-solid fa-arrows-up-down"></i> shift/ctrl-click or drag to select rows, or right-click a live row</span>
                                <button class="ui-button hdr-btn" style="margin-left:auto;" onclick="FunctionView.saveDiscovered()" title="Store the selected live matches as similarity edges, tagged 'discovered'"><i class="fa-solid fa-link"></i> Save selected as edges</button>
                            </div>
                            <div style="overflow-x: auto; max-height: 600px; overflow-y: auto;">
                                <table id="fn-nbr-results-table">
                                    <thead>
                                        <tr>
                                            <th>Score</th>
                                            <th>Function</th>
                                            <th>Addr</th>
                                            <th>Tags</th>
                                            <th>Clusters</th>
                                            <th>Feat</th>
                                            <th>Callers</th>
                                            <th>Callees</th>
                                            <th>Notes</th>
                                            <th>File</th>
                                            <th>MD5</th>
                                        </tr>
                                        <tr class="filter-row">
                                            <th>
                                                ${FunctionFilters.rangeCell('fn-nbr-min-score', 'fn-nbr-max-score', { onInput: 'FunctionView.debounceNeighborsSearch()', valueMin: (window.defaultMinScore ? window.defaultMinScore() : '0.9') })}
                                            </th>
                                            <th>
                                                <div style="display:flex; flex-direction:column; gap:2px;">
                                                    <input type="text" id="fn-nbr-name" placeholder="Name..." style="font-size:0.65rem; width:100%; box-sizing:border-box;" oninput="FunctionView.debounceNeighborsSearch()">
                                                    <input type="text" id="fn-nbr-namespace" placeholder="Namespace..." style="font-size:0.6rem; width:100%; box-sizing:border-box;" oninput="FunctionView.debounceNeighborsSearch()">
                                                    <input type="text" id="fn-nbr-ret-type" placeholder="Return Type..." style="font-size:0.6rem; width:100%; box-sizing:border-box;" oninput="FunctionView.debounceNeighborsSearch()">
                                                </div>
                                            </th>
                                            <th></th>
                                            <th>
                                                <div style="display:flex; flex-direction:column; gap:2px;">
                                                    <input type="text" id="fn-nbr-func-tag" placeholder="Tags..." style="font-size:0.6rem; width:100%; box-sizing:border-box;" oninput="FunctionView.debounceNeighborsSearch()">
                                                    <input type="text" id="fn-nbr-exclude-func-tag" placeholder="Exclude..." style="font-size:0.6rem; width:100%; box-sizing:border-box;" oninput="FunctionView.debounceNeighborsSearch()">
                                                </div>
                                            </th>
                                            <th>
                                                <div style="display:flex; flex-direction:column; gap:2px;">
                                                    <input type="text" id="fn-nbr-cluster" placeholder="UUID..." style="font-size:0.6rem; width:100%; box-sizing:border-box;" oninput="FunctionView.debounceNeighborsSearch()">
                                                    <input type="text" id="fn-nbr-cluster-name" placeholder="Name..." style="font-size:0.6rem; width:100%; box-sizing:border-box;" oninput="FunctionView.debounceNeighborsSearch()">
                                                    <input type="number" id="fn-nbr-min-cohesion" placeholder="Min Cohesion" step="0.05" min="0" max="1" style="font-size:0.6rem; width:100%; box-sizing:border-box;" oninput="FunctionView.debounceNeighborsSearch()">
                                                </div>
                                            </th>
                                            <th><input type="number" id="fn-nbr-min-features" placeholder="Min..." min="0" style="font-size:0.65rem; width:100%; box-sizing:border-box;" oninput="FunctionView.debounceNeighborsSearch()"></th>
                                            <th></th>
                                            <th></th>
                                            <th><input type="text" id="fn-nbr-note-owner" placeholder="Owner..." style="font-size:0.65rem; width:100%; box-sizing:border-box;" oninput="FunctionView.debounceNeighborsSearch()"></th>
                                            <th><input type="text" id="fn-nbr-file-name" placeholder="File Name..." style="font-size:0.65rem; width:100%; box-sizing:border-box;" oninput="FunctionView.debounceNeighborsSearch()"></th>
                                            <th></th>
                                        </tr>
                                    </thead>
                                    <tbody id="fn-nbr-results-tbody">
                                        <tr><td colspan="11" style="text-align: center; color: var(--dim); padding: 20px;">Loading similar functions...</td></tr>
                                    </tbody>
                                </table>
                            </div>
                        </div>
                    </div>

                    <div id="function-panel-strings" class="function-view-panel" style="display:none; flex:1; overflow-y:auto;">
                        <div class="card" style="background: var(--card-bg); border: 1px solid var(--border); border-radius: 8px; padding: 20px; display: flex; flex-direction: column; gap: 15px;">
                            <div style="overflow-x: auto; max-height: 600px; overflow-y: auto;">
                                <table id="fn-str-table">
                                    <thead><tr><th>Address</th><th>Value</th><th>Kind</th><th>Encoding</th><th>Section</th><th>Len</th><th>Tags</th></tr></thead>
                                    <tbody id="fn-str-body"><tr><td colspan="7" style="text-align: center; color: var(--dim); padding: 20px;">Loading strings...</td></tr></tbody>
                                </table>
                            </div>
                        </div>
                    </div>

                    <div id="function-panel-callgraph" class="function-view-panel" style="display:none; flex:1; overflow:hidden;">
                        <div style="display:flex; height:100%;">
                            <div style="flex:1; overflow:hidden; position:relative;">
                                <div id="fn-cg-toolbar" style="position:absolute; bottom:10px; left:15px; z-index:100; display:flex; align-items:center; gap:14px; background:rgba(0,0,0,0.6); backdrop-filter:blur(4px); padding:6px 12px; border-radius:6px; border:1px solid var(--border); font-size:0.75rem; max-width:calc(100% - 30px); flex-wrap:wrap;">
                                    <label style="cursor:pointer; display:flex; align-items:center; gap:5px; color:var(--text); flex-shrink:0;" title="Toggle high-confidence similarity edges">
                                        <input type="checkbox" id="fn-cg-sim-toggle" checked onchange="FunctionView.toggleSimilarityEdges(this.checked)">
                                        <span>Similarities ⚡</span>
                                    </label>
                                    <label style="cursor:pointer; display:flex; align-items:center; gap:5px; color:var(--text); flex-shrink:0;" title="Group same-binary matches into a collapsible cluster (Pivotick native)">
                                        <input type="checkbox" id="fn-cg-cluster-toggle" onchange="FunctionView.toggleClusterByBinary(this.checked)">
                                        <span>Cluster by binary</span>
                                    </label>
                                    <div style="width:1px; align-self:stretch; background:var(--border);"></div>
                                    <div id="fn-cg-legend" style="display:flex; align-items:center; gap:10px; color:var(--subtle); flex-wrap:wrap;">${FunctionView.renderLegendHTML()}</div>
                                </div>
                                <div id="fn-cg-loader" style="text-align:center; padding:50px; color:var(--dim);"><i class="fa-solid fa-spinner fa-spin"></i> Loading call graph...</div>
                                <div id="fn-cg-container" style="display:none; width:100%; height:100%;"></div>
                            </div>
                            <div id="fn-cg-expanded-panel" style="width:210px; flex-shrink:0; border-left:1px solid var(--border); overflow-y:auto; padding:10px; font-size:0.75rem;">
                                <div style="color:var(--dim); font-weight:600; margin-bottom:8px; text-transform:uppercase; font-size:0.65rem; letter-spacing:0.5px;">Expanded functions</div>
                                <div id="fn-cg-expanded-list" style="display:flex; flex-direction:column; gap:4px;"></div>
                            </div>
                        </div>
                    </div>
                    </div>
                    <aside id="fn-rail" class="fn-rail" style="width:280px; flex:none; overflow-y:auto; display:flex; flex-direction:column; gap:12px; padding-top:12px;"></aside>
                    </div>
                </div>
                <div id="bsim-tooltip" class="tooltip" style="display:none; position:fixed; z-index:20000; background:var(--window-bg); padding:10px; border-radius:4px; border:1px solid var(--accent); color:var(--text); font-size:0.8rem; pointer-events:none;"></div>
            </div>
        `;

        this.scrollEl = document.getElementById('code-scroll');
        this.vHeightEl = document.getElementById('v-height');
        this.vContentEl = document.getElementById('v-content');
        this.tooltipEl = document.getElementById('bsim-tooltip');

        try {
            const res = await fetch(`/api/function/code?id=${encodeURIComponent(this.id)}`);
            if (!res.ok) throw new Error("Function not found");
            const data = await res.json();
            if (!this.vHeightEl) return; // destroyed while loading

            this.funcRows = data.rows || [];
            this.funcTips = data.tips || {};
            this.cfg = data.cfg || null;
            this.tokBlock = data.tok_block || null;
            this.cfgSel = null;
            this._cfgDone = false;
            this._cfgBound = false;
            this._cfgMaps = null;
            window.currentFuncName = fnName(data.meta) || 'unknown';
            if (data.meta && data.meta.file_name && file_md5) {
                window.filenameCache = window.filenameCache || {};
                window.filenameCache[file_md5] = data.meta.file_name;
            }

            Breadcrumbs.setFilename(file_md5, data.meta?.file_name || 'File');
            Breadcrumbs.setFuncName(collection, file_md5, address, window.currentFuncName);
            Breadcrumbs.refresh();
            this.meta = data.meta || {};
            this.fillHead(this.meta, collection, file_md5, address);

            const loader = document.getElementById('function-loader');
            const content = document.getElementById('function-content');
            if (loader) loader.style.display = 'none';
            if (content) content.style.display = 'flex';

            // Load tags metadata
            if (window.fetchTagMetadata) {
                await window.fetchTagMetadata(collection);
            }
            if (!this.vHeightEl) return; // destroyed while loading

            // Set virtual height
            this.vHeightEl.style.height = (this.funcRows.length * this.rowH) + 'px';

            // Bind Event Listeners
            this.scrollEl.addEventListener('scroll', () => this.onScroll());
            this.scrollEl.addEventListener('pointerover', e => this.handleHoverMove(e, true));
            this.scrollEl.addEventListener('pointerout', e => this.handleHoverMove(e, false));
            this.scrollEl.addEventListener('contextmenu', e => this.showTokenContextMenu(e));
            this.scrollEl.addEventListener('pointermove', e => {
                if (this.tooltipEl.style.display === "block") {
                    this.tooltipEl.style.left = (e.clientX + 15) + "px";
                    this.tooltipEl.style.top = (e.clientY + 15) + "px";
                }
            });

            this.scrollEl.addEventListener('click', e => this.onTokenClick(e));

            this.scrollEl.addEventListener('pointermove', e => {
                if (window.parent && window.parent !== window && typeof window.parent.moveCodePreviewFromIframe === 'function') {
                    window.parent.moveCodePreviewFromIframe(window.name, e);
                }
            });

            this.setupKeyboardSelection();
            try { this.railOn = localStorage.getItem('fnRail') !== '0'; } catch (e) { this.railOn = true; }
            this.fillOverview(this.meta, collection, file_md5, address);
            this.switchTab(this.tabFromHash() || 'overview', true);

            // Actually place the cursor in the element so arrow keys work immediately
            this.vContentEl.focus();
            setTimeout(() => {
                const sel = window.getSelection();
                if (!sel.rangeCount || !this.vContentEl.contains(sel.focusNode)) {
                    const range = document.createRange();
                    range.selectNodeContents(this.vContentEl);
                    range.collapse(true);
                    sel.removeAllRanges();
                    sel.addRange(range);
                }
            }, 250);

            // Bind hashchange listener
            this._hashChangeListener = () => {
                const t = this.tabFromHash();
                if (t && t !== this.tab) this.switchTab(t, true);
                else this.scrollToLine();
            };
            window.addEventListener('hashchange', this._hashChangeListener);

            // Bind selection tracking for keyboard token preview
            this._selectionChangeListener = () => {
                if (document.activeElement !== this.vContentEl) {
                    if (this._currentKbdToken) {
                        this.handleTokenHover(this._currentKbdToken, false);
                        this._currentKbdToken = null;
                    }
                    return;
                }
                const token = this.findTokenFromSelection();
                if (token !== this._currentKbdToken) {
                    if (this._currentKbdToken) {
                        this.handleTokenHover(this._currentKbdToken, false);
                    }
                    this._currentKbdToken = token;
                    if (this._currentKbdToken) {
                        this.handleTokenHover(this._currentKbdToken, true);
                    }
                }
            };
            document.addEventListener('selectionchange', this._selectionChangeListener);


            // Rich copy support
            if (window.setupRichCopyInterceptor) {
                window.setupRichCopyInterceptor(this.vContentEl, () => this.funcRows);
            }

            // Initialize notes and AI insights side-panel (silent)
            if (typeof window.showNotes === 'function') {
                window.showNotes(window.currentFuncId, false);
            }

            // Similar count, so the tab says how much is behind it up front.
            this.loadNeighborCount();

        } catch (err) {
            console.error(err);
            const loader = document.getElementById('function-loader');
            if (loader) loader.innerHTML = `<i class="fa-solid fa-triangle-exclamation" style="color: #f92672;"></i> ${err.message}`;
        }
    },

    // ---- CFG tab: Ghidra high-pcode basic blocks, linked to the decompiled lines through tok_block ----
    CFG_MAX_BLOCKS: 500,

    // Line <-> block maps, built once from the rendered rows and the run-length tok_block.
    cfgMaps() {
        if (this._cfgMaps) return this._cfgMaps;
        const tb = [], runs = this.tokBlock || [];
        const n = Math.max(0, ...this.funcRows.flatMap(r => r.tokens.map(t => t.global_idx + 1)));
        runs.forEach(([a, b], k) => { for (let i = a, end = k + 1 < runs.length ? runs[k + 1][0] : n; i < end; i++) tb[i] = b; });
        const lineBlocks = new Map(), blockLines = new Map(), rowOf = new Map();
        // Same rule as nway_facets_service._cfg_spans: a line goes to the block most of its tokens are in,
        // a line without block tokens inherits the previous line's block (none before the first one).
        const dom = new Map(), conf = new Map(), counts = new Map(), blockFeats = new Map();
        let prev = null;
        for (const row of this.funcRows) {
            rowOf.set(row.line_idx, row);
            const set = new Set(), c = new Map();
            for (const t of row.tokens) {
                const b = tb[t.global_idx];
                if (b >= 0) {
                    set.add(b);
                    c.set(b, (c.get(b) || 0) + 1);
                    (blockFeats.get(b) || blockFeats.set(b, new Set()).get(b));
                    (t.hash_list || []).forEach(h => blockFeats.get(b).add(h));
                }
            }
            lineBlocks.set(row.line_idx, set);
            set.forEach(b => (blockLines.get(b) || blockLines.set(b, []).get(b)).push(row.line_idx));
            let d = null, best = 0;
            c.forEach((k, b) => { if (k > best) { best = k; d = b; } });
            if (d !== null) { prev = d; conf.set(row.line_idx, c.size > 1 ? 'mixed' : 'pure'); }
            else { d = prev; conf.set(row.line_idx, d === null ? 'none' : 'inherit'); }
            dom.set(row.line_idx, d);
            counts.set(row.line_idx, c);
        }
        return (this._cfgMaps = { lineBlocks, blockLines, rowOf, dom, conf, counts, blockFeats });
    },

    loadCfgPanel() {
        const el = document.getElementById('function-panel-cfg');
        if (!el || this._cfgDone) return;
        const blocks = this.cfg?.blocks || [];
        if (!blocks.length || !this.tokBlock) {
            el.innerHTML = '<p class="xp-hint" style="padding:14px;">This function was analysed before CFG storage; re-analyse the file to see its control-flow graph.</p>';
            return;
        }
        if (blocks.length > this.CFG_MAX_BLOCKS) {
            el.innerHTML = `<p class="xp-hint" style="padding:14px;">${blocks.length} basic blocks: too many to draw (limit ${this.CFG_MAX_BLOCKS}).</p>`;
            return;
        }
        this._cfgDone = true;
        const { blockLines } = this.cfgMaps();
        const pos = new Map(blocks.map((b, k) => [b.i, k]));
        const edges = [];
        blocks.forEach((b, k) => b.out.forEach(o => pos.has(o) && edges.push([k, pos.get(o)])));
        const g = CfgLayout.grid({ nodes: blocks, edges }, { nodes: [], edges: [] }, new Map());
        const NW = 44, NH = 22, ROW = 46, W = g.L.w + 30, H = g.rows * ROW;
        const sc = Math.max(0.4, Math.min(1, ((el.clientWidth || 1200) - 40) * (this.cfgLinesPref() ? 0.5 : 1) / W));
        // ry(row) is the y of a graph row; the first drawing uses even rows, the second lines rows up with the code bands.
        const draw = ry => {
            const cx = id => g.L.x.get(id), at = id => ({ x: cx(id) - NW / 2, y: ry(g.row.get(id)) });
            let svg = '';
            for (const [u, v] of edges) {
                const a = 'r' + u, b = 'r' + v, key = a + '|' + b;
                if (g.back.has(key)) {
                    const p = at(a), q = at(b), s = 26;
                    svg += `<path class="e back" d="M${p.x + NW},${p.y + NH / 2} C${p.x + NW + s},${p.y + NH / 2} ${q.x + NW + s},${q.y + NH / 2} ${q.x + NW},${q.y + NH / 2}"/>`;
                    continue;
                }
                const pts = [{ x: cx(a), y: ry(g.row.get(a)) + NH }]
                    .concat((g.L.chain.get(key) || []).map(d => ({ x: g.L.x.get(d), y: ry(g.L.rowOf.get(d)) + NH / 2 })))
                    .concat([{ x: cx(b), y: ry(g.row.get(b)) }]);
                svg += `<path class="e" d="${CfgLayout.path(pts)}"/>`;
            }
            let nodes = '';
            blocks.forEach((b, k) => {
                const p = at('r' + k), n = (blockLines.get(b.i) || []).length;
                const cls = `k-${escapeAttr(b.kind)}${b.i === this.cfg.entry ? ' k-entry' : ''}`;
                nodes += `<button class="xp-cell xp-cfn ${cls}" style="left:${p.x}px;top:${p.y}px" data-cfb="${Number(b.i)}" title="${escapeAttr(`block ${b.i} · ${b.kind} · ${n} lines · ${b.ops} ops · ${b.start}`)}">${Number(b.i)}</button>`;
            });
            const Hh = ry(g.rows - 1) + NH + 4;
            return `<div class="xp-cfgw" style="width:${Math.round(W * sc)}px;height:${Math.round(Hh * sc)}px"><div class="xp-cfg" id="fn-cfg-graph" style="width:${W}px;height:${Hh}px;transform:scale(${sc})"><svg width="${W}" height="${Hh}">${svg}</svg>${nodes}</div></div>`;
        };
        this.cfgLines = this.cfgLinesPref();
        const order = blocks.map((b, k) => [b, g.row.get('r' + k), g.L.x.get('r' + k)]).sort((a, b) => a[1] - b[1] || a[2] - b[2]).map(x => x[0]);
        el.innerHTML = `<p class="xp-hint">${blocks.length} Ghidra high-pcode blocks. Green outline: entry; tint by kind (conditional, red return, amber switch). Dashed arcs are back edges. Hover or click a block to see its lines, hover or click a line to see its blocks. <label class="cl-lab"><input type="checkbox" id="fn-cfg-lines"${this.cfgLines ? ' checked' : ''}> Lines</label></p>
            <div class="cl-row"><div class="cl-gs${this.cfgLines ? ' cl-sync' : ''}" id="fn-cfg-gscroll">${draw(r => r * ROW)}</div>${this.cfgLines ? `<div class="cl-col" id="fn-cfg-col">${this.cfgColumnHtml(order)}</div>` : ''}</div>`;
        el.querySelector('#fn-cfg-lines').onchange = e => {
            try { localStorage.setItem('fnCfgLines', e.target.checked ? '1' : '0'); } catch (_) {}
            this._cfgDone = false;
            this.loadCfgPanel();
        };
        if (!this._cfgBound) {
            this._cfgBound = true;
            el.addEventListener('mouseover', e => this.cfgHover(e, true));
            el.addEventListener('mouseout', e => this.cfgHover(e, false));
            el.addEventListener('click', e => this.cfgClick(e));
            el.addEventListener('pointerover', e => e.target.closest('#fn-cfg-col') && this.handleHoverMove(e, true));
            el.addEventListener('pointerout', e => e.target.closest('#fn-cfg-col') && this.handleHoverMove(e, false));
            // Code lines -> blocks: hover shows them in the graph, a click on the line number keeps them marked.
            this.scrollEl.addEventListener('mouseover', e => this.cfgLineBlocks(e, false));
            this.scrollEl.addEventListener('mouseout', () => this.cfgMark());
            this.scrollEl.addEventListener('click', e => { if (e.target.closest('.gutter')) this.cfgLineBlocks(e, true); });
        }
        if (this.cfgLines) {
            // Stretch the rows to the code: each row sits at the top of its first band, so the graph is as long as the lines.
            const col = el.querySelector('#fn-cfg-col'), top = new Map();
            blocks.forEach((b, k) => {
                const band = col.querySelector(`.cl-band[data-lb="${Number(b.i)}"]`), r = g.row.get('r' + k);
                if (band) top.set(r, Math.min(top.has(r) ? top.get(r) : Infinity, band.offsetTop / sc));
            });
            const ys = [];
            for (let r = 0; r < g.rows; r++) {
                if (top.has(r)) ys[r] = top.get(r);
                else {
                    let nxt = r + 1;
                    while (nxt < g.rows && !top.has(nxt)) nxt++;
                    const prev = r ? ys[r - 1] : 0, to = top.has(nxt) ? top.get(nxt) : prev + (nxt - r + 1) * ROW;
                    ys[r] = prev + (to - prev) / (nxt - r + 1);
                }
                if (r) ys[r] = Math.max(ys[r], ys[r - 1] + ROW);
            }
            el.querySelector('#fn-cfg-gscroll').innerHTML = draw(r => ys[r]);
        }
        this.cfgSyncBind();
        this.cfgMark();
    },

    // Graph and column scroll together: each band's top lines up with its node, in between they interpolate.
    cfgSyncBind() {
        const g = document.getElementById('fn-cfg-gscroll'), c = document.getElementById('fn-cfg-col');
        if (!g || !c) return;
        // Anchors are measured once per drawing (and after a window resize): measuring hundreds of bands on every scroll event is slow.
        this._cfgAnchors = null;
        if (!this._cfgResizeBound) {
            this._cfgResizeBound = true;
            window.addEventListener('resize', () => { this._cfgAnchors = null; });
        }
        const anchors = () => this._cfgAnchors || (this._cfgAnchors = measure());
        const measure = () => {
            const gt = g.getBoundingClientRect().top;
            const pts = [...c.querySelectorAll('.cl-band')].map(band => {
                const node = band.dataset.lb === undefined ? null : g.querySelector(`[data-cfb="${band.dataset.lb}"]`);
                return { c: band.offsetTop, g: node ? node.getBoundingClientRect().top - gt + g.scrollTop - 4 : 0 };
            }).sort((a, b) => a.c - b.c);
            const cmax = c.scrollHeight - c.clientHeight, gmax = g.scrollHeight - g.clientHeight;
            let top = 0;
            const out = pts.filter(a => a.c < cmax).map(a => ({ c: a.c, g: (top = Math.min(gmax, Math.max(top, a.g))) }));
            return [{ c: 0, g: 0 }, ...out, { c: cmax, g: gmax }];
        };
        const lerp = (x, A, from, to) => {
            for (let i = 0; i < A.length - 1; i++) {
                const a = A[i], b = A[i + 1];
                if (x >= a[from] && x <= b[from]) return b[from] === a[from] ? a[to] : a[to] + (b[to] - a[to]) * (x - a[from]) / (b[from] - a[from]);
            }
            return A[A.length - 1][to];
        };
        let busy = null;
        const follow = (src, dst, from, to) => src.addEventListener('scroll', () => {
            if (busy === src) { busy = null; return; }
            if (src === g && Date.now() < (this._cfgMute || 0)) { this._cfgMute = Date.now() + 150; return; }
            const t = lerp(src.scrollTop, anchors(), from, to);
            if (Math.abs(dst.scrollTop - t) > 1) { busy = dst; dst.scrollTop = t; }
        });
        follow(c, g, 'c', 'g');
        follow(g, c, 'g', 'c');
    },

    cfgLinesPref() {
        try { return localStorage.getItem('fnCfgLines') !== '0'; } catch (_) { return true; }
    },

    // "Code by block": lines grouped under the block they were assigned to, in graph reading order.
    cfgColumnHtml(order) {
        const { blockLines, rowOf, dom, conf, counts, blockFeats } = this.cfgMaps();
        const byBlock = new Map(), loose = [];
        for (const row of this.funcRows) {
            const d = dom.get(row.line_idx);
            if (d === null) loose.push(row.line_idx);
            else (byBlock.get(d) || byBlock.set(d, []).get(d)).push(row.line_idx);
        }
        const known = new Set(order.map(b => b.i));
        const chip = (b, n) => `<button class="cl-chip" data-lo="${Number(b)}" title="also touches block ${Number(b)}">b${Number(b)}${n > 1 ? '&times;' + Number(n) : ''}</button>`;
        const lineHtml = ln => {
            const row = rowOf.get(ln), cf = conf.get(ln), d = dom.get(ln);
            const tag = cf === 'mixed' ? [...counts.get(ln)].filter(([b]) => b !== d).map(([b, n]) => chip(b, n)).join('')
                : cf === 'inherit' ? '<span class="cl-hint" title="no op tokens on this line: assigned to the previous line\'s block">inherited</span>' : '';
            const toks = row.tokens.map(t => window.renderTokenHtml(t, { inlineHoverHandlers: false })).join('');
            return `<div class="cl-line c-${cf}" data-ln="${Number(ln)}"><span class="cl-num">${Number(ln)}</span><span class="cl-code">${toks || ' '}</span><span class="cl-tag">${tag}</span></div>`;
        };
        let html = '';
        if (loose.length) html += `<div class="cl-band cl-none"><div class="cl-bh"><b>no block</b><span>${loose.length} lines before the first op</span></div>${loose.map(lineHtml).join('')}</div>`;
        for (const b of order) {
            const ls = byBlock.get(b.i) || [], mixed = ls.filter(l => conf.get(l) === 'mixed').length, inh = ls.filter(l => conf.get(l) === 'inherit').length;
            const succ = b.out.filter(o => known.has(o)).map(o => 'b' + Number(o)).join(', ');
            const range = ls.length ? `L${ls[0]}&ndash;${ls[ls.length - 1]}` : 'no lines';
            html += `<div class="cl-band" data-lb="${Number(b.i)}"><div class="cl-bh"><b>b${Number(b.i)}</b><span class="cl-k k-${escapeAttr(b.kind)}">${escapeHtml(b.kind)}</span><span>${range}</span><span>${ls.length} lines${mixed ? `, ${mixed} mixed` : ''}${inh ? `, ${inh} inherited` : ''}</span><span>${(blockFeats.get(b.i) || []).size} feat</span><span>${succ ? '&rarr; ' + succ : 'exit'}</span><a href="#" class="cl-open" data-lopen="${Number(b.i)}">open in Code</a></div>${ls.map(lineHtml).join('')}</div>`;
        }
        return html;
    },

    cfgClick(e) {
        const col = e.target.closest('#fn-cfg-col');
        if (!col) {
            const n = e.target.closest('[data-cfb]');
            if (n) this.cfgSelect([Number(n.dataset.cfb)], !this.cfgLines);
            if (n && this.cfgLines) this.cfgScroll(Number(n.dataset.cfb));
            return;
        }
        const open = e.target.closest('[data-lopen]');
        if (open) { e.preventDefault(); this.cfgSelect([Number(open.dataset.lopen)], true); return; }
        if (e.target.closest('.token')) { this.onTokenClick(e); return; }
        const chip = e.target.closest('[data-lo]');
        if (chip) { this.cfgSelect([Number(chip.dataset.lo)]); this.cfgScroll(Number(chip.dataset.lo)); return; }
        const line = e.target.closest('.cl-line');
        const set = line ? this.cfgLineSet(Number(line.dataset.ln)) : e.target.closest('[data-lb]') ? [Number(e.target.closest('[data-lb]').dataset.lb)] : null;
        if (!set) return;
        this.cfgSelect(set);
        this.cfgReveal(set[0]);
    },

    // Bring a block's node to the middle of the graph pane without dragging the code column along.
    cfgReveal(b) {
        const g = document.getElementById('fn-cfg-gscroll'), nd = g?.querySelector(`[data-cfb="${b}"]`);
        if (!nd) return;
        const gr = g.getBoundingClientRect(), nr = nd.getBoundingClientRect();
        this._cfgMute = Date.now() + 600;
        g.scrollTo({ top: nr.top - gr.top + g.scrollTop - g.clientHeight / 2, left: nr.left - gr.left + g.scrollLeft - g.clientWidth / 2, behavior: 'smooth' });
    },

    cfgLineSet(ln) {
        const { dom, lineBlocks } = this.cfgMaps(), d = dom.get(ln);
        return [...new Set([d, ...lineBlocks.get(ln)])].filter(b => b !== null && b !== undefined);
    },

    cfgScroll(b) {
        const col = document.getElementById('fn-cfg-col'), band = col?.querySelector(`.cl-band[data-lb="${b}"]`);
        if (band) col.scrollTo({ top: band.offsetTop - 4, behavior: 'smooth' });
    },

    cfgMark(extra) {
        const marked = new Set([...(this.cfgSel || []), ...(extra || [])]);
        document.querySelectorAll('#fn-cfg-graph .xp-cfpair, #fn-cfg-col .hi, #fn-cfg-col .target-highlight').forEach(x => x.classList.remove('xp-cfpair', 'hi', 'target-highlight'));
        const dom = this._cfgMaps?.dom;
        for (const b of marked) {
            document.querySelector(`#fn-cfg-graph [data-cfb="${b}"]`)?.classList.add('xp-cfpair');
            document.querySelector(`#fn-cfg-col .cl-band[data-lb="${b}"]`)?.classList.add('hi');
        }
        document.querySelectorAll('#fn-cfg-col .cl-line').forEach(l => marked.has(dom.get(Number(l.dataset.ln))) && l.classList.add('target-highlight'));
    },

    cfgLineBlocks(e, keep) {
        const line = e.target.closest('.code-line');
        if (!line || !this._cfgDone) return;
        const blocks = [...(this.cfgMaps().lineBlocks.get(parseInt(line.querySelector('.line-num')?.innerText)) || [])];
        if (keep) { this.cfgSel = blocks; this.cfgMark(); } else this.cfgMark(blocks);
    },

    // Mark blocks in the graph; with open, show their lines highlighted in the Code tab.
    cfgSelect(blocks, open) {
        this.cfgSel = blocks;
        this.cfgMark();
        if (!open) return;
        const { blockLines } = this.cfgMaps();
        const lines = blocks.flatMap(b => blockLines.get(b) || []).sort((a, b) => a - b);
        window.targetLineSet = new Set(lines);
        document.querySelectorAll('.cfg-tip').forEach(x => x.remove());
        this.switchTab('code');
        if (!lines.length) return;
        // Drop the cached line elements so renderRows rebuilds them with target-highlight.
        this.vContentEl.innerHTML = '';
        const idx = this.funcRows.findIndex(r => r.line_idx === lines[0]);
        this.scrollEl.scrollTop = Math.max(0, idx * this.rowH - this.scrollEl.clientHeight / 3);
        this.onScroll();
    },

    cfgHover(e, on) {
        const lb = e.target.closest('#fn-cfg-col [data-lb], #fn-cfg-col .cl-line, #fn-cfg-col [data-lo]');
        if (lb) {
            if (lb.contains(e.relatedTarget)) return;
            const o = lb.closest('[data-lo]'), l = lb.closest('.cl-line'), band = lb.closest('[data-lb]');
            this.cfgMark(!on ? [] : o ? [Number(o.dataset.lo)] : l ? this.cfgLineSet(Number(l.dataset.ln)) : [Number(band.dataset.lb)]);
            return;
        }
        const n = e.target.closest('[data-cfb]');
        if (!n || n.contains(e.relatedTarget)) return;
        document.querySelectorAll('.cfg-tip').forEach(x => x.remove());
        this.cfgMark();
        if (!on) return;
        const b = Number(n.dataset.cfb), { blockLines, rowOf } = this.cfgMaps();
        this.cfgMark([b]);
        const lines = (blockLines.get(b) || []).map(i => {
            const row = rowOf.get(i);
            return `${String(i).padStart(3)}  ${row.tokens.map(t => (window.renderTokenHtml ? window.renderTokenHtml(t, {}) : escapeHtml(t.text))).join('')}`;
        });
        const tip = document.createElement('div');
        tip.className = 'xp-cfgtip cfg-tip';
        tip.innerHTML = `<div class="xp-cfgpane"><div class="xp-ph">block ${b} &middot; ${lines.length} lines</div><pre class="c-code-container">${lines.join('\n') || 'no decompiled lines'}</pre></div>`;
        document.body.appendChild(tip);
        const r = tip.getBoundingClientRect();
        tip.style.left = Math.max(4, Math.min(e.clientX + 14, innerWidth - r.width - 8)) + 'px';
        tip.style.top = Math.max(4, Math.min(e.clientY + 14, innerHeight - r.height - 8)) + 'px';
    },

    // ---- head, tabs in the URL hash, rail ----
    HASH_TABS: { overview: 'overview', code: 'code', similar: 'neighbors', calls: 'callgraph', cfg: 'cfg', strings: 'strings' },

    /** `#similar` -> neighbors; `#L42` (a line link) -> code. */
    tabFromHash() {
        const h = window.location.hash.slice(1);
        if (/^L\d/.test(h)) return 'code';
        return this.HASH_TABS[h] || '';
    },

    setHash(tabId) {
        const name = tabId === 'overview' ? '' : Object.keys(this.HASH_TABS).find(k => this.HASH_TABS[k] === tabId);
        const keep = tabId === 'code' && /^#L\d/.test(window.location.hash);
        if (keep) return;
        const url = window.location.pathname + window.location.search + (name ? `#${name}` : '');
        window.history.replaceState(window.history.state, '', url);
    },

    fillHead(m, collection, md5, address) {
        document.getElementById('function-page-name').innerHTML = FnCards.sigTokens(m);
        const best = FnCards.best(m.clusters);
        document.getElementById('function-page-chips').innerHTML = best ? EntityRenderer.renderClusterCard([best]) : '';
        document.getElementById('function-page-file').innerHTML = `${EntityRenderer.renderFileName(m.file_name, md5, collection)} <span class="mono dim">@ ${escapeHtml(address)}</span>`;
    },

    openFile(e) {
        const m = this.meta || {};
        openFileDetails(this.params.collection || '', this.params.md5 || this.params.file_md5, m.file_name || '', e);
    },

    addToDiff() { window.addToDiff(window.currentFuncId, window.currentFuncName); },

    toggleRail() {
        this.railOn = !this.railOn;
        try { localStorage.setItem('fnRail', this.railOn ? '1' : '0'); } catch (e) { /* storage blocked */ }
        this.applyRail();
    },
    applyRail() {
        const has = this.tab === 'overview' || this.tab === 'code';
        const rail = document.getElementById('fn-rail'), btn = document.getElementById('fn-rail-btn');
        if (rail) rail.style.display = has && this.railOn ? 'flex' : 'none';
        if (btn) { btn.setAttribute('aria-pressed', String(this.railOn)); btn.parentElement.hidden = !has; }
    },

    // ---- Overview: cards from what the code route already returned, plus three light reads ----
    fillOverview(m, collection, md5, address) {
        const fid = window.currentFuncId;
        const set = (id, html) => { const el = document.getElementById(id); if (el) el.innerHTML = html; };
        FnCards.setRows('fn-ov', this.funcRows);
        set('fn-ov-code', FnCards.codePreview(this.funcRows, { id: 'fn-ov', open: "FunctionView.switchTab('code')", copy: 'FunctionView.copyFunctionCode(this)' }));
        const peek = document.getElementById('fn-ov-code');
        if (peek) {
            peek.addEventListener('pointerover', e => this.handleHoverMove(e, true));
            peek.addEventListener('pointerout', e => this.handleHoverMove(e, false));
            peek.addEventListener('click', e => this.onTokenClick(e));
            peek.addEventListener('pointermove', e => {
                if (this.tooltipEl.style.display === 'block') {
                    this.tooltipEl.style.left = (e.clientX + 15) + 'px';
                    this.tooltipEl.style.top = (e.clientY + 15) + 'px';
                }
            });
        }
        const rail = document.getElementById('fn-rail');
        if (rail) rail.innerHTML = FnCards.rail(m, fid, collection);
        const best = FnCards.best(m.clusters);
        set('fn-ov-tree', FnCards.tree(null, best));
        set('fn-ov-timeline', FnCards.head('fa-solid fa-clock-rotate-left', 'Cluster timeline') + (best ? '<div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i></div>' : FnCards.empty('Not in a cluster.')));
        set('fn-ov-similar', FnCards.similar([], fid));
        set('fn-ov-spread', FnCards.spread([], fid));
        set('fn-ov-origin', FnCards.origin(null, m));
        set('fn-ov-strings', FnCards.strings(null, "FunctionView.switchTab('strings')"));
        set('fn-ov-caps', FnCards.caps(m));
        set('fn-ov-features', FnCards.features(m, fid));
        this.loadOverviewExtras(m, collection, md5, address, best);
    },

    async loadOverviewExtras(m, collection, md5, address, best) {
        const set = (id, html) => { const el = document.getElementById(id); if (el) el.innerHTML = html; };
        const fid = window.currentFuncId;
        const alive = () => this.id && document.getElementById('fn-ov-tree');
        const q = new URLSearchParams({ collection, md5, address });
        if (best) q.set('cluster_id', best.cluster_id);
        const pool = window.getRoutingState?.()?.pool;
        if (pool) q.set('pool', pool);
        fetch(`/api/function/context?${q}`).then(r => r.ok ? r.json() : null).then(ctx => {
            if (!alive() || !ctx) return;
            set('fn-ov-origin', FnCards.origin(ctx.origin, m));
            if (ctx.cluster) set('fn-ov-timeline', FnCards.timeline(ctx.cluster, true, 'fn-ov-timeline'));
        }).catch(console.error);
        if (best) {
            const cq = new URLSearchParams({ collection, slice: best.cluster_uuid, up: '3', down: '1', width: '8' });
            fetch(`/api/cluster/list?${cq}`).then(r => r.ok ? r.json() : null).then(d => {
                if (alive() && d) set('fn-ov-tree', FnCards.tree(d.results || [], best));
            }).catch(console.error);
        }
        const sq = new URLSearchParams({ md5, address, collection, min_score: window.defaultMinScore ? window.defaultMinScore() : '0.9', limit: '30', use_cache: 'true' });
        fetch(`/api/similarity/search?${sq}`).then(r => r.ok ? r.json() : null).then(d => {
            if (!alive() || !d) return;
            const items = d.pairs || d.items || d.results || [];
            set('fn-ov-similar', FnCards.similar(items, fid, d.total, "FunctionView.switchTab('neighbors')"));
            set('fn-ov-spread', FnCards.spread(items, fid));
        }).catch(console.error);
        fetch(`/api/strings/function?${new URLSearchParams({ collection, md5, addr: address })}`).then(r => r.ok ? r.json() : null).then(d => {
            if (alive() && d) set('fn-ov-strings', FnCards.strings(d.strings || [], "FunctionView.switchTab('strings')"));
        }).catch(console.error);
    },

    switchTab(tabId, fromHash) {
        this.tab = tabId;
        document.querySelectorAll('#function-view-tabs .bsim-tab').forEach(btn => btn.classList.remove('active'));
        document.querySelectorAll('.function-view-panel').forEach(panel => panel.style.display = 'none');

        const btn = document.getElementById(`function-tab-btn-${tabId}`);
        if (btn) btn.classList.add('active');

        const panel = document.getElementById(`function-panel-${tabId}`);
        if (panel) panel.style.display = (tabId === 'code') ? 'flex' : 'block';

        if (!fromHash) this.setHash(tabId);
        this.applyRail();
        if (tabId === 'code') {
            this.onScroll();
            this.scrollToLine();
            if (this.vContentEl) this.vContentEl.focus({ preventScroll: true });
        }
        if (tabId === 'neighbors') {
            this.loadNeighborsPanel();
            const box = document.getElementById('fn-nbr-fbox');
            if (box && window.UI && UI.FilterBox) UI.FilterBox.bind(box, document.getElementById('function-panel-neighbors'), 'function-neighbors');
        }
        if (tabId === 'callgraph') this.loadCallGraphPanel();
        if (tabId === 'cfg') this.loadCfgPanel();
        if (tabId === 'strings') this.loadStringsPanel();
    },

    async loadStringsPanel() {
        if (this.stringsLoaded) return;
        const body = document.getElementById('fn-str-body');
        const md5 = this.params.md5 || this.params.file_md5;
        const qs = new URLSearchParams({ collection: this.params.collection, md5, addr: this.params.address });
        try {
            const res = await fetch(`/api/strings/function?${qs}`);
            const data = await res.json();
            if (!res.ok) throw new Error(data.error || 'Failed to load strings');
            this.stringsLoaded = true;
            this.fillStringsCount(data.strings.length);
            body.innerHTML = data.strings.length
                ? TableRenderers.renderFileStrings(data.strings, { collection: this.params.collection, md5, noRefs: true })
                : '<tr><td colspan="7" style="text-align: center; color: var(--dim); padding: 20px;">No strings referenced by this function.</td></tr>';
            if (window.TableSelection) new window.TableSelection('fn-str-table');
        } catch (err) {
            body.innerHTML = `<tr><td colspan="7" style="text-align: center; color:#f92672; padding: 20px;">${escapeHtml(err.message)}</td></tr>`;
        }
    },

    fillStringsCount(n) {
        const count = document.getElementById('fn-str-count');
        if (count) { count.textContent = n; document.getElementById('fn-str-count-wrap').style.display = ''; }
    },

    async loadCallGraphPanel() {
        if (this.callGraphLoaded) return;
        this.callGraphLoaded = true;

        const loader = document.getElementById('fn-cg-loader');
        const container = document.getElementById('fn-cg-container');

        try {
            loader.style.display = 'none';
            container.style.display = 'block';

            this.graphController = new PivotickGraphController(container, {
                collection: this.params.collection,
                onExpandedChange: (list) => this.renderExpandedList(list),
            });
            await this.graphController.addFunction(this.id, { asCenter: true });
        } catch (err) {
            console.error(err);
            loader.innerHTML = `<i class="fa-solid fa-triangle-exclamation" style="color:#f92672;"></i> ${err.message}`;
        }
    },

    async toggleSimilarityEdges(show) {
        if (!this.graphController) return;
        await this.graphController.toggleSimilarity(show);
    },

    async toggleClusterByBinary(enabled) {
        if (!this.graphController) return;
        await this.graphController.toggleClustering(enabled);
    },

    // Mirrors PivotickGraphController's tracked expanded-node set into the
    // side list -- called on every expand/collapse/remove so the list never
    // drifts from what's actually pinned open on the graph.
    renderExpandedList(list) {
        const el = document.getElementById('fn-cg-expanded-list');
        if (!el) return;
        if (!list.length) {
            el.innerHTML = `<div style="color:var(--dim); font-style:italic;">None yet -- click a node to expand it.</div>`;
            return;
        }
        el.innerHTML = list.map(n => `
            <div style="display:flex; align-items:center; justify-content:space-between; gap:4px; background:var(--card-bg,#222); border-radius:4px; padding:4px 6px;">
                <span style="overflow:hidden; text-overflow:ellipsis; white-space:nowrap; font-family:monospace;" title="${escapeAttr(n.name)}">${escapeHtml(n.name)}</span>
                <button onclick="FunctionView.removeExpanded(${escapeAttr(jsString(n.id))})" title="Collapse this function" style="flex-shrink:0; border:none; background:none; color:var(--dim); cursor:pointer; padding:0 2px; font-size:0.9rem; line-height:1;">&times;</button>
            </div>
        `).join('');
    },

    removeExpanded(id) {
        if (!this.graphController) return;
        this.graphController.removeExpanded(id);
    },

    // Fetches a single function's current BSimVis notes and concatenates them
    // into the markdown content of one Pivotick note bubble. Single source of
    // truth for "what should this function's graph note bubble say right
    // now" -- used both to seed a freshly-built graph and to live-refresh an
    // already-open one when the BSimVis Notes panel changes something.
    async fetchNoteContent(funcId) {
        const apiParamsFn = window.getApiParams || (window.parent && window.parent.getApiParams);
        if (!apiParamsFn) return null;
        const collection = window.getCollectionFromId ? window.getCollectionFromId(funcId) : (this.params.collection || '');
        try {
            const apiParams = apiParamsFn(collection);
            const res = await fetch(`/api/notes/list?${apiParams}&func_id=${encodeURIComponent(funcId)}`);
            const data = await res.json();
            if (data.status !== 'success' || !data.notes || !data.notes.length) return null;
            return data.notes.map(nt => `**${nt.owner}**: ${nt.text}`).join('\n\n---\n\n');
        } catch (e) { return null; }
    },

    // Fetches existing BSimVis notes for each visible node and turns them into
    // Pivotick's native canvas notes (attachedElement links a note bubble to a
    // node) so notes show up right on the graph instead of only in the side panel.
    async fetchGraphNotes(entries) {
        const targets = entries.filter(n => n.data.kind !== 'external');
        const results = await Promise.all(targets.map(async n => {
            const content = await this.fetchNoteContent(n.id);
            if (!content) return null;
            return { id: `bsimnote:${n.id}`, attachedElement: { type: 'node', id: n.id }, content, color: '#ffd700' };
        }));
        return results.filter(Boolean);
    },

    // Pivotick's own note bubbles are a first-class canvas feature (drag, edit,
    // markdown render) separate from the BSimVis notes side panel. Forward edits
    // made in the graph back into the same /api/notes/* store so both surfaces
    // read from one source of truth instead of drifting apart.
    wireNoteSync(pInstance) {
        if (!pInstance || typeof pInstance.on !== 'function') return;
        let timer = null;
        const forward = (note) => {
            const funcId = note?.attachedElement?.id;
            if (!funcId || typeof note.content !== 'string') return;
            clearTimeout(timer);
            timer = setTimeout(async () => {
                const collection = window.getCollectionFromId ? window.getCollectionFromId(funcId) : (this.params.collection || '');
                try {
                    await fetch('/api/notes/add', {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({ collection, func_id: funcId, text: note.content, owner: 'user' }),
                    });
                    if (window.refreshFunctionRow) window.refreshFunctionRow(funcId);
                } catch (e) { console.error('Failed to sync graph note to BSimVis notes:', e); }
            }, 600);
        };
        pInstance.on('noteChange', forward);
        pInstance.on('noteAdd', forward);
    },

    LEGEND_ITEMS: [
        { color: 'var(--accent, #04d9ff)', label: 'Center function' },
        { color: 'var(--dim, #888)', label: 'External' },
        { color: '#ae81ff', label: 'Similar to — % on edge', dashed: true },
        { note: 'Other node colors = binary (same color = same file)' },
    ],

    renderLegendHTML() {
        return this.LEGEND_ITEMS.map(i => i.note
            ? `<span style="white-space:nowrap; opacity:0.75;">${escapeHtml(i.note)}</span>`
            : `<span style="display:flex; align-items:center; gap:4px; white-space:nowrap;">
                <span style="width:10px; height:${i.dashed ? '0' : '10px'}; ${i.dashed ? `border-top:2px dashed ${i.color};` : `border-radius:50%; background:${i.color};`}"></span>
                ${escapeHtml(i.label)}
            </span>`).join('');
    },

    renderEdgeLabel() {
        // Pivotick's defaultEdgeRender always allocates a label foreignObject
        // whenever renderLabel is configured at all, regardless of what it
        // returns -- an empty Element is what actually collapses the box to
        // 0x0 (a returned '' or null still leaves a text node, which fails
        // the auto-measure's Element check and leaves the box at its
        // default size). Score pills read as noise on a dense graph; drop
        // them entirely per explicit request.
        return document.createElement('span');
    },

    // `more` (from PivotickGraphController._applyCallGraphTruncation /
    // _discoverSimilar) is how many callers/callees/similar matches the
    // backend had beyond what got pulled into the graph -- MAX_CALL_CHILDREN_PER_SIDE
    // and MAX_SIMILAR_PER_NODE cap what one click adds so a hub function
    // doesn't dump hundreds of nodes into the simulation at once, but the
    // user still needs to see that the list wasn't the whole picture.
    callGraphMoreBadgeHtml(more) {
        if (!more) return '';
        const parts = [];
        if (more.callers) parts.push(`${more.callers} more caller${more.callers === 1 ? '' : 's'}`);
        if (more.callees) parts.push(`${more.callees} more callee${more.callees === 1 ? '' : 's'}`);
        if (more.similar) parts.push(`${more.similar} more similar match${more.similar === 1 ? '' : 'es'}`);
        if (!parts.length) return '';
        const msg = `Not all shown: ${parts.join(', ')}. Re-expand after raising the limit, or check the Similar tab.`;
        const onclick = `event.stopPropagation(); window.showToast && window.showToast(${jsString(msg)}, 'info');`;
        return `<div onclick="${escapeAttr(onclick)}" title="${escapeAttr(msg)}" style="white-space:nowrap; overflow:hidden; text-overflow:ellipsis; color:var(--accent,#04d9ff); opacity:0.85; font-size:8.5px; margin-top:2px; cursor:help;"><i class="fa-solid fa-circle-plus" style="margin-right:3px;"></i>${escapeHtml(parts.join(', '))}</div>`;
    },

    callGraphRenderNode(raw, kind, more) {
        if (kind === 'binary-cluster') {
            const hasRealName = raw?.file_name && raw.file_name !== raw?.file_md5;
            const label = escapeHtml(hasRealName ? raw.file_name : (raw?.file_md5 || '').slice(0, 10) || 'binary');
            const color = (raw?.file_md5 && window.getMd5Color) ? window.getMd5Color(raw.file_md5) : 'var(--accent, #04d9ff)';
            const div = document.createElement('div');
            div.style.cssText = `padding:6px 10px; border-radius:8px; border:2px dashed ${color}; background:var(--card-bg, #222); font:11px/1.3 monospace; color:${color}; font-weight:bold; white-space:nowrap;`;
            div.textContent = label;
            return div;
        }

        const name = escapeHtml(raw?.name || (raw?.id || '').split(':').pop() || '?');
        // Caller/callee/similar/added used to get distinct colors, but once a
        // node can itself be expanded there's no fixed "reference point" left
        // for those labels to mean anything -- color by binary instead (same
        // md5 -> same color, matching every other graph in the app), and
        // reserve a fixed color for the two kinds that stay meaningful
        // regardless of expansion: the center function and external calls.
        const border = kind === 'self' ? 'var(--accent, #04d9ff)'
            : kind === 'external' ? 'var(--dim, #888)'
            : (raw?.file_md5 && window.getMd5Color) ? window.getMd5Color(raw.file_md5) : '#fff';
        const lineCss = 'white-space:nowrap; overflow:hidden; text-overflow:ellipsis;';
        const fileName = raw?.file_name ? escapeHtml(raw.file_name) : '';
        const fileHtml = fileName ? `<div style="${lineCss} color:var(--dim,#888); opacity:0.75; font-size:8.5px; margin-top:1px;"><i class="fa-solid fa-file-binary" style="margin-right:3px;"></i>${fileName}</div>` : '';
        const div = document.createElement('div');
        // Wide enough that a typical name+signature fits without truncating --
        // still fixed-width (not auto) since Pivotick derives its edge-attachment
        // radius from max(width,height)/2, so a wildly variable box width throws
        // off the anchor point on tall/short neighbors.
        div.style.cssText = `width:190px; padding:5px 8px; border-radius:8px; border-left:3px solid ${border}; background:var(--card-bg, #222); font:12px/1.35 monospace; cursor:pointer; box-shadow:0 1px 3px rgba(0,0,0,0.4);`;

        if (!raw || raw.is_external) {
            div.innerHTML = `<div style="${lineCss} color:${border}; font-weight:bold;">${name}${nameBadge(raw)}</div>${raw?.is_external ? `<div style="${lineCss} color:var(--dim,#888); font-size:9px;">EXT</div>` : ''}`;
            return div;
        }

        const params = (raw.parameters || []).map(p => (typeof p === 'object' && p !== null) ? (p.name || '...') : p);
        const paramHtml = params.map(p => `<span style="color:#ae81ff;">${escapeHtml(p)}</span>`).join('<span style="color:#fff;">, </span>');
        const nsHtml = raw.namespace ? `<span style="color:#fff; opacity:0.8;">${escapeHtml(raw.namespace)}::</span>` : '';
        const retHtml = raw.return_type ? `<span style="color:#ae81ff; opacity:0.85; font-size:9.5px;">${escapeHtml(raw.return_type)}</span>` : '';

        div.innerHTML = `<div style="${lineCss} color:${border}; font-weight:bold; font-size:12px;">${nsHtml}${name}${nameBadge(raw)}</div>`
            + `<div style="${lineCss} font-size:9.5px;">${retHtml} <span style="color:#fff; opacity:0.7;">(</span>${paramHtml}<span style="color:#fff; opacity:0.7;">)</span></div>`
            + fileHtml
            + this.callGraphMoreBadgeHtml(more);
        return div;
    },

    async loadNeighborsPanel() {
        if (this.neighborsLoaded) return;
        this.neighborsLoaded = true;

        const poolId = window.getRoutingState ? window.getRoutingState().pool : null;
        const scopeEl = document.getElementById('fn-nbr-scope');
        if (scopeEl) scopeEl.value = poolId ? 'pool' : 'collection';
        this.renderAllNeighborPills();

        await this.searchNeighbors();
    },

    debounceNeighborsSearch() {
        if (this.neighborsDebounceTimer) clearTimeout(this.neighborsDebounceTimer);
        this.neighborsDebounceTimer = setTimeout(() => this.searchNeighbors(), 400);
    },

    /**
     * Fill the Similar tab's count without loading the panel -- limit=0 returns
     * an empty page and a correct total. The count used to appear only once the
     * tab had been opened, so the number that tells you whether it is worth
     * opening was behind opening it.
     */
    async loadNeighborCount() {
        try {
            const collection = this.params.collection || '';
            const file_md5 = this.params.md5 || this.params.file_md5;
            const address = this.params.address;
            if (!file_md5 || !address) return;

            const qs = new URLSearchParams();
            qs.set('md5', file_md5);
            qs.set('address', address);
            const poolId = window.getRoutingState ? window.getRoutingState().pool : null;
            if (poolId) qs.set('pool', poolId); else qs.set('collection', collection);
            qs.set('min_score', window.defaultMinScore ? window.defaultMinScore() : '0.9');
            const scoreAxis = document.getElementById('fn-nbr-score-axis')?.value || 'overall';
            if (scoreAxis !== 'overall') qs.set('score_axis', scoreAxis);
            qs.set('limit', '0');
            // /api/similarity/search runs a Lua script, and kvrocks serialises
            // every EVAL behind one global lock, so this must not be a fresh
            // search on every function view. A count badge can be an hour stale.
            qs.set('use_cache', 'true');

            const res = await fetch(`/api/similarity/search?${qs.toString()}`);
            if (!res.ok) return;
            const data = await res.json();

            const countEl = document.getElementById('fn-nbr-count');
            const countWrap = document.getElementById('fn-nbr-count-wrap');
            if (countEl && data.total !== undefined) countEl.innerText = data.total.toLocaleString();
            if (countWrap) countWrap.style.display = 'inline';
        } catch (e) { /* the tab still works without its count */ }
    },

    async searchNeighbors() {
        const tbody = document.getElementById('fn-nbr-results-tbody');
        if (!tbody) return;
        tbody.innerHTML = '<tr><td colspan="11" style="text-align: center; color: var(--dim); padding: 20px;"><i class="fa-solid fa-spinner fa-spin"></i> Loading similar functions...</td></tr>';

        const collection = this.params.collection || '';
        const file_md5 = this.params.md5 || this.params.file_md5;
        const address = this.params.address;
        const poolId = window.getRoutingState ? window.getRoutingState().pool : null;
        const scope = document.getElementById('fn-nbr-scope')?.value || (poolId ? 'pool' : 'collection');

        const qs = new URLSearchParams();
        qs.set('md5', file_md5);
        qs.set('address', address);
        if (scope === 'pool' && poolId) qs.set('pool', poolId);
        else qs.set('collection', collection);

        const scoreAxis = document.getElementById('fn-nbr-score-axis')?.value || 'overall';
        if (scoreAxis !== 'overall') qs.set('score_axis', scoreAxis);
        // Function edges really are built at similarity.min_score, so inheriting
        // it here shows exactly what was computed.
        qs.set('min_score', document.getElementById('fn-nbr-min-score')?.value
            || (window.defaultMinScore ? window.defaultMinScore() : '0.9'));
        qs.set('min_cohesion', document.getElementById('fn-nbr-min-cohesion')?.value || '0.5');
        qs.set('min_features', document.getElementById('fn-nbr-min-features')?.value || '0');

        const setIfVal = (id, key) => {
            const v = document.getElementById(id)?.value;
            if (v) qs.set(key, v);
        };
        setIfVal('fn-nbr-q', 'q');
        setIfVal('fn-nbr-max-score', 'max_score');
        setIfVal('fn-nbr-cross-binary', 'cross_binary');
        setIfVal('fn-nbr-name', 'name');
        setIfVal('fn-nbr-namespace', 'namespace');
        setIfVal('fn-nbr-ret-type', 'ret_type');
        setIfVal('fn-nbr-cluster', 'cluster_uuid');
        setIfVal('fn-nbr-cluster-name', 'cluster_name');
        setIfVal('fn-nbr-note-owner', 'note_owner');
        setIfVal('fn-nbr-file-name', 'file_name');
        setIfVal('fn-nbr-language', 'language');
        qs.set('limit', document.getElementById('fn-nbr-limit')?.value || '50');

        const tagList = (id) => (document.getElementById(id)?.value || '').split(',').map(s => s.trim()).filter(Boolean);
        tagList('fn-nbr-func-tag').forEach(t => qs.append('func_tag', t));
        tagList('fn-nbr-exclude-func-tag').forEach(t => qs.append('exclude_func_tag', t));

        try {
            let [res, live] = await Promise.all([
                fetch(`/api/similarity/search?${qs.toString()}`),
                this.nbrLive ? this.fetchLiveNeighbors(qs, collection, scope === 'pool' ? poolId : null) : null,
            ]);
            if (!res.ok) throw new Error("Neighbors search failed");
            const data = await res.json();
            // Lite collection: no stored edge search, live discovery lists them.
            if (data.function_search === false && !live) {
                live = await this.fetchLiveNeighbors(qs, collection, scope === 'pool' ? poolId : null, true);
            }
            let items = data.pairs || data.items || data.results || [];
            let total = data.total ?? items.length;
            if (live && live.pairs.length) {
                // Stored rows win: discover already leaves stored pairs out, this
                // only guards against an edge saved between the two requests.
                const anchor = live.pairs[0].id1;
                const shown = new Set(items.map(p => p.id1 === anchor ? p.id2 : p.id1));
                const fresh = live.pairs.filter(p => !shown.has(p.id2));
                items = items.concat(fresh).sort((a, b) => b.score - a.score);
                total += live.total;
            }
            const html = window.renderTopCorrelations ? window.renderTopCorrelations(items, {}, file_md5, address) : '';
            tbody.innerHTML = html || '<tr><td colspan="11" style="text-align: center; color: var(--dim); padding: 20px;">No similar functions found.</td></tr>';
            const countEl = document.getElementById('fn-nbr-count');
            if (countEl) countEl.innerText = total;
            const countWrap = document.getElementById('fn-nbr-count-wrap');
            if (countWrap) countWrap.style.display = 'inline';
            if (window.TableSelection) new window.TableSelection('fn-nbr-results-table');
        } catch (e) {
            console.error(e);
            tbody.innerHTML = `<tr><td colspan="11" style="text-align: center; color:#f92672; padding: 20px;"><i class="fa-solid fa-circle-exclamation"></i> Error loading similar functions: ${e.message}</td></tr>`;
        }
    },

    /**
     * Live (below-threshold) partners for the Similar tab: the stored-search
     * query with the anchor's collection, the Score min only when it is below
     * the build threshold (the server clamps it to the discovery floor).
     * Returns {pairs, total} or null, and writes the outcome to the status line.
     */
    async fetchLiveNeighbors(qs, collection, poolId, keepMin = false) {
        const status = document.getElementById('fn-nbr-live-status');
        const liveQs = new URLSearchParams(qs);
        liveQs.set('collection', collection);
        liveQs.set('same_file', '1');
        if (poolId) liveQs.set('pool', poolId); else liveQs.delete('pool');
        const buildMin = parseFloat(window.defaultMinScore ? window.defaultMinScore() : '0.9');
        if (!keepMin && !(parseFloat(liveQs.get('min_score')) < buildMin)) liveQs.delete('min_score');
        try {
            const res = await fetch(`/api/similarity/discover?${liveQs.toString()}`);
            const data = await res.json();
            if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
            if (data.below_min_features && data.pairs && data.pairs.length) {
                if (status) status.textContent = `Under ${data.min_features} features: ${data.total} FunctionID hash match${data.total === 1 ? '' : 'es'}, not saved`;
                return { pairs: data.pairs, total: data.total || 0 };
            }
            if (data.below_min_features) {
                if (status) status.textContent = `Under ${data.min_features} features: matched by FunctionID hash only, no BSim discovery.`;
                return null;
            }
            if (status) status.innerHTML = `<i class="fa-solid fa-satellite-dish"></i> ${data.total} live match${data.total === 1 ? '' : 'es'} from ${Number(data.min_score).toFixed(2)} (floor ${Number(data.floor).toFixed(2)}), not saved`;
            return { pairs: data.pairs || [], total: data.total || 0 };
        } catch (e) {
            if (status) status.textContent = `Live discovery failed: ${e.message}`;
            return null;
        }
    },

    /** Source pill: 'live' adds live (below-threshold) rows to the stored ones. */
    setLive(on) {
        this.nbrLive = on;
        const bar = document.getElementById('fn-nbr-live-bar');
        if (bar) bar.style.display = on ? 'flex' : 'none';
        const status = document.getElementById('fn-nbr-live-status');
        if (status && !on) status.textContent = '';
        // Drop Score min to the discovery floor while live is on, so a saved
        // (sub-threshold) edge stays visible as a stored row after the refresh.
        const minEl = document.getElementById('fn-nbr-min-score');
        const buildMin = window.defaultMinScore ? window.defaultMinScore() : '0.9';
        const floor = String(window.APP_CONFIG?.similarity?.discovery_min_score ?? 0.5);
        if (minEl) {
            if (this.nbrLive && !(parseFloat(minEl.value) < parseFloat(buildMin))) minEl.value = floor;
            else if (!this.nbrLive && minEl.value === floor) minEl.value = buildMin;
        }
    },

    /** Partner ids of the live rows in the table selection. */
    selectedLivePartners() {
        const sel = new Set(window.getSelectedTableIds ? window.getSelectedTableIds() : []);
        return [...document.querySelectorAll('#fn-nbr-results-tbody tr[data-live="1"]')]
            .filter(tr => sel.has(tr.dataset.id))
            .map(tr => tr.dataset.id2);
    },

    /** Save live rows as real edges: `ids` given (context menu) or the selected rows. */
    async saveDiscovered(ids) {
        const status = document.getElementById('fn-nbr-live-status');
        const partnerIds = ids || this.selectedLivePartners();
        if (!partnerIds.length) {
            const msg = 'Select live rows first (click, shift/ctrl-click or drag).';
            if (typeof showToast === 'function') showToast(msg, 'warning');
            else if (status) status.textContent = msg;
            return;
        }
        const poolId = window.getRoutingState ? window.getRoutingState().pool : null;
        const scope = document.getElementById('fn-nbr-scope')?.value || (poolId ? 'pool' : 'collection');
        const body = {
            collection: this.params.collection || '',
            md5: this.params.md5 || this.params.file_md5,
            address: this.params.address,
            partner_ids: partnerIds,
        };
        if (scope === 'pool' && poolId) body.pool = poolId;
        try {
            const res = await fetch('/api/similarity/discover/persist', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(body),
            });
            const data = await res.json();
            if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
            const saved = (data.saved || []).length;
            const skipped = (data.skipped || []).length;
            await this.searchNeighbors();
            const msg = `Saved ${saved} edge${saved === 1 ? '' : 's'} (tag: discovered)${skipped ? `, skipped ${skipped}: ${[...new Set(data.skipped.map(s => s.reason))].join(', ')}` : ''}`;
            if (typeof showToast === 'function') showToast(msg, saved ? 'success' : 'warning');
            else if (status) status.textContent = msg;
        } catch (e) {
            if (typeof showToast === 'function') showToast(`Save failed: ${e.message}`, 'error');
            else if (status) status.textContent = `Save failed: ${e.message}`;
        }
    },

    // Generic pill group: [{v, label, icon, disabled}], one hidden input holds
    // the active value, one container div renders the pills. Shared shape for
    // Scope/Scoring Metric/Cross Binary/Match Mode -- none of these carry counts
    // (unlike bin-sim's Scoring Metric cards), so no extra fetches here.
    renderNeighborPillGroup(inputId, containerId, options, color) {
        const el = document.getElementById(containerId);
        if (!el || !window.binSimPillStyle) return;
        const active = document.getElementById(inputId)?.value ?? '';
        el.innerHTML = options.map(o => `<span class="bsim-tag-pill" style="${window.binSimPillStyle(o.v === active, color)}${o.disabled ? ' opacity:0.4; cursor:not-allowed;' : ''}" title="${escapeAttr(o.label)}" ${o.disabled ? '' : `onclick="FunctionView.setNeighborPill('${inputId}', '${containerId}', '${o.v}')"`}><i class="${o.icon}"></i>${o.label}</span>`).join('');
    },

    setNeighborPill(inputId, containerId, value) {
        const el = document.getElementById(inputId);
        if (el) el.value = value;
        if (inputId === 'fn-nbr-score-axis') {
            this.params.score_axis = value;
            const params = new URLSearchParams(window.location.search);
            if (value === 'overall') params.delete('score_axis'); else params.set('score_axis', value);
            window.history.replaceState(window.history.state, '', window.location.pathname + (params.toString() ? `?${params}` : '') + window.location.hash);
        }
        if (inputId === 'fn-nbr-source') {
            this.setLive(value === 'live');
            this.renderNeighborPillGroup(inputId, containerId, this.SOURCE_OPTIONS, '#ae81ff');
        }
        if (inputId === 'fn-nbr-scope') this.renderScopePills();
        else if (inputId === 'fn-nbr-score-axis') this.renderNeighborPillGroup(inputId, containerId, this.SCORE_AXIS_OPTIONS, 'var(--info, #3b82f6)');
        else if (inputId === 'fn-nbr-cross-binary') this.renderNeighborPillGroup(inputId, containerId, this.CROSS_BINARY_OPTIONS, 'var(--warning, #d97706)');
        this.searchNeighbors();
    },

    SCORE_AXIS_OPTIONS: [
        { v: 'overall', label: 'Overall', icon: 'fa-solid fa-layer-group' },
        { v: 'code', label: 'Code', icon: 'fa-solid fa-code' },
        { v: 'library', label: 'Library', icon: 'fa-solid fa-book' },
        { v: 'content', label: 'Content', icon: 'fa-solid fa-file-lines' },
    ],
    SOURCE_OPTIONS: [
        { v: 'stored', label: 'Stored', icon: 'fa-solid fa-database' },
        { v: 'live', label: 'Stored + Live', icon: 'fa-solid fa-satellite-dish' },
    ],

    CROSS_BINARY_OPTIONS: [
        { v: '', label: 'All Binaries', icon: 'fa-solid fa-globe' },
        { v: 'false', label: 'Same Binary', icon: 'fa-solid fa-file' },
        { v: 'true', label: 'Cross Binary', icon: 'fa-solid fa-shuffle' },
    ],

    renderScopePills() {
        const el = document.getElementById('fn-nbr-scope-pills');
        if (!el || !window.binSimPillStyle) return;
        const poolId = window.getRoutingState ? window.getRoutingState().pool : null;
        const active = document.getElementById('fn-nbr-scope')?.value || (poolId ? 'pool' : 'collection');
        const options = [
            { v: 'collection', label: 'Collection', icon: 'fa-solid fa-database' },
            { v: 'pool', label: 'Pool', icon: 'fa-solid fa-layer-group', disabled: !poolId },
        ];
        el.innerHTML = options.map(o => `<span class="bsim-tag-pill" style="${window.binSimPillStyle(o.v === active, 'var(--success)')}${o.disabled ? ' opacity:0.4; cursor:not-allowed;' : ''}" title="${o.disabled ? 'No pool in this context' : escapeAttr(o.label)}" ${o.disabled ? '' : `onclick="FunctionView.setNeighborPill('fn-nbr-scope', 'fn-nbr-scope-pills', '${o.v}')"`}><i class="${o.icon}"></i>${o.label}</span>`).join('');
    },

    renderAllNeighborPills() {
        this.renderScopePills();
        this.renderNeighborPillGroup('fn-nbr-score-axis', 'fn-nbr-score-axis-pills', this.SCORE_AXIS_OPTIONS, 'var(--info, #3b82f6)');
        this.renderNeighborPillGroup('fn-nbr-cross-binary', 'fn-nbr-cross-binary-pills', this.CROSS_BINARY_OPTIONS, 'var(--warning, #d97706)');
        this.renderNeighborPillGroup('fn-nbr-source', 'fn-nbr-source-pills', this.SOURCE_OPTIONS, '#ae81ff');
    },

    copyFunctionCode(btn) {
        if (!this.funcRows || this.funcRows.length === 0) return;
        if (typeof window.copyRichText === 'function') {
            window.copyRichText(this.funcRows, btn);
        }
    },

    scrollToLine() {
        const hash = window.location.hash;
        if (hash && hash.startsWith('#L')) {
            const lineParts = hash.substring(2).split(',');
            window.targetLineSet = new Set(lineParts.map(l => parseInt(l)));

            setTimeout(() => {
                const firstLine = parseInt(lineParts[0]);
                const idx = this.funcRows.findIndex(r => r.line_idx === firstLine);
                if (idx !== -1) {
                    const st = Math.max(0, (idx * this.rowH) - (this.scrollEl.clientHeight / 3));
                    this.scrollEl.scrollTop = st;
                    this.onScroll();
                }
            }, 50);
        }
    },

    onScroll() {
        if (!this.scrollEl) return;
        const st = this.scrollEl.scrollTop;
        const vh = this.scrollEl.clientHeight;
        const start = Math.max(0, Math.floor(st / this.rowH) - this.OVERSCAN);
        const end = Math.min(this.funcRows.length, Math.ceil((st + vh) / this.rowH) + this.OVERSCAN);
        this.renderRows(start, end);

        const offset = (start * this.rowH) - st;
        this.vContentEl.style.transform = `translateY(${offset}px)`;
    },

    renderRows(start, end) {
        const currentLines = Array.from(this.vContentEl.children);
        const lineMap = new Map();
        currentLines.forEach(el => {
            const lnEl = el.querySelector('.line-num');
            if (lnEl) lineMap.set(parseInt(lnEl.innerText), el);
        });

        const neededLines = [];
        for (let i = start; i < end; i++) {
            const row = this.funcRows[i];
            let lineEl = lineMap.get(row.line_idx);

            if (!lineEl) {
                const isTarget = window.targetLineSet && window.targetLineSet.has(row.line_idx);
                let content = '';
                for (const t of row.tokens) {
                    if (window.renderTokenHtml) {
                        content += window.renderTokenHtml(t, { inlineHoverHandlers: false });
                    }
                }
                lineEl = document.createElement('div');
                lineEl.className = `code-line ${isTarget ? 'target-highlight' : ''}`;
                lineEl.innerHTML = `<div class="gutter" contenteditable="false"><div class="line-num">${row.line_idx}</div></div><div class="line-content">${content}</div>`;
            }
            neededLines.push(lineEl);
            lineMap.delete(row.line_idx);
        }

        lineMap.forEach(el => el.remove());

        for (let i = 0; i < neededLines.length; i++) {
            const line = neededLines[i];
            if (this.vContentEl.children[i] !== line) {
                this.vContentEl.insertBefore(line, this.vContentEl.children[i] || null);
            }
        }

        if (window.applyLocks) {
            window.applyLocks(this.vContentEl);
        }
    },

    setupKeyboardSelection() {
        this.vContentEl.setAttribute('contenteditable', 'true');
        this.vContentEl.setAttribute('spellcheck', 'false');

        this.vContentEl.addEventListener('keydown', (e) => {
            const isCmd = e.ctrlKey || e.metaKey;
            const key = e.key;

            if (key === 'Enter') {
                e.preventDefault();
                const token = this.findTokenFromSelection();
                if (token) {
                    const calledFuncId = token.getAttribute('data-called-func-id');
                    if (calledFuncId) {
                        const isExternal = token.getAttribute('data-is-external') === 'true';
                        this.navigateToFunction(calledFuncId, isExternal, e);
                        return;
                    }
                    const hashes = token.getAttribute('data-hashes');
                    if (hashes && window.toggleLock) window.toggleLock(hashes, token);
                }
                return;
            }

            if (isCmd && key.toLowerCase() === 'a') return;
            if (isCmd && (key.toLowerCase() === 'c' || key.toLowerCase() === 'v')) return;

            const allowedKeys = [
                'ArrowUp', 'ArrowDown', 'ArrowLeft', 'ArrowRight',
                'Home', 'End', 'PageUp', 'PageDown', 'Shift', 'Control', 'Alt', 'Meta'
            ];

            if (allowedKeys.includes(key)) {
                requestAnimationFrame(() => {
                    const sel = window.getSelection();
                    if (!sel.rangeCount) return;
                    const rect = sel.getRangeAt(0).getBoundingClientRect();

                    if (rect.height === 0 || (rect.top === 0 && rect.left === 0)) return;

                    const containerRect = this.scrollEl.getBoundingClientRect();
                    const padding = 60;

                    if (rect.top < containerRect.top + padding) {
                        this.scrollEl.scrollTop -= (containerRect.top + padding - rect.top);
                    } else if (rect.bottom > containerRect.bottom - padding) {
                        this.scrollEl.scrollTop += (rect.bottom - (containerRect.bottom - padding));
                    }
                });
                return;
            }

            if (!isCmd) e.preventDefault();
        });

        this.vContentEl.addEventListener('beforeinput', (e) => {
            e.preventDefault();
        });
    },

    findToken(e) {
        const path = e.composedPath ? e.composedPath() : [];
        for (const el of path) {
            if (el instanceof Element && el.classList.contains('token')) return el;
        }
        return null;
    },

    findTokenFromSelection() {
        const sel = window.getSelection();
        if (!sel || !sel.rangeCount) return null;
        let node = sel.focusNode;
        while (node && node !== this.vContentEl) {
            if (node instanceof Element && node.classList.contains('token')) return node;
            node = node.parentNode;
        }
        return null;
    },

    onTokenClick(e) {
        const token = this.findToken(e);
        if (!token) return;
        const calledFuncId = token.getAttribute('data-called-func-id');
        if (calledFuncId) {
            this.navigateToFunction(calledFuncId, token.getAttribute('data-is-external') === 'true', e);
            return;
        }
        const hashes = token.getAttribute('data-hashes');
        if (hashes && window.toggleLock) window.toggleLock(hashes, token);
    },

    handleHoverMove(e, state) {
        const token = this.findToken(e);
        if (!token) return;
        this.handleTokenHover(token, state, e);
    },

    handleTokenHover(token, state, e) {
        const hashes = token.getAttribute('data-hashes');
        if (hashes && window.setHighlight) window.setHighlight(hashes, state, token);

        const calledFuncId = token.getAttribute('data-called-func-id');
        const isExternal = token.getAttribute('data-is-external') === 'true';

        if (state) {
            let x = e ? e.clientX : undefined;
            let y = e ? e.clientY : undefined;
            if (x === undefined || y === undefined) {
                const rect = token.getBoundingClientRect();
                x = rect.left + rect.width / 2;
                y = rect.bottom;
            }

            if (calledFuncId && isExternal) {
                const extName = token.getAttribute('data-target-name') || calledFuncId.replace('ext:', '');
                this.tooltipEl.innerHTML = `<div style="display:flex;align-items:center;gap:6px;">
                    <span style="background:color-mix(in srgb, var(--token-instruction) 20%, transparent);color:#f92672;border:1px solid color-mix(in srgb, var(--token-instruction) 40%, transparent);border-radius:4px;padding:2px 7px;font-size:0.7rem;font-weight:600;letter-spacing:0.04em;">EXTERNAL</span>
                    <span style="color:var(--meta-text-muted);font-family:monospace;font-size:0.8rem;">${extName}</span>
                </div>`;
                this.tooltipEl.style.display = 'block';
                this.tooltipEl.style.left = (x + 15) + 'px';
                this.tooltipEl.style.top = (y + 15) + 'px';
            } else if (calledFuncId && !isExternal) {
                this.tooltipEl.style.display = 'none';
                const targetName = token.getAttribute('data-target-name') || calledFuncId.split(':').pop();

                const fakeEvent = { clientX: x, clientY: y, target: token, currentTarget: token };

                if (window.parent && window.parent !== window && typeof window.parent.showCodePreviewFromIframe === 'function') {
                    window.parent.showCodePreviewFromIframe(window.name, calledFuncId, targetName, fakeEvent);
                } else if (typeof window.showCodePreview === 'function') {
                    window.showCodePreview(calledFuncId, targetName, null, null, null, fakeEvent);
                }
            } else {
                const idx = token.getAttribute('data-idx');
                const data = this.funcTips[idx];
                if (data) {
                    let h = `<b>Type:</b> ${data[0]}<br><b>Seq:</b> ${data[1]}<hr>`;
                    for (const f of data[2]) {
                        h += `<div style="margin-bottom:8px;"><b style='color:#66d9ef'>${f[0]}</b><br>Type: ${f[3]}<br>Op: ${f[1]}<br>Addr: ${f[5]}<br><b>TF:</b> ${f[7]}</div>`;
                    }
                    this.tooltipEl.innerHTML = h;
                    this.tooltipEl.style.display = 'block';
                    this.tooltipEl.style.left = (x + 15) + 'px';
                    this.tooltipEl.style.top = (y + 15) + 'px';
                }
            }
        } else {
            this.tooltipEl.style.display = 'none';
            if (calledFuncId && !isExternal) {
                if (window.parent && window.parent !== window && typeof window.parent.hideCodePreview === 'function') {
                    window.parent.hideCodePreview();
                } else if (typeof window.hideCodePreview === 'function') {
                    window.hideCodePreview();
                }
            }
        }
    },

    showTokenContextMenu(e) {
        const token = e.target.closest('.feature-highlight');
        if (!token) return;
        e.preventDefault();

        const idx = token.getAttribute('data-idx');
        const data = this.funcTips[idx];
        if (!data || !data[2]) return;

        let menu = document.getElementById('token-context-menu');
        if (!menu) {
            menu = document.createElement('div');
            menu.id = 'token-context-menu';
            menu.className = 'context-menu';
            document.body.appendChild(menu);
        }

        const collection = this.id.split(':')[1] || '';

        let html = `<div class="context-menu-header">Select Feature to Analyze</div>`;
        data[2].forEach(f => {
            const hash = f[0], op = f[1], type = f[3], tf = f[7] || 0, color = f[8] || 'var(--accent)';
            html += `<div class="context-menu-item" data-hash="${hash}" data-col="${collection}">
                <div class="context-menu-icon" style="color:${color}">🔍</div>
                <div style="flex:1">
                    <div style="font-family:monospace; font-weight:bold; color:${color}">${hash}</div>
                    <div style="font-size:0.7rem; color:var(--subtle); margin-top:2px;">
                        ${type} | Op: ${op} | <b style="color:var(--success)">TF: ${tf}</b>
                    </div>
                </div>
            </div>`;
        });

        menu.innerHTML = html;
        menu.style.display = 'block';
        let x = e.clientX, y = e.clientY;
        const rect = menu.getBoundingClientRect();
        const w = rect.width || 350;
        const h = rect.height || (data[2].length * 52 + 40);

        if (x + w > window.innerWidth) x = window.innerWidth - w - 10;
        if (y + h > window.innerHeight) y = window.innerHeight - h - 10;

        menu.style.left = Math.max(10, x) + 'px';
        menu.style.top = Math.max(10, y) + 'px';

        const onMenuClick = (me) => {
            const item = me.target.closest('.context-menu-item');
            if (item) {
                const h = item.dataset.hash;
                const c = item.dataset.col;
                const url = `/collections/${encodeURIComponent(c)}/features/${encodeURIComponent(h)}`;

                Nav.openPath(url, me, { title: `Feature Analysis: ${h.substring(0, 12)}...`, type: 'global-feature' });
            }
            closeMenu();
        };

        const closeMenu = () => {
            menu.style.display = 'none';
            menu.removeEventListener('click', onMenuClick);
            document.removeEventListener('mousedown', closeGlobal);
        };

        const closeGlobal = (me) => {
            if (!menu.contains(me.target)) closeMenu();
        };

        setTimeout(() => {
            menu.addEventListener('click', onMenuClick);
            document.addEventListener('mousedown', closeGlobal);
        }, 10);
    },

    navigateToFunction(funcId, isExternal, e) {
        if (isExternal) return;
        const parts = funcId.split(':');
        const col = parts[0];
        const md5 = parts[2];
        const addr = parts[3];
        const url = `/collections/${encodeURIComponent(col)}/files/${encodeURIComponent(md5)}/functions/${encodeURIComponent(addr)}`;

        Nav.openPath(url, e, { title: funcId.split(':').pop(), type: 'function' });
    },

    destroy() {
        this.container = null;
        this.params = null;
        this.scrollEl = null;
        this.vHeightEl = null;
        this.vContentEl = null;
        this.tooltipEl = null;
        this.funcRows = [];
        this.funcTips = {};
        this.neighborsLoaded = false;
        if (this.neighborsDebounceTimer) clearTimeout(this.neighborsDebounceTimer);
        this.callGraphLoaded = false;
        if (this.graphController) {
            this.graphController.destroy();
            this.graphController = null;
        }

        if (this._hashChangeListener) {
            window.removeEventListener('hashchange', this._hashChangeListener);
            delete this._hashChangeListener;
        }

        if (this._selectionChangeListener) {
            document.removeEventListener('selectionchange', this._selectionChangeListener);
            delete this._selectionChangeListener;
        }
    }
};
