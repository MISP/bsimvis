/**
 * File View Module
 * Extracted from file/index.html
 */

window.FileView = {
    container: null,
    params: null,
    functions: [],
    clusters: {},
    functionsLoaded: false,
    neighborsLoaded: false,
    neighborsDebounceTimer: null,
    sortState: { col: 'function_name', dir: 1 },
    funcClusters: {},
    funcPage: { total: null, loading: false, reqId: 0 },
    clusterFilters: { uuid: '', q: '', minSize: '', minStability: '', minCohesion: '' },
    FUNC_PAGE_SIZE: 100,

    async init(params, containerId) {
        this.params = params;
        this.container = document.getElementById(containerId);
        this.functions = [];
        this.clusters = {};
        this.funcClusters = {};
        this.clusterFilters = { uuid: '', q: '', minSize: '', minStability: '', minCohesion: '' };
        this.file = null;
        this.funcPage = { total: null, loading: false, reqId: 0 };
        // Page mode only: a shared link's `offset` opens that page; scroll mode ignores it.
        this.funcOffset = window.Paging.mode() === 'page' ? Math.max(0, Number(new URLSearchParams(location.search).get('offset')) || 0) : 0;
        this.functionsLoaded = false;
        this.stringsLoaded = false;
        this.neighborsLoaded = false;
        this.sortState = { col: 'function_name', dir: 1 };
        this.fvScoreAxes = new Set([window.BINSIM_DEFAULT_AXIS || "code"]);
        this.fvSelectedTag = null;
        this.fvOpen = new Set();
        this.fvGroupBy = "auto";
        this.fvTagIndex = null;
        this.metadataOverlay = false;
        this.metadataThreshold = 70;
        this.activeTab = "overview";
        this.nbrScope = '';
        this.nbrHidePacked = false;
        this.nbrQ = '';
        this.strQ = '';
        this.strKind = '';
        this.fnQ = '';
        this.counts = {};
        this.fvTagsAxis = '';
        this.fvTagsOpen = new Set();
        this.fvTagsQuery = '';

        const collection = params.collection || '';
        const file_md5 = params.md5 || params.file_md5;

        if (!file_md5) {
            this.container.innerHTML = '<div class="ui-notice error"><i class="fa-solid fa-circle-xmark"></i><div>No file MD5 provided.</div></div>';
            return;
        }

        // Build HTML structure
        this.container.innerHTML = `
            <div id="file-view-loader" class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i> Loading file...</div>
            <div id="file-view-content" style="display: none; flex:1; overflow-y:auto; padding: 0 0 20px 0;">
                <div id="file-title-strip" class="ui-page-head one-row" style="margin-bottom: 8px; cursor: context-menu;"
                    oncontextmenu="typeof EntityRenderer !== 'undefined' && EntityRenderer.handleContextMenu(event, 'file', this)">
                    <span class="ui-ico"><i class="fa-solid fa-file-code"></i></span>
                    <h2 id="file-title-text">unknown</h2>
                    <span id="file-tags-container" style="display: inline-flex; gap: 4px; align-items: center; min-width: 0; flex: 0 1 auto;"></span>
                    <span id="file-md5-text" class="ui-muted mono"></span>
                    <span class="end" id="file-actions-container"></span>
                </div>

                <div class="bsim-tabbar" id="file-view-tabs" role="tablist">
                    <button class="bsim-tab" role="tab" id="file-tab-btn-overview" onclick="FileView.switchTab('overview')">Overview</button>
                    <button class="bsim-tab" role="tab" id="file-tab-btn-functions" onclick="FileView.switchTab('functions')">Functions (<span id="functions-count">0</span>)</button>
                    <button class="bsim-tab" role="tab" id="file-tab-btn-neighbors" onclick="FileView.switchTab('neighbors')">Similar<span id="nbr-count-wrap" style="display:none;"> (<span id="nbr-count">0</span>)</span></button>
                    <button class="bsim-tab" role="tab" id="file-tab-btn-clusters" onclick="FileView.switchTab('clusters')">Clusters (<span id="cluster-count">0</span>)</button>
                    <button class="bsim-tab" role="tab" id="file-tab-btn-tree" onclick="FileView.switchTab('tree')" title="Parent and children of this file's clusters">Cluster tree</button>
                    <button class="bsim-tab" role="tab" id="file-tab-btn-strings" onclick="FileView.switchTab('strings')">Strings</button>
                    <button class="bsim-tab" role="tab" id="file-tab-btn-lineage" onclick="FileView.switchTab('lineage')" style="display: none;" title="Extracted from / contains">Lineage</button>
                    <button class="bsim-tab" role="tab" id="file-tab-btn-tags" onclick="FileView.switchTab('tags')">Tags</button>
                    <button class="bsim-tab" role="tab" id="file-tab-btn-intel" onclick="FileView.switchTab('intel')" title="MalwareBazaar / MWDB lookups (only on request)">Intel</button>
                    <div class="ui-tools" id="fv-tools"></div>
                </div>

                <!-- Overview -->
                <div id="file-panel-overview" class="file-view-panel fv-ov">
                    <div class="ui-stats" id="fv-stats"></div>
                    <div class="fv-ov-cards" id="fv-ov-cards"></div>
                    <div class="fv-ov-grid">
                        <div class="ui-panel"><div class="ui-section-head" style="margin:0;">Identity</div><dl class="ui-kv" id="fv-ov-identity"></dl></div>
                        <div class="ui-panel" id="fv-ov-class"></div>
                        <div class="ui-panel fv-ov-wide" id="inferred-meta-card">
                            <div class="ui-panel-head"><span class="ui-section-head" style="margin:0;"><i class="fa-solid fa-wand-magic-sparkles"></i> Inferred</span>
                                <span class="end"><span id="fv-inf-axis"></span>
                                <label class="ui-muted" title="Minimum confidence of an inferred value shown next to a stored one">Min % <input type="number" value="70" min="0" max="100" step="1" oninput="FileView.setMetadataThreshold(this.value)" style="width:58px;"></label></span></div>
                            <div id="inferred-meta" style="display:flex; flex-direction:column; gap:10px; font-size:0.85rem;"></div>
                        </div>
                    </div>
                </div>

                <div id="file-panel-tree" class="file-view-panel" style="display: none;"></div>

                <!-- Lineage: extracted from + contains -->
                <div id="file-panel-lineage" class="file-view-panel" style="display: none;">
                    <div id="file-lineage-breadcrumb"></div>
                    <div id="file-lineage-parents-panel"></div>
                    <div id="file-lineage-children-panel"></div>
                </div>

                <!-- External intel -->
                <div id="file-panel-intel" class="file-view-panel" style="display: none;"></div>

                <!-- Tags -->
                <div id="file-panel-tags" class="file-view-panel" style="display: none;">
                    <div id="fv-tags-sidebar" class="ui-panel" style="padding:8px 0; gap:4px;">
                        <div class="ui-panel-head" style="padding:0 12px;"><span class="ui-section-head" style="margin:0;">File tags</span>
                            <span class="end"><button type="button" class="ui-button sm ghost" onclick="FileView.startAddFileTag(event)" title="Add a tag"><i class="fa-solid fa-plus"></i> Add</button></span></div>
                        <div id="fv-tags-tree" class="bsim-tree"></div>
                    </div>
                </div>

                <!-- Functions -->
                <div id="file-panel-functions" class="file-view-panel" style="display: none;">
                  <div id="fv-func-split" class="${UI.Pane.cls('file-functions')}">
                    <aside class="ui-pane" id="fv-tree-sidebar">
                        <div class="ui-pane-head"><span class="ui-section-head">Tags</span>
                            <span class="end"><button type="button" class="ui-button sm ghost" onclick="FileView.clearTreeSelection()" title="Clear the tag filter">Clear</button>${UI.Pane.toggleBtn('file-functions')}</span></div>
                        <div id="fv-chips"></div>
                        <div id="fv-tree" class="bsim-tree"></div>
                    </aside>
                    <div style="min-width:0; display:flex; flex-direction:column; gap:6px;">
                        <!-- fitFunctionsScroll() sets max-height to the room left under the tab bar, so the column names and filters stay put while the list scrolls -->
                        <div id="file-func-scroll" class="ui-tablebox" style="overflow-x: auto; max-height: calc(100vh - 260px); min-height: 300px; overflow-y: auto;">
                            <table class="ui-table compact" id="file-func-table">
                                <thead>
                                    <tr>
                                        <th class="sortable" onclick="FileView.toggleSort('function_name')">Function <span id="sort-icon-function_name">↕</span></th>
                                        <th class="sortable" onclick="FileView.toggleSort('entrypoint_address')">Entrypoint <span id="sort-icon-entrypoint_address">↕</span></th>
                                        <th>Tags</th>
                                        <th>Clusters</th>
                                        <th class="sortable" onclick="FileView.toggleSort('bsim_features_count')">Features <span id="sort-icon-bsim_features_count">↕</span></th>
                                        <th class="sortable" onclick="FileView.toggleSort('caller_count')">Callers <span id="sort-icon-caller_count">↕</span></th>
                                        <th class="sortable" onclick="FileView.toggleSort('callee_count')">Callees <span id="sort-icon-callee_count">↕</span></th>
                                        <th>Notes</th>
                                    </tr>
                                    ${FunctionFilters.functionRow({
                                        values: { min_cohesion: '0.5' },
                                        onInput: 'FileView.handleFilterChange()',
                                        onKeydown: 'FileView.handleFilterKey(event)',
                                        onFocus: param => ['function_name', 'namespace', 'return_type', 'cluster_name', 'note_owner'].includes(param)
                                            ? `onfocus="FileView.attachFieldAutocomplete(this, '${param === 'note_owner' ? 'note_owners' : param}')"` : '',
                                        tagCell: FunctionFilters.cell('flt-func-tag', {
                                            placeholder: 'Tag...', onInput: 'FileView.handleFilterChange()', onKeydown: 'FileView.handleFilterKey(event)',
                                            attrs: 'onfocus="FileView.attachTagFilterAutocomplete(this)"',
                                        }),
                                    })}
                                </thead>
                                <tbody id="file-functions-tbody">
                                    <tr><td colspan="8" class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i> Loading functions...</td></tr>
                                </tbody>
                            </table>
                        </div>
                        <div id="file-func-status" class="ui-muted" style="font-size:0.7rem; text-align:center;"></div>
                    </div>
                  </div>
                </div>

                <!-- Clusters -->
                <div id="file-panel-clusters" class="file-view-panel" style="display: none;">
                    <div id="cluster-list"></div>
                </div>

                <!-- Strings -->
                <div id="file-panel-strings" class="file-view-panel" style="display: none;">
                    <div class="ui-tablebox" style="overflow-x: auto; max-height: calc(100vh - 220px); overflow-y: auto;">
                        <table id="file-str-table" class="ui-table compact">
                            <thead><tr><th>Address</th><th>Value</th><th>Kind</th><th>Encoding</th><th>Section</th><th>Len</th><th>Refs</th><th>Tags</th></tr></thead>
                            <tbody id="file-str-body"></tbody>
                        </table>
                    </div>
                    <div id="file-str-note" class="ui-muted" style="font-size:0.75rem; margin-top:6px;"></div>
                </div>

                <!-- Similar files -->
                <div id="file-panel-neighbors" class="file-view-panel" style="display: none;">
                    <div class="ui-tablebox" style="overflow-x: auto; max-height: calc(100vh - 220px); overflow-y: auto;">
                        <table id="nbr-results-table" class="ui-table compact">
                            <thead>
                                <tr>
                                    <th>Score</th>
                                    <th>File</th>
                                    <th>MD5</th>
                                    <th>Arch</th>
                                    <th>Funcs</th>
                                    <th>Coverage</th>
                                    <th>Shared</th>
                                    <th>Tags</th>
                                    <th class="act"></th>
                                </tr>
                                <tr class="filter-row">
                                    <th>
                                        ${FunctionFilters.rangeCell('nbr-min-score', 'nbr-max-score', { onInput: 'FileView.debounceNeighborsSearch()', valueMin: (window.defaultFileMinScore ? window.defaultFileMinScore() : '0') })}
                                    </th>
                                    <th><input type="text" id="nbr-file-name" placeholder="File Name..." style="font-size:0.65rem; width:100%; box-sizing:border-box;" oninput="FileView.debounceNeighborsSearch()"></th>
                                    <th data-label="Cluster"><input type="text" id="nbr-cluster" placeholder="Cluster UUID..." style="font-size:0.6rem; width:100%; box-sizing:border-box; font-family:monospace;" oninput="FileView.debounceNeighborsSearch()"></th>
                                    <th><input type="text" id="nbr-arch" placeholder="Arch..." style="font-size:0.6rem; width:100%; box-sizing:border-box;" oninput="FileView.debounceNeighborsSearch()"></th>
                                    <th>
                                        <div style="display:flex; align-items:center; gap:2px;">
                                            <input type="number" id="nbr-min-funcs" placeholder="Min..." min="0" style="font-size:0.65rem; width:48%; box-sizing:border-box;" oninput="FileView.debounceNeighborsSearch()">
                                            <span class="ui-muted" style="font-size:0.6rem">-</span>
                                            <input type="number" id="nbr-max-funcs" placeholder="Max..." min="0" style="font-size:0.65rem; width:48%; box-sizing:border-box;" oninput="FileView.debounceNeighborsSearch()">
                                        </div>
                                    </th>
                                    <th>
                                        <div style="display:flex; align-items:center; gap:2px;">
                                            <input type="number" id="nbr-min-cov" placeholder="Min..." step="0.1" min="0" max="1" style="font-size:0.65rem; width:48%; box-sizing:border-box;" oninput="FileView.debounceNeighborsSearch()">
                                            <span class="ui-muted" style="font-size:0.6rem">-</span>
                                            <input type="number" id="nbr-max-cov" placeholder="Max..." step="0.1" min="0" max="1" style="font-size:0.65rem; width:48%; box-sizing:border-box;" oninput="FileView.debounceNeighborsSearch()">
                                        </div>
                                    </th>
                                    <th><input type="number" id="nbr-min-shared" placeholder="Min..." min="0" style="font-size:0.65rem; width:100%; box-sizing:border-box;" oninput="FileView.debounceNeighborsSearch()"></th>
                                    <th>
                                        <div style="display:flex; flex-direction:column; gap:2px;">
                                            <input type="text" id="nbr-file-tag" placeholder="Tags..." style="font-size:0.6rem; width:100%; box-sizing:border-box;" oninput="FileView.debounceNeighborsSearch()">
                                            <input type="text" id="nbr-exclude-file-tag" placeholder="Exclude..." style="font-size:0.6rem; width:100%; box-sizing:border-box;" oninput="FileView.debounceNeighborsSearch()">
                                        </div>
                                    </th>
                                    <th data-label="Limit" title="Rows to load"><input type="number" id="nbr-limit" value="50" data-default="50" min="1" max="1000" title="Limit" style="font-size:0.65rem; width:56px;" oninput="FileView.debounceNeighborsSearch()"></th>
                                </tr>
                            </thead>
                            <tbody id="nbr-results-tbody">
                                <tr><td colspan="9" class="ui-empty">Loading similar files...</td></tr>
                            </tbody>
                        </table>
                    </div>
                </div>
            </div>
        `;
        // The top-bar box is the name search (fnQ -> q); the shared filter cell keeps its input hidden.
        const nameIn = document.getElementById('flt-func-name');
        if (nameIn) nameIn.type = 'hidden';
        const minScore = document.getElementById('nbr-min-score');
        if (minScore) minScore.dataset.default = minScore.value;

        try {
            if (window.fetchTagMetadata) await window.fetchTagMetadata(collection);

            const apiParams = (window.getApiParams || window.parent.getApiParams)(collection);
            const res = await fetch(`/api/file/details/${file_md5}?${apiParams}`);
            if (!res.ok) throw new Error("File not found");
            const data = await res.json();

            if (data.error) throw new Error(data.error);

            document.getElementById('file-view-loader').style.display = 'none';
            document.getElementById("file-view-content").style.display = "block";

            const file = data.file;
            this.clusters = data.bin_cluster_map || {};
            const inferredMeta = data.inferred_meta || {};
            this.inferredMeta = inferredMeta;

            // Render Hero Header
            const fileName = file.file_name || file.file_names?.[0] || 'Unknown Binary';
            window.filenameCache = window.filenameCache || {};
            window.filenameCache[file.file_md5] = fileName;
            document.getElementById('file-title-text').innerText = fileName;
            document.getElementById('file-title-text').title = fileName;
            const md5El = document.getElementById('file-md5-text');
            const fmtName = (file.file_format || {})['Executable Format'] || file.filetype || '';
            const arch = String(file.language_id || file.language || '').split(':').slice(0, 3).join(':');
            const facts = [arch, fmtName, file.function_count != null ? `${Number(file.function_count).toLocaleString()} functions` : '']
                .filter(Boolean).map(v => escapeHtml(String(v)));
            md5El.innerHTML = [window.ExtIntel ? ExtIntel.hashesHtml(file, { short: true }) : escapeHtml(UI.shortId(file.file_md5)), ...facts].join(' &middot; ');
            if (window.ExtIntel) {
                ExtIntel.bindCopy(md5El);
            }

            // buildFunctionsQuery and the lineage panel both need the raw doc.
            this.file = file;
            this.fvLoadTagIndex();
            if (file.is_container) {
                document.getElementById('file-title-text').insertAdjacentHTML('afterend',
                    `<span class="ui-chip sq" title="Container: its function count is the total of its contents"><i class="fa-solid fa-box-archive"></i> Container</span>`);
            }

            // Pre-populate functions count
            document.getElementById('functions-count').innerText = file.function_count || 0;

            if (typeof Breadcrumbs !== 'undefined') {
                Breadcrumbs.setFilename(file.file_md5, fileName);
                Breadcrumbs.refresh();
            }

            // Bind data-entity-data on the strip for context menu functionality
            const fileId = `${collection}:file:${file_md5}`;
            const strip = document.getElementById('file-title-strip');
            if (strip) {
                const entityData = {
                    id: file.file_id || fileId,
                    name: fileName,
                    md5: file.file_md5,
                    note_owners: file.note_owners || [],
                    user_tags: file.user_tags || [],
                    tags: file.tags || []
                };
                strip.setAttribute('data-entity-data', JSON.stringify(entityData).replace(/'/g, "&apos;"));
            }

            // Render Tags and Notes in Header (Inspired by File Strip in Sim view)
            if (window.renderTagEditor) {
                document.getElementById('file-tags-container').innerHTML = window.renderTagEditor(
                    'file', file.file_id || fileId, file.tags || [], file.user_tags || [],
                    { maxTags: 3, onOverflow: () => FileView.switchTab('tags') }
                );
            }
            const entryUrl = file.entry_point
                ? `/collections/${encodeURIComponent(collection)}/files/${file.file_md5}/functions/${file.entry_point}` : '';
            this.entryUrl = entryUrl;
            const entryLink = entryUrl
                ? { html: `<a href="${escapeAttr(entryUrl)}" onclick="Nav.openPath(${escapeAttr(jsString(entryUrl))}, event)">${escapeHtml(file.entry_point)}</a>` } : '';
            const fileScope = `scope: 'file', collection: ${jsString(collection)}, fileMd5: ${jsString(file.file_md5)}`;
            const downloadUrl = `/api/file/${encodeURIComponent(file.file_md5)}/download?collection=${encodeURIComponent(collection)}`;
            const downloadBtn = file.is_container ? '' : `<a class="ui-button primary" href="${escapeAttr(downloadUrl)}" download title="Zip, password: infected"><i class="fa-solid fa-download"></i> Download</a>`;
            const sha = window.ExtIntel ? ExtIntel.sha256Of(file) : (file.sha256 || '');
            document.getElementById('file-actions-container').innerHTML = (window.ExtIntel ? ExtIntel.linksHtml(file, collection) : '') + downloadBtn
                + '<span id="file-note-btn-container" style="display:inline-flex; align-items:center;"></span>' + UI.MoreMenu.render([
                { label: 'Analyze with AI', icon: 'fa-solid fa-robot', tooltip: 'Analyze every candidate function of this file with AI', onClick: `openAnalyzeModal({ ${fileScope} })` },
                { label: 'AI search', icon: 'fa-solid fa-magnifying-glass', tooltip: 'Ask AI which functions of this file match a description', onClick: `openSearchModal({ ${fileScope} })` },
                ...(sha ? [{ label: 'Copy SHA256', icon: 'fa-regular fa-copy', tooltip: sha, onClick: `copyToClipboard(${jsString(sha)})` }] : []),
                '-',
                { label: 'Remove file', icon: 'fa-solid fa-trash-can', danger: true, tooltip: 'Remove this file from the collection. Raw sample bytes will be retained.', onClick: `window.removeFiles(${jsString(collection)}, [${jsString(file.file_md5)}])` },
            ]);

            if (window.EntityRenderer) {
                document.getElementById('file-note-btn-container').innerHTML = window.EntityRenderer.renderFileNoteButton(
                    file.file_id || fileId, file.note_owners || [], { raw_data: file }
                );
            }

            // Overview: key figures, then the stored metadata as key / value panels.
            const fmt = (v) => {
                if (v === undefined || v === null || v === '') return '<span class="ui-muted">—</span>';
                if (v && v.html) return v.html;
                if (Array.isArray(v)) return v.length ? escapeHtml(v.join(', ')) : '<span class="ui-muted">—</span>';
                return escapeHtml(String(v));
            };
            const fmtDate = (timestamp) => {
                if (!timestamp) return '';
                const d = new Date(window.toEpochMs ? window.toEpochMs(timestamp) : Number(timestamp));
                return d.toLocaleString();
            };

            const categories = [
                ['Identity', [
                    ['File Name', file.file_name],
                    ['Other Names', file.file_names],
                    ['MD5', file.file_md5],
                    ['SHA256', window.ExtIntel ? ExtIntel.sha256Of(file) : file.sha256],
                    ['Related MD5s', file.related_md5],
                    ['Batch UUID', file.batch_uuid],
                    ['First Seen', file.first_seen ? fmtDate(file.first_seen) : ''],
                    ['Last Seen', file.last_seen ? fmtDate(file.last_seen) : ''],
                    ['Uploaded', file.entry_date ? fmtDate(file.entry_date) : ''],
                    ['File Date', file.file_date ? fmtDate(file.file_date) : ''],
                ]],
                ['Classification', [
                    ['Language', file.language_id || file.language],
                    ['File Type', file.filetype],
                    ['Entry Point', entryLink],
                ]],
                ['Statistics', [
                    ['Functions', file.function_count],
                    ['BSim Features', file.bsim_features_count],
                ]]
            ];

            if (file.file_format && Object.keys(file.file_format).length > 0) {
                const formatFields = Object.entries(file.file_format).map(([k, v]) => [k, v]);
                categories.push(['File Format', formatFields]);
            }

            const seen = file.first_seen ? ['First seen', file.first_seen] : ['Uploaded', file.entry_date];
            const num = (v) => v === undefined || v === null || v === '' ? '—' : Number(v).toLocaleString();
            document.getElementById('fv-stats').innerHTML = [
                ['Functions', num(file.function_count), ''],
                ['BSim features', num(file.bsim_features_count), ''],
                ['Clusters', '—', 'fv-stat-clusters'],
                ['Similar files', '—', 'fv-stat-similar'],
                [seen[0], seen[1] ? new Date(window.toEpochMs ? window.toEpochMs(seen[1]) : Number(seen[1])).toLocaleDateString() : '—', ''],
            ].map(([label, v, id]) => `<div class="ui-stat"><b${id ? ` id="${id}"` : ''}>${escapeHtml(v)}</b><span>${label}</span></div>`).join('');

            this.renderFileMetadata = () => {
                const target = document.getElementById("fv-ov-identity");
                const classEl = document.getElementById("fv-ov-class");
                if (!target || !classEl) return;
                const overlay = this.metadataOverlay;
                const axes = [...this.fvScoreAxes];
                const inferredKeys = {
                    "File Name": "filename", "MD5": "md5", "Batch UUID": "batch_uuid",
                    "Language": "architecture", "Executable Format": "executable_format"
                };
                const bestInference = (key) => axes.reduce((best, axis) => {
                    for (const [value, item] of Object.entries((inferredMeta[axis] || {})[key] || {})) {
                        if (!best || Number(item.percent || 0) > Number(best.item.percent || 0)) best = { value, item };
                    }
                    return best;
                }, null);
                const source = (item) => {
                    if (!item || !item.cluster_uuid) return "";
                    const cluster = { ...(this.clusters[item.cluster_uuid] || {}), cluster_uuid: item.cluster_uuid };
                    return window.EntityRenderer
                        ? window.EntityRenderer.renderClusterCard([cluster], true, null, { showUuid: true })
                        : `<span class="mono">${escapeHtml(item.cluster_uuid)}</span>`;
                };
                const kv = (fields) => fields.map(([label, value]) => {
                    const inferred = overlay && inferredKeys[label] ? bestInference(inferredKeys[label]) : null;
                    const inferredHtml = !overlay || !inferredKeys[label] ? ''
                        : inferred && Number(inferred.item.percent || 0) >= this.metadataThreshold
                            ? `<div class="fv-inf" title="Inferred (confidence)">${fmt(inferred.value)} <span class="mono ui-muted">${Number(inferred.item.percent || 0)}%</span>${source(inferred.item)}</div>`
                            : '<div class="fv-inf ui-muted" title="Inferred (confidence)">—</div>';
                    return `<dt>${escapeHtml(label)}</dt><dd>${fmt(value)}${inferredHtml}</dd>`;
                }).join('');
                target.innerHTML = kv(categories[0][1]);
                classEl.innerHTML = categories.slice(1).map(([cat, fields]) =>
                    `<div><div class="ui-section-head">${escapeHtml(cat)}</div><dl class="ui-kv">${kv(fields)}</dl></div>`).join('');
            };
            this.renderFileMetadata();
            FileOverview.render(this, document.getElementById('fv-ov-cards'));

            // Export render function so dashboard pills can trigger it
            window.renderFileClustersTab = () => {
                const binClusters = file.bin_clusters || {};
                const isArray = Array.isArray(binClusters); // Backward compat
                const activeAxes = [...this.fvScoreAxes];
                const activeAxis = activeAxes[0] || "overall";
                const cids = isArray ? binClusters : [...new Set(activeAxes.flatMap(axis => binClusters[axis] || []))];
                document.getElementById('cluster-count').innerText = cids.length;
                const statEl = document.getElementById('fv-stat-clusters');
                if (statEl) statEl.textContent = cids.length.toLocaleString();
                const filters = this.clusterFilters;
                const rows = cids.map(cid => {
                    const cluster = { ...(this.clusters[cid] || {}), cluster_uuid: (this.clusters[cid] || {}).cluster_uuid || cid };
                    const axes = isArray ? [activeAxis] : activeAxes.filter(axis => (binClusters[axis] || []).includes(cid));
                    return { cluster, axes, size: Number(cluster.size || cluster.member_count || cluster.members || cluster.count || 0) };
                }).filter(({ cluster, axes, size }) => {
                    const needle = filters.q.trim().toLowerCase();
                    const haystack = [cluster.cluster_uuid, cluster.cluster_id, cluster.cluster_name, ...axes].join(' ').toLowerCase();
                    return (!filters.uuid || String(cluster.cluster_uuid).toLowerCase().includes(filters.uuid.trim().toLowerCase()))
                        && (!needle || haystack.includes(needle))
                        && (!filters.minSize || size >= Number(filters.minSize))
                        && (!filters.minStability || Number(cluster.avg_stability || 0) >= Number(filters.minStability))
                        && (!filters.minCohesion || Number(cluster.cohesion_score || 0) >= Number(filters.minCohesion));
                }).sort((a, b) => Number(b.cluster.cohesion_score || 0) - Number(a.cluster.cohesion_score || 0));

                const filterInput = (key, placeholder, attrs = '') => `<input ${attrs} placeholder="${placeholder}" value="${escapeAttr(filters[key])}" oninput="FileView.clusterFilters.${key}=this.value; window.renderFileClustersTab()" style="width:100%; box-sizing:border-box;">`;
                const body = rows.map(({ cluster, axes, size }) => {
                    const name = cluster.cluster_name || `Cluster ${cluster.cluster_uuid}`;
                    let clusterUrl = Nav.buildUIUrl(collection, ['files', 'clusters', cluster.cluster_uuid]);
                    if (activeAxis !== 'overall') clusterUrl += `?axis=${encodeURIComponent(activeAxis)}`;
                    const cohesion = Math.max(0, Math.min(1, Number(cluster.cohesion_score || 0)));
                    const cohesionColor = `hsl(${Math.round(cohesion * 120)}, 78%, 58%)`;
                    const card = window.EntityRenderer
                        ? window.EntityRenderer.renderClusterCard([{ ...cluster, axis: axes[0] || activeAxis }], true, null, { showUuid: true, fullAxisColor: true })
                        : `<span class="mono">${escapeHtml(cluster.cluster_uuid)}</span>`;
                    return `<tr data-id="${escapeAttr(cluster.cluster_uuid)}" data-entity-data='${escapeAttr(JSON.stringify({ ...cluster, id: cluster.cluster_uuid, axis: axes[0] || activeAxis, collection, node_type: file.is_container ? 'container' : 'file' }))}' oncontextmenu="typeof EntityRenderer !== 'undefined' && EntityRenderer.handleContextMenu(event, 'bin_cluster', this)">
                        <td>${card}</td>
                        <td><a data-cluster-name="${escapeAttr(cluster.cluster_uuid)}" href="${escapeAttr(clusterUrl)}" onclick="Nav.openPath(this.href, event)" style="font-weight:600;">${escapeHtml(name)}</a>${clusterNameSource(cluster, axes[0] || activeAxis)} <button type="button" class="ui-button sm icon ghost" title="Rename cluster" onclick="renameBinCluster(${escapeAttr(jsString(cluster.cluster_id))}, ${escapeAttr(jsString(cluster.cluster_name || ''))}, { uuid: ${escapeAttr(jsString(cluster.cluster_uuid))}, collection: ${escapeAttr(jsString(collection))}, axis: ${escapeAttr(jsString(axes[0] || activeAxis))}, node_type: ${escapeAttr(jsString(file.is_container ? 'container' : 'file'))} })"><i class="fa-solid fa-pen"></i></button><div class="ui-muted mono" style="font-size:0.65rem;">${escapeHtml(axes.join(', ') || activeAxis)}</div></td>
                        <td class="mono num">${size.toLocaleString()}</td>
                        <td class="mono num">${Number(cluster.avg_stability || 0).toFixed(2)}</td>
                        <td><div style="display:flex; align-items:center; gap:8px;"><span class="ui-meter" style="flex:1;"><i style="--c:${cohesionColor}; width:${(cohesion * 100).toFixed(0)}%;"></i></span><span class="mono" style="color:${cohesionColor}; font-weight:600;">${(cohesion * 100).toFixed(0)}%</span></div></td>
                    </tr>`;
                }).join('') || '<tr><td colspan="5" class="ui-empty">No clusters match these filters.</td></tr>';
                this.setCount('clusters', `${rows.length.toLocaleString()} of ${cids.length.toLocaleString()}`);

                // The head is drawn once so a filter input keeps its focus while typing.
                const tbody = document.querySelector('#file-cluster-table tbody');
                if (tbody) { tbody.innerHTML = body; if (window.TableSelection) new window.TableSelection('file-cluster-table'); return; }
                document.getElementById('cluster-list').innerHTML = `<div class="ui-scroll ui-tablebox"><table id="file-cluster-table" class="ui-table compact"><thead>
                    <tr><th>Cluster</th><th>Name / axis</th><th>Members</th><th>Stability</th><th>Cohesion</th></tr>
                    <tr class="filter-row"><th>${filterInput('uuid', 'UUID...')}</th><th></th><th>${filterInput('minSize', 'Min...', 'type="number" min="0"')}</th><th>${filterInput('minStability', 'Min...', 'type="number" min="0" max="1" step="0.01"')}</th><th>${filterInput('minCohesion', 'Min...', 'type="number" min="0" max="1" step="0.01"')}</th></tr>
                </thead><tbody>${body}</tbody></table></div>`;
                if (window.TableSelection) new window.TableSelection('file-cluster-table');
            };

            // Initial render
            window.renderFileClustersTab();

            // Render inferred metadata as the same expandable table used by cluster metadata.
            const inferredClusterCard = (uuid) => {
                if (!uuid) return `<span class="ui-muted">—</span>`;
                const cluster = { ...(this.clusters[uuid] || {}), cluster_uuid: uuid };
                return window.EntityRenderer
                    ? window.EntityRenderer.renderClusterCard([cluster], true, null, { showUuid: true })
                    : `<span class="mono">${escapeHtml(uuid)}</span>`;
            };

            const inferredCategory = (icon, label, mapObj) => {
                const rows = Object.entries(mapObj || {}).sort(([, a], [, b]) => (b.percent || 0) - (a.percent || 0)).map(([value, item], index) => {
                    const confidence = Number(item.percent || 0);
                    const color = metadataColor({ value }, index);
                    const source = inferredClusterCard(item.cluster_uuid);
                    return `<tr><td><span class="metadata-value-dot" style="background:${escapeAttr(color)}"></span><span class="mono metadata-value-cell">${escapeHtml(value)}</span></td><td class="mono">${confidence}%</td><td>${source}</td><td><button class="ui-button sm icon ghost" title="Copy value" onclick="copyToClipboard(${escapeAttr(jsString(value))}, this); event.stopPropagation();"><i class="fa-regular fa-copy"></i></button></td></tr>`;
                }).join('');
                if (!rows) return '';
                return `<details class="metadata-axis"><summary><i class="${icon}"></i> ${escapeHtml(label)} <span class="dim">${Object.keys(mapObj || {}).length} values</span></summary><div class="metadata-axis-table-wrap" style="padding:0 14px 14px;"><table id="inferred-table-${metadataSlug(label)}" class="ui-table compact metadata-axis-table inferred-metadata-table"><thead><tr><th>Value</th><th>Confidence</th><th>Source cluster</th><th></th></tr></thead><tbody>${rows}</tbody></table></div></details>`;
            };

            const inferredTagCategory = (axis, values) => {
                const nodes = new Map();
                Object.entries(values || {}).forEach(([value, item]) => {
                    // `A:B#C` nests under `A:B`: the `#` tail is the deepest level.
                    const body = String(value).split('#')[0];
                    const parts = body.split(':').map((_, i, all) => all.slice(0, i + 1).join(':'));
                    if (body !== String(value)) parts.push(String(value));
                    const start = parts[0].toLowerCase() === axis.toLowerCase() ? 1 : 0;
                    let parent = null;
                    for (let i = start; i < parts.length; i++) {
                        const nodeValue = parts[i];
                        const node = nodes.get(nodeValue) || { value: nodeValue, item, children: [], parent };
                        node.item = i === parts.length - 1 ? item : (node.item || item);
                        node.parent = parent;
                        const parentNode = parent ? nodes.get(parent) : null;
                        if (parentNode && !parentNode.children.includes(nodeValue)) parentNode.children.push(nodeValue);
                        nodes.set(nodeValue, node);
                        parent = nodeValue;
                    }
                });
                const rows = [];
                const walk = (id, depth) => {
                    const node = nodes.get(id);
                    if (!node) return;
                    const rowId = `inferred-${metadataSlug(axis)}-${rows.length}`;
                    rows.push({ ...node, id: rowId, depth });
                    node.children.forEach(child => walk(child, depth + 1));
                };
                Array.from(nodes.keys()).filter(id => !nodes.get(id).parent).forEach(id => walk(id, 0));
                const html = rows.map(row => {
                    const confidence = Number(row.item.percent || 0);
                    const source = inferredClusterCard(row.item.cluster_uuid);
                    const color = metadataColor({ tag_id: row.value }, 0, 'tag_id');
                    return `<tr data-inferred-parent="${row.parent ? `inferred-${metadataSlug(axis)}-${rows.findIndex(r => r.value === row.parent)}` : ''}" style="${row.depth ? 'display:none;' : ''}"><td style="padding-left:${10 + row.depth * 18}px;"><button class="ui-button sm icon ghost" ${row.children.length ? `onclick="toggleInferredTagRow(${escapeAttr(jsString(row.id))}, event)"` : 'style="visibility:hidden;"'}><i class="fa-solid fa-chevron-${row.children.length ? 'right' : 'minus'}"></i></button><span class="metadata-value-dot" style="background:${escapeAttr(color)}"></span><span class="mono metadata-value-cell">${escapeHtml(row.value)}</span></td><td class="mono">${confidence}%</td><td>${source}</td><td><button class="ui-button sm icon ghost" title="Copy value" onclick="copyToClipboard(${escapeAttr(jsString(row.value))}, this); event.stopPropagation();"><i class="fa-regular fa-copy"></i></button></td></tr>`;
                }).join('');
                if (!html) return '';
                return `<details class="metadata-axis"><summary><i class="fa-solid fa-tags"></i> ${escapeHtml(axis)} <span class="dim">${Object.keys(values || {}).length} values</span></summary><div class="metadata-axis-table-wrap" style="padding:0 14px 14px;"><table id="inferred-table-${metadataSlug(axis)}" class="ui-table compact metadata-axis-table inferred-metadata-table"><thead><tr><th>Value</th><th>Confidence</th><th>Source cluster</th><th></th></tr></thead><tbody>${html}</tbody></table></div></details>`;
            };

            window.toggleInferredTagRow = (id, event) => {
                event.stopPropagation();
                const button = event.currentTarget;
                const root = button.closest('.metadata-axis');
                const open = button.getAttribute('aria-expanded') === 'true';
                button.setAttribute('aria-expanded', String(!open));
                button.innerHTML = `<i class="fa-solid fa-chevron-${open ? 'right' : 'down'}"></i>`;
                root.querySelectorAll('tbody tr').forEach(row => {
                    if (row.dataset.inferredParent !== id) return;
                    row.style.display = open ? 'none' : 'table-row';
                    if (open) row.querySelectorAll('[data-inferred-parent]').forEach(child => child.style.display = 'none');
                });
            };

            window.renderFileInferredMetadata = () => {
                const activeAxes = [...this.fvScoreAxes];
                const merge = (field) => activeAxes.reduce((out, axis) => {
                    for (const [value, item] of Object.entries((inferredMeta[axis] || {})[field] || {})) {
                        if (!out[value] || Number(out[value].percent || 0) < Number(item.percent || 0)) out[value] = item;
                    }
                    return out;
                }, {});
                const axisMeta = {
                    architecture: merge("architecture"),
                    executable_format: merge("executable_format"), batch_uuid: merge("batch_uuid"),
                    filename: merge("filename"), md5: merge("md5"), tags: {}
                };
                activeAxes.forEach(axis => Object.entries((inferredMeta[axis] || {}).tags || {}).forEach(([tagAxis, values]) => {
                    axisMeta.tags[tagAxis] = { ...axisMeta.tags[tagAxis], ...merge("tags")[tagAxis] };
                    Object.entries(values).forEach(([value, item]) => {
                        if (!axisMeta.tags[tagAxis][value] || Number(axisMeta.tags[tagAxis][value].percent || 0) < Number(item.percent || 0)) axisMeta.tags[tagAxis][value] = item;
                    });
                }));
                const inferredCategories = [
                    ["fa-solid fa-microchip", "Architecture", axisMeta.architecture],
                    ["fa-solid fa-file-code", "Executable Format", axisMeta.executable_format],
                    ["fa-solid fa-box", "Batch UUID", axisMeta.batch_uuid],
                    ["fa-solid fa-file", "File Name", axisMeta.filename],
                    ["fa-solid fa-fingerprint", "MD5", axisMeta.md5],
                ];
                // Plan D3: the file's own gated inferred tags (plan E's
                // cohesion/coverage gate on the cluster's `tag_distribution`),
                // shown as read-only chips above the live per-axis estimate
                // below -- these are the ones the system actually trusts.
                const gatedTags = file.inferred_tags || [];
                const tagPct = {};
                Object.values(axisMeta.tags || {}).forEach(values => Object.entries(values || {}).forEach(([v, item]) => {
                    tagPct[v] = Math.max(tagPct[v] || 0, Number(item.percent || 0));
                }));
                const gatedChipsHtml = gatedTags.length ? `<div style="display:flex; flex-wrap:wrap; gap:6px; align-items:center;" title="Gated inferred tags: cohesion + coverage checked"><i class="fa-solid fa-shield-halved ui-muted"></i>${gatedTags.map(t =>
                    `<span class="ui-chip ok mono">${escapeHtml(t)}${tagPct[t] ? ` <span class="ui-muted">${tagPct[t]}%</span>` : ''}</span>`).join('')}</div>` : '';

                let inferredHtml = gatedChipsHtml + inferredCategories.map(([icon, label, values]) => inferredCategory(icon, label, values)).join("");
                inferredHtml += Object.entries(axisMeta.tags || {}).sort(([a], [b]) => a.localeCompare(b)).map(([axis, values]) => inferredTagCategory(axis, values)).join("");
                const inferredEl = document.getElementById("inferred-meta");
                inferredEl.innerHTML = inferredHtml || '<div class="ui-empty">No inferred metadata for this axis.</div>';
                if (window.initMetadataTables) window.initMetadataTables(inferredEl);
                const axisEl = document.getElementById("fv-inf-axis");
                if (axisEl) axisEl.innerHTML = this.axisSegHtml('overview');
            };

            window.renderFileInferredMetadata();
            // Unique-value counts appended to the filter placeholders
            if (typeof loadFieldCardinalities === 'function') {
                loadFieldCardinalities(collection, 'func', {
                    'function_name': 'flt-func-name',
                    'namespace': 'flt-func-namespace',
                    'return_type': 'flt-func-ret_type',
                    'cluster_name': 'flt-func-cluster-name',
                    'note_owners': 'flt-func-note-owner'
                });
            }

            // Breadcrumb and containment panel; not awaited, they only fill
            // their own containers and must not hold up the rest of the view.
            this.loadLineage(collection, file_md5);

            // Silently fetch functions so they're ready when switching tabs
            this.loadFunctionsTable();

            // And the Similar count, so the tab says how much is behind it
            // before you click it.
            this.loadNeighborCount(collection, file_md5);

            // Apply tab from URL hash
            this.applyTabFromHash();

            // Register hashchange listener
            if (!this._hashBound) {
                this._onHashChange = () => this.applyTabFromHash();
                window.addEventListener('hashchange', this._onHashChange);
                this._hashBound = true;
            }

            // Initialize Notes panel silently
            if (typeof window.showFileNotes === 'function') {
                window.showFileNotes(fileId, false);
            }

        } catch (err) {
            console.error(err);
            document.getElementById('file-view-loader').innerHTML = `<i class="fa-solid fa-triangle-exclamation"></i> ${escapeHtml(err.message)}`;
        }
    },

    /**
     * Containment breadcrumb + "Extracted from / Contains" panel.
     *
     * Siblings need one extra lookup per parent: the lineage of a file lists
     * its parents, not its parents' other children. A file usually has one
     * parent, and multi-parent means the same child sitting in two archives,
     * so the neighbours are grouped per parent rather than merged.
     */
    async loadLineage(collection, file_md5) {
        const crumbEl = document.getElementById('file-lineage-breadcrumb');
        const parentsEl = document.getElementById('file-lineage-parents-panel');
        const childrenEl = document.getElementById('file-lineage-children-panel');
        if (!crumbEl) return;
        try {
            const lin = await Lineage.fetch(collection, file_md5);
            if (!this.container) return;   // view was destroyed mid-flight

            const siblingsByParent = {};
            const [, subtrees] = await Promise.all([
                Promise.all((lin.parents || []).map(async p => {
                    if (!p.exists) return;
                    try {
                        siblingsByParent[p.file_md5] = (await Lineage.fetch(collection, p.file_md5)).children || [];
                    } catch (e) {
                        console.error(e);
                    }
                })),
                // A container nested in this one is shown already expanded.
                Lineage.fetchSubtrees(collection, lin.children || []),
            ]);
            if (!this.container) return;

            crumbEl.innerHTML = Lineage.renderBreadcrumb(lin, collection);
            if (parentsEl) {
                parentsEl.innerHTML = Lineage.renderParents(lin, collection, siblingsByParent);
                if (window.TableSelection) {
                    parentsEl.querySelectorAll('.data-table').forEach(t => { if (t.id) new window.TableSelection(t.id); });
                }
            }
            if (childrenEl) {
                childrenEl.innerHTML = Lineage.renderChildren(lin, collection, subtrees);
                if (window.TableSelection) {
                    childrenEl.querySelectorAll('.data-table').forEach(t => { if (t.id) new window.TableSelection(t.id); });
                }
            }
        } catch (e) {
            console.error(e);
        }
    },

    /** The scoring axis as a segmented control. Functions have no Content score. */
    axisSegHtml(tab) {
        const types = window.BinSimScoreTypes || {};
        const btns = Object.entries(types).filter(([key]) => !(tab === 'functions' && key === 'score_content')).map(([key, meta]) => {
            const axis = key === "score" ? "overall" : key.replace(/^score_/, "");
            // Similar: the per-axis count lives in the title, so the tools fit beside the tabs.
            const n = tab === 'neighbors' ? (this.nbrAxisCounts || {})[key] : null;
            const title = n != null && n !== '' ? `${meta.label}: ${n} similar files` : meta.label;
            return `<button type="button" style="--c:${meta.color};" aria-pressed="${this.fvScoreAxes.has(axis)}" data-axis-key="${escapeAttr(key)}" title="${escapeAttr(title)}" onclick="FileView.toggleScoreAxis(${escapeAttr(jsString(axis))})">${escapeHtml(meta.label)}</button>`;
        }).join("");
        const title = tab === 'neighbors' ? 'Score used to sort similar files' : tab === 'functions' ? 'Scoring axis' : 'Score axes (one or more)';
        return btns ? `<span class="ui-seg sm" title="${title}">${btns}</span>` : '';
    },

    setCount(tab, text) {
        this.counts[tab] = text;
        const el = document.getElementById('fv-count');
        if (el && this.activeTab === tab) el.textContent = text;
    },

    /** Tools of the open tab, at the right of the tab bar, and the top-bar search scope. */
    renderTools() {
        const host = document.getElementById('fv-tools');
        if (!host) return;
        const tab = this.activeTab;
        const seg = (opts, cur, fn) => `<span class="ui-seg sm">${opts.map(o =>
            `<button type="button" aria-pressed="${o.v === cur}"${o.disabled ? ' disabled' : ''} title="${escapeAttr(o.title || o.label)}" onclick="FileView.${fn}(${escapeAttr(jsString(o.v))})">${o.label}</button>`).join('')}</span>`;
        const count = `<span class="ui-muted" id="fv-count">${escapeHtml(this.counts[tab] || '')}</span>`;
        const fbox = '<span class="ui-filterbox" id="fv-fbox"></span>';
        let html = '';
        if (tab === 'functions') {
            html = this.axisSegHtml('functions')
                + seg([{ v: 'auto', label: 'Auto', title: 'Group by tag when more than one tag is in scope' }, { v: 'tag', label: 'Tag', title: 'Always group by tag' }, { v: 'none', label: 'None', title: 'One flat list' }], this.fvGroupBy, 'setGroupBy').replace('class="ui-seg sm"', 'class="ui-seg sm" title="Group by"')
                + (this.entryUrl ? `<button type="button" class="ui-button sm icon ghost" title="Go to entry point" onclick="FileView.openEntry(event)"><i class="fa-solid fa-location-dot"></i></button>` : '')
                + fbox + count;
        } else if (tab === 'neighbors') {
            const poolId = window.getRoutingState ? window.getRoutingState().pool : null;
            html = seg([{ v: 'collection', label: 'Collection' }, { v: 'pool', label: 'Pool', disabled: !poolId, title: poolId ? 'Pool' : 'No pool in this context' }], this.nbrScope || (poolId ? 'pool' : 'collection'), 'setNeighborScope')
                + this.axisSegHtml('neighbors')
                + `<button type="button" class="ui-chip" aria-pressed="${this.nbrHidePacked}" style="--c:var(--danger);" title="Hide candidates that are themselves UPX-packed" onclick="FileView.toggleNeighborHidePacked()"><i class="fa-solid fa-box-archive"></i> Hide packed</button>`
                + fbox + count;
        } else if (tab === 'clusters') {
            html = this.axisSegHtml('clusters') + fbox + count;
        } else if (tab === 'strings') {
            const kinds = [['', 'All kinds'], ['ip', 'IP'], ['url', 'URL'], ['path', 'Path'], ['domain', 'Domain'], ['cmd,dropper,exploit', 'Commands'], ['registry', 'Registry'], ['ua', 'User agent'], ['none', 'Other']];
            html = `<select title="Kind" onchange="FileView.setStrKind(this.value)">${kinds.map(([v, l]) => `<option value="${v}"${v === this.strKind ? ' selected' : ''}>${l}</option>`).join('')}</select>` + count;
        } else if (tab === 'overview') {
            html = seg([{ v: '', label: 'Stored' }, { v: '1', label: '+ Inferred', title: 'Show the inferred value next to each stored one' }], this.metadataOverlay ? '1' : '', 'setMetadataOverlay');
        } else if (tab === 'tags') {
            const avail = this.fvTagsAvailableAxes();
            if (this.fvTagsAxis && !avail.includes(this.fvTagsAxis)) this.fvTagsAxis = '';
            const opts = [{ v: '', label: 'All' }, ...avail.map(a => ({ v: a, label: escapeHtml(a) }))];
            if (avail.length) {
                html = opts.length <= 4
                    ? seg(opts, this.fvTagsAxis, 'setTagsTreeAxis').replace('class="ui-seg sm"', 'class="ui-seg sm" title="Axis"')
                    : `<select title="Axis" onchange="FileView.setTagsTreeAxis(this.value)">${opts.map(o => `<option value="${escapeAttr(o.v)}"${o.v === this.fvTagsAxis ? ' selected' : ''}>${o.v ? o.label : 'All axes'}</option>`).join('')}</select>`;
            }
        }
        host.innerHTML = html;
        const box = document.getElementById('fv-fbox');
        if (box && window.UI && UI.FilterBox) UI.FilterBox.bind(box, document.getElementById(`file-panel-${tab}`), `file-${tab}`, () => { if (this.fvSelectedTag) this.clearTreeSelection(); },
                tab === 'functions' ? () => (this.fnQ ? [{ label: 'Search', v: this.fnQ, remove: () => { this.fnQ = ''; this.registerSearch(); this.loadFunctionsTable({ reset: true }); } }] : []) : null);
        this.registerSearch();
    },

    /** The top-bar search box filters the open tab's list (SearchPalette.setList). */
    registerSearch() {
        if (!window.SearchPalette) return;
        const lists = {
            functions: { label: 'Functions', q: this.fnQ, apply: (t) => { this.fnQ = t || ''; this.loadFunctionsTable({ reset: true }); } },
            neighbors: { label: 'Similar files', q: this.nbrQ, apply: (t) => { this.nbrQ = t || ''; this.searchNeighbors(); } },
            clusters: { label: 'Clusters', q: this.clusterFilters.q, apply: (t) => { this.clusterFilters.q = t || ''; if (window.renderFileClustersTab) window.renderFileClustersTab(); } },
            strings: { label: 'Strings', q: this.strQ, apply: (t) => { this.strQ = (t || '').trim(); this.loadStringsPanel(true); } },
            tags: { label: 'Tags', q: this.fvTagsQuery, apply: (t) => this.setTagsQuery(t || '') },
        };
        const list = lists[this.activeTab];
        SearchPalette.setList(list ? { ...list, apply: (t) => { list.apply(t); this.registerSearch(); } } : null);
    },

    openEntry(e) {
        if (this.entryUrl) Nav.openPath(this.entryUrl, e);
    },

    toggleScoreAxis(axis) {
        if (this.activeTab === "neighbors" || this.activeTab === "functions") {
            this.fvScoreAxes = new Set([axis]);
        } else if (this.fvScoreAxes.has(axis) && this.fvScoreAxes.size > 1) {
            this.fvScoreAxes.delete(axis);
        } else {
            this.fvScoreAxes.add(axis);
        }
        this.renderTools();
        if (window.renderFileClustersTab) window.renderFileClustersTab();
        if (window.renderFileInferredMetadata) window.renderFileInferredMetadata();
        if (this.renderFileMetadata) this.renderFileMetadata();
        if (this.activeTab === "neighbors" && this.neighborsLoaded) this.searchNeighbors();
        if (this.activeTab === "functions") this.loadFunctionsTable({ reset: true });
    },

    scoreSort() {
        const axis = [...this.fvScoreAxes][0] || "overall";
        return axis === "overall" ? "score" : `score_${axis}`;
    },

    setMetadataOverlay(enabled) {
        this.metadataOverlay = !!enabled;
        this.renderTools();
        if (this.renderFileMetadata) this.renderFileMetadata();
    },

    setMetadataThreshold(value) {
        this.metadataThreshold = Math.max(0, Math.min(100, Number(value) || 0));
        if (this.renderFileMetadata) this.renderFileMetadata();
    },

    // Old links: #metadata / #inferred -> Overview, #files / #extracted_from / #parents -> Lineage.
    TAB_ALIASES: { metadata: 'overview', inferred: 'overview', files: 'lineage', extracted_from: 'lineage', parents: 'lineage' },

    switchTab(tabId, push = true) {
        tabId = this.TAB_ALIASES[tabId] || tabId;
        this.activeTab = tabId;
        document.querySelectorAll('#file-view-tabs .bsim-tab').forEach(btn => {
            const on = btn.id === `file-tab-btn-${tabId}`;
            btn.classList.toggle('active', on);
            btn.setAttribute('aria-selected', String(on));
        });
        document.querySelectorAll('.file-view-panel').forEach(panel => panel.style.display = 'none');

        const panel = document.getElementById(`file-panel-${tabId}`);
        if (panel) panel.style.display = 'block';
        this.renderTools();

        if (tabId === 'functions') {
            this.fitFunctionsScroll();
            if (!this._fitBound) {
                this._fitBound = true;
                window.addEventListener('resize', () => this.fitFunctionsScroll());
            }
        }
        if (tabId === 'functions' && !this.functionsLoaded) {
            this.loadFunctionsTable();
        }
        if (tabId === 'neighbors') {
            this.loadNeighborsPanel();
        }
        if (tabId === 'tags') {
            this.renderFileTagsTab();
        }
        if (tabId === 'tree') {
            this.renderClusterTree();
        }
        if (tabId === 'strings') {
            this.loadStringsPanel();
        }
        if (tabId === 'intel' && window.ExtIntel && this.file) {
            ExtIntel.renderPanel(document.getElementById('file-panel-intel'), this.params.collection || this.file.collection, this.file);
        }

        if (push && location.hash.slice(1) !== tabId) {
            history.pushState(null, '', location.pathname + location.search + '#' + tabId);
        }
    },

    /** One parent / this / children table per cluster of the file on the active axis. */
    renderClusterTree() {
        const el = document.getElementById('file-panel-tree');
        const bc = (this.file && this.file.bin_clusters) || {};
        const axis = [...this.fvScoreAxes][0] || 'overall';
        const uuids = (Array.isArray(bc) ? bc : bc[axis] || []).slice(0, 8);
        const key = axis + uuids.join();
        if (el.dataset.key === key) return;
        el.dataset.key = key;
        el.innerHTML = uuids.length ? '' : '<div class="ui-empty">No clusters.</div>';
        // First cluster open, the rest collapsed: each explorer is a heavy graph.
        uuids.forEach((u, i) => {
            const d = document.createElement('details');
            d.className = 'ui-panel';
            d.open = i === 0;
            d.innerHTML = `<summary>Cluster ${escapeHtml(UI.shortId(u))}</summary><div></div>`;
            el.appendChild(d);
            const go = () => ClusterTreeExplorer.render(d.lastElementChild, { kind: 'file', collection: this.params.collection || this.file.collection, axis, nodeType: this.file.is_container ? 'container' : '', uuid: u });
            if (d.open) go(); else d.addEventListener('toggle', go, { once: true });
        });
    },

    applyTabFromHash() {
        const allowedTabs = ['overview', 'tree', 'tags', 'functions', 'clusters', 'strings', 'lineage', 'neighbors', 'intel'];
        let tab = location.hash.slice(1);
        tab = this.TAB_ALIASES[tab] || tab;
        if (!tab && location.pathname.endsWith('/strings')) tab = 'strings';

        const hasChildren = this.file && (this.file.child_count > 0 || this.file.is_container);
        const hasParents = this.file && !!this.file.parent_md5;

        const btnLineage = document.getElementById('file-tab-btn-lineage');
        if (btnLineage) btnLineage.style.display = hasChildren || hasParents ? '' : 'none';

        if (!allowedTabs.includes(tab)) tab = hasChildren ? 'lineage' : 'overview';
        if (tab === 'lineage' && !hasChildren && !hasParents) tab = 'overview';

        this.switchTab(tab, false);
    },

    // Filter inputs -> /api/function/search params. Same names the function
    // search view uses, so the server-side handling is shared.
    FUNC_FILTERS: {
        'flt-func-name': 'function_name',
        'flt-func-namespace': 'namespace',
        'flt-func-ret_type': 'return_type',
        'flt-func-address': 'entrypoint_address',
        'flt-func-tag': 'func_tag',
        'flt-func-cluster': 'cluster_uuid',
        'flt-func-cluster-name': 'cluster_name',
        'flt-func-min-cohesion': 'min_cohesion',
        'flt-func-min-features': 'min_features',
        'flt-func-min-callers': 'min_callers',
        'flt-func-min-callees': 'min_callees',
        'flt-func-note-owner': 'note_owner'
    },

    // attachAutocomplete rebinds focus/click/input on the element, so the inline
    // onfocus only ever runs once — same wiring as the function search view.
    attachFieldAutocomplete(input, field) {
        if (typeof attachAutocomplete !== 'function') return;
        attachAutocomplete(input, 'func', field, (val) => {
            input.value = val;
            this.applyFilters();
        });
    },

    attachTagFilterAutocomplete(input) {
        if (typeof attachTagAutocomplete !== 'function') return;
        attachTagAutocomplete(input, (val) => {
            input.value = val;
            this.applyFilters();
        });
    },

    applyFilters() {
        clearTimeout(this._filterTimer);
        this.loadFunctionsTable({ reset: true });
    },

    buildFunctionsQuery(offset) {
        const collection = this.params.collection || '';
        const file_md5 = this.params.md5 || this.params.file_md5;
        const apiParams = (window.getApiParams || window.parent.getApiParams)(collection);
        const p = new URLSearchParams(apiParams);
        // A container has no functions of its own, so file_md5= would show an
        // empty tab. Unpacking stops at MAX_DEPTH=2: root_md5 covers a whole
        // upload, and md5 (file_md5 OR parent_md5) covers a mid-tree subtree,
        // so between them every container's subtree is reachable.
        if (this.file && this.file.is_container) {
            p.set(this.file.root_md5 ? 'md5' : 'root_md5', file_md5);
        } else {
            p.set('file_md5', file_md5);
        }
        p.set('offset', offset);
        p.set('limit', this.FUNC_PAGE_SIZE);
        p.set('sort_by', this.sortState.col);
        p.set('sort_order', this.sortState.dir === 1 ? 'asc' : 'desc');
        FunctionFilters.setParams(p, this.FUNC_FILTERS);
        if (this.fnQ) p.set('q', this.fnQ);
        p.set('score_axis', [...this.fvScoreAxes][0] || 'overall');
        return p.toString();
    },

    // `at` (page mode): the offset of the page to show.
    async loadFunctionsTable({ reset = false, at } = {}) {
        const paged = window.Paging.mode() === 'page';
        if (this.funcPage.loading && !reset) return;
        // No `functionsLoaded` guard here: this is also the "load the next page"
        // entry point for the infinite scroll. Having everything already is what
        // the total check below covers; callers that only want the first page
        // check functionsLoaded themselves.
        if (!paged && !reset && this.funcPage.total !== null && this.functions.length >= this.funcPage.total) return;

        const tbody = document.getElementById('file-functions-tbody');
        if (reset) {
            this.functions = [];
            this.funcPage.total = null;
            this.funcOffset = 0;
        }
        if (at !== undefined) this.funcOffset = at;
        this.funcPage.loading = true;
        this.setFunctionsStatus('<i class="fa-solid fa-spinner fa-spin"></i> Loading...');

        // Bump on every request so a slow earlier page can't overwrite a newer filter's result
        const reqId = ++this.funcPage.reqId;

        try {
            const res = await fetch(`/api/function/search?${this.buildFunctionsQuery(paged ? this.funcOffset : this.functions.length)}`);
            if (!res.ok) throw new Error("Functions load failed");
            const data = await res.json();
            if (reqId !== this.funcPage.reqId) return;
            if (data.error) throw new Error(data.error);

            this.functions = paged ? (data.functions || []) : this.functions.concat(data.functions || []);
            this.funcPage.total = data.total || 0;
            this.syncFunctionsUrl(paged);
            this.functionEmptyMessage = data.message || '';
            this.funcClusters = Object.assign(this.funcClusters || {}, data.clusters || {});
            document.getElementById('functions-count').innerText = this.funcPage.total;
            this.setCount('functions', `${this.functions.length.toLocaleString()} of ${Number(this.funcPage.total).toLocaleString()}`);
            this.renderFunctionsTable();
            this.fitFunctionsScroll();
            this.functionsLoaded = true;
        } catch (e) {
            console.error(e);
            if (reqId !== this.funcPage.reqId) return;
            if (tbody) tbody.innerHTML = `<tr><td colspan="8" class="ui-empty"><i class="fa-solid fa-circle-exclamation"></i> Error loading functions: ${escapeHtml(e.message)}</td></tr>`;
            this.setFunctionsStatus('');
        } finally {
            if (reqId === this.funcPage.reqId) this.funcPage.loading = false;
        }
    },

    // Only page mode puts the offset in the URL, so a page can be shared.
    syncFunctionsUrl(paged) {
        const u = new URL(location.href);
        if (paged && this.funcOffset) u.searchParams.set('offset', this.funcOffset);
        else u.searchParams.delete('offset');
        history.replaceState(history.state, '', u.pathname + u.search + u.hash);
    },

    setFunctionsStatus(html) {
        const el = document.getElementById('file-func-status');
        if (el) el.innerHTML = html;
    },

    /** The list takes the viewport height left under the controls (measured with
     * the page scrolled to its top), so only the rows scroll. */
    fitFunctionsScroll() {
        const el = document.getElementById('file-func-scroll');
        if (!el || el.offsetParent === null) return;
        const page = document.getElementById('file-view-content');
        const top = el.getBoundingClientRect().top + (page ? page.scrollTop : 0);
        el.style.maxHeight = `${Math.max(300, window.innerHeight - top - 40)}px`;
        // whatever sits under the list (status line, card padding) must not push the page into scrolling
        const over = page ? page.scrollHeight - page.clientHeight : 0;
        if (over > 0) el.style.maxHeight = `${Math.max(300, el.clientHeight - over)}px`;
    },

    // Loads the next page whenever the table is scrolled near the bottom.
    bindFunctionsScroll() {
        const scroller = document.getElementById('file-func-scroll');
        if (!scroller || scroller._funcScrollBound) return;
        scroller._funcScrollBound = true;
        scroller.addEventListener('scroll', () => {
            if (window.Paging.mode() === 'scroll' && scroller.scrollTop + scroller.clientHeight >= scroller.scrollHeight - 200) {
                this.loadFunctionsTable();
            }
        });
    },

    /**
     * Fill the Similar tab's count without loading the panel.
     *
     * limit=0 returns an empty page and a correct total -- /api/bin_sim/search
     * computes it independently of the page (a ZCARD on the unfiltered path) --
     * which is the same trick refreshNeighborPillCounts already uses. The count
     * used to appear only after the tab had been opened once, so the one number
     * that tells you whether opening it is worth it was behind opening it.
     */
    async loadNeighborCount(collection, file_md5) {
        try {
            const qs = new URLSearchParams();
            qs.set('md5', file_md5);
            const poolId = window.getRoutingState ? window.getRoutingState().pool : null;
            if (poolId) qs.set('pool', poolId); else qs.set('collection', collection);
            qs.set('min_score', window.defaultFileMinScore ? window.defaultFileMinScore() : '0');
            qs.set('limit', '0');

            const res = await fetch(`/api/bin_sim/search?${qs.toString()}`);
            if (!res.ok) return;
            const data = await res.json();
            if (!this.container) return;   // view was destroyed mid-flight

            const countEl = document.getElementById('nbr-count');
            const countWrap = document.getElementById('nbr-count-wrap');
            if (countEl && data.total !== undefined) countEl.innerText = data.total.toLocaleString();
            if (countWrap) countWrap.style.display = 'inline';
            const statEl = document.getElementById('fv-stat-similar');
            if (statEl && data.total !== undefined) statEl.textContent = data.total.toLocaleString();
        } catch (e) { /* the tab still works without its count */ }
    },

    async loadNeighborsPanel() {
        if (this.neighborsLoaded) return;
        this.neighborsLoaded = true;

        const poolId = window.getRoutingState ? window.getRoutingState().pool : null;
        this.nbrScope = poolId ? 'pool' : 'collection';
        this.renderTools();

        await this.searchNeighbors();
    },

    debounceNeighborsSearch() {
        if (this.neighborsDebounceTimer) clearTimeout(this.neighborsDebounceTimer);
        this.neighborsDebounceTimer = setTimeout(() => this.searchNeighbors(), 400);
    },

    async searchNeighbors() {
        const tbody = document.getElementById('nbr-results-tbody');
        if (!tbody) return;
        tbody.innerHTML = '<tr><td colspan="9" class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i> Loading similar files...</td></tr>';

        const collection = this.params.collection || '';
        const file_md5 = this.params.md5 || this.params.file_md5;
        const poolId = window.getRoutingState ? window.getRoutingState().pool : null;
        const scope = this.nbrScope || (poolId ? 'pool' : 'collection');

        const qs = new URLSearchParams();
        qs.set('md5', file_md5);
        if (scope === 'pool' && poolId) qs.set('pool', poolId);
        else qs.set('collection', collection);

        qs.set("sort", this.scoreSort());
        qs.set('min_score', document.getElementById('nbr-min-score')?.value
            || (window.defaultFileMinScore ? window.defaultFileMinScore() : '0'));

        const setIfVal = (id, key) => {
            const v = document.getElementById(id)?.value;
            if (v) qs.set(key, v);
        };
        if (this.nbrQ) qs.set('q', this.nbrQ);
        setIfVal('nbr-max-score', 'max_score');
        setIfVal('nbr-file-name', 'file_name');
        setIfVal('nbr-arch', 'arch');
        setIfVal('nbr-min-funcs', 'min_funcs');
        setIfVal('nbr-max-funcs', 'max_funcs');
        setIfVal('nbr-min-cov', 'min_coverage');
        setIfVal('nbr-max-cov', 'max_coverage');
        setIfVal('nbr-min-shared', 'min_shared');
        setIfVal('nbr-cluster', 'bin_cluster_uuid');
        qs.set('limit', document.getElementById('nbr-limit')?.value || '50');

        const tagList = (id) => (document.getElementById(id)?.value || '').split(',').map(s => s.trim()).filter(Boolean);
        tagList('nbr-file-tag').forEach(t => qs.append('file_tag', t));
        tagList('nbr-exclude-file-tag').forEach(t => qs.append('exclude_file_tag', t));
        // Anchored on this file's own md5 -- exclude_file_tag only drops the
        // *other* side of a pair (search_bin_sim.py), so this stays correct even
        // when file_md5 itself is UPX-packed.
        if (this.nbrHidePacked) {
            qs.append('exclude_file_tag', 'packer:upx');
        }

        try {
            const res = await fetch(`/api/bin_sim/search?${qs.toString()}`);
            if (!res.ok) throw new Error("Neighbors search failed");
            const data = await res.json();
            const items = data.items || data.results || [];
            const html = window.renderBinSimPairs ? window.renderBinSimPairs(items, 0, file_md5, qs.get('sort')) : '';
            tbody.innerHTML = html || '<tr><td colspan="9" class="ui-empty">No similar files found.</td></tr>';
            const countEl = document.getElementById('nbr-count');
            if (countEl) countEl.innerText = data.total ?? items.length;
            this.setCount('neighbors', `${items.length.toLocaleString()} of ${Number(data.total ?? items.length).toLocaleString()}`);
            const countWrap = document.getElementById('nbr-count-wrap');
            if (countWrap) countWrap.style.display = 'inline';
            if (window.TableSelection) new window.TableSelection('nbr-results-table');
            this.refreshNeighborPillCounts(qs);
        } catch (e) {
            console.error(e);
            tbody.innerHTML = `<tr><td colspan="9" class="ui-empty"><i class="fa-solid fa-circle-exclamation"></i> Error loading similar files: ${escapeHtml(e.message)}</td></tr>`;
        }
    },

    setNeighborScope(v) {
        this.nbrScope = v;
        this.renderTools();
        this.searchNeighbors();
    },

    // Anchored on this file's md5: packer stub matches drown out real payload similarity.
    toggleNeighborHidePacked() {
        this.nbrHidePacked = !this.nbrHidePacked;
        this.renderTools();
        this.searchNeighbors();
    },

    // Cheap limit=0 count-only requests per score type, so the pills show
    // "(N)" the same way the bin-sim search hero does -- one extra request
    // per type, fired after the real search so it never blocks results.
    refreshNeighborPillCounts(baseQs) {
        const types = window.BinSimScoreTypes || {};
        Object.keys(types).forEach(async (v) => {
            try {
                const u = new URLSearchParams(baseQs);
                u.set('sort', v);
                u.set('limit', '0');
                const res = await fetch(`/api/bin_sim/search?${u.toString()}`);
                if (!res.ok) return;
                const data = await res.json();
                if (data.total === undefined) return;
                (this.nbrAxisCounts = this.nbrAxisCounts || {})[v] = data.total.toLocaleString();
                const el = document.querySelector(`#fv-tools [data-axis-key="${v}"]`);
                if (el && this.activeTab === 'neighbors') el.title = `${types[v].label}: ${this.nbrAxisCounts[v]} similar files`;
            } catch (e) {}
        });
    },

    toggleSort(col) {
        if (this.sortState.col === col) {
            this.sortState.dir = -this.sortState.dir;
        } else {
            this.sortState.col = col;
            this.sortState.dir = 1;
        }

        ['function_name', 'entrypoint_address', 'bsim_features_count', 'caller_count', 'callee_count'].forEach(c => {
            const el = document.getElementById(`sort-icon-${c}`);
            if (el) {
                el.innerText = this.sortState.col === c ? (this.sortState.dir === 1 ? '▲' : '▼') : '↕';
            }
        });

        this.loadFunctionsTable({ reset: true });
    },

    handleFilterChange() {
        clearTimeout(this._filterTimer);
        this._filterTimer = setTimeout(() => this.loadFunctionsTable({ reset: true }), 350);
    },

    handleFilterKey(e) {
        if (e.key === 'Enter') this.applyFilters();
    },

    renderFunctionsTable() {
        const tbody = document.getElementById('file-functions-tbody');
        if (!tbody) return;

        // Filtering, sorting and paging all happen server-side; render what we hold.
        if (this.functions.length === 0) {
            tbody.innerHTML = `<tr><td colspan="8" class="ui-empty">${escapeHtml(this.functionEmptyMessage || 'No functions found.')}</td></tr>`;
            this.setFunctionsStatus('');
            return;
        }

        const collection = this.params.collection || '';
        const file_md5 = this.params.md5 || this.params.file_md5;

        const rowHtml = (f) => {
            const entry = f.entrypoint_address || '';
            const funcName = fnName(f) || 'unknown';
            const featCount = f.bsim_features_count || 0;
            const fColl = f.collection || collection;
            // A container's tab lists its whole subtree, so the owning file is
            // per row, not the file being viewed.
            const fMd5 = f.file_md5 || file_md5;
            const funcId = f.function_id || `${fColl}:func:${fMd5}:${entry}`;
            // renderFunction/context menu read these off the object; the search API may omit them
            f.collection = fColl;
            f.file_md5 = fMd5;
            f.function_id = funcId;

            // Notes
            const noteBtn = window.EntityRenderer ? window.EntityRenderer.renderNoteButton(funcId, f.note_owners, { isTable: true, raw_data: f }) : '';

            // Tags
            const tagsHtml = window.EntityRenderer ? window.EntityRenderer.renderTag('function', funcId, f.tags || [], f.user_tags || []) : '';

            // Clusters
            const cls = (f.clusters || []).map(uuid => (this.funcClusters || {})[uuid] || this.clusters[uuid]).filter(Boolean);
            const clusterCardHtml = window.EntityRenderer ? window.EntityRenderer.renderClusterCard(cls) : '';

            // Clickable details URL
            let poolId = null;
            if (window.getRoutingState && window.getRoutingState().pool) {
                poolId = window.getRoutingState().pool;
            }
            let detailUrl = `/collections/${encodeURIComponent(fColl)}/files/${fMd5}/functions/${entry}`;
            if (poolId) {
                detailUrl = `/pools/${encodeURIComponent(poolId)}` + detailUrl;
            }

            // Only meaningful for a container, where each row came out of a
            // different extracted file.
            const originHtml = fMd5 === file_md5 ? '' : `
                <div class="lineage-path" style="margin-top:2px;">
                    from <b class="lineage-link" onclick="event.stopPropagation(); openFileDetails(${escapeAttr(jsString(fColl))}, ${escapeAttr(jsString(fMd5))}, ${escapeAttr(jsString(f.file_name || ''))}, event)">${escapeHtml(middleTruncate(f.file_name || fMd5, 40))}</b>
                </div>`;

            return `
                <tr class="sim-row" data-id="${escapeAttr(funcId)}"
                    data-entity-data='${escapeAttr(JSON.stringify(f))}'
                    oncontextmenu="typeof EntityRenderer !== 'undefined' && EntityRenderer.handleContextMenu(event, 'function', this)">
                    <td class="sim-cell" style="min-width:300px;">
                        ${window.EntityRenderer ? window.EntityRenderer.renderFunction(f, { hideNote: true }) : funcName}
                        ${originHtml}
                    </td>
                    <td>
                        <span class="mono" onclick="Nav.openPath(${escapeAttr(jsString(detailUrl))}, event)" style="color:var(--accent); cursor:pointer;">@ ${entry}</span>
                    </td>
                    <td>${tagsHtml}</td>
                    <td>${clusterCardHtml}</td>
                    <td>
                        <div style="display:inline-flex; align-items:center; gap:6px;">
                            <span class="mono" style="color:var(--accent); font-weight:bold;">${featCount}</span>
                            <button type="button" class="ui-button sm icon ghost" onclick="showFeaturePanel(${escapeAttr(jsString(funcId))}, event)" title="Show Features"><i class="fa-solid fa-magnifying-glass"></i></button>
                        </div>
                    </td>
                    <td class="num">${window.EntityRenderer ? window.EntityRenderer.renderCallCount(f.caller_count) : (f.caller_count || 0)}</td>
                    <td class="num">${window.EntityRenderer ? window.EntityRenderer.renderCallCount(f.callee_count) : (f.callee_count || 0)}</td>
                    <td class="act">${noteBtn}</td>
                </tr>
            `;
        };

        // Grouped: functions bucketed by their top-level tag node, folded with
        // the same fvOpen state the sidebar tree uses -- one dropdown tree,
        // shared between sidebar and table, exactly like bin-sim's bsim-grp-row.
        const nodes = this.fvTree();
        const grouped = this.fvGroupBy === 'tag'
            || (this.fvGroupBy === 'auto' && !this.fvSelectedTag && nodes.length > 1);

        if (!grouped) {
            tbody.innerHTML = this.functions.map(rowHtml).join('');
        } else {
            const dot = (id) => (typeof TagColor !== 'undefined')
                ? `<span class="bsim-node-dot" style="background:${TagColor.forTag(id)}; margin-right:6px;"></span>` : '';
            const out = [];
            const rest = new Set(this.functions);
            nodes.forEach(n => {
                // An axis head's id is the axis name, not a tag prefix (origin = fid:, boilerplate:, ...).
                const matches = this.functions.filter(f => (f.tags || []).some(t => n.axisHead ? TagColor.axisOf(t) === n.id : t.startsWith(n.prefix)));
                matches.forEach(f => rest.delete(f));
                const open = this.fvOpen.has(n.id);
                out.push(`
                    <tr class="bsim-grp-row" onclick="FileView.toggleTreeNode(${escapeAttr(jsString(n.id))})">
                        <td colspan="8">
                            <div style="display:flex; align-items:center; gap:10px;">
                                <span class="bsim-caret-btn">${open ? '▼' : '▶'}</span>
                                ${dot(n.id)}
                                <span style="font-weight:600;">${escapeHtml(n.label)}</span>
                                <div style="flex:1;"></div>
                                <span style="color:var(--subtle); font-size:0.74rem;">${matches.length}</span>
                            </div>
                        </td>
                    </tr>`);
                if (open) matches.forEach(f => out.push(rowHtml(f)));
            });
            if (rest.size) {
                const open = this.fvOpen.has('__untagged__');
                out.push(`
                    <tr class="bsim-grp-row" onclick="FileView.toggleTreeNode('__untagged__')">
                        <td colspan="8">
                            <div style="display:flex; align-items:center; gap:10px;">
                                <span class="bsim-caret-btn">${open ? '▼' : '▶'}</span>
                                <span style="font-weight:600; color:var(--dim);">(untagged)</span>
                                <div style="flex:1;"></div>
                                <span style="color:var(--subtle); font-size:0.74rem;">${rest.size}</span>
                            </div>
                        </td>
                    </tr>`);
                if (open) [...rest].forEach(f => out.push(rowHtml(f)));
            }
            tbody.innerHTML = out.join('');
        }

        const shown = this.functions.length;
        const total = this.funcPage.total ?? shown;
        if (window.Paging.mode() === 'page') {
            this.setFunctionsStatus(window.Paging.footer({ offset: this.funcOffset, total, size: this.FUNC_PAGE_SIZE, shown }));
            window.Paging.bind(document.getElementById('file-func-status'),
                () => ({ offset: this.funcOffset, total: this.funcPage.total || 0, size: this.FUNC_PAGE_SIZE }),
                off => {
                    this.loadFunctionsTable({ at: off });
                    const sc = document.getElementById('file-func-scroll');
                    if (sc) sc.scrollTop = 0;
                });
        } else {
            this.setFunctionsStatus(shown < total ? `Showing ${shown} of ${total} — scroll for more` : `${total} function${total === 1 ? '' : 's'}`);
        }
        this.bindFunctionsScroll();
        this.renderTagTree();

        // TableSelection takes an element id, not an element (constructor is idempotent per table)
        if (window.TableSelection) {
            new window.TableSelection('file-func-table');
        }
    },

    // ---- Function tag tree sidebar --------------------------------------
    // Ported from bin-sim's tag tree (binary_similarity.js: fileSimTree /
    // fileSimTreeRoot / fileSimAxisNodes). That tree reads backend-precomputed
    // `tags_summary` rows shaped for a TWO-SIDED comparison (a/b counts per
    // tag, drift between sides) -- genuinely comparison-specific data, not a
    // flat `{tags:[...]}` shape, so it isn't reusable as-is for one file's
    // function list. What IS reused verbatim: the CSS classes/layout
    // (#fv-tree-sidebar mirrors #bsim-sidebar), `fileSimTagParts()` and
    // `TagColor.forTag()` from binary_similarity.js (both globals, already
    // loaded on this page) for tag decomposition/colour, and the same
    // click-to-filter interaction feel. The tree itself -- counting tags
    // across `this.functions` and grouping name -> version -- is new, small,
    // and single-sided by construction (no drift/sankey/cross-axis: those are
    // two-sided-only concepts with nothing to port).
    // ponytail: tree only reflects functions already paged into `this.functions`
    // (grows as you scroll, narrows with any active filter -- same "scope
    // narrows everything" feel bin-sim's chips have), not a full-file
    // aggregate. A dedicated backend summary endpoint would fix that; skip
    // until someone needs whole-file counts before scrolling/filtering.
    fvSelectedTag: null,
    // Which tree nodes are unfolded, keyed by node id -- which is a tag id.
    fvOpen: new Set(),
    // Tag counts across the WHOLE file, independent of whatever the table's
    // filter row currently has typed in. Scoping the table to one tag used to
    // rebuild the tree from `this.functions` -- which is the *filtered* page --
    // so the tree would collapse down to just the branch you clicked. This is
    // fetched once per file (fvLoadTagIndex) and never touched by table filters.
    fvTagIndex: null,

    // Pages through every function this file has, ignoring the table's filter
    // row, to build a stable tag count. Runs once per file load, in the
    // background; the tree/axis picker fall back to the filtered page's counts
    // until it lands.
    // ponytail: no backend tag-aggregate endpoint exists yet (bin-sim's
    // tags_summary is two-sided-comparison-shaped, not reusable here -- see the
    // note on fvTree below), so this pages the same search endpoint with a
    // bigger limit and no filters. Capped at 20k functions; add a real
    // aggregate endpoint if a file blows past that.
    async fvLoadTagIndex() {
        const collection = this.params.collection || '';
        const file_md5 = this.params.md5 || this.params.file_md5;
        const apiParams = (window.getApiParams || window.parent.getApiParams)(collection);
        const counts = {};
        // Distinct-function count per tag ancestor id, for the Tags tab's
        // function-count column: crosses each inherited file tag (which is
        // itself a folded-up ancestor of some function tag, see
        // origin_parent in tag_taxonomy.py) against the functions that carry
        // it. `TagColor.chain` mirrors the backend's ancestor-bucket rule, so
        // a node id here is the same string the search index buckets a
        // function's tags under -- one function can count once per ancestor
        // even if several of its own tags share that ancestor (e.g. two
        // `yara:*` hits both counting once under `yara`).
        const funcCounts = {};
        let offset = 0;
        const PAGE = 500, CAP = 20000;
        let capped = false;
        try {
            while (offset < CAP) {
                const p = new URLSearchParams(apiParams);
                if (this.file && this.file.is_container) {
                    p.set(this.file.root_md5 ? 'md5' : 'root_md5', file_md5);
                } else {
                    p.set('file_md5', file_md5);
                }
                p.set('offset', offset);
                p.set('limit', PAGE);
                const res = await fetch(`/api/function/search?${p.toString()}`);
                if (!res.ok) break;
                const data = await res.json();
                (data.functions || []).forEach(f => {
                    const ancestors = new Set();
                    (f.tags || []).forEach(t => {
                        counts[t] = (counts[t] || 0) + 1;
                        TagColor.chain(t).forEach(id => ancestors.add(id));
                        ancestors.add(t); // exact tag too -- chain() stops at the detail-stripped group
                    });
                    ancestors.forEach(id => { funcCounts[id] = (funcCounts[id] || 0) + 1; });
                });
                offset += PAGE;
                if (!data.functions || data.functions.length < PAGE || offset >= (data.total || 0)) break;
                if (offset >= CAP) capped = true;
            }
        } catch (e) {
            console.error('tag index load failed', e);
        }
        this.fvTagIndex = counts;
        this.fvTagFuncCounts = funcCounts;
        // ponytail: functions past the 20k-per-file cap above never get
        // counted; the column marks a capped file with a trailing "+"
        // instead of pretending the number is exact. Add a real per-file
        // tag-facet endpoint if that cap starts mattering.
        this.fvTagFuncCountsCapped = capped;
        this.renderTagTree();
        if (this.activeTab === 'tags') this.fvTagsRenderTree();
    },

    // Function count for a Tags-tab node id, sourced from fvTagFuncCounts
    // (built alongside the existing fvTagIndex pass). `undefined` means the
    // index hasn't landed yet -- callers show a loading placeholder instead
    // of a false zero.
    fvTagFuncCountFor(id) {
        if (!this.fvTagFuncCounts) return undefined;
        return this.fvTagFuncCounts[id] || 0;
    },

    fvTagCounts() {
        if (this.fvTagIndex) return this.fvTagIndex;
        const counts = {};
        (this.functions || []).forEach(f => {
            (f.tags || []).forEach(t => { counts[t] = (counts[t] || 0) + 1; });
        });
        return counts;
    },

    // The axes this file actually carries mass on, named the way Bin Sim names
    // them. The namespace -> axis map comes from `/api/tags/colors`, so both
    // views put a tag on the same axis instead of each keeping its own table.
    fvAvailableAxes() {
        return TagTree.axes(Object.keys(this.fvTagCounts()));
    },

    // One trie over the tag ids, built by the same code Bin Sim's pairwise
    // tree uses for its own nesting (`TagTree`): a node id is a real tag id
    // and a literal prefix of everything beneath it, depth is whatever the
    // ids have, and a detail tail is never a level. `this.fvAxis === ''` is
    // the "all axes" mode -- every namespace the file's functions carry shows
    // up as its own top-level group instead of picking one axis to view.
    fvTree() {
        return TagTree.build(Object.entries(this.fvTagCounts()), this.fvAxis);
    },

    // --- Tags tab: same hierarchy tree as the function sidebar, sourced from
    // the file's own tag lists instead of aggregating across functions. A
    // file's tags are already complete -- no paging, no fvTagIndex needed.
    // Both lists feed the tree -- analysis tags (`file.tags`) and user tags
    // (`file.user_tags`, minus the special bookmark/ignore markers) -- since
    // the hero card's overflow chip counts both and this tab is where it goes.
    fvTagsUserSet() {
        return new Set(((this.file && this.file.user_tags) || []).filter(t => t !== 'bookmark' && t !== 'ignore'));
    },

    fvTagsAllIds() {
        const analysis = (this.file && this.file.tags) || [];
        return analysis.concat([...this.fvTagsUserSet()]);
    },

    fvTagsAvailableAxes() {
        return TagTree.axes(this.fvTagsAllIds());
    },

    fvTagsTree() {
        const counts = {};
        this.fvTagsAllIds().forEach(t => { counts[t] = (counts[t] || 0) + 1; });
        return TagTree.build(Object.entries(counts), this.fvTagsAxis, true);
    },

    // Keeps only nodes whose label or full tag id matches, plus every
    // ancestor of a match (so a hit is never hidden inside a collapsed
    // group). `null` means "no query" -- callers should skip filtering
    // entirely rather than call this with an empty string every render.
    fvTagsFilterTree(nodes, query) {
        const q = query.toLowerCase();
        const walk = (n) => {
            const selfMatch = n.label.toLowerCase().includes(q)
                || (n.tagIds || []).some(t => t.toLowerCase().includes(q));
            const kids = n.children.map(walk).filter(Boolean);
            if (!selfMatch && !kids.length) return null;
            return Object.assign({}, n, { children: kids });
        };
        return nodes.map(walk).filter(Boolean);
    },

    fvTagsRenderTree() {
        const host = document.getElementById('fv-tags-tree');
        if (!host) return;
        let nodes = this.fvTagsTree();
        const query = (this.fvTagsQuery || '').trim();
        if (query) nodes = this.fvTagsFilterTree(nodes, query);
        if (!nodes.length) {
            host.innerHTML = `<div style="color:var(--dim); padding:10px 12px; font-size:0.78rem;">${query ? 'No tags match.' : 'No tags yet.'}</div>`;
            return;
        }
        const dot = (id) => (typeof TagColor !== 'undefined')
            ? `<span class="bsim-node-dot" style="background:${TagColor.forTag(id)};"></span>` : '';
        const eid = this.file.file_id || this.params.md5 || this.params.file_md5;
        const collection = typeof getCurrentCollection === 'function' ? getCurrentCollection() : '';
        const userSet = this.fvTagsUserSet();
        const out = [];
        const walk = (n, depth) => {
            const hasKids = n.children.length > 0;
            // A search forces every surviving branch open -- the filtered
            // tree is already just the matches and their ancestors, so there
            // is nothing to fold.
            const open = query ? true : this.fvTagsOpen.has(n.id);
            const caret = hasKids
                ? `<span class="bsim-caret" onclick="event.stopPropagation(); FileView.toggleTagsTreeNode(${escapeAttr(jsString(n.id))})">${open ? '▼' : '▶'}</span>`
                : '<span class="bsim-caret"></span>';
            const removeClick = `event.stopPropagation(); FileView.removeTagInTree(event, ${jsString(n.id)})`;
            const addClick = `event.stopPropagation(); FileView.addTagInTree(event, ${jsString(n.id + ':')})`;
            // A leaf's own id has its detail tail stripped for grouping, so the
            // full stored tag (`fid:libc:2.31#memcpy`, not `fid:libc:2.31`) is
            // read back from `tagIds`. It also doubles as the provenance-popup
            // anchor for an analysis tag -- the popup keys off exact badge text.
            const fullId = !hasKids ? ((n.tagIds && n.tagIds[0]) || n.id) : null;
            const isUser = fullId && userSet.has(fullId);
            let fullBadge = '';
            if (fullId) {
                // Same colour rule and markup as every other tag chip in the
                // app (`renderTagEditor`'s analysisBadge/userBadge), not a
                // generic grey pill -- and it sits right after the label
                // instead of the label's flex:1 stranding it at the far edge.
                const color = window.tagInk(window.getTagMetadata(fullId).color);
                fullBadge = isUser
                    ? `<span class="sim-tag-card" style="border-color:${tagAlpha(color, 27)}; color:${color}; background:${tagAlpha(color, 7)}; cursor:pointer; font-size:0.65rem; padding:1px 8px;"
                            onmouseenter="showTooltip(event, ${escapeAttr(jsString(fullId))}, ${escapeAttr(jsString(collection))})"
                            onmouseleave="hideTooltip()"
                            oncontextmenu="handleTagContextMenu(event, ${escapeAttr(jsString(fullId))})">${escapeHtml(fullId)}</span>`
                    : `<span class="analysis-tag-badge" style="cursor:pointer; border-color:${tagAlpha(color, 40)}; color:${color}; background:${tagAlpha(color, 7)};" data-eid="${escapeAttr(eid)}"
                            title="Analysis Tag: ${escapeAttr(fullId)} (click for source)">${escapeHtml(fullId)}</span>`;
            }
            const funcCount = this.fvTagFuncCountFor(n.id);
            // A group node's id is a prefix, not a stored tag -- the search
            // needs a trailing '*' to match anything under it. A leaf's id is
            // an exact stored tag (or, past a '#', the full detail tag itself
            // since fvTagsTree builds deep), so it searches exact.
            const searchId = hasKids ? n.id + '*' : n.id;
            const funcClick = `FileView.openTagFunctions(event, ${jsString(searchId)})`;
            // Distinct-function count crossing this (inherited) file tag
            // against the functions that actually carry it -- an
            // `origin_parent`-folded tag like `fid:libc` or `boilerplate:runtime`
            // counts every function whose own tag has it as an ancestor
            // (tag_ancestors in index_config.py), same rule the search index
            // buckets functions under. Click filters the Functions tab to it;
            // ctrl/middle-click opens the full function search in a new tab.
            const clickableCount = funcCount !== undefined && funcCount > 0;
            const funcCountHtml = funcCount === undefined
                ? '<span class="bsim-node-count" style="color:var(--dim);" title="Counting functions…">…</span>'
                : clickableCount
                    ? `<span class="bsim-node-count clickable" onclick="event.stopPropagation(); ${escapeAttr(funcClick)}" onauxclick="event.stopPropagation(); ${escapeAttr(funcClick)}" title="${escapeAttr(funcCount + ' function(s) tagged ' + n.id + (this.fvTagFuncCountsCapped ? ' (capped at 20000 functions scanned)' : '') + ' -- click to filter, ctrl/middle-click to open')}">${funcCount}${this.fvTagFuncCountsCapped ? '+' : ''}</span>`
                    : '<span class="bsim-node-count" style="color:var(--dim);" title="No functions carry this tag">—</span>';
            // Row click: a namespace/group toggles open like its caret; a
            // leaf jumps straight to its functions, same as clicking its
            // count, but only when it actually has any (a leaf with none has
            // nothing to jump to).
            const rowClick = hasKids
                ? `FileView.toggleTagsTreeNode(${jsString(n.id)})`
                : (clickableCount ? funcClick : '');
            out.push(`
            <div class="bsim-node" style="padding-left:${8 + depth * 14}px; ${rowClick ? 'cursor:pointer;' : ''}"${rowClick ? ` onclick="${escapeAttr(rowClick)}"` : ''}>
                ${caret}
                ${dot(n.id)}
                <span class="bsim-node-label" style="flex:0 1 auto;">${escapeHtml(n.label)}</span>
                ${fullBadge}
                <span style="margin-left:auto; display:flex; align-items:center; gap:4px; flex-shrink:0;">
                    ${funcCountHtml}
                    <button class="add-tag-btn" onclick="${escapeAttr(addClick)}" title="Add a tag under ${escapeAttr(n.id)}">+</button>
                    ${n.count && !hasKids ? `<span class="remove-tag-btn" onclick="${escapeAttr(removeClick)}" style="background:var(--hover);" title="Remove ${escapeAttr(n.id)}">×</span>` : ''}
                </span>
            </div>`);
            if (open) n.children.forEach(c => walk(c, depth + 1));
        };
        nodes.forEach(n => walk(n, 0));
        host.innerHTML = out.join('');
    },

    renderFileTagsTab() {
        this.fvTagsOpen = this.fvTagsOpen || new Set();
        if (this.activeTab === 'tags') this.renderTools();
        this.fvTagsRenderTree();
    },

    setTagsTreeAxis(axis) {
        this.fvTagsAxis = axis;
        this.renderFileTagsTab();
    },

    setTagsQuery(q) {
        this.fvTagsQuery = q;
        this.fvTagsRenderTree();
    },

    // Plain click: scope the Functions tab to this tag in place. Ctrl/meta or
    // middle-click (button 1, `auxclick`): open the full function search in a
    // new tab instead, same as the rest of the app's open-vs-navigate
    // convention. Filters on the exact node id, not a `*` glob -- the search
    // index already buckets a function under every tag ancestor (see the
    // comment on fvTagFuncCounts), so the exact id already matches
    // `fid:libc:2.31#memcpy` under `fid:libc` without a glob's risk of also
    // catching a sibling like `fid:libcrypto`.
    openTagFunctions(event, id) {
        if (event) event.stopPropagation();
        const file_md5 = this.params.md5 || this.params.file_md5;
        if (event && (event.ctrlKey || event.metaKey || event.button === 1)) {
            const collection = this.params.collection || '';
            const isContainer = this.file && this.file.is_container;
            const md5Param = isContainer ? (this.file.root_md5 ? 'md5' : 'root_md5') : 'file_md5';
            const url = Nav.buildUIUrl(collection, ['search', 'functions'])
                + `?${md5Param}=${encodeURIComponent(file_md5)}&func_tag=${encodeURIComponent(id)}`;
            Nav.openPath(url, event, { title: 'Functions', type: 'functions' });
            return;
        }
        this.fvSelectedTag = id;
        const input = document.getElementById('flt-func-tag');
        if (input) input.value = id;
        // The Functions tab's own sidebar tree is scoped to one axis at a
        // time -- jump it to the tag's axis (fid: -> Library) so the tag
        // just clicked is actually visible there, not hidden under whatever
        // axis happened to be selected before.
        const wantAxis = TagColor.axisOf(id.replace(/\*$/, ''));
        if (this.fvAvailableAxes().includes(wantAxis)) this.fvAxis = wantAxis;
        this.switchTab('functions', false);
        this.fvRenderTree();
        this.applyFilters();
    },

    toggleTagsTreeNode(id) {
        if (this.fvTagsOpen.has(id)) this.fvTagsOpen.delete(id);
        else this.fvTagsOpen.add(id);
        this.fvTagsRenderTree();
    },

    startAddFileTag(event) {
        startAddTag(event, 'file', this.file.file_id || this.params.md5 || this.params.file_md5, '',
            () => this.reloadOnTagChange());
    },

    // Adding/removing from the tree hits the same file-entity endpoints the
    // hero card uses, but the tree isn't inside a `[data-etype][data-eid]`
    // editor `updateUIForTagAdd`/`updateUIForTagRemove` can find, so it
    // reloads the whole file (cheap -- one detail fetch) to stay in sync with
    // the hero card and re-derive the tree from the fresh tag list.
    addTagInTree(event, prefill) {
        startAddTag(event, 'file', this.file.file_id || this.params.md5 || this.params.file_md5, prefill,
            () => this.reloadOnTagChange());
    },

    async removeTagInTree(event, tag) {
        await removeTag(event, 'file', this.file.file_id || this.params.md5 || this.params.file_md5, tag);
        await this.reloadOnTagChange();
    },

    async reloadOnTagChange() {
        await this.init(this.params, this.container.id);
        this.switchTab('tags', false);
    },

    fvRenderTree() {
        const host = document.getElementById('fv-tree');
        if (!host) return;
        const nodes = this.fvTree();
        if (!nodes.length) {
            host.innerHTML = '<div style="color:var(--dim); padding:10px 12px; font-size:0.78rem;">No tag data yet.</div>';
            return;
        }
        const dot = (id) => (typeof TagColor !== 'undefined')
            ? `<span class="bsim-node-dot" style="background:${TagColor.forTag(id)};"></span>` : '';
        const out = [];
        // Depth is whatever the ids have, so this recurses rather than
        // unrolling two levels the way the name/version tree did.
        const walk = (n, depth) => {
            const hasKids = n.children.length > 0;
            const open = this.fvOpen.has(n.id);
            const caret = hasKids
                ? `<span class="bsim-caret" onclick="event.stopPropagation(); FileView.toggleTreeNode(${escapeAttr(jsString(n.id))})">${open ? '▼' : '▶'}</span>`
                : '<span class="bsim-caret"></span>';
            out.push(`
            <div class="bsim-node${this.fvSelectedTag === n.id ? ' selected' : ''}" style="padding-left:${8 + depth * 14}px;"
                 onclick="FileView.selectTreeNode(${escapeAttr(jsString(n.id))})">
                ${caret}
                ${dot(n.id)}
                <span class="bsim-node-label">${escapeHtml(n.label)}</span>
                <span class="bsim-node-count">${n.count}</span>
            </div>`);
            if (open) n.children.forEach(c => walk(c, depth + 1));
        };
        nodes.forEach(n => walk(n, 0));
        host.innerHTML = out.join('');
    },

    renderTagTree() {
        this.fvRenderTree();
        this.fvRenderChips();
    },

    fvRenderChips() {
        const host = document.getElementById('fv-chips');
        if (!host) return;
        host.innerHTML = this.fvSelectedTag
            ? `<div style="padding:6px 8px 0;"><span class="ui-chip" title="Functions scoped to this tag">tag: ${escapeHtml(this.fvSelectedTag)}<button type="button" class="x" title="Remove this scope" onclick="FileView.clearTreeSelection()">&times;</button></span></div>`
            : '';
    },

    setGroupBy(mode) {
        this.fvGroupBy = mode;
        this.renderTools();
        this.renderFunctionsTable();
    },

    toggleTreeNode(id) {
        if (this.fvOpen.has(id)) this.fvOpen.delete(id);
        else this.fvOpen.add(id);
        this.renderFunctionsTable();
    },

    // Every node is a real tag id, so selecting one filters by that id as a
    // prefix -- the wildcard syntax /api/function/search already supports
    // (query_syntax.py). It is a prefix even at a leaf: `fid:libc:2.31` has to
    // catch `fid:libc:2.31#memcpy`, because the functions carrying a library's
    // mass are tagged with the symbol they matched on.
    selectTreeNode(id) {
        // An axis head is not a tag: `origin*` would match nothing, so it only folds.
        const head = this.fvTree().find(n => n.id === id);
        if (head && head.axisHead) return this.toggleTreeNode(id);
        this.fvSelectedTag = id;
        const input = document.getElementById('flt-func-tag');
        if (input) input.value = `${id}*`;
        this.fvRenderTree();
        this.applyFilters();
    },

    clearTreeSelection() {
        this.fvSelectedTag = null;
        const input = document.getElementById('flt-func-tag');
        if (input) input.value = '';
        this.fvRenderTree();
        this.applyFilters();
    },

    openFunctions(e) {
        e.preventDefault();
        const url = Nav.buildUIUrl(this.params.collection, ['search', 'functions']) + `?file_md5=${encodeURIComponent(this.params.md5)}`;
        Nav.openPath(url, e, { title: 'Functions', type: 'functions' });
    },

    setStrKind(v) {
        this.strKind = v;
        this.loadStringsPanel(true);
    },

    async loadStringsPanel(reload = false) {
        if (this.stringsLoaded && !reload) return;
        const body = document.getElementById('file-str-body');
        const note = document.getElementById('file-str-note');
        const { collection, md5 } = this.params;
        const qs = new URLSearchParams({ collection, md5, limit: 1000 });
        if (this.strQ) qs.set('q', this.strQ);
        if (this.strKind) qs.set('kind', this.strKind);
        try {
            const res = await fetch(`/api/strings/file?${qs}`);
            const data = await res.json();
            if (!res.ok) throw new Error(data.error || 'Failed to load strings');
            this.stringsLoaded = true;
            body.innerHTML = data.strings.length
                ? TableRenderers.renderFileStrings(data.strings, { collection, md5 })
                : '<tr><td colspan="8" class="ui-empty">No strings.</td></tr>';
            note.textContent = data.total > data.strings.length ? `Showing ${data.strings.length} of ${data.total}. Use the search box to narrow.` : '';
            this.setCount('strings', `${data.strings.length.toLocaleString()} of ${Number(data.total ?? data.strings.length).toLocaleString()}`);
            if (window.TableSelection) new window.TableSelection('file-str-table');
        } catch (err) {
            body.innerHTML = `<tr><td colspan="8" class="ui-empty">${escapeHtml(err.message)}</td></tr>`;
        }
    },

    openCallGraph(e) {
        e.preventDefault();
        const url = Nav.buildUIUrl(this.params.collection, ['call_graph', this.params.md5]);
        Nav.openPath(url, e, { title: `Call Graph: ${this.params.md5.substring(0, 8)}`, type: 'call_graph' });
    },

    openClusterFiles(e, clusterUuid) {
        e.preventDefault();
        const url = Nav.buildUIUrl(this.params.collection, ['search', 'files']) + `?bin_cluster_uuid=${encodeURIComponent(clusterUuid)}`;
        Nav.openPath(url, e, { title: 'Cluster Files', type: 'files' });
    },

    showNotes(e) {
        e.preventDefault();
        if (window.showFileNotes) window.showFileNotes(`${this.params.collection}:file:${this.params.md5}`, true);
    },

    destroy() {
        if (this._hashBound) {
            window.removeEventListener('hashchange', this._onHashChange);
            this._hashBound = false;
        }
        clearTimeout(this._filterTimer);
        this.funcPage.reqId++;   // orphan any request still in flight
        this.container = null;
        this.params = null;
        this.functions = [];
        this.clusters = {};
        this.funcClusters = {};
        this.file = null;
        this.funcPage = { total: null, loading: false, reqId: 0 };
        this.functionsLoaded = false;
        this.neighborsLoaded = false;
        if (this.neighborsDebounceTimer) clearTimeout(this.neighborsDebounceTimer);
    }
};
