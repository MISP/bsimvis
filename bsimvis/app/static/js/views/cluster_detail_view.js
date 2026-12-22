/**
 * Cluster Detail View
 * Loaded when navigating to /collections/{col}/functions/clusters/{uuid}
 *                       or /collections/{col}/files/clusters/{uuid}
 *
 * The Members pane shows a bounded WINDOW around the selected cluster, not the
 * whole hierarchy: `treeUp` ancestors above, `treeDown` levels below, at most
 * `treeWidth` children per node -- fetched in one `slice` call server-side
 * (cluster_utils.cluster_tree_slice), which never reads more cluster metas
 * than the window needs. "N more above" / "+N more" rows page past the caps
 * via the `parent` fast path. Selecting another node re-centers the window.
 * The pane lives on the Members tab only (UI.Pane, open state per browser).
 */

const CLUSTER_TREE_DEFAULTS = { up: 3, down: 3, width: 10 };

window.ClusterDetailView = {
    params: null,
    isBinary: false,
    collection: '',
    algo: '',
    axis: 'overall',
    nodeType: '',

    clusterMapById: {},
    clusterMapByUuid: {},
    childrenMap: {}, // parent_id -> [child_id1, child_id2, ...] (shown so far)
    childTotal: {}, // parent_id -> total child count (for "+N more")
    childrenLoaded: new Set(), // cluster_id whose children have been fetched at least once
    treeAncestors: [], // nearest-first cluster_ids above the selected node, currently shown
    hiddenAbove: 0, // ancestors that exist but aren't in treeAncestors yet

    treeUp: CLUSTER_TREE_DEFAULTS.up,
    treeDown: CLUSTER_TREE_DEFAULTS.down,
    treeWidth: CLUSTER_TREE_DEFAULTS.width,

    selectedClusterUuid: null,
    expandedGroups: new Set(),
    memberCache: {}, // cluster_uuid -> direct_members array
    centralitySort: false, // members ranked by centrality, highest first
    groupBy: 'cluster',
    treeExpanded: new Set(), // cluster_id
    tab: 'members',

    /** The tab named by the URL: `#members`, `#functions/lineage` (also the old `?tab=`), only if this cluster has it. */
    tabFromUrl() {
        const raw = window.location.hash.slice(1) || new URLSearchParams(window.location.search).get('tab') || '';
        const [t, sub] = raw.split('/');
        if (t === 'functions') this._hashView = sub === 'lineage' ? 'lineage' : '';
        return t === 'lineage' || document.getElementById(`cluster-tab-btn-${t}`) ? t : '';
    },

    /** `members`, or `functions/lineage`: what goes after the # for the open tab. */
    hashFor() { return this.tab === 'functions' && this.fnView === 'lineage' ? 'functions/lineage' : this.tab; },
    setHash() {
        const url = new URL(window.location.href);
        url.searchParams.delete('tab');
        url.hash = this.hashFor();
        window.history.replaceState({ path: url.pathname + url.search + url.hash }, '', url.pathname + url.search + url.hash);
    },

    /** Table controls the cluster URL carries (and a lineage switch hands over). */
    fnKeys() { return ['scope', 'k', 'min_edge', 'mode', 'columns', 'child_presence', 'focus', 'focus_rule', 'side', 'q', 'tags', 'offset', 'group', 'group_axis', 'group_axis_b', 'group_merge', 'group_min_link', 'group_sort', 'group_lane_min', 'group_lane_fit', 'group_prefix_min', 'col_open']; },

    destroy() {
        UI.Full.set(false);
        this.fnView = 'table';
        this._fnCarry = null;
        if (window.NwayLineageView) window.NwayLineageView.destroy();
        if (this._onHash) window.removeEventListener('hashchange', this._onHash);
        this._onHash = null;
        this.params = null;
        this.clusterMapById = {};
        this.clusterMapByUuid = {};
        this.childrenMap = {};
        this.childTotal = {};
        this.childrenLoaded.clear();
        this.treeAncestors = [];
        this.hiddenAbove = 0;
        this.memberCache = {};
        this.expandedGroups.clear();
        this.treeExpanded.clear();
        this._sliceCenteredOn = null;
        this.treeUp = CLUSTER_TREE_DEFAULTS.up;
        this.tab = 'members';
        if (this._nway) this._nway.destroy();
        this._nway = null;
    },

    /** Both kinds open on their Overview: a function cluster's holds its medoid's code. */
    defaultTab() {
        return 'overview';
    },

    /** The Functions tab (N-way diff of the node's files) exists for binary file clusters only. */
    hasFunctionsTab() {
        return this.isBinary && this.nodeType !== 'container';
    },

    /** Strings of the members: file clusters (not containers) and function clusters; not pools. */
    hasStringsTab() {
        return !!window.ClusterStrings && !(this.params && this.params.pool) && !(this.isBinary && this.nodeType === 'container');
    },

    api(path) {
        return this.isBinary ? `/api/bin_cluster/${path}` : `/api/cluster/${path}`;
    },

    /** One listing call, with this view's collection/axis context applied. */
    async fetchClusters(extra) {
        const qs = new URLSearchParams();
        if (this.params && this.params.pool) qs.set('pool', this.params.pool);
        if (this.collection) qs.set('collection', this.collection);
        if (this.isBinary) {
            qs.set('axis', this.axis);
            if (this.nodeType) qs.set('node_type', this.nodeType);
        }
        Object.entries(extra || {}).forEach(([k, v]) => qs.set(k, v));

        const res = await fetch(`${this.api('list')}?${qs.toString()}`);
        if (!res.ok) throw new Error(`Cluster lookup failed (${res.status})`);
        const data = await res.json();
        return data.results || [];
    },

    /** Same call, whole response (slice needs center_cluster_id / hidden_above too). */
    async fetchClustersRaw(extra) {
        const qs = new URLSearchParams();
        if (this.params && this.params.pool) qs.set('pool', this.params.pool);
        if (this.collection) qs.set('collection', this.collection);
        if (this.isBinary) {
            qs.set('axis', this.axis);
            if (this.nodeType) qs.set('node_type', this.nodeType);
        }
        Object.entries(extra || {}).forEach(([k, v]) => qs.set(k, v));
        const res = await fetch(`${this.api('list')}?${qs.toString()}`);
        if (!res.ok) throw new Error(`Cluster lookup failed (${res.status})`);
        return res.json();
    },

    /** Re-center the tree window on `uuid`: `treeUp` ancestors, `treeDown` levels
     * below, `treeWidth` children per node -- one cheap server call
     * (cluster_utils.cluster_tree_slice), not a full-collection scan. */
    async fetchSlice(uuid) {
        this.childrenMap = {};
        this.childTotal = {};
        this.childrenLoaded.clear();
        this.treeExpanded.clear();
        this.treeAncestors = [];
        this.hiddenAbove = 0;

        const data = await this.fetchClustersRaw({
            slice: uuid, up: String(this.treeUp), down: String(this.treeDown), width: String(this.treeWidth),
        });
        this.ingest(data.results || []);
        this.hiddenAbove = data.hidden_above || 0;

        const centerId = data.center_cluster_id ? String(data.center_cluster_id) : null;
        if (!centerId) return null;

        // Walk the now-loaded ancestor chain nearest-first, and mark every
        // loaded node (path + auto-fetched descendants) expanded by default.
        let curr = this.clusterMapById[centerId];
        while (curr && curr.parent && this.clusterMapById[String(curr.parent)]) {
            this.treeAncestors.push(String(curr.parent));
            this.treeExpanded.add(String(curr.parent));
            curr = this.clusterMapById[String(curr.parent)];
        }
        this.treeExpanded.add(centerId);
        Object.keys(this.childrenMap).forEach(pid => {
            this.childrenLoaded.add(pid);
            this.treeExpanded.add(pid);
        });
        this._sliceCenteredOn = uuid;
        return centerId;
    },

    /** Merge fetched clusters into the local maps, newest fields winning. */
    ingest(list) {
        (list || []).forEach(c => {
            const cid = String(c.cluster_id);
            this.clusterMapById[cid] = { ...(this.clusterMapById[cid] || {}), ...c };
            if (c.cluster_uuid) this.clusterMapByUuid[c.cluster_uuid] = this.clusterMapById[cid];
            if (c.child_total !== undefined) this.childTotal[cid] = c.child_total;

            const pid = c.parent ? String(c.parent) : null;
            if (pid) {
                if (!this.childrenMap[pid]) this.childrenMap[pid] = [];
                if (!this.childrenMap[pid].includes(cid)) this.childrenMap[pid].push(cid);
            }
        });
    },

    /** How many of a node's children are loaded/shown vs. its real total. */
    hiddenChildCount(cid) {
        const shown = (this.childrenMap[cid] || []).length;
        const total = this.childTotal[cid] || 0;
        return Math.max(0, total - shown);
    },

    /** Next page of one node's children (top-`treeWidth`, offset = shown so far). */
    async loadMoreChildren(clusterId) {
        const cid = String(clusterId);
        const offset = (this.childrenMap[cid] || []).length;
        try {
            const kids = await this.fetchClusters({ parent: cid, width: String(this.treeWidth), offset: String(offset) });
            this.childrenLoaded.add(cid);
            this.ingest(kids);
            this.treeExpanded.add(cid);
        } catch (e) {
            console.error('Failed to fetch more children of', cid, e);
        }
        this.renderTree();
        this.renderTable();
    },

    /** Reveal one more batch of ancestors above the current window. */
    async loadMoreAbove() {
        this.treeUp += CLUSTER_TREE_DEFAULTS.up;
        await this.fetchSlice(this.selectedClusterUuid);
        this.renderTree();
    },

    async init(params, containerId) {
        const container = document.getElementById(containerId);
        if (!container) return;

        this.destroy();
        this.params = params;
        this.isBinary = params.view === 'bin-cluster-detail';
        this.tab = this.defaultTab();
        this.collection = params.collection || '';
        this.algo = params.algo || 'unweighted_cosine';

        // Fix for binary clusters: parse axis from URL params
        const urlParams = new URLSearchParams(window.location.search);
        const explicitAxis = params.axis || urlParams.get('axis');
        this.axis = explicitAxis || window.BINSIM_DEFAULT_AXIS || 'overall';
        // Containers and files cluster in separate namespaces; carry whichever
        // one the caller opened, or the listing reads the wrong graph.
        this.nodeType = params.node_type || urlParams.get('node_type') || '';

        const uuid = params.cluster_uuid;
        if (!uuid) {
            container.innerHTML = '<div class="ui-notice error"><i class="fa-solid fa-circle-xmark"></i><div>No cluster UUID provided.</div></div>';
            return;
        }
        const tab = (key, label, title) => `<button class="bsim-tab" id="cluster-tab-btn-${key}" aria-selected="false" onclick="ClusterDetailView.switchTab('${key}')"${title ? ` title="${title}"` : ''}>${label}</button>`;
        container.innerHTML = `
            <div id="cluster-loader" class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i> Loading cluster...</div>

            <div id="cluster-main" hidden>
                <div id="cluster-header"></div>
                <div id="cluster-inherit"></div>

                <div class="bsim-tabbar" id="cluster-view-tabs">
                    ${tab('overview', 'Overview')}
                    ${tab('members', 'Members')}
                    ${tab('metadata', 'Metadata')}
                    ${tab('tree', 'Tree', 'Parent and children of this cluster')}
                    ${this.hasFunctionsTab() ? tab('functions', 'Functions') : ''}
                    ${this.hasStringsTab() ? tab('strings', 'Strings') : ''}
                    <div class="ui-tools" id="cluster-tools-members" hidden>
                        <span class="ui-seg sm" role="group" aria-label="Group by" title="Group by">
                            <button type="button" id="cluster-group-btn-cluster" aria-pressed="true" onclick="ClusterDetailView.setGroupBy('cluster')" title="Group by child cluster">Cluster</button>
                            <button type="button" id="cluster-group-btn-folder" aria-pressed="false" onclick="ClusterDetailView.setGroupBy('folder')" title="Group by folder in the archive">Folder</button>
                            <button type="button" id="cluster-group-btn-none" aria-pressed="false" onclick="ClusterDetailView.setGroupBy('none')" title="Flat list of direct members">None</button>
                        </span>
                        <span class="ui-muted" id="cluster-members-count"></span>
                    </div>
                    <div class="ui-tools" id="cluster-tools-metadata" hidden>
                        <span class="ui-muted" id="cluster-meta-count"></span>
                        <button type="button" class="ui-button sm ghost" onclick="ClusterDetailView.toggleMetadataCards(true)"><i class="fa-solid fa-angles-down"></i> Expand</button>
                        <button type="button" class="ui-button sm ghost" onclick="ClusterDetailView.toggleMetadataCards(false)"><i class="fa-solid fa-angles-up"></i> Collapse</button>
                    </div>
                    ${this.hasStringsTab() ? `<div class="ui-tools" id="cluster-tools-strings" hidden>${ClusterStrings.toolsHtml()}</div>` : ''}
                    <div class="ui-tools" id="cluster-tools-functions" hidden>
                        <span class="ui-seg sm" id="cluster-fnview" role="group" aria-label="View">
                            <button type="button" data-v="table" aria-pressed="true" title="The N-way table" onclick="ClusterDetailView.switchFnView('table')">Table</button>
                            <button type="button" data-v="lineage" aria-pressed="false" title="Who inherited what from whom" onclick="ClusterDetailView.switchFnView('lineage')"><i class="fa-solid fa-sitemap"></i> Lineage</button>
                        </span>
                        ${UI.Full.button()}
                    </div>
                </div>

                <div id="cluster-body" class="${UI.Pane.cls('cluster-members')}">
                    <aside class="ui-pane cl-rail">
                        <div class="cl-card cl-tree-card">
                            <div class="ui-pane-head"><span class="ui-section-head">Hierarchy</span>
                                <span class="end">${this.isBinary ? clusterNamesSeg() : ''}<button type="button" class="ui-button sm icon ghost" onclick="ClusterDetailView.collapseTreeAll()" title="Collapse back to this cluster"><i class="fa-solid fa-compress"></i></button>${UI.Pane.toggleBtn('cluster-members')}</span></div>
                            <div id="cluster-tree" class="bsim-tree"></div>
                        </div>
                        <div id="cluster-metarail" class="cl-card" hidden></div>
                    </aside>
                    <div id="cluster-panes">
                <div id="cluster-tab-members" class="cluster-tab" hidden>
                    <div id="cluster-table-scroll">
                        <table id="cluster-members-table" class="ui-table ui-treetable compact${this.isBinary ? ' is-bin' : ''}">
                            <colgroup><col class="c-name"><col class="c-md5"><col><col>${this.isBinary ? '<col class="c-cen">' : ''}<col class="c-act"></colgroup>
                            <thead><tr>
                                <th>${this.isBinary ? 'File Name' : 'Function'}</th>
                                <th>MD5</th>
                                <th>${this.isBinary ? 'Arch' : 'File Name'}</th>
                                <th title="First seen, else uploaded">Date</th>
                                ${this.isBinary ? `<th class="num" id="cluster-centrality-th" onclick="ClusterDetailView.toggleCentralitySort()" title="Mean similarity to the other files of this cluster">Centrality</th>` : ''}
                            <th class="act"></th>
                            </tr></thead>
                            <tbody id="cluster-members-tbody"></tbody>
                        </table>
                        <div id="cluster-table-loader" class="ui-empty" hidden><i class="fa-solid fa-spinner fa-spin"></i> Loading members...</div>
                    </div>
                </div>
                <div id="cluster-tab-overview" class="cluster-tab" hidden></div>
                <div id="cluster-tab-metadata" class="cluster-tab" hidden><div id="cluster-history" class="ui-panel" hidden></div><div id="cluster-meta-panel"></div></div>
                <div id="cluster-tab-functions" class="cluster-tab cluster-tab-flex" hidden></div>
                <div id="cluster-tab-tree" class="cluster-tab" hidden></div>
                ${this.hasStringsTab() ? '<div id="cluster-tab-strings" class="cluster-tab" hidden></div>' : ''}
                    </div>
                </div>
            </div>
        `;

        try {
            let centerId = await this.fetchSlice(uuid);
            // Each score axis clusters into its own namespace, but a uuid is
            // unique across them: a link that carries no axis probes the
            // others rather than reporting the cluster missing.
            if (this.isBinary && !explicitAxis && !centerId) {
                for (const ax of ['overall', 'code', 'library', 'content']) {
                    if (ax === this.axis) continue;
                    this.axis = ax;
                    centerId = await this.fetchSlice(uuid);
                    if (centerId) break;
                }
            }

            const self = this.clusterMapById[centerId];
            if (!self) {
                if (!this.isBinary || !(await this.renderRetired(container, uuid))) {
                    container.innerHTML = `<div class="ui-empty">No cluster matching <code>${escapeHtml(uuid)}</code>.</div>`;
                }
                return;
            }

            this.selectedClusterUuid = self.cluster_uuid;
            this._sliceCenteredOn = self.cluster_uuid;

            document.getElementById('cluster-loader').hidden = true;
            document.getElementById('cluster-main').hidden = false;
            const want = this.tabFromUrl();
            if (want && want !== 'lineage') this.tab = want;
            this.fnView = this._hashView === 'lineage' ? 'lineage' : 'table';
            this.showTab(this.tab);
            this._onHash = () => {
                const t = this.tabFromUrl();
                if (!t || t === 'lineage') return;
                if (t === 'functions') {
                    const v = this._hashView === 'lineage' ? 'lineage' : 'table';
                    if (t === this.tab && v !== this.fnView) { this.fnView = v; this.renderFunctionsTab(); return; }
                    this.fnView = v;
                }
                if (t !== this.tab) this.switchTab(t);
            };
            window.addEventListener('hashchange', this._onHash);

            this.renderTree();
            await this.selectNode(this.selectedClusterUuid, true);

            if (window.TableSelection) new window.TableSelection('cluster-members-table');
            if (want === 'lineage' && this.hasFunctionsTab()) this.showFunctions(null, 'lineage'); // an old link
        } catch (e) {
            console.error(e);
            container.innerHTML = `<div class="ui-notice error"><i class="fa-solid fa-circle-exclamation"></i><div>${escapeHtml(e.message)}</div></div>`;
        }
    },

    collapseTreeAll() {
        this.fetchSlice(this.selectedClusterUuid).then(() => this.renderTree());
    },

    /** Ancestors + the selected node itself: always expanded, never collapse --
     * their caret instead pages in more of their children (siblings of the path). */
    isTreePathNode(id) {
        const centerId = this.clusterMapByUuid[this.selectedClusterUuid]?.cluster_id;
        return this.treeAncestors.includes(id) || id === String(centerId);
    },

    async toggleTreeNode(clusterId, event) {
        event.stopPropagation();
        const id = String(clusterId);
        if (this.isTreePathNode(id)) {
            await this.loadMoreChildren(id);
            return;
        }
        if (this.treeExpanded.has(id)) {
            this.treeExpanded.delete(id);
            this.renderTree();
            return;
        }
        this.treeExpanded.add(id);
        this.renderTree();
        if (!this.childrenLoaded.has(id)) {
            await this.loadMoreChildren(id);
        }
    },

    /** Does this node have children, loaded or not? */
    hasChildren(c, cid) {
        if ((this.childrenMap[cid] || []).length > 0) return true;
        return !this.childrenLoaded.has(cid) && !!(c && c.has_children);
    },

    /** Discreet cohesion of the current axis, shown like the member count. */
    cohesionBadge(c) {
        if (c.cohesion_score == null) return '';
        return `<span class="bsim-node-count" style="margin-left:8px;" title="Cohesion (${escapeAttr(this.axis)})">${Number(c.cohesion_score).toFixed(2)}</span>`;
    },

    renderTree() {
        const treeContainer = document.getElementById('cluster-tree');
        if (!treeContainer) return;

        let html = '';
        if (this.hiddenAbove > 0) {
            html += `<div class="bsim-node" style="color:var(--accent); font-size:0.72rem;" onclick="ClusterDetailView.loadMoreAbove()">
                <i class="fa-solid fa-angles-up" style="width:12px;"></i> ${this.hiddenAbove} more above…</div>`;
        }

        const buildHtml = (cid, depth) => {
            const c = this.clusterMapById[cid];
            if (!c) return '';

            const isSelected = c.cluster_uuid === this.selectedClusterUuid;
            const children = this.childrenMap[cid] || [];
            const hasChildren = this.hasChildren(c, cid);
            const isExpanded = this.treeExpanded.has(cid);

            let icon = '';
            if (hasChildren) {
                icon = `<i class="fa-solid fa-caret-${isExpanded ? 'down' : 'right'} bsim-caret" onclick="ClusterDetailView.toggleTreeNode('${cid}', event)"></i>`;
            } else {
                icon = `<div class="bsim-caret"></div>`;
            }

            let rowHtml = `
                <div class="bsim-node ${isSelected ? 'selected' : ''}" title="${escapeAttr(clusterLabel(c, `Cluster #${c.cluster_id}`))}" style="padding-left: ${12 + depth * 16}px;" onclick="ClusterDetailView.openNode('${c.cluster_uuid}', event)">
                    ${icon}
                    <i class="fa-solid fa-bullseye cl-node-ico"></i>
                    <span class="bsim-node-label" data-cluster-name="${escapeAttr(c.cluster_uuid || '')}" title="${escapeAttr(clusterLabel(c, `Cluster #${c.cluster_id}`))}">
                        ${escapeHtml(clusterLabel(c, `Cluster #${c.cluster_id}`))}
                    </span>${this.isBinary ? clusterNameSource(c, this.axis) : ''}
                    ${(c.user_tags || []).includes('bookmark') ? '<i class="fa-solid fa-bookmark cl-mark-bookmark" title="Bookmarked"></i>' : ''}
                    ${c.note_count ? `<i class="fa-solid fa-comment cl-mark-note" title="${Number(c.note_count)} note(s)"></i>` : ''}
                    ${this.cohesionBadge(c)}
                    <span class="bsim-node-count">${Number(c.count || 0).toLocaleString()}</span>
                </div>
            `;

            if (hasChildren && isExpanded) {
                if (children.length === 0) {
                    rowHtml += `<div class="bsim-node" style="padding-left:${28 + depth * 16}px; color:var(--dim); cursor:default;">
                        <i class="fa-solid fa-spinner fa-spin" style="font-size:0.7rem;"></i> loading…</div>`;
                } else {
                    for (const childId of children) {
                        rowHtml += buildHtml(childId, depth + 1);
                    }
                    const hidden = this.hiddenChildCount(cid);
                    if (hidden > 0) {
                        rowHtml += `<div class="bsim-node" style="padding-left:${28 + depth * 16}px; color:var(--accent); font-size:0.72rem;" onclick="ClusterDetailView.loadMoreChildren('${cid}')">
                            + ${hidden} more…</div>`;
                    }
                }
            }

            return rowHtml;
        };

        // buildHtml already recurses through every loaded/expanded child, so
        // one call on the topmost visible node draws the whole path down
        // through the selected cluster to its descendants -- calling it again
        // per ancestor (or once more for the center) would draw each level's
        // subtree twice.
        const path = [...this.treeAncestors].reverse(); // furthest-first
        const centerId = this.clusterMapByUuid[this.selectedClusterUuid]?.cluster_id;
        const topId = path.length ? path[0] : (centerId !== undefined ? String(centerId) : null);
        if (topId !== null) html += buildHtml(topId, 0);

        treeContainer.innerHTML = html;
    },

    // The cluster the page is centred on, renamed through the shared dashboard call.
    // --- uuid history: a rebuild that changed a cluster retires its uuid ---

    historyQs(extra) {
        const q = new URLSearchParams({ collection: this.collection || '', axis: this.axis || 'overall', node_type: this.nodeType || 'file', ...extra });
        if (this.params && this.params.pool) q.set('pool', this.params.pool);
        return q.toString();
    },

    clusterHref(uuid, axis, nodeType) {
        const segs = ['files', 'clusters', uuid];
        const q = new URLSearchParams();
        if (axis && axis !== 'overall') q.set('axis', axis);
        if (nodeType && nodeType !== 'file') q.set('node_type', nodeType);
        const base = (window.Nav && window.getRoutingState)
            ? window.Nav.buildUIUrl(window.getRoutingState().collection || '', segs)
            : `/collections/${encodeURIComponent(this.collection || '')}/files/clusters/${encodeURIComponent(uuid)}`;
        return base + (q.toString() ? '?' + q : '');
    },

    dataChips(tags, notes) {
        const chips = (tags || []).map(t => `<span class="ui-chip">${escapeHtml(t)}</span>`).join(' ');
        const n = (notes || []).length;
        return `${chips}${n ? ` <span class="ui-chip"><i class="fa-regular fa-note-sticky"></i> ${n} note${n > 1 ? 's' : ''}</span>` : ''}`;
    },

    async carry(fromUuid, toUuid, ctx, btn, dismiss = false) {
        if (btn) btn.disabled = true;
        const res = await fetch('/api/bin_cluster/history/carry', {
            method: 'POST', headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ collection: this.collection, pool: this.params && this.params.pool, axis: ctx.axis, node_type: ctx.node_type, from_uuid: fromUuid, to_uuid: toUuid, dismiss })
        });
        const body = await res.json().catch(() => ({}));
        if (!res.ok) { if (btn) btn.disabled = false; return showToast(body.error || 'Copy failed', 'error'); }
        if (!dismiss) showToast(`Copied ${body.added.tags} tag(s) and ${body.added.notes} note(s)`, 'success');
        return body;
    },

    /** Page for a uuid a rebuild retired: where its files went, and the tags and
     * notes it still holds (they are never moved without the analyst). */
    async renderRetired(container, uuid) {
        let h;
        try {
            h = (await (await fetch(`/api/bin_cluster/history?${this.historyQs({ uuid })}`)).json()).history;
        } catch (e) { return false; }
        if (!h) return false;
        this._retired = h;
        const when = h.at ? new Date(h.at).toLocaleString() : '';
        const verb = {
            reshaped: 'Rebuilt with slightly different files',
            merged: 'Merged into a larger cluster',
            split: 'Split up',
            dissolved: 'Dissolved: its files no longer form a cluster',
        }[h.kind] || 'Replaced';
        const hasData = (h.tags || []).length || (h.notes || []).length;
        const rows = (h.live || []).map(sx => `
            <tr>
                <td><a href="${escapeAttr(this.clusterHref(sx.uuid, h.axis, h.node_type))}" class="mono" title="${escapeAttr(sx.uuid)}">${escapeHtml(UI.shortId(sx.uuid))}</a></td>
                <td class="num">${Number(sx.size || 0).toLocaleString()} files</td>
                <td class="num" title="Share of the old files">${Math.round((sx.share || 0) * 100)}%</td>
                <td class="act">${hasData ? `<button class="ui-button sm" title="Copy tags and notes here" onclick="ClusterDetailView.carry(${escapeAttr(jsString(h.uuid))}, ${escapeAttr(jsString(sx.uuid))}, ClusterDetailView._retired, this)">Carry over</button>` : ''}</td>
            </tr>`).join('');
        container.innerHTML = `
            <div class="cluster-retired">
                <div class="ui-page-head one-row">
                    <span class="ui-ico"><i class="fa-solid fa-clock-rotate-left"></i></span>
                    <h2 title="${escapeAttr(h.name || 'Cluster')}">${escapeHtml(h.name || 'Cluster')}</h2>
                    <span class="ui-chip sq">retired</span>
                    <span class="ui-muted"><span class="mono" title="${escapeAttr(h.uuid)}">${escapeHtml(UI.shortId(h.uuid))}</span> · ${Number(h.size || 0).toLocaleString()} files</span>
                </div>
                <div class="ui-notice warn"><i class="fa-solid fa-clock-rotate-left"></i><div>${escapeHtml(verb)}${when ? ` <span class="ui-muted">· rebuild of ${escapeHtml(when)}</span>` : ''}</div></div>
                ${rows ? `<div class="ui-panel"><div class="ui-section-head">Successors</div><div class="ui-scroll"><table class="ui-table compact"><thead><tr><th>Cluster</th><th class="num">Size</th><th class="num">Old files</th><th class="act"></th></tr></thead><tbody>${rows}</tbody></table></div></div>` : ''}
                <div class="ui-row">Kept on this uuid: ${this.dataChips(h.tags, h.notes) || '<span class="ui-muted">nothing</span>'}
                    ${(h.notes || []).length ? EntityRenderer.renderBinClusterNoteButton(h.cluster_key, [...new Set(h.notes.map(n => n.owner || 'user'))], { raw_data: { note_count: h.notes.length } }) : ''}</div>
            </div>`;
        return true;
    },

    /** Retired clusters with analyst data whose files now sit mostly here:
     * propose to copy their tags and notes (one notice, one row per proposal). */
    async loadInherited(c) {
        const el = document.getElementById('cluster-inherit');
        if (!el || !c.cluster_uuid) return;
        el.innerHTML = '';
        let data = {};
        try {
            data = await (await fetch(`/api/bin_cluster/history?${this.historyQs({ uuid: c.cluster_uuid })}`)).json();
        } catch (e) { return; }
        if (c.cluster_uuid !== this.selectedClusterUuid) return;
        this.renderHistory(c, data.predecessors || []);
        const items = data.inherited || [];
        if (!items.length) return;
        const ctx = { axis: this.axis, node_type: this.nodeType || 'file' };
        this._inheritCtx = ctx;
        const share = it => {
            const sx = (it.successors || []).find(x => x.uuid === c.cluster_uuid);
            return sx && sx.share != null ? ` · ${Math.round(sx.share * 100)}% of its files are here` : '';
        };
        const carry = (it, dismiss) => `ClusterDetailView.carry(${escapeAttr(jsString(it.uuid))}, ${escapeAttr(jsString(c.cluster_uuid))}, ClusterDetailView._inheritCtx, this${dismiss ? ', true' : ''})`;
        el.innerHTML = `
            <div class="ui-notice"><i class="fa-solid fa-code-merge"></i><div>
                ${items.map(it => `
                <div class="cluster-inherit-row" data-from="${escapeAttr(it.uuid)}">
                    <span>Retired <a href="${escapeAttr(this.clusterHref(it.uuid, this.axis, this.nodeType))}" class="mono" title="${escapeAttr(`${it.name || ''} ${it.uuid}`.trim())}">${escapeHtml(UI.shortId(it.uuid))}</a> had tags and notes${escapeHtml(share(it))}</span>
                    ${this.dataChips(it.tags, it.notes)}
                    ${it.custom_name ? `<span class="ui-chip" title="Named by an analyst">named</span>` : ''}
                    <span class="end">
                        <button class="ui-button sm" title="Copy its tags and notes here" onclick="${carry(it)}.then(b => b && location.reload())">Carry over</button>
                        <button class="ui-button sm ghost" title="Keep them on the old uuid only" onclick="${carry(it, true)}.then(b => { if (!b) return; const n = this.closest('.ui-notice'); this.closest('.cluster-inherit-row').remove(); if (n && !n.querySelector('.cluster-inherit-row')) n.remove(); })">Dismiss</button>
                    </span>
                </div>`).join('')}
            </div></div>`;
    },

    /** The Metadata summary under the hierarchy: always in view, so Members (and every tab) has the cluster's makeup beside it. */
    renderMetaRail(c) {
        const el = document.getElementById('cluster-metarail');
        if (!el || !this.isBinary || !window.ClusterOverview) return;
        el.hidden = false;
        el.innerHTML = window.ClusterOverview.metadataHtml(c);
    },

    /** History, on the Metadata tab: a timeline of the retired clusters this one descends from, each a link. */
    renderHistory(c, preds) {
        const el = document.getElementById('cluster-history');
        if (!el || !this.isBinary) return;
        el.hidden = false;
        const day = ms => (ms ? new Date(Number(ms)).toLocaleDateString('en', { month: 'short', day: 'numeric', year: new Date(Number(ms)).getFullYear() === new Date().getFullYear() ? undefined : 'numeric' }) : '');
        const KIND = { reshaped: ['fa-rotate', 'Reshaped', 'var(--accent)', 'Almost the same files'], merged: ['fa-code-merge', 'Merged', 'var(--info)', 'It was absorbed into this cluster'], split: ['fa-code-branch', 'Split', 'var(--warning)', 'This cluster is part of it'] };
        const link = (u, label, tip) => `<a href="${escapeAttr(this.clusterHref(u, this.axis, this.nodeType))}" class="ui-link" title="${escapeAttr(tip || u)}" onclick="Nav.openPath(this.href, event); return false;">${escapeHtml(label)}</a>`;
        const n = x => Number(x || 0).toLocaleString();
        const items = preds.slice(0, 6).map(p => {
            const [ico, lab, hue, tip] = KIND[p.kind] || ['fa-clock-rotate-left', p.kind || 'Changed', 'var(--dim)', ''];
            const mine = (p.successors || []).find(x => x.uuid === c.cluster_uuid) || {};
            const others = (p.successors || []).filter(x => x.uuid !== c.cluster_uuid).slice(0, 3);
            return `<li class="cl-hist-item" style="--c:${hue}">
                <div class="h"><span class="ui-chip" style="--c:${hue}" title="${escapeAttr(tip)}"><i class="fa-solid ${ico}"></i> ${lab}</span><span class="when">${escapeHtml(day(p.retired_at || p.at))}</span></div>
                <div class="who">${link(p.uuid, p.name || UI.shortId(p.uuid), `${p.name || ''} ${p.uuid}`.trim())}<span class="meta">${n(p.size)}${mine.share != null ? ` · ${Math.round(mine.share * 100)}% here` : ''}</span>${p.has_data ? '<i class="fa-solid fa-note-sticky data" title="It had tags, notes or a name"></i>' : ''}</div>
                ${others.length ? `<div class="also">also ${others.map(x => `${link(x.uuid, UI.shortId(x.uuid))} <span class="meta">${n(x.size)}</span>`).join(' · ')}</div>` : ''}
            </li>`;
        }).join('');
        const now = `<li class="cl-hist-item now" style="--c:var(--ok)"><div class="h"><span class="ui-chip" style="--c:var(--ok)"><i class="fa-solid fa-circle-dot"></i> Now</span></div><div class="who"><span>${escapeHtml(c.cluster_name || UI.shortId(c.cluster_uuid))}</span><span class="meta">${n(c.count)}</span></div></li>`;
        el.innerHTML = `<div class="ui-section-head">History${preds.length ? ` <span class="ui-chip sq">${preds.length}</span>` : ''}</div>${items ? `<ol class="cl-hist">${now}${items}</ol>${preds.length > 6 ? `<div class="ui-muted">+${preds.length - 6} older</div>` : ''}` : '<div class="ui-muted">Unchanged since history began.</div>'}`;
    },

    /** Keep the head's note button in step with the shared notes panel. */
    hookNotes() {
        if (this._notesHooked) return;
        this._notesHooked = true;
        document.addEventListener('cluster-names-changed', () => {
            const self = this.clusterMapByUuid[this.selectedClusterUuid];
            const head = document.getElementById('cluster-header');
            if (!self || !head || !this.isBinary) return;
            head.innerHTML = this.renderHeader(self);
            this.setBreadcrumb(self);
            this.renderTree();
            if (this.tab) this.switchTab(this.tab);
        });
        window.addEventListener('bsimvis:cluster-note-changed', async (e) => {
            const c = Object.values(this.clusterMapByUuid).find(x => x.cluster_key === e.detail.key);
            if (!c) return;
            const res = await fetch(`/api/notes/bin_cluster/list?cluster_key=${encodeURIComponent(c.cluster_key)}`);
            const notes = (await res.json()).notes || [];
            c.note_count = notes.length;
            c.note_owners = [...new Set(notes.map(n => n.owner || 'user'))].sort();
            const el = document.getElementById('cluster-notes-btn');
            if (el && c.cluster_uuid === this.selectedClusterUuid) {
                el.innerHTML = EntityRenderer.renderBinClusterNoteButton(c.cluster_key, c.note_owners, { raw_data: c });
            }
        });
    },

    rename() {
        const self = this.clusterMapByUuid[this.selectedClusterUuid];
        if (!self) return;
        const ctx = { uuid: self.cluster_uuid, collection: this.collection, pool: this.params && this.params.pool, algo: this.algo || undefined };
        if (this.isBinary) Object.assign(ctx, { axis: this.axis, node_type: this.nodeType || 'file' });
        (this.isBinary ? renameBinCluster : renameCluster)(self.cluster_id, self.cluster_name || '', ctx);
    },

    // Keep the cached cluster and breadcrumb in step with a rename done anywhere.
    onRenamed(key, name, src = null) {
        const c = this.clusterMapByUuid[key] || this.clusterMapById[key];
        if (!c) return;
        c.cluster_name = name;
        if (src) Object.assign(c, src);
        if (c.cluster_uuid === this.selectedClusterUuid) this.setBreadcrumb(c);
    },

    setBreadcrumb(self) {
        if (typeof Breadcrumbs === 'undefined' || !Breadcrumbs.refresh) return;
        Breadcrumbs.setClusterName(self.cluster_uuid, clusterLabel(self, `#${self.cluster_id}`));
        Breadcrumbs.refresh();
    },

    /** Open a cluster on its own URL so reload and links keep it. */
    openNode(uuid, event) {
        if (uuid === this.selectedClusterUuid) return;
        const nav = window.Nav;
        if (!nav || !window.getRoutingState) return this.selectNode(uuid);
        const segs = (this.isBinary ? ['files', 'clusters'] : ['functions', 'clusters']).concat([uuid]);
        const q = new URLSearchParams();
        if (this.isBinary && this.axis && this.axis !== 'overall') q.set('axis', this.axis);
        if (this.isBinary && this.nodeType) q.set('node_type', this.nodeType);
        const qs = q.toString();
        nav.openPath(nav.buildUIUrl(window.getRoutingState().collection || '', segs) + (qs ? '?' + qs : '') + `#${this.hashFor()}`, event);
    },

    async selectNode(uuid, replace = false) {
        // Re-center the tree window on the newly selected node -- unless the
        // caller (init) already loaded a slice centered here.
        if (this._sliceCenteredOn !== uuid) {
            await this.fetchSlice(uuid);
            this._sliceCenteredOn = uuid;
        }
        this.selectedClusterUuid = uuid;
        const c = this.clusterMapByUuid[uuid];
        if (!c) return;

        this.renderTree();
        this.setBreadcrumb(c);

        // The uuid lives in the path (`.../clusters/<uuid>`), the one the router reads on
        // reload / Back. Switching cluster in place pushes, so Back returns to the previous one.
        const urlParams = new URLSearchParams(window.location.search);
        urlParams.delete('cluster_uuid');
        urlParams.delete('bin_cluster_uuid');
        if (this.isBinary) urlParams.set('axis', this.axis);
        const parts = window.location.pathname.replace(/\/+$/, '').split('/');
        const moved = decodeURIComponent(parts[parts.length - 1]) !== uuid;
        parts[parts.length - 1] = encodeURIComponent(uuid);
        const newUrl = parts.join('/') + '?' + urlParams.toString() + `#${this.hashFor()}`;
        window.history[moved && !replace ? 'pushState' : 'replaceState']({ path: newUrl }, '', newUrl);

        // Render header immediately
        document.getElementById('cluster-header').innerHTML = this.renderHeader(c);
        if (this.isBinary) { this.hookNotes(); this.loadInherited(c); this.renderMetaRail(c); }

        // Fetch members if not cached
        if (!this.memberCache[uuid]) {
            await this.fetchMembers(uuid);
        }

        this.renderTable();
        if (this.tab === 'overview') this.renderOverviewTab();
        if (this.tab === 'metadata') this.renderMetadataTab();
        if (this.tab === 'functions') this.renderFunctionsTab();
        if (this.tab === 'tree') this.renderTreeTab();
        if (this.tab === 'strings') ClusterStrings.render(document.getElementById('cluster-tab-strings'), this);
    },

    async fetchMembers(uuid) {
        try {
            const ld = document.getElementById('cluster-table-loader');
            if (ld) ld.hidden = false;

            const all = await this.fetchClusters({
                cluster_uuid: uuid,
                show_members: 'true',
                limit: '1', // we only need the exact cluster's members
            });
            const exact = all.find(c => String(c.cluster_uuid) === String(uuid));
            this.memberCache[uuid] = (exact && exact.direct_members) || [];
        } catch (e) {
            console.error('Failed to fetch members for', uuid, e);
            this.memberCache[uuid] = [];
        } finally {
            const loader = document.getElementById('cluster-table-loader');
            if (loader) loader.hidden = true;
        }
    },

    setGroupBy(mode) {
        this.groupBy = mode;
        ['cluster', 'folder', 'none'].forEach(m => {
            const b = document.getElementById(`cluster-group-btn-${m}`);
            if (b) b.setAttribute('aria-pressed', String(m === mode));
        });
        this.renderTable();
    },

    /** Shows one tab, its tools, and hands the top-bar box to it (Metadata only lists things it can filter). */
    showTab(tab) {
        this.tab = tab;
        const body = document.getElementById('cluster-body');
        if (body) body.classList.toggle('no-pane', tab === 'functions'); // the N-way table needs the width
        ['overview', 'members', 'metadata', 'tree', 'functions', 'strings'].forEach(t => {
            const btn = document.getElementById(`cluster-tab-btn-${t}`);
            if (!btn) return;
            btn.setAttribute('aria-selected', String(t === tab));
            document.getElementById(`cluster-tab-${t}`).hidden = t !== tab;
            const tools = document.getElementById(`cluster-tools-${t}`);
            if (tools) tools.hidden = t !== tab;
        });
        if (!window.SearchPalette) return;
        if (tab === 'metadata') SearchPalette.setList({ label: 'Metadata', q: this.metaQuery || '', apply: q => this.filterMetadata(q || '') });
        else SearchPalette.setList(null);
    },

    switchTab(tab) {
        this.showTab(tab);
        this.setHash();
        if (tab === 'overview') this.renderOverviewTab();
        if (tab === 'metadata') this.renderMetadataTab();
        if (tab === 'functions') this.renderFunctionsTab();
        if (tab === 'tree') this.renderTreeTab();
        if (tab === 'strings') ClusterStrings.render(document.getElementById('cluster-tab-strings'), this);
    },

    renderTreeTab() {
        ClusterTreeExplorer.render(document.getElementById('cluster-tab-tree'), { kind: this.isBinary ? 'file' : 'fn', collection: this.collection, pool: this.params.pool, axis: this.axis, nodeType: this.nodeType, uuid: this.selectedClusterUuid });
    },

    /** File clusters: one card per tab, then the lanes of shared code (cluster_overview.js). Function clusters: the medoid. */
    renderOverviewTab() {
        if (!this.isBinary) return this.renderFnOverview();
        if (!window.ClusterOverview) return;
        const ov = document.getElementById('cluster-tab-overview');
        window.ClusterOverview.render(ov, this);
        const cov = ov.querySelector('.cov');
        if (cov && this.hasStringsTab()) {
            // between the Members (and Timeline) cards and the Functions card
            const fnCard = cov.querySelector('.cov-c-fn');
            ClusterStrings.mountNotable(cov, this, fnCard ? (fnCard.previousElementSibling || fnCard) : cov.querySelector('.cov-eq'));
        }
        if (cov) {
            const card = document.createElement('div');
            card.className = 'ui-panel cte-mcard';
            card.innerHTML = this.treeSliceCard();
            cov.append(card);
            this.mountTreeSlice(card);
        }
        this.renderMedoidCtl(); // the Main file figure of the stats strip
    },

    treeSliceCard() {
        return `${FnCards.head('fa-solid fa-sitemap', 'Tree')}<div class="cte-mini"><div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i></div></div>`;
    },

    mountTreeSlice(card) {
        ClusterTreeExplorer.mini(card.querySelector('.cte-mini'), { kind: this.isBinary ? 'file' : 'fn', collection: this.collection, pool: this.params.pool, axis: this.axis, nodeType: this.nodeType, uuid: this.selectedClusterUuid, onOpen: () => this.switchTab('tree') });
    },

    /** Function clusters: stats, then the medoid's code (the function page's preview card) beside the cluster's timeline, tags and spread. */
    async renderFnOverview() {
        const el = document.getElementById('cluster-tab-overview');
        const uuid = this.selectedClusterUuid;
        if (!el || !uuid) return;
        let c = this.clusterMapByUuid[uuid];
        const head = () => (c ? this.renderStats(c) : '');
        const live = () => this.tab === 'overview' && this.selectedClusterUuid === uuid;
        if (c && c.medoid === undefined) {
            el.innerHTML = `${head()}<div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i> Finding the most central function…</div>`;
            try {
                this.ingest(await this.fetchClusters({ cluster_uuid: uuid, with_medoid: 'true', limit: '1' }));
            } catch (e) {
                console.error('Failed to load medoid', e);
            }
            if (!live()) return;
            c = this.clusterMapByUuid[uuid];
        }
        if (!c || !c.medoid) {
            el.innerHTML = `${head()}<div class="ui-empty">No medoid for this cluster.</div>`;
            return;
        }
        const f = window.parseFuncId(c.medoid);
        let data;
        try {
            const res = await fetch(`/api/function/code?id=${encodeURIComponent(`idx:${f.collection}:func:${f.md5}:${f.address}`)}`);
            if (!res.ok) throw new Error(`Function not found (${res.status})`);
            data = await res.json();
        } catch (e) {
            el.innerHTML = `${head()}<div class="ui-notice error"><i class="fa-solid fa-circle-xmark"></i><div>${escapeHtml(e.message)}</div></div>`;
            return;
        }
        if (!live()) return;

        const m = data.meta || {}, rows = data.rows || [];
        const cen = c.medoid_centrality == null ? '' : Number(c.medoid_centrality).toFixed(3);
        const url = `/collection/${encodeURIComponent(f.collection)}/function/${encodeURIComponent(f.md5)}/${encodeURIComponent(f.address)}`.replace(/'/g, '%27');
        FnCards.setRows('cl-ov', rows);
        el.innerHTML = `${head()}
            <div style="display:grid; grid-template-columns:minmax(0, 1.5fr) minmax(0, 1fr); gap:12px; margin-top:12px; align-items:start;">
                <div class="ui-panel" id="cl-ov-code" title="${escapeAttr(`Most central function${cen ? `, centrality ${cen}` : ''}`)}">${FnCards.codePreview(rows, { id: 'cl-ov', title: `★ ${fnName(m) || 'medoid'}`, open: `Nav.openPath('${url}', event)`, openTitle: 'Open the function page', copy: "window.copyRichText && copyRichText(FnCards._rows['cl-ov'], this)" })}</div>
                <div style="display:flex; flex-direction:column; gap:12px; min-width:0;">
                    <div class="ui-panel" id="cl-ov-timeline">${FnCards.head('fa-solid fa-clock-rotate-left', 'Cluster timeline')}<div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i></div></div>
                    <div class="ui-panel" id="cl-ov-emerging">${FnCards.head('fa-solid fa-diagram-project', 'Families')}<div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i></div></div>
                    <div class="ui-panel" id="cl-ov-tags">${FnCards.tags(m, c.medoid)}</div>
                    <div class="ui-panel" id="cl-ov-spread">${FnCards.spread([], c.medoid)}</div>
                </div>
            </div>
            <div style="display:grid; grid-template-columns:minmax(0, 1.5fr) minmax(0, 1fr); gap:12px; margin-top:12px; align-items:start;">
                <div class="ui-panel" id="cl-ov-swim">${FnCards.head('fa-solid fa-code-branch', 'Branch divergence')}<div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i></div></div>
                <div class="ui-panel" id="cl-ov-birth">${FnCards.head('fa-solid fa-chart-area', 'Files holding it')}<div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i></div></div>
            </div>
            <div class="ui-panel" id="cl-ov-over" style="margin-top:12px;">${FnCards.head('fa-solid fa-timeline', 'Families over time')}<div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i></div></div>
            <div class="ui-panel cte-mcard" id="cl-ov-tree" style="margin-top:12px;">${this.treeSliceCard()}</div>`;
        if (this.hasStringsTab()) ClusterStrings.mountNotable(el, this);
        this.mountTreeSlice(document.getElementById('cl-ov-tree'));
        const code = document.getElementById('cl-ov-code');
        if (window.applyLocks) window.applyLocks(code);
        code.onclick = e => {
            const token = e.target.closest('.token');
            if (!token) return;
            const called = token.getAttribute('data-called-func-id');
            if (called && token.getAttribute('data-is-external') !== 'true') showFunctionCodeById(called, token.getAttribute('data-target-name') || '', '', e);
            else if (token.getAttribute('data-hashes') && window.toggleLock) window.toggleLock(token.getAttribute('data-hashes'), token);
        };

        const set = (id, html) => { const x = document.getElementById(id); if (x) x.innerHTML = html; };
        const base = { collection: f.collection, md5: f.md5, address: f.address };
        fetch(`/api/function/context?${new URLSearchParams({ ...base, cluster_id: c.cluster_id })}`).then(r => r.ok ? r.json() : null).then(d => {
            if (live() && d) set('cl-ov-timeline', FnCards.timeline(d.cluster, false, 'cl-ov-timeline'));
        }).catch(console.error);
        this._fam = { collection: f.collection, cluster_id: c.cluster_id, level: (this._fam || {}).level || 'medium' };
        this.loadFamilies();
        fetch(`/api/similarity/search?${new URLSearchParams({ ...base, min_score: window.defaultMinScore ? window.defaultMinScore() : '0.9', limit: '30', use_cache: 'true' })}`).then(r => r.ok ? r.json() : null).then(d => {
            if (live() && d) set('cl-ov-spread', FnCards.spread(d.pairs || d.items || d.results || [], c.medoid));
        }).catch(console.error);
    },

    /**
     * N-way diff of the selected node (nway_panel.js). Remounted whenever the
     * node changes; its controls live in the URL (`ntab` is the panel's own tab,
     * `tab=functions` is this view's).
     */
    renderFunctionsTab() {
        const el = document.getElementById('cluster-tab-functions');
        if (!el || !this.selectedClusterUuid || !window.NwayPanel) return;
        if (this._nway) this._nway.destroy();
        this._nway = null;
        if (window.NwayLineageView) window.NwayLineageView.destroy();
        const view = this.fnView === 'lineage' && window.NwayLineageView ? 'lineage' : 'table';
        this.fnView = view;
        document.querySelectorAll('#cluster-fnview > button').forEach(b => b.setAttribute('aria-pressed', String(b.dataset.v === view)));
        this.setHash();
        const carry = this._fnCarry;
        this._fnCarry = null;
        const source = { cluster_uuid: this.selectedClusterUuid, axis: this.axis };
        if (this.params && this.params.pool) source.pool = this.params.pool;
        else source.collection = this.collection;

        if (view === 'lineage') {
            // the lineage page, inside this tab: the set is this cluster, the state is the table's (or the last lineage's)
            const q = carry instanceof URLSearchParams ? carry : new URLSearchParams();
            Object.entries(source).forEach(([k, v]) => q.set(k, v));
            el.innerHTML = '<div id="cluster-lin-host" style="flex:1; min-height:0; display:flex; flex-direction:column;"></div>';
            window.NwayLineageView.init({}, 'cluster-lin-host', { embedded: { search: `?${q}` } });
            return;
        }
        const url = new URLSearchParams(window.location.search);
        const keys = this.fnKeys();
        const state = {};
        keys.forEach(k => { if (url.has(k)) state[k] = url.get(k); });
        if (url.get('ntab')) state.tab = url.get('ntab');
        if (carry && !(carry instanceof URLSearchParams)) Object.assign(state, carry);
        el.innerHTML = `<div id="cluster-nway-host"></div>`;
        this._nway = new window.NwayPanel(document.getElementById('cluster-nway-host'), {
            source,
            state,
            onState: s => {
                const u = new URL(window.location.href);
                u.searchParams.set('ntab', s.tab);
                // Only what differs from the panel default; an emptied default (group off) is kept as `key=`.
                keys.forEach(k => (s[k] == null || String(s[k]) === String(window.NwayPanel.DEFAULTS[k] ?? '') ? u.searchParams.delete(k) : u.searchParams.set(k, s[k])));
                window.history.replaceState({ path: u.pathname + u.search + u.hash }, '', u.pathname + u.search + u.hash);
            },
            onOpenCluster: uuid => this.selectNode(uuid),
        });
        this._nway.load();
    },

    /** The Functions tab with these table controls (`state`), in place; `view` is 'table' or 'lineage'. */
    showFunctions(state, view) {
        this._fnCarry = state || null;
        this.fnView = view || 'table';
        this.switchTab('functions');
    },

    /** Table | Lineage of the Functions tab: same tab, same header; the filters and the track go along. */
    switchFnView(view) {
        if (view === (this.fnView || 'table')) return;
        let carry = null;
        if (view === 'lineage') {
            if (this._nway) carry = this._nway._lineageQs();
        } else {
            const href = window.NwayLineageView && window.NwayLineageView.tableHref && window.NwayLineageView.tableHref();
            if (href) {
                const q = new URL(href, window.location.origin).searchParams;
                carry = {};
                this.fnKeys().forEach(k => { if (q.has(k)) carry[k] = q.get(k); });
                if (q.get('tab')) carry.tab = q.get('tab');
            }
        }
        this.fnView = view;
        this._fnCarry = carry;
        this.renderFunctionsTab();
    },

    axisKey() {
        return { overall: 'score', code: 'score_code', library: 'score_library', content: 'score_content' }[this.axis] || 'score';
    },

    /** Cohesion of the other score axes, as a small table (Overview's Cohesion panel). */
    renderSecondaryAxes(self) {
        const types = window.BinSimScoreTypes || {};
        const rows = Object.entries(self.cohesion_axes || {})
            .filter(([ax]) => ax !== this.axis && types[ax === 'overall' ? 'score' : `score_${ax}`])
            .sort((a, b) => b[1] - a[1])
            .map(([ax, v]) => {
                const t = types[ax === 'overall' ? 'score' : `score_${ax}`];
                return `<tr><td><i class="${t.icon}" style="color:${t.color}"></i> ${escapeHtml(t.label)}</td><td class="num">${(v * 100).toFixed(0)}%</td></tr>`;
            }).join('');
        return rows ? `<table class="ui-table compact" title="Cohesion on the other axes"><tbody>${rows}</tbody></table>` : '';
    },

    /** Top of the Overview: the score tile (the axis this cluster was built on, in its colour, the other axes beside it),
     *  the key figures, and the main file as one line. */
    renderScoreRow(c) {
        const look = this.axisLook(), types = window.BinSimScoreTypes || {};
        const stat = (label, value, title = '') => `<div class="ui-stat"${title ? ` title="${escapeAttr(title)}"` : ''}><b>${value}</b><span>${label}</span></div>`;
        let tile = '';
        if (c.cohesion_score != null && look) {
            const oth = Object.entries(c.cohesion_axes || {})
                .filter(([ax]) => ax !== this.axis && types[ax === 'overall' ? 'score' : `score_${ax}`])
                .sort((a, b) => b[1] - a[1])
                .map(([ax, v]) => { const t = types[ax === 'overall' ? 'score' : `score_${ax}`]; return `<span style="--cc:${t.color}" title="${escapeAttr(t.label)} cohesion"><i class="${t.icon}"></i>${escapeHtml(t.label)} ${(v * 100).toFixed(0)}%</span>`; }).join('');
            tile = `<div class="cl-score" style="--c:${look.color}" title="How alike the files are on the ${escapeAttr(look.label)} score"><span class="lab"><i class="${look.icon}"></i> ${escapeHtml(look.label.toUpperCase())}</span><span class="num">${(c.cohesion_score * 100).toFixed(1)}%</span>${oth ? `<div class="oth">${oth}</div>` : ''}</div>`;
        }
        const fresh = c.timeline && c.new_members != null ? stat('New in 30 d', `+${Number(c.new_members).toLocaleString()}`, 'Members uploaded in the last 30 days') : '';
        return `<div class="cl-scorerow">${tile}<div class="ui-panel cl-statcard"><div class="ui-stats">
            ${stat('Members', Number(c.count || 0).toLocaleString())}${stat('Stability', Number(c.avg_stability || 0).toFixed(2))}${stat('Avg features', Number(c.avg_features || 0).toFixed(0))}${fresh}</div>
            <div class="cl-mainfile" id="cluster-medoid-ctl"></div></div></div>`;
    },

    /** The key figures, once, at the top of the first tab (Overview, or Medoid for function clusters). */
    renderStats(c) {
        const stat = (label, value, cls = '', title = '', hue = '') => `<div class="ui-stat ${cls}"${title ? ` title="${escapeAttr(title)}"` : ''}${hue ? ` style="--c:${hue}"` : ''}><b>${value}</b><span>${label}</span></div>`;
        const look = this.axisLook();
        const coh = c.cohesion_score == null ? '' : stat(`${look ? `<i class="${look.icon}"></i> ` : ''}Cohesion · ${escapeHtml(look ? look.label : 'function')}`, Number(c.cohesion_score).toFixed(2), 'ok', '', look ? look.color : '');
        const fresh = this.isBinary && c.timeline && c.new_members != null ? stat('New in 30 d', `+${Number(c.new_members).toLocaleString()}`, '', 'Members uploaded in the last 30 days') : '';
        return `<div class="ui-stats">
            ${stat('Members', Number(c.count || 0).toLocaleString())}
            ${coh}
            ${stat('Stability', Number(c.avg_stability || 0).toFixed(2))}
            ${stat('Avg features', Number(c.avg_features || 0).toFixed(0))}
            ${fresh}
        </div>`;
    },

    /** The one-row page head: name, chips, short uuid, then Cluster | Lineage, notes and the ... menu. */
    /** The score axis of a file cluster: its label, icon and colour (Overall / Code / Library / Content). */
    axisLook() {
        if (!this.isBinary) return null;
        const hit = Object.entries(window.BinSimScoreTypes || {}).find(([k]) => (k === 'score' ? 'overall' : k.replace(/^score_/, '')) === this.axis);
        return hit ? hit[1] : null;
    },

    renderHeader(self) {
        const look = this.axisLook();
        const name = clusterLabel(self) || UI.shortId(self.cluster_uuid) || `#${self.cluster_id}`;
        const uuid = self.cluster_uuid || '';
        const coh = self.cohesion_score == null ? '' : `<span class="ui-chip ${self.cohesion_score >= 0.7 ? 'ok' : 'run'}" title="Cohesion">${Number(self.cohesion_score).toFixed(2)}</span>`;
        const n = Number(self.count || 0).toLocaleString();

        return `
        <div class="ui-page-head one-row">
            <span class="ui-ico"${look ? ` style="--c:${look.color}"` : ''}><i class="${look ? look.icon : 'fa-solid fa-bullseye'}"></i></span>
            <h2 data-cluster-name="${escapeAttr(uuid)}" title="${escapeAttr(name)}">${escapeHtml(name)}</h2>${this.isBinary ? clusterNameSource(self, this.axis) : ''}
            ${look ? `<span class="ui-chip" style="--c:${look.color}" title="${escapeAttr(`Built on the ${look.label} score`)}"><i class="${look.icon}"></i> ${escapeHtml(look.label)}</span>`
                : `<span class="ui-chip sq" title="Function cluster"><i class="fa-solid fa-bullseye"></i> Function</span>`}
            ${coh}
            ${EntityRenderer.renderTag(this.isBinary ? 'bin_cluster' : 'cluster', self.tag_id || self.cluster_id, [], self.user_tags || [])}
            <span class="ui-muted"><span class="mono cluster-uuid" title="${escapeAttr(`${uuid} · #${self.cluster_id} · click to copy`)}" onclick="copyToClipboard(${escapeAttr(jsString(uuid))}, this)">${escapeHtml(UI.shortId(uuid))}</span> · ${n} ${this.isBinary ? 'files' : 'functions'}</span>
            <span class="end">
                ${this.isBinary && self.cluster_key ? `<span id="cluster-notes-btn">${EntityRenderer.renderBinClusterNoteButton(self.cluster_key, self.note_owners || [], { raw_data: self })}</span>` : ''}
                ${UI.MoreMenu.render(this.menuItems(self))}
            </span>
        </div>`;
    },

    /** The ... menu of the head: the links that used to sit in the hero card. */
    menuItems(self) {
        const col = this.collection || '';
        const key = this.isBinary ? 'bin_cluster_uuid' : 'cluster_uuid';
        const open = (segs) => `Nav.openPath(${jsString(`${Nav.buildUIUrl(col, segs)}?${key}=${encodeURIComponent(self.cluster_uuid)}`)}, event)`;
        const items = [
            { label: 'Rename…', icon: 'fa-solid fa-pen', tooltip: 'Empty name resets', onClick: 'ClusterDetailView.rename()' },
            { label: `${this.isBinary ? 'File' : 'Function'} similarities`, icon: 'fa-solid fa-diagram-project', onClick: open(this.isBinary ? ['files', 'similarities'] : ['functions', 'similarities']) },
        ];
        if (!this.isBinary) items.push({ label: 'N-way diff', icon: 'fa-solid fa-table-columns', tooltip: "N-way diff of this cluster's functions", onClick: 'ClusterDetailView.openFunctionNway(event)' });
        if (this.isBinary && col && !(this.params && this.params.pool) && window.yaraUrl) {
            items.push({ label: 'YARA', icon: 'fa-solid fa-shield-halved', tooltip: 'Write a YARA rule for the files of this cluster (experimental)', onClick: `Nav.openPath(${jsString(window.yaraUrl(col, [`cluster_uuid=${self.cluster_uuid}&axis=${this.axis || 'overall'}`]))}, event)` });
        }
        items.push({ label: `Search member ${this.isBinary ? 'files' : 'functions'}`, icon: 'fa-solid fa-magnifying-glass', onClick: open(this.isBinary ? ['files'] : ['functions']) });
        items.push('-', { label: 'Copy uuid', icon: 'fa-regular fa-copy', onClick: `copyToClipboard(${jsString(self.cluster_uuid || '')}, this)` });
        return items;
    },

    /** The distributions and the function-count spread of the selected cluster. */
    async renderMetadataTab() {
        const panel = document.getElementById('cluster-meta-panel');
        if (!panel) return;
        const uuid = this.selectedClusterUuid;
        let c = this.clusterMapByUuid[uuid];
        if (!c) return;

        // The function-count spread is stored on the cluster summary, but
        // clusters built before it existed have none; with_stats makes the
        // server walk that one cluster's members for it.
        if (this.isBinary && !c.function_count_stats) {
            panel.innerHTML = `<div class="dim" style="padding:20px;"><i class="fa-solid fa-spinner fa-spin"></i> Loading cluster metadata…</div>`;
            try {
                this.ingest(await this.fetchClusters({ cluster_uuid: uuid, with_stats: 'true', limit: '1' }));
                c = this.clusterMapByUuid[uuid];
                if (this.selectedClusterUuid === uuid) this.renderMetaRail(c); // the rail card gains the functions-per-file line
            } catch (e) {
                console.error('Failed to load cluster stats', e);
            }
            if (this.tab !== 'metadata' || this.selectedClusterUuid !== uuid) return;
        }

        const dists = [
            ['File Type', 'fa-solid fa-file-code', c.filetype_distribution],
            ['Architecture', 'fa-solid fa-microchip', c.architecture_distribution],
            ['Executable Format', 'fa-solid fa-file-code', c.executable_format_distribution],
            ['Batch UUID', 'fa-solid fa-box', c.batch_uuid_distribution],
        ];
        Object.entries(c.tag_distribution || {}).forEach(([axis, dist]) => {
            dists.push(['Tags · ' + axis, 'fa-solid fa-tags', dist, true]);
        });
        Object.entries(c.file_tag_distribution || {}).forEach(([axis, dist]) => {
            dists.push(['File tags · ' + axis, 'fa-solid fa-tags', dist, true]);
        });
        const cards = dists.map(([title, icon, dist, isTags]) => (isTags ? window.renderTagDist(title, icon, dist) : window.renderDist(title, icon, dist))).join('');

        const q = this.metaQuery || '';
        panel.innerHTML = `
            <div class="cluster-meta">
                ${this.renderFunctionCountCard(c)}
                ${cards
                    ? `<div class="metadata-axis-list">${cards}</div>`
                    : `<div class="ui-empty"${this.isBinary ? ' title="A cluster below the configured min_cohesion reports none."' : ''}>No metadata distributions.</div>`}
            </div>`;
        if (window.initMetadataTables) window.initMetadataTables(panel);
        this.filterMetadata(q);
    },

    filterMetadata(q) {
        this.metaQuery = q;
        const panel = document.getElementById('cluster-meta-panel');
        if (!panel) return;
        const shown = window.filterMetadataAxes(panel, q);
        const total = panel.querySelectorAll('details.metadata-axis').length;
        const count = document.getElementById('cluster-meta-count');
        if (count) count.textContent = q.trim() ? `${shown} of ${total}` : total ? String(total) : '';
    },

    toggleMetadataCards(open) {
        document.querySelectorAll('#cluster-tab-metadata details.metadata-axis').forEach(card => {
            if (card.style.display !== 'none') card.open = open;
        });
    },

    renderFunctionCountCard(c) {
        const s = c.function_count_stats || {};
        const num = v => (v === null || v === undefined) ? '---' : Number(v).toLocaleString();
        const cell = (label, value) => `<div class="ui-stat"><b>${value}</b><span>${label}</span></div>`;
        const body = (s.min === undefined)
            ? `<span class="ui-muted"${this.isBinary ? '' : ' title="Function clusters group functions, not files"'}>Not computed for this cluster.</span>`
            : `<div class="ui-stats">${cell('Min', num(s.min))}${cell('Average', num(s.avg))}${cell('Max', num(s.max))}${cell('Files counted', num(s.files))}</div>`;
        return `
            <div class="ui-panel">
                <div class="ui-section-head"><i class="fa-solid fa-list-ol"></i> Functions per member</div>
                ${body}
            </div>`;
    },

    /** The members in the file / function search (the flat list stops at 1000). */
    renderMemberListLink(self) {
        const segs = this.isBinary ? ['files'] : ['functions'];
        const key = this.isBinary ? 'bin_cluster_uuid' : 'cluster_uuid';
        const url = `${Nav.buildUIUrl(this.collection || '', segs)}?${key}=${encodeURIComponent(self.cluster_uuid)}`;
        return UI.Button.render({ className: 'sm', icon: 'fa-solid fa-magnifying-glass', label: 'Search all', onClick: `Nav.openPath(${jsString(url)}, event)` });
    },

    /** The lineage of this cluster's files: the Functions tab, Lineage view. */
    openLineage() { this.showFunctions(null, 'lineage'); },

    /** N-way diff of a function cluster's members (family view): the server resolves the members from the cluster. */
    openFunctionNway(event) {
        const uuid = this.selectedClusterUuid;
        const ref = this.params.pool ? `pool:${this.params.pool}:${uuid}` : `cluster:${this.collection}:${uuid}`;
        Nav.openPath(NwayPanel.urlForFunctions([], ref), event, { title: 'N-way diff', type: 'bin_sim' });
    },

    async toggleGroup(uuid) {
        if (this.expandedGroups.has(uuid)) {
            this.expandedGroups.delete(uuid);
        } else {
            this.expandedGroups.add(uuid);
            const c = this.clusterMapByUuid[uuid];
            if (c && !this.childrenLoaded.has(String(c.cluster_id))) await this.loadMoreChildren(c.cluster_id);
            if (!this.memberCache[uuid]) {
                await this.fetchMembers(uuid);
            }
        }
        this.renderTable();
    },

    renderTable() {
        const tbody = document.getElementById('cluster-members-tbody');
        if (!tbody) return;
        tbody.innerHTML = '';

        if (!this.selectedClusterUuid) return;
        const self = this.clusterMapByUuid[this.selectedClusterUuid];
        const count = document.getElementById('cluster-members-count');
        if (count && self) count.textContent = `${Number(self.count || 0).toLocaleString()} ${this.isBinary ? 'files' : 'functions'}`;

        this.countFolders(count, self);

        this.bindTree(tbody);
        if (this.groupBy !== 'cluster') {
            this.renderFlatMembers(tbody);
        } else {
            if (this._dmOpen !== this.selectedClusterUuid) { this._dmOpen = this.selectedClusterUuid; this.expandedGroups.add(this.selectedClusterUuid + '_direct'); }
            const rows = [];
            this.hierarchyRows(rows, this.selectedClusterUuid, 0);
            UI.TreeTable.fill(tbody, rows, this.memberCols() + 1, { act: true });
        }
    },

    toggleCentralitySort() {
        this.centralitySort = !this.centralitySort;
        const th = document.getElementById('cluster-centrality-th');
        if (th) th.textContent = this.centralitySort ? 'Centrality ▼' : 'Centrality';
        this.renderTable();
    },

    /** Main file (medoid): a link plus its essentials; the hint shows for clusters built before centrality. */
    async renderMedoidCtl() {
        const el = document.getElementById('cluster-medoid-ctl');
        if (!el || !this.isBinary) return;
        const uuid = this.selectedClusterUuid;
        const medoid = (this.clusterMapByUuid[uuid] || {}).medoid;
        if (!medoid) {
            el.innerHTML = `<span title="Rebuild clusters to compute centrality">★ Main file: ---</span>`;
            return;
        }
        const parts = String(medoid).split(':file:');
        const col = parts.length > 1 ? parts[0] : this.collection || '';
        const md5 = parts[parts.length - 1];
        this._medoidFiles = this._medoidFiles || {};
        if (!this._medoidFiles[medoid]) {
            try {
                const qs = new URLSearchParams({ collection: col });
                if (this.params && this.params.pool) qs.set('pool', this.params.pool);
                const res = await fetch(`/api/file/details/${encodeURIComponent(md5)}?${qs.toString()}`);
                this._medoidFiles[medoid] = (res.ok && (await res.json()).file) || {};
            } catch (e) {
                this._medoidFiles[medoid] = {};
            }
            if (this.selectedClusterUuid !== uuid) return;
        }
        const f = this._medoidFiles[medoid];
        el.innerHTML = `<span title="Most central file of this cluster">★ Main file</span> <b>${EntityRenderer.renderFileName(f.file_name || md5, md5, col)}</b>
            <span class="mono" title="${escapeAttr(md5)}"># ${escapeHtml(md5.slice(0, 8))}</span>
            ${f.language_id ? `<span>${escapeHtml(String(f.language_id))}</span>` : ''}${f.function_count != null ? `<span>${Number(f.function_count).toLocaleString()} functions</span>` : ''}`;
    },

    shutFolders: new Set(),
    _flat: {},

    /** The whole membership of the selected cluster, the first 1000: { members, total }. */
    loadFlat() {
        const uuid = this.selectedClusterUuid, key = `${this.collection}|${(this.params || {}).pool || ''}|${this.axis}|${uuid}`;
        if (!this._flat[key]) {
            this._flat[key] = this._loadFlat(uuid);
            this._flat[key].catch(() => { delete this._flat[key]; });
        }
        return this._flat[key];
    },

    async _loadFlat(uuid) {
        const qs = new URLSearchParams();
        if (this.params.pool) qs.set('pool', this.params.pool);
        if (this.collection) qs.set('collection', this.collection);
        qs.set(this.isBinary ? 'bin_cluster_uuid' : 'cluster_uuid', uuid);
        qs.set('limit', '1000');

        const endpoint = this.isBinary ? '/api/file/search' : '/api/function/search';
        const res = await fetch(`${endpoint}?${qs.toString()}`);
        if (!res.ok) throw new Error('Search API failed');
        const data = await res.json();
        const items = (this.isBinary ? data.files : data.functions) || [];
        const members = items.map(m => {
            if (this.isBinary) {
                return {
                    id: m.id || m.md5 || m.file_md5,
                    name: m.file_name || m.name,
                    file_md5: m.md5 || m.file_md5,
                    language_id: m.language_id,
                    bin: m.file_name || m.name,
                    first_seen: m.first_seen, entry_date: m.entry_date
                };
            } else {
                return {
                    id: m.function_id || m.id,
                    name: m.user_name || m.function_name || m.name,
                    user_name: m.user_name,
                    user_name_source: m.user_name_source,
                    addr: m.entrypoint_address || m.addr,
                    file_md5: m.file_md5 || m.md5,
                    bin: m.file_name || m.bin,
                    v_size: m.bsim_features_count || m.v_size
                };
            }
        });
        return { members, total: data.total || members.length };
    },

    memberFile(m) {
        const id = String(m.id || '');
        return [(id.includes(':') && id.split(':')[0]) || this.collection || 'main', m.file_md5 || ''];
    },

    /** [{ archive, dir, members }], biggest first. A file found in two folders is in both. */
    async folderGroups(members) {
        const known = await FilePaths.load(members.map(m => this.memberFile(m)));
        const groups = new Map();
        members.forEach(m => {
            const rows = known.get(FilePaths.key(...this.memberFile(m))) || [];
            const at = new Map(rows.map(x => [`${x.archive_md5}/${FilePaths.folder(x.path)}`, x]));
            if (!at.size) at.set('', null);
            at.forEach((x, id) => {
                if (!groups.has(id)) groups.set(id, { id: `dir:${id}`, archive: x && x.archive, dir: x && FilePaths.folder(x.path), members: [] });
                groups.get(id).members.push(m);
            });
        });
        return [...groups.values()].sort((a, b) => !!b.archive - !!a.archive || b.members.length - a.members.length || String(a.dir).localeCompare(String(b.dir)));
    },

    /** Adds "N folders" to the count, so one folder or many reads without a click. */
    async countFolders(el, self) {
        if (!el || !self || !this.isBinary || Number(self.count) > 1000) return;
        const uuid = this.selectedClusterUuid, text = el.textContent;
        el.title = '';
        try {
            const groups = (await this.folderGroups((await this.loadFlat()).members)).filter(g => g.archive);
            if (!groups.length || uuid !== this.selectedClusterUuid) return;
            el.textContent = `${text} · ${groups.length} folder${groups.length === 1 ? '' : 's'}`;
            el.title = groups.slice(0, 12).map(g => `${g.archive} › ${g.dir || '/'} (${g.members.length})`).join('\n');
        } catch (e) { console.warn('Folders not counted:', e); }
    },

    async renderFlatMembers(tbody) {
        tbody.innerHTML = `<tr><td colspan="5" class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i> Loading full membership...</td></tr>`;
        try {
            const uuid = this.selectedClusterUuid, mode = this.groupBy;
            const { members, total } = await this.loadFlat();
            const groups = mode === 'folder' ? await this.folderGroups(members) : null;
            if (uuid !== this.selectedClusterUuid || mode !== this.groupBy) return;

            tbody.innerHTML = '';
            if (!members.length) {
                tbody.innerHTML = `<tr><td colspan="5" class="ui-empty">No members found in search index.</td></tr>`;
                return;
            }

            if (!this.isBinary) {
                const md5s = [...new Set(members.map(m => m.file_md5).filter(Boolean))].join(',');
                try {
                    const d = await (await fetch(`/api/function/file_dates?collection=${encodeURIComponent(this.collection || '')}&md5s=${md5s}`)).json();
                    this._fileDates = d.dates || {};
                } catch (e) { this._fileDates = {}; }
            }
            const rows = [];
            if (groups) {
                groups.forEach(g => {
                    const open = !this.shutFolders.has(g.id);
                    rows.push({
                        id: g.id, depth: 0, kind: 'group', open, icon: g.archive ? 'fa-folder' : 'fa-file', count: g.members.length,
                        label: g.archive ? `<span title="${escapeAttr(`${g.archive} › ${g.dir || '/'}`)}">${escapeHtml(g.dir || '/')} <span class="dim">${escapeHtml(g.archive)}</span></span>` : 'Not in an archive',
                        cells: Array(this.memberCols() - 1).fill(''),
                    });
                    if (open) this.memberRows(rows, g.members, 1);
                });
            } else this.memberRows(rows, members, 0);
            UI.TreeTable.fill(tbody, rows, this.memberCols() + 1, { act: true });

            if (total > 1000) {
                const tr = document.createElement('tr');
                tr.innerHTML = `<td colspan="5" class="ui-muted">First 1000 of ${Number(total).toLocaleString()} ${this.renderMemberListLink(this.clusterMapByUuid[this.selectedClusterUuid])}</td>`;
                tbody.appendChild(tr);
            }

        } catch (e) {
            console.error(e);
            tbody.innerHTML = `<tr><td colspan="5"><div class="ui-notice error"><i class="fa-solid fa-circle-exclamation"></i><div>Error loading members: ${escapeHtml(e.message)}</div></div></td></tr>`;
        }
    },

    /** The node rows of the hierarchy under `uuid`: group rows for child clusters and Direct Members, leaf rows for members. */
    hierarchyRows(rows, uuid, depth) {
        const c = this.clusterMapByUuid[uuid];
        if (!c) return;
        const cols = this.memberCols(), pad = n => Array(Math.max(0, n)).fill('');
        const isRoot = uuid === this.selectedClusterUuid;

        if (!isRoot) {
            const open = this.expandedGroups.has(uuid);
            rows.push({
                id: uuid, depth, kind: 'group', open, icon: 'fa-bullseye', openable: true, openTitle: 'Open this cluster', count: c.count,
                countTitle: 'Members in subtree',
                label: `${escapeHtml(clusterLabel(c, `Cluster #${c.cluster_id}`))}${this.isBinary ? clusterNameSource(c, this.axis) : ''}`,
                cells: [...pad(cols - 2), c.cohesion_score == null ? '' : Number(c.cohesion_score).toFixed(2)],
                cellCls: this.isBinary ? ['', '', 'num'] : [],
            });
            if (!open) return;
        }
        if (isRoot && !this.memberCache[uuid]) return; // waiting for the fetch

        const members = this.memberCache[uuid] || [];
        const children = this.childrenMap[c.cluster_id] || [];
        const at = isRoot ? depth : depth + 1;

        if (members.length > 0) {
            if (children.length > 0) {
                const dmId = uuid + '_direct', open = this.expandedGroups.has(dmId);
                rows.push({ id: dmId, depth: at, kind: 'group', open, icon: 'fa-users', dim: true, label: 'Direct members', count: members.length, countTitle: 'Direct members' });
                if (open) this.memberRows(rows, members, at + 1);
            } else {
                this.memberRows(rows, members, at);
            }
        } else if (children.length === 0) {
            rows.push({ id: uuid + '_none', depth: at, kind: 'note', label: 'No direct members' });
        }

        // children are already sorted count-desc and capped by the server (cluster_utils.cluster_children_page)
        for (const childId of children) {
            const child = this.clusterMapById[childId];
            if (child) this.hierarchyRows(rows, child.cluster_uuid, at);
        }
        const hidden = this.hiddenChildCount(String(c.cluster_id));
        if (hidden > 0) rows.push({ id: String(c.cluster_id), depth: at, kind: 'more', label: `+ ${hidden} more groups…` });
    },

    /** A member's date: first seen, else uploaded; function members get it from `_fileDates` (md5 -> ms). */
    memberDate(m) {
        const v = [].concat(m.first_seen || []).filter(Boolean)[0] || m.entry_date || (this._fileDates || {})[m.file_md5];
        const d = v && new Date(toEpochMs(v));
        return d && !isNaN(d) ? d.toISOString().slice(0, 10) : '---';
    },

    /** Fetch the families of the open function cluster at the chosen level and draw the three cards. */
    loadFamilies() {
        const q = this._fam, tok = this._famTok = (this._famTok || 0) + 1;
        const set = (id, html) => { const x = document.getElementById(id); if (x) x.innerHTML = html; };
        ['cl-ov-swim', 'cl-ov-over', 'cl-ov-birth', 'cl-ov-emerging'].forEach(id => set(id, '<div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i></div>'));
        fetch(`/api/function/emerging?${new URLSearchParams(q)}`).then(r => r.ok ? r.json() : null).then(d => {
            if (!d || tok !== this._famTok || !document.getElementById('cl-ov-swim')) return;
            const fams = this._famRows = (d.clusters || []).filter(x => x.held && x.held.length);
            set('cl-ov-emerging', this.emergingCard(d.clusters || [], d));
            set('cl-ov-swim', d.split ? this.splitCard(d.split) : `${FnCards.head('fa-solid fa-code-branch', 'Branch divergence')}<div class="ui-empty">No sibling clusters to compare</div>`);
            set('cl-ov-over', this.swimCard(d.clusters || []));
            set('cl-ov-birth', this.birthCard(fams));
        }).catch(console.error);
    },

    setFamLevel(level) { this._fam.level = level; this.loadFamilies(); },

    _levelSeg() {
        const L = (this._fam || {}).level || 'medium';
        return `<span class="ui-seg sm">${[['coarse', 'Coarse'], ['medium', 'Medium'], ['fine', 'Fine']].map(([k, t]) => `<button type="button" aria-pressed="${k === L}" onclick="ClusterDetailView.setFamLevel('${k}')">${t}</button>`).join('')}</span>`;
    },

    /** Families that hold this function cluster, most relevant first; each gets a hue. */
    _fams(rows) {
        return [...rows].slice(0, 40).map((x, i) => ({ ...x, c: `hsl(${(i * 137.5) % 360} 55% 55%)` }));
    },

    _famName(x) {
        return x.cluster_uuid ? `<a href="${escapeAttr(this.clusterHref(x.cluster_uuid))}">${escapeHtml(x.name || UI.shortId(x.cluster_uuid))}</a>` : escapeHtml(x.bin_cluster_id);
    },

    /** Date axis shared by the two charts: [t0, t1] over every family, and the % position of a date on it. */
    _axis(fams) {
        return this._axisOf(Math.min(...fams.map(x => toEpochMs(x.t0))), Math.max(...fams.map(x => toEpochMs(x.t1))));
    },

    _axisOf(t0, t1) {
        const span = Math.max(1, t1 - t0);
        const ticks = [];
        for (let y = new Date(t0).getUTCFullYear() + 1; Date.UTC(y, 0, 1) < t1; y++) ticks.push([y, (Date.UTC(y, 0, 1) - t0) / span * 100]);
        return { t0, t1, pos: ms => (toEpochMs(ms) - t0) / span * 100, ticks };
    },

    _axisRow(ax, extra = '') {
        const d = ms => new Date(ms).toISOString().slice(0, extra && ax.t1 - ax.t0 < 90 * 86400000 ? 10 : 7);
        return `<div class="ui-axis ${extra}"><span>${d(ax.t0)}</span>${ax.ticks.map(([y, p]) => `<span style="left:${p}%">${y}</span>`).join('')}<span class="r">${d(ax.t1)}</span></div>`;
    },

    splitCard(split) {
        const ax = this._axisOf(split.t0, split.t1);
        const date = ms => new Date(ms).toISOString().slice(0, 10);
        const branches = split.branches.map(b => {
            const marks = b.events.map(e => {
                const kind = e.held === e.files ? 'held' : e.held ? 'mixed' : 'absent';
                const when = e.first === e.last ? date(e.first) : `${date(e.first)}–${date(e.last)}`;
                return `<i class="${kind}" style="left:${Math.max(1, Math.min(99, ax.pos((e.first + e.last) / 2)))}%" title="${escapeAttr(`${when}: ${e.held}/${e.files} files hold this function`)}"></i>`;
            }).join('');
            return `<div class="ui-split-branch"><div class="ui-split-name" title="${escapeAttr(`${b.name || b.cluster_id}: ${b.holders}/${b.files} files hold this function${b.undated ? `, ${b.undated} undated` : ''}`)}"><span>${this._famName(b)}</span><b>${b.holders}/${b.files}</b></div><div class="ui-split-track">${marks}</div></div>`;
        }).join('');
        const change = split.change;
        const tip = change ? `${change.before[0]}/${change.before[1]} older files → ${change.after[0]}/${change.after[1]} newer files hold this function; coverage ${change.kind === 'gain' ? 'rose' : 'fell'} by ${date(change.at)}` : 'Sibling file clusters differ in function coverage';
        return `${FnCards.head('fa-solid fa-code-branch', 'Branch divergence')}<div class="ui-divergence"><div class="ui-split-parent"><span>${this._famName(split.parent)}</span><b title="${escapeAttr(tip)}">${split.parent.files} → ${split.branches.map(b => b.files).join(' + ')}${split.other ? ` + ${split.other}` : ''}</b></div>
            <div class="ui-split-graph"><svg class="ui-split-fork" viewBox="0 0 42 140" aria-hidden="true"><path d="M8 0 V35 M8 35 C8 64 32 66 32 105"/><circle cx="8" cy="35" r="4"/><circle cx="32" cy="105" r="4"/></svg>${branches}</div>
            ${this._axisRow(ax, 'ui-split-axis')}<div class="ui-split-foot"><span title="${escapeAttr(tip)}">${change ? `${date(change.at)} · ${change.before[0]}/${change.before[1]} → ${change.after[0]}/${change.after[1]}` : 'Different coverage across sibling clusters'}</span><span title="Similarity-tree siblings; the fork does not date or prove evolutionary ancestry">Similarity split ⓘ</span></div></div>`;
    },

    /** The strongest dated changes in holder-bearing file lineages, including absent files. */
    swimCard(rows) {
        const head = FnCards.head('fa-solid fa-timeline', 'Families over time', undefined, this._levelSeg());
        const dated = rows.filter(x => x.scope && x.scope.held && x.scope.held.length && x.scope.t0 < x.scope.t1);
        if (!dated.length) return `${head}<div class="ui-empty">No dated related files.</div>`;
        const changed = dated.filter(x => x.scope.change).sort((a, b) =>
            b.scope.change.strength * b.relevance / Math.log1p(b.members) - a.scope.change.strength * a.relevance / Math.log1p(a.members)
            || a.scope.files - b.scope.files), seen = new Set(), picked = [];
        for (const x of changed) {
            const key = `${x.scope.change.kind}:${x.scope.change.at}`;
            if (!seen.has(key)) { picked.push(x); seen.add(key); }
            if (picked.length === 3) break;
        }
        for (const x of dated) {
            if (picked.length === 3) break;
            if (!x.scope.change) picked.push(x);
        }
        const fams = picked.map((x, i) => ({ ...x, ...x.scope, c: `hsl(${(i * 137.5) % 360} 55% 55%)` }));
        const day = ms => new Date(toEpochMs(ms)).toISOString().slice(0, 10);
        const lanes = fams.map(x => {
            const ax = this._axisOf(toEpochMs(x.t0), toEpochMs(x.t1));
            const change = x.change, marker = change ? `<em class="ui-lane-cut" style="left:${ax.pos(change.at)}%" title="Coverage shift by ${day(change.at)}"></em>` : '';
            const days = new Map(), DAY = 86400000;
            (x.held || []).forEach(t => { const d = Math.floor(toEpochMs(t) / DAY) * DAY; const n = days.get(d) || [0, 0]; n[0]++; days.set(d, n); });
            (x.lack || []).forEach(t => { const d = Math.floor(toEpochMs(t) / DAY) * DAY; const n = days.get(d) || [0, 0]; n[1]++; days.set(d, n); });
            const marks = [...days].map(([d, n]) => n.map((count, i) => count ? `<i class="${i ? 'without' : 'with'}" style="left:${Math.max(1, Math.min(99, ax.pos(d + DAY / 2)))}%; width:${Math.min(16, 5 + count * 2)}px" title="${day(d)}: ${count} ${i ? 'without' : 'holding'} (sampled when numerous)"></i>` : '').join('')).join('');
            return `<div class="ui-change-row" style="--c:${x.c}"><div class="ui-change-head"><span title="${escapeAttr(x.name || '')}"><i class="fa-solid fa-circle" style="color:${x.c}"></i> ${this._famName(x)}</span><span>${x.holders}/${x.files} files</span></div>
                <div class="ui-change-plot"><u></u>${marker}${marks}</div>
                ${this._axisRow(ax, 'ui-change-axis')}
                <div class="ui-change-summary">${change ? `Coverage ${change.kind === 'gain' ? 'rose' : 'fell'} by ${day(change.at)} · ${change.before[0]}/${change.before[1]} older files → ${change.after[0]}/${change.after[1]} newer files hold it` : 'No sharp coverage shift detected'}</div></div>`;
        }).join('');
        return `${head}<div class="ui-lanes">${lanes}</div><div class="ui-change-legend">Each row uses its own date range. Upper mark: holds function · lower mark: without function · line: observed shift. A shift may separate branches.</div>`;
    },

    /** Stacked cumulative area, one band per family: `dates(x)` sampled dates standing for `total(x)` files, on the shared axis. */
    _stack(fams, ax, dates, total) {
        const N = 60;
        const at = fams.map(x => {
            const h = dates(x).map(toEpochMs).sort((a, b) => a - b), k = h.length ? total(x) / h.length : 0;
            let p = 0;
            return Array.from({ length: N + 1 }, (_, i) => { const t = ax.t0 + (ax.t1 - ax.t0) * i / N; while (p < h.length && h[p] <= t) p++; return p * k; });
        });
        const max = Math.max(1, ...Array.from({ length: N + 1 }, (_, i) => at.reduce((s, a) => s + a[i], 0)));
        let base = Array(N + 1).fill(0);
        const bands = fams.map((x, f) => {
            const top = base.map((b, i) => b + at[f][i]);
            const pts = [...top.map((v, i) => `${(i / N * 100).toFixed(2)},${(100 - v / max * 100).toFixed(2)}`), ...base.map((v, i) => `${((N - i) / N * 100).toFixed(2)},${(100 - base[N - i] / max * 100).toFixed(2)}`)];
            base = top;
            return `<polygon points="${pts.join(' ')}" fill="${x.c}" opacity="0.85"><title>${escapeAttr(x.name || x.bin_cluster_id)}</title></polygon>`;
        }).join('');
        return { max: Math.round(max), svg: `<svg viewBox="0 0 100 100" preserveAspectRatio="none" class="ui-area">${bands}</svg>` };
    },

    setBirthView(v) {
        this._birthView = v;
        const el = document.getElementById('cl-ov-birth');
        if (el) el.innerHTML = this.birthCard(this._famRows || []);
    },

    /** Files of the shown families per month: with the function (`nf`) and all dated (`na`), from the sampled dates. */
    _months(fams) {
        const key = ms => { const d = new Date(toEpochMs(ms)); return d.getUTCFullYear() * 12 + d.getUTCMonth(); };
        const all = fams.flatMap(x => [...x.held, ...(x.all || [])]).map(key);
        const k0 = Math.min(...all), n = Math.max(...all) - k0 + 1;
        const nf = Array(n).fill(0), na = Array(n).fill(0);
        fams.forEach(x => {
            const a = x.all || [], sf = x.held.length ? x.holders / x.held.length : 0, sa = a.length ? x.dated / a.length : 0;
            x.held.forEach(t => { nf[key(t) - k0] += sf; });
            a.forEach(t => { na[key(t) - k0] += sa; });
        });
        nf.forEach((v, i) => { nf[i] = Math.min(v, na[i] || v); });
        const start = k => Date.UTC(Math.floor(k / 12), k % 12, 1);
        return { n, nf, na, start: i => start(k0 + i), name: i => new Date(start(k0 + i)).toISOString().slice(0, 7), ax: this._axisOf(start(k0), start(k0 + n)) };
    },

    /** Share: cumulative share of the shown families' files that hold the function, over their size (grey area). */
    _shareView(m) {
        const cf = [], ca = [];
        m.nf.forEach((v, i) => { cf.push((cf[i - 1] || 0) + v); ca.push((ca[i - 1] || 0) + m.na[i]); });
        const i0 = cf.findIndex(v => v > 0.5), max = Math.max(1, ...ca), X = i => (m.ax.pos(m.start(i)) + m.ax.pos(m.start(i + 1))) / 2;
        const pts = cf.map((v, i) => i < i0 || !ca[i] ? null : [X(i), 100 - v / ca[i] * 100]).filter(Boolean);
        const area = `0,100 ${ca.map((v, i) => `${X(i).toFixed(2)},${(100 - v / max * 100).toFixed(2)}`).join(' ')} 100,100`;
        const hits = ca.map((v, i) => `<rect x="${m.ax.pos(m.start(i)).toFixed(2)}" y="0" width="${(m.ax.pos(m.start(i + 1)) - m.ax.pos(m.start(i))).toFixed(2)}" height="100" fill="transparent"><title>${m.name(i)}: ${v ? Math.round(cf[i] / v * 100) : 0}% (${Math.round(cf[i])} of ${Math.round(v)} files)</title></rect>`).join('');
        const last = ca.length - 1, pct = ca[last] ? Math.round(cf[last] / ca[last] * 100) : 0;
        return { pct, html: `<div class="ui-plot"><em style="top:0">100%</em><em style="top:50%">50%</em><em style="top:100%">0</em><svg viewBox="0 0 100 100" preserveAspectRatio="none" class="ui-area"><polygon points="${area}" fill="var(--dim)" opacity=".18"/><polyline points="${pts.map(p => p.map(v => v.toFixed(2)).join(',')).join(' ')}" fill="none" stroke="var(--accent)" stroke-width="2.5" vector-effect="non-scaling-stroke"/>${hits}</svg></div>` };
    },

    /** New: files joining the shown families each month, the part holding the function in colour. */
    _newView(m) {
        const max = Math.max(1, ...m.na), w = (i, f) => (m.ax.pos(m.start(i + 1)) - m.ax.pos(m.start(i))) * f;
        const bars = m.na.map((v, i) => {
            const x = m.ax.pos(m.start(i)) + w(i, 0.1), h = v / max * 100, f = Math.min(m.nf[i], v) / max * 100;
            return `<g><rect x="${x.toFixed(2)}" y="${(100 - h).toFixed(2)}" width="${w(i, 0.8).toFixed(2)}" height="${(h - f).toFixed(2)}" fill="var(--dim)" opacity=".35"/><rect x="${x.toFixed(2)}" y="${(100 - f).toFixed(2)}" width="${w(i, 0.8).toFixed(2)}" height="${f.toFixed(2)}" fill="var(--accent)"/><rect x="${m.ax.pos(m.start(i)).toFixed(2)}" y="0" width="${w(i, 1).toFixed(2)}" height="100" fill="transparent"><title>${m.name(i)}: ${Math.round(m.nf[i])} of ${Math.round(v)} new files hold it</title></rect></g>`;
        }).join('');
        return { max: Math.round(max), html: `<div class="ui-plot"><em style="top:0">${Math.round(max)}</em><em style="top:100%">0</em><svg viewBox="0 0 100 100" preserveAspectRatio="none" class="ui-area">${bars}</svg></div>` };
    },

    /** B: the function against the growth of the families it sits in. Growth = two stacks, Share = % of their files, New = monthly arrivals. */
    birthCard(rows) {
        const V = this._birthView || 'share';
        const seg = `<span class="ui-seg sm">${[['growth', 'Growth', 'fa-chart-area'], ['share', 'Share', 'fa-percent'], ['new', 'New', 'fa-chart-column']].map(([k, t, ic]) => `<button type="button" aria-pressed="${k === V}" title="${t}" onclick="ClusterDetailView.setBirthView('${k}')"><i class="fa-solid ${ic}"></i> ${t}</button>`).join('')}</span>`;
        const head = (n, e = '') => FnCards.head('fa-solid fa-chart-area', 'Files holding it', n, seg + e);
        if (!rows.length) return `${head()}<div class="ui-empty">No dated family holds it.</div>`;
        const fams = this._fams(rows).sort((a, b) => a.first - b.first);
        if (V === 'growth') {
            const ax = this._axis(fams), fn = this._stack(fams, ax, x => x.held, x => x.holders), all = this._stack(fams, ax, x => x.all || [], x => x.dated);
            const lab = (icon, t, n) => `<div class="ui-lane-title"><i class="fa-solid ${icon}"></i> ${t} <b>${n}</b></div>`;
            return `${head(fn.max)}${lab('fa-code', 'With the function', fn.max)}${fn.svg}${lab('fa-folder-tree', 'Whole clusters', all.max)}${all.svg}${this._axisRow(ax)}`;
        }
        const m = this._months(fams);
        if (V === 'share') {
            const v = this._shareView(m);
            return `${head(v.pct + '%')}<div class="ui-lane-title">Share of the families' files that hold it, cumulative</div>${v.html}${this._axisRow(m.ax)}`;
        }
        const v = this._newView(m);
        return `${head(v.max)}<div class="ui-lane-title">New files per month in these families; filled = holds the function</div>${v.html}${this._axisRow(m.ax)}`;
    },

    /** Compact list of the families: trend icon, name, strip, count. Detail in the tooltip. */
    emergingCard(rows, d = {}) {
        const day = ms => ms ? new Date(toEpochMs(ms)).toISOString().slice(0, 10) : '---';
        const T = { emerging: ['fa-arrow-trend-up', 'var(--ok)', 0], gone: ['fa-arrow-trend-down', 'var(--danger)', 1], stable: ['fa-equals', 'var(--dim)', 2], unknown: ['fa-question', 'var(--dim)', 3], undated: ['fa-calendar-xmark', 'var(--dim)', 4] };
        const tip = x => ({
            emerging: `Emerging: first held ${day(x.first)}, ${Math.round(x.share_after * 100)}% of the ${x.after} files since; ${x.before} older files lack it`,
            gone: `Gone: last held ${day(x.last)}, ${x.since_last} newer files lack it`,
            stable: `Held from ${day(x.first)} to ${day(x.last)}`,
            unknown: `Too few dated files to tell (${x.dated} dated of ${x.files})`,
            undated: `No dated file in this family (${x.holders} of ${x.files} hold it)`,
        })[x.verdict];
        const shown = rows.filter(x => x.verdict in T).sort((a, b) => T[a.verdict][2] - T[b.verdict][2]).slice(0, 10);
        const body = shown.length ? `<div class="ui-lanes">${shown.map(x => `<div class="ui-lane-row" title="${escapeAttr(tip(x))}">
            <span class="ui-lane-name"><i class="fa-solid ${T[x.verdict][0]}" style="color:${T[x.verdict][1]}"></i> ${this._famName(x)}</span>
            <span class="ui-strip">${(x.strip || []).map(v => `<i style="opacity:${(0.12 + 0.88 * v).toFixed(2)}"></i>`).join('')}</span>
            <span class="ui-lane-n">${x.holders}/${x.files}</span></div>`).join('')}${rows.length > shown.length ? `<div class="dim" style="padding:3px 0;">+${rows.length - shown.length} more</div>` : ''}</div>` : '<div class="ui-empty">No family holds it.</div>';
        const end = d.holders ? `<span class="dim" style="font-size:0.68rem;" title="Files holding this function that sit in a family">${d.in_family}/${d.holders} files</span>` : '';
        return `${FnCards.head('fa-solid fa-diagram-project', 'Families', rows.length, end)}${body}`;
    },

    memberCols() { return this.isBinary ? 5 : 4; },

    /** Direct Members opens by default, so the tab shows files before any click. */
    bindTree(tbody) {
        UI.TreeTable.bind(tbody, {
            toggle: id => {
                if (id.startsWith('dir:')) {
                    if (!this.shutFolders.delete(id)) this.shutFolders.add(id);
                    this.renderTable();
                } else if (id.endsWith('_direct')) {
                    if (this.expandedGroups.has(id)) this.expandedGroups.delete(id); else this.expandedGroups.add(id);
                    this.renderTable();
                } else this.toggleGroup(id);
            },
            open: (id, e) => ClusterDetailView.openNode(id, e),
            more: id => this.loadMoreChildren(id),
        });
    },

    memberRows(rows, members, depth) {
        const col = this.collection || '';
        const medoid = (this.clusterMapByUuid[this.selectedClusterUuid] || {}).medoid;
        if (this.centralitySort) {
            members = [...members].sort((a, b) => (b.centrality ?? -1) - (a.centrality ?? -1));
        }

        members.forEach(m => {
            // A bare md5 id (flat file search) has no collection to split out.
            const qualified = String(m.id || '').includes(':');
            const memberCol = (qualified && String(m.id).split(':')[0]) || col;
            const md5 = m.file_md5 || '';
            const rowId = qualified ? m.id : this.isBinary ? `${memberCol}:file:${md5}` : m.id || md5;

            let c1, c2, c3;
            if (this.isBinary) {
                c1 = EntityRenderer.renderFileName(m.name || '', md5, memberCol);
                if (medoid && m.id === medoid) c1 = `<span class="cl-star" title="Main file (medoid)">★</span> ${c1}`;
                c2 = EntityRenderer.renderMd5(md5, { collection: memberCol });
                c3 = `<span class="dim">${escapeHtml(m.language_id || '---')}</span>`;
            } else {
                const f = {
                    function_id: m.id,
                    function_name: m.name,
                    user_name: m.user_name,
                    user_name_source: m.user_name_source,
                    name: m.name,
                    entrypoint_address: m.addr,
                    file_md5: md5,
                    file_name: m.bin,
                    bsim_features_count: m.v_size,
                    collection: memberCol,
                };
                c1 = EntityRenderer.renderFunction(f);
                c2 = EntityRenderer.renderMd5(md5, { collection: memberCol });
                c3 = m.bin ? EntityRenderer.renderFileName(m.bin, md5, memberCol) : '<span class="dim">---</span>';
            }

            rows.push({
                id: rowId, depth, kind: 'leaf', label: c1, attrs: { 'data-id': rowId },
                cells: this.isBinary ? [c2, c3, this.memberDate(m), m.centrality == null ? '---' : escapeHtml(Number(m.centrality).toFixed(3))] : [c2, c3, this.memberDate(m)],
                cellCls: this.isBinary ? ['', '', 'dim', 'num dim'] : ['', '', 'dim'],
            });
        });
    }
};
