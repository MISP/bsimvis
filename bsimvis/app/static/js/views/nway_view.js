/**
 * N-way diff view:
 * /diff/nway?md5s=coll:md5,coll:md5[&batch_uuid=U][&collection=C][&pool=P][&tab=..&min_edge=..]
 *
 * The set (md5s + batch) is edited in the "Edit set" panel; control state is
 * read from the URL and written back so the page is deep-linkable.
 */
// The views of the Code tab.
const CODE_VIEWS = ['code', 'unified', 'full'];

window.NwayView = {
    _panel: null,
    _functionPanel: null,
    _set: { md5s: [], batch: '', collection: '', pool: '', cluster_uuid: '', axis: '' },
    _state: {},
    _collections: null,

    destroy() {
        if (!this._swapping) this.setFull(false);
        if (this._panel) this._panel.destroy();
        this._panel = null;
        if (this._functionPanel) this._functionPanel.destroy();
        this._functionPanel = null;
        if (this._lin) this._lin.destroy();
        this._lin = null;
        if (this._renamedFn) document.removeEventListener('function-renamed', this._renamedFn);
        this._renamedFn = null;
    },

    async init(params, containerId) {
        this._container = document.getElementById(containerId);
        this._containerId = containerId;
        if (!this._container) return;
        if (window.location.pathname.endsWith('/nway/lineage')) { this._lin = window.NwayLineageView; return this._lin.init(params, containerId); }
        if (window.location.pathname.endsWith('/nway/graph')) return this._initFunction();
        if (window.location.pathname.endsWith('/nway/function')) return this._initFunction();
        const q = new URLSearchParams(window.location.search);
        this._set = {
            md5s: (q.get('md5s') || '').split(',').map(t => t.trim()).filter(Boolean),
            batch: q.get('batch_uuid') || '',
            collection: q.get('collection') || '',
            pool: q.get('pool') || '',
            cluster_uuid: q.get('cluster_uuid') || '',
            axis: q.get('axis') || '',
        };
        this._state = {};
        for (const k of ['tab', 'scope', 'k', 'min_edge', 'mode', 'q', 'tags', 'sort_col', 'sort_dir', 'offset', 'column', 'focus', 'focus_rule', 'side', 'columns', 'child_presence', 'group', 'group_axis', 'group_axis_b', 'group_merge', 'group_min_link', 'group_sort', 'group_lane_min', 'group_split_min', 'group_lane_fit', 'group_prefix_min', 'group_tag_depth', 'col_open', 'col_by', 'col_by_multi', 'col_set', 'col_presence', 'cmp', 'col_pick', 'col_rest', 'family', 'ignore', 'view', 'cover_min', 'leak_max', 'feat_min', 'feat_max', 'support_min', 'twin_depth', 'twin_link', 'track', 'order', 'root', 'lane_graph', 'track_only', 'tfocus']) {
            if (q.has(k)) this._state[k] = q.get(k);
        }
        this._collections = null;
        this._render();
    },

    // Graph and comparison tabs share the focused family and URL state.
    async _initFunction() {
        const q = new URLSearchParams(window.location.search);
        const CTL = ['mode', 'min_edge', 'columns', 'child_presence', 'twin_depth', 'twin_link', 'focus', 'focus_rule', 'col_by', 'col_by_multi', 'col_set', 'col_presence', 'col_pick', 'col_rest', 'col_open'];
        const source = {}, doc = {}, fx = {}, cg = {};
        for (const [k, v] of q) {
            if (k.startsWith('fx_')) fx[k.slice(3)] = v;
            else if (k.startsWith('cg_')) cg[k.slice(3)] = v;
            else if (CTL.includes(k)) doc[k] = v;
            else source[k] = v;
        }
        let cells = {};
        try { cells = JSON.parse(cg.cells || '{}'); } catch (e) { /* fall back to function ids */ }
        try { cg.pieces = cg.pieces ? JSON.parse(cg.pieces) : undefined; } catch (e) { cg.pieces = undefined; }
        const urlCells = Object.keys(cells).length > 0;
        const tok = this._fnTok = (this._fnTok || 0) + 1;
        this.destroy();
        this._meta = null;
        this._ref = this._ref0 = fx.ref || '';
        this._sample = Number(fx.sample) || 0;
        this._setId = fx.set || '';
        this._urlFids = (fx.fids || '').split(',').filter(Boolean);
        this._fnScope = source.scope === 'functions';
        if (window.location.pathname.endsWith('/nway/function') && (this._ref || this._setId || this._urlFids.length)) {
            this._container.innerHTML = '<div class="nway-state"><i class="fa-solid fa-spinner fa-spin"></i> Loading function set...</div>';
            const meta = await this._fetchMeta();
            if (tok !== this._fnTok) return;
            if (meta.error) {
                this._container.innerHTML = '<div class="nway-state"></div>';
                this._container.firstChild.textContent = meta.error;
                return;
            }
            this._meta = meta;
            fx.fids = meta.fids.join(',');
        }
        this._familyFids = (this._fnScope || (this._meta && !urlCells))
            ? [...new Set((fx.fids || '').split(',').filter(Boolean))]
            : Object.values(cells).filter(v => typeof v === 'string');
        if (!urlCells) {
            for (const fid of this._familyFids) {
                const i = fid.indexOf(':func:');
                if (i >= 0) cells[`${fid.slice(0, i)}:${fid.slice(i + 6).split(':')[0]}`] = fid;
            }
        }
        this._cellFids = Object.values(cells);
        this._fids0 = this._cellFids.join(',');
        if (!this._familyFids.length) {
            this._container.innerHTML = '<div class="nway-state">This link has no function to graph.</div>';
            return;
        }
        this._familyName = this._meta ? this._meta.name : cg.name || '';
        this._familySource = source;
        this._tabExplicit = !!fx.tab;
        this._familyDoc = doc;
        this._familyState = { tab: (fx.tab === 'code' && fx.cv === 'full' ? 'full' : fx.tab === 'simple' ? 'unified' : fx.tab) || (this._familyFids.length >= 2 ? 'full' : 'graph'), cv: fx.cv || 'blocks', bm: ['hybrid', 'cfg', 'text'].includes(fx.bm) ? fx.bm : 'hybrid', only: fx.only === '1', single: fx.single === '1', cols: Math.min(5, Math.max(2, Number(fx.cols) || 5)) };
        if (!['graph', 'simple', 'facets', 'code', 'full', 'unified', 'pair'].includes(this._familyState.tab)) this._familyState.tab = 'graph';
        if (fx.fn !== undefined && fx.fn !== '') this._familyState.fn = Number(fx.fn);
        this._container.innerHTML = `<div class="nway-view nway-function-view">
            ${this._meta ? '<div id="nway-hero" class="nway-hero"></div>' : '<div class="nway-head"><h2 id="nway-family-name"></h2></div>'}
            <div class="xp-bar"><div id="nway-family-tabs" class="bsim-tabbar" role="tablist" style="margin:0">
                ${[['code', 'Code'], ['pair', 'Pair diff'], ['facets', 'Facets'], ['graph', 'Call graph']].map(([k, label]) => `<button class="bsim-tab" role="tab" data-family-tab="${k}">${label}</button>`).join('')}
            </div></div>
            <div id="nway-graph-host" class="nway-cgp" style="height:calc(100vh - 240px);min-height:400px;"></div>
            <div id="nway-fn-host" hidden></div>
        </div>`;
        const bar = this._container.querySelector('.xp-bar');
        new ResizeObserver(() => bar.parentElement.style.setProperty('--xp-bar-h', bar.getBoundingClientRect().height + 'px')).observe(bar);
        this._container.querySelector('#nway-family-tabs').onclick = e => {
            const t = e.target.closest('[data-family-tab]');
            if (!t || t.disabled) return;
            const data = this._functionPanel && this._functionPanel.data;
            if (t.dataset.familyTab === 'code' && data && !data.consensus) {
                showToast(`Code blocks are unavailable for ${data.functions.length} functions. Compare at most ${data.limits.code} functions to view them.`, 'warning');
                return;
            }
            // The Code tab has three views (code, unified, full); it reopens the one last used.
            this._familyState.tab = t.dataset.familyTab === 'code' ? (CODE_VIEWS.includes(this._familyState.tab) ? this._familyState.tab : this._codeView || 'full') : t.dataset.familyTab;
            if (CODE_VIEWS.includes(this._familyState.tab)) this._codeView = this._familyState.tab;
            this._writeFamilyState();
            this._showFamilyTab();
            // A new tab starts at its top, not wherever the last one was scrolled to.
            const host = this._container.querySelector(this._familyState.tab === 'graph' ? '#nway-graph-host' : '#nway-fn-host');
            if (host && host.getBoundingClientRect().top < bar.getBoundingClientRect().bottom) host.scrollIntoView({ block: 'start' });
        };
        let graphReady = false;
        this._renamedFn = e => this._onRenamed(e);
        document.addEventListener('function-renamed', this._renamedFn);
        this._renderHero();
        // A free function set has no file diff of its own: graph it over the diff of its parent files.
        const files = [...new Set(this._familyFids.map(f => { const i = f.indexOf(':func:'); return `${f.slice(0, i)}:${f.slice(i + 6).split(':')[0]}`; }))];
        const graphSource = this._fnScope ? { md5s: files.join(','), ...(this._meta && this._meta.links.nway.pool ? { pool: this._meta.links.nway.pool } : {}), ...(files.length < 2 ? { solo: '1' } : {}) } : source;
        this._graphSource = graphSource;
        if (this._fnScope) this._parentN = files.length;
        this._panel = new NwayPanel(document.getElementById('nway-graph-host'), {
            source: graphSource, state: doc, cg: { ...cg, name: this._familyName, cells },
            onCg: url => {
                const graph = new URLSearchParams(url.split('?')[1]);
                const fids = Object.values(JSON.parse(graph.get('cg_cells'))).filter(v => typeof v === 'string');
                if (fids.join(',') !== this._cellFids.join(',')) {
                    this._familyFids = this._cellFids = fids;
                    // A card is a row of the parent diff: stay an N-way row. Back on the starting set, restore its ref.
                    const row = graph.get('cg_row');
                    this._ref = row !== null ? `nway:${files.length}:${row}` : fids.join(',') === this._fids0 ? this._ref0 : '';
                    this._urlFids = fids;
                    this._setId = '';
                    if (this._meta) this._fetchMeta().then(m => { if (!m.error) { this._meta = m; this._familyName = m.name; this._renderHero(); this._crumbs(); } });
                    this._familyState.fn = null;
                    if (this._functionPanel) this._functionPanel.destroy();
                    this._functionPanel = null;
                    document.getElementById('nway-fn-host').innerHTML = '';
                }
                if (!this._meta) this._familyName = graph.get('cg_name') || '';
                const next = new URLSearchParams(window.location.search);
                for (const k of [...next.keys()]) if (k.startsWith('cg_')) next.delete(k);
                for (const [k, v] of graph) if (k.startsWith('cg_')) next.set(k, v);
                this._writeFamilyState(next, graphReady);
                graphReady = true;
                this._syncFamilyTabs();
            },
        });
        this._showFamilyTab();
        this._panel.load();
    },

    _writeFamilyState(next = new URLSearchParams(window.location.search), push = false) {
        const st = this._familyState;
        // A stored cluster names its own members; any other set is written as the list it was opened with.
        next.delete('fx_name');
        const own = /^(cluster|pool):/.test(this._ref);
        const urlFids = this._meta ? this._urlFids : this._familyFids;
        if (this._ref) next.set('fx_ref', this._ref); else next.delete('fx_ref');
        if (this._sample) next.set('fx_sample', this._sample); else next.delete('fx_sample');
        next.delete('fx_fids');
        next.delete('fx_set');
        if (own) { /* the ref is the set */ }
        else if (urlFids.length > 20) {
            if (this._setId) next.set('fx_set', this._setId);
            else { next.set('fx_fids', urlFids.join(',')); this._ensureSet(urlFids); }
        } else next.set('fx_fids', urlFids.join(','));
        next.set('fx_tab', st.tab);
        next.set('fx_cv', st.cv);
        if (st.bm && st.bm !== 'hybrid') next.set('fx_bm', st.bm); else next.delete('fx_bm');
        next.set('fx_only', st.only ? '1' : '0');
        if (st.single) next.set('fx_single', '1'); else next.delete('fx_single');
        if (st.cols < 5) next.set('fx_cols', st.cols); else next.delete('fx_cols');
        if (st.fn !== null && st.fn !== undefined) next.set('fx_fn', st.fn); else next.delete('fx_fn');
        const url = `/diff/nway/function?${next.toString()}`;
        if (url === window.location.pathname + window.location.search) return;
        history[push ? 'pushState' : 'replaceState'](null, '', url);
        this._crumbs();
    },

    _crumbs() {
        if (window.Breadcrumbs && window.getRoutingState) {
            const r = window.getRoutingState();
            window.Breadcrumbs.render(window.Breadcrumbs.generate({ viewKey: r.viewKey, collection: r.collection, pool: r.pool, params: r.params }, null));
        }
    },

    _heroLinks(m) {
        const L = m.links, nw = L.nway, out = [];
        const pool = nw.pool ? `&pool=${encodeURIComponent(nw.pool)}` : '';
        if (nw.files >= 2) {
            // A row link also searches the diff for its name, so the row is the first thing in view.
            const focus = L.kind === 'nway' && m.name_source !== 'fallback' ? `&tab=all&q=${encodeURIComponent(m.name)}` : '';
            const warn = m.sample.shown < m.sample.total ? ' (sample)' : '';
            // Files of the diff this view came from: a row ref's count, else what the graph spans (a merged focus has no row).
            const nwayK = r => (/^nway:/.test(r || '') ? Number(r.split(':')[1]) : 0);
            const total = nwayK(this._ref) || nwayK(this._ref0) || this._parentN || 0;
            // A set from a cluster has no file source of its own: the files its graph spans are the parent.
            const { solo, ...src } = this._graphSource || this._familySource || {};
            // From a row of a bigger diff: the whole diff is the parent, these files are a narrower one.
            if (total > nw.files && (src.md5s || src.batch_uuid || src.cluster_uuid)) {
                const qs = new URLSearchParams({ ...src, ...this._familyDoc });
                out.push({ primary: true, icon: 'fa-solid fa-table-columns', href: `/diff/nway?${qs}${focus}`, text: `Open parent N-way diff (${total} files)`, title: 'Parent N-way diff' });
                out.push({ icon: 'fa-solid fa-table-columns', href: `/diff/nway?md5s=${encodeURIComponent(nw.md5s.join(','))}${pool}${focus}`, text: `Only these ${nw.files} files`, title: 'N-way diff of the files holding this row' });
            } else out.push({ primary: true, icon: 'fa-solid fa-table-columns', href: `/diff/nway?md5s=${encodeURIComponent(nw.md5s.join(','))}${pool}${focus}`, text: `Open parent N-way diff (${nw.files} files)${warn}`, title: 'N-way diff' });
        } else if (nw.md5s.length) {
            const i = nw.md5s[0].lastIndexOf(':');
            const coll = nw.md5s[0].slice(0, i), md5 = nw.md5s[0].slice(i + 1);
            out.push({ primary: true, icon: 'fa-solid fa-file', href: `${nw.pool ? `/pools/${encodeURIComponent(nw.pool)}` : ''}/collections/${encodeURIComponent(coll)}/files/${encodeURIComponent(md5)}`, text: 'Open file', title: md5 });
        }
        const c = L.cluster;
        if (c && c.cluster_uuid) {
            const href = c.pool ? `/pools/${encodeURIComponent(c.pool)}/functions/clusters/${encodeURIComponent(c.cluster_uuid)}` : window.Nav.buildUIUrl(c.collection, ['functions', 'clusters', c.cluster_uuid]);
            out.push({ icon: 'fa-solid fa-bullseye', href, text: `Open cluster ${c.cluster_uuid.slice(0, 8)}`, title: 'Cluster' });
        }
        return out;
    },

    // The hero: what this set is, in the server's words. Every server string goes through escapeHtml.
    _renderHero() {
        const el = document.getElementById('nway-hero');
        const m = this._meta;
        if (!el || !m) return;
        const c = m.counts, coh = m.cohesion, p = m.prototype, kind = m.links.kind;
        const badge = kind === 'nway' ? 'N-way cluster' : kind === 'cluster' || kind === 'pool' ? 'Function cluster' : 'Function set';
        const row = (m.ref || '').split(':')[2];
        const where = kind === 'nway' ? `row ${Number(row) + 1 || ''} of a ${c.files}-file diff` : kind === 'set' ? (c.files === 1 ? `${c.functions} functions, all in one file` : 'your selection, not an N-way cluster') : `stored in ${(m.links.cluster && (m.links.cluster.pool ? `pool ${m.links.cluster.pool}` : m.links.cluster.collection)) || 'a collection'}`;
        const from = { analyst: 'name set by an analyst', majority: 'name from majority of members', tag: 'name from a tag', fallback: 'name of the heaviest function' }[m.name_source] || '';
        const types = {};
        for (const v of p.variants) types[v.return_type] = (types[v.return_type] || 0) + v.count;
        const typeText = Object.entries(types).map(([t, n]) => `${t} ${n}`).join(' · ');
        const ty = t => `<span style="color:var(--token-address)">${escapeHtml(t)}</span>`;
        const proto = `${ty(p.return_type)} ${escapeHtml(m.name)}(${p.parameters.map(ty).join(', ')})`;
        const plural = (n, w) => `${Number(n)} ${w}${n === 1 ? '' : 's'}`;
        const parts = [plural(c.functions, 'function'), plural(c.files, 'file'), plural(c.collections, 'collection'), c.arch.join(' · ')].filter(Boolean);
        if (c.clusters > 1) parts.push(plural(c.clusters, 'cluster'));
        let cohHtml = '';
        if (coh && coh.error) cohHtml = `<span>cohesion unavailable</span>`;
        else if (coh) {
            const gap = coh.total_pairs - coh.scored_pairs;
            const color = coh.median >= 0.7 ? 'var(--success)' : coh.median >= 0.4 ? 'var(--token-warning)' : 'var(--token-instruction)';
            const pc = v => (v * 100).toFixed(0);
            const tip = escapeAttr(`${Number(coh.scored_pairs)} of ${Number(coh.total_pairs)} pairs scored; ${gap} unscored count as 0`);
            cohHtml = `<span style="display:inline-flex;align-items:center;gap:8px" title="${tip}">cohesion<span class="nway-hbar"><i style="left:${pc(coh.min)}%;right:${pc(1 - coh.max)}%;background:${color}"></i><u style="left:${pc(coh.median)}%"></u></span>min ${coh.min.toFixed(2)} · <b style="color:${color}">median ${coh.median.toFixed(2)}</b> · max ${coh.max.toFixed(2)}</span>`;
        }
        // Pills only for what is off; a healthy set shows none.
        const warns = [];
        if (coh && !coh.error && coh.median < 0.4) warns.push('weak: probably not one function');
        if (c.functions > 1 && p.return_agree !== c.functions) warns.push(`return type ${typeText}`);
        if (m.sample.shown < m.sample.total) warns.push(`showing ${Number(m.sample.shown)} of ${Number(m.sample.total)}`);
        const btn = (icon, label, tooltip, attr) => UI.Button.render({ className: 'ui-button sm', icon, label, tooltip, attr });
        const links = this._heroLinks(m).map((l, i) => btn(l.icon, l.text, l.title, { 'data-hero-link': i })).join('')
            + (m.sample.shown < m.sample.total ? btn('fa-solid fa-sliders', 'Change sample', 'How many functions the comparison tabs take', { 'data-hero-sample': '' }) : '');
        el.innerHTML = `<div class="nway-hero-top">
                <span class="nway-hkind ${kind === 'set' ? 'set' : ''}" title="${escapeAttr(`${where}; ${from}`)}">${badge}</span>
                <h2 class="nway-hero-name">${escapeHtml(m.name)} <button class="nway-rename" data-rename-fids="${escapeAttr(m.fids.join(','))}" data-rename-name="${escapeAttr(m.name)}" title="Rename this function set"><i class="fa-solid fa-pen"></i></button></h2>
                <span class="nway-hero-actions">${links}</span>
            </div>
            <div class="nway-hero-proto">${proto}${p.variants.length > 1 ? ` <span class="nway-hvar">· ${p.variants.length} variants</span>` : ''}</div>
            <div class="nway-hero-meta dim">${[...parts.map(escapeHtml), cohHtml].join(' · ')}${warns.map(w => `<span class="nway-hpill warn">${escapeHtml(w)}</span>`).join('')}</div>`;
        const hrefs = this._heroLinks(m);
        el.onclick = e => {
            const a = e.target.closest('[data-hero-link]');
            if (a) {
                e.preventDefault();
                const l = hrefs[Number(a.dataset.heroLink)];
                return window.Nav.openPath(l.href, e, { title: l.title });
            }
            if (e.target.closest('[data-hero-sample]')) this._sampleDialog(m);
        };
    },

    // How many functions the comparison tabs take: a small form in a modal dialog.
    _sampleDialog(m) {
        let dlg = document.getElementById('nway-sample-dlg');
        if (!dlg) {
            dlg = document.createElement('dialog');
            dlg.id = 'nway-sample-dlg';
            dlg.className = 'ui-dialog';
            this._container.appendChild(dlg);
        }
        const cap = Number(m.sample.cap);
        dlg.innerHTML = `<form method="dialog"><div class="ui-dialog-head"><b>Change sample</b></div>
            <label class="ui-field"><span class="lbl">Functions to compare (2 to ${cap})</span><input type="number" min="2" max="${cap}" value="${Number(m.sample.shown)}" required></label>
            <div class="ui-row"><span class="end"><button class="ui-button" value="cancel" formnovalidate>Cancel</button> <button class="ui-button primary" value="ok">Apply</button></span></div></form>`;
        dlg.onclose = () => {
            const n = Number(dlg.querySelector('input').value);
            if (dlg.returnValue !== 'ok' || !(n >= 2)) return;
            this._sample = Math.min(n, cap);
            this._writeFamilyState();
            this._initFunction();
        };
        dlg.returnValue = '';
        dlg.showModal();
    },

    // A rename from the hero: a stored cluster takes the new name too.
    async _onRenamed(e) {
        if (!this._meta) return;
        const name = ((e.detail || {}).renames || [])[0]?.name;
        const c = this._meta.links.cluster;
        if (name && c && /^(cluster|pool):/.test(this._ref)) {
            await fetch('/api/cluster/meta', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ collection: c.collection, pool: c.pool || undefined, cluster_id: c.cluster_id, cluster_name: name }) }).catch(() => {});
        }
        const m = await this._fetchMeta();
        if (m.error) return;
        this._meta = m;
        this._familyName = m.name;
        this._renderHero();
        this._crumbs();
    },

    // A long list rides the URL as a short Redis id (one day), never as thousands of characters.
    async _ensureSet(fids) {
        if (this._setting) return;
        this._setting = true;
        try {
            const res = await fetch('/api/nway/function/set', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ fids }) });
            const body = await res.json().catch(() => ({}));
            if (res.ok && body.id) { this._setId = body.id; this._writeFamilyState(); }
        } catch (e) { /* the long fx_fids URL keeps working */ }
        this._setting = false;
    },

    async _fetchMeta() {
        const mq = new URLSearchParams();
        if (this._ref) mq.set('ref', this._ref);
        if (this._setId) mq.set('set', this._setId);
        else if (!/^(cluster|pool):/.test(this._ref)) mq.set('fids', this._urlFids.join(','));
        if (this._sample) mq.set('sample', this._sample);
        try {
            const res = await fetch(`/api/nway/function/meta?${mq.toString()}`);
            const body = await res.json().catch(() => ({}));
            if (!res.ok) return { error: body.error === 'set_expired' ? 'This function set has expired. Open it again from its table.' : (body.message || body.error || `HTTP ${res.status}`) };
            return body;
        } catch (e) {
            return { error: String(e) };
        }
    },

    _syncFamilyTabs() {
        const title = document.getElementById('nway-family-name');
        if (title) title.textContent = this._familyName || 'Function family';
        const data = this._functionPanel && this._functionPanel.data;
        this._container.querySelectorAll('[data-family-tab]').forEach(t => {
            const tab = t.dataset.familyTab;
            const on = tab === 'code' ? CODE_VIEWS.includes(this._familyState.tab) : tab === this._familyState.tab;
            t.classList.toggle('active', on);
            t.setAttribute('aria-selected', String(on));
            t.disabled = tab !== 'graph' && this._familyFids.length < 2;
            t.title = this._familyFids.length < 2 && tab !== 'graph' ? 'Comparison needs functions in at least two files' : tab === 'code' && data && !data.consensus && !data.blocks_error ? `Code blocks need at most ${data.limits.code} functions` : '';
        });
    },

    _showFamilyTab() {
        const graph = this._familyState.tab === 'graph';
        const host = document.getElementById('nway-fn-host');
        document.getElementById('nway-graph-host').hidden = !graph;
        host.hidden = graph;
        if (graph) {
            if (this._panel && this._panel._cg) this._panel._cgDraw();
        } else if (this._familyFids.length < 2) {
            host.innerHTML = '<div class="nway-state">Comparison needs functions in at least two files. Use Call graph to explore this function.</div>';
        } else if (!this._functionPanel) {
            this._functionPanel = new NwayFunction(host, {
                source: this._familySource, doc: this._familyDoc, fids: this._familyFids,
                name: this._familyName, state: this._familyState, embedded: true,
                onState: st => { this._familyState = st; this._writeFamilyState(); this._syncFamilyTabs(); },
                onLoad: () => {
                    if (this._tabExplicit && CODE_VIEWS.includes(this._familyState.tab) && !this._functionPanel.data.consensus && !this._functionPanel.data.blocks_error) {
                        const data = this._functionPanel.data;
                        showToast(`Code blocks are unavailable for ${data.functions.length} functions. Compare at most ${data.limits.code} functions to view them.`, 'warning');
                    }
                    if (this._familyState.tab !== 'graph') this._familyState.tab = this._functionPanel.s.tab;
                    this._writeFamilyState();
                    this._syncFamilyTabs();
                },
            });
            this._functionPanel.load();
        } else {
            this._functionPanel.s.tab = this._familyState.tab;
            if (this._functionPanel.data) this._functionPanel.render();
        }
        this._syncFamilyTabs();
    },

    _source() {
        const s = this._set;
        const source = {};
        if (s.md5s.length) source.md5s = s.md5s.join(',');
        if (s.batch) source.batch_uuid = s.batch;
        if (s.collection) source.collection = s.collection;
        if (s.pool) source.pool = s.pool;
        if (s.cluster_uuid) source.cluster_uuid = s.cluster_uuid;
        if (s.axis) source.axis = s.axis;
        return source;
    },

    _writeUrl(extra) {
        const next = new URLSearchParams(this._source());
        // Only what differs from the panel default; an emptied default (group off) is kept as `key=`.
        const def = window.NwayPanel ? NwayPanel.DEFAULTS : {};
        for (const [k, v] of Object.entries(extra || {})) if (v !== null && v !== undefined && String(v) !== String(def[k] ?? '')) next.set(k, v);
        // Control changes push a history entry so Back undoes them. Paging, the resolved col_set id
        // and changes within 800 ms of the last push (typing, sliders) replace it instead.
        const url = `${window.location.pathname}?${next.toString()}`;
        if (url === window.location.pathname + window.location.search) return;
        const strip = u => { const p = new URLSearchParams(u.split('?')[1] || ''); p.delete('offset'); p.delete('col_set'); return p.toString(); };
        const now = Date.now();
        const quiet = strip(url) === strip(window.location.pathname + window.location.search) || now - (this._lastPush || 0) < 800;
        if (quiet) history.replaceState(null, '', url);
        else { history.pushState(null, '', url); this._lastPush = now; }
    },

    _hasSet() {
        return this._set.cluster_uuid || this._set.batch || this._set.md5s.length >= 2 || this._state.col_set || this._state.cmp;
    },

    _render() {
        this.destroy();
        this._container.innerHTML = `
            <div class="nway-view nway-fill">
                <div id="nway-file-hero" class="ui-page-head one-row nway-phead" hidden></div>
                <div id="nway-edit-home"></div>
                <div id="nway-panel"></div>
                <dialog id="nway-edit-dlg" class="ui-dialog nway-edit-dlg" aria-label="Edit set"><form method="dialog">
                    <div class="ui-dialog-head"><b>Edit set</b><span class="end"><button class="ui-button sm icon ghost" value="close" title="Close" aria-label="Close"><i class="fa-solid fa-xmark"></i></button></span></div>
                    <div id="nway-edit-slot"></div>
                </form></dialog>
            </div>`;
        // The set editor: inline while there is no table, in the Edit set dialog once there is one.
        const edit = this._editEl = document.createElement('div');
        edit.id = 'nway-edit';
        edit.className = 'nway-edit';
        edit.innerHTML = '<div id="nway-set"></div>';
        this._placeEdit();
        this._renderSet();
        this._mount();
    },

    _placeEdit() {
        const edit = this._editEl;
        if (!edit) return;
        const inline = !this._hasSet();
        const home = document.getElementById(inline ? 'nway-edit-home' : 'nway-edit-slot');
        if (home && edit.parentElement !== home) home.appendChild(edit);
        edit.classList.toggle('ui-panel', inline);
        const dlg = document.getElementById('nway-edit-dlg');
        if (inline && dlg && dlg.open) dlg.close();
    },

    _mount() {
        const host = document.getElementById('nway-panel');
        if (!host) return;
        this._placeEdit();
        if (!this._hasSet()) {
            host.innerHTML = '<div class="ui-empty">Add two or more files (or a batch) above, or pick rows in a file table and use "Add to compare set".</div>';
            return;
        }
        this._panel = new NwayPanel(host, {
            source: this._source(),
            state: this._state,
            onState: s => {
                this._state = { ...s };
                this._writeUrl(s);
            },
            onSource: ids => { this._set.md5s = ids.split(','); this._set.batch = ''; this._set.cluster_uuid = ''; this._renderSet(); },
            onData: d => this._renderFileHero(d),
            // the ... menu sits at the right of the page head
            onSlot: (slot, actions) => {
                const home = document.querySelector('[data-hero-actions]');
                if (home && actions) home.replaceChildren(actions);
            },
            menuLinks: () => this._menuLinks(),
        });
        this._panel.load();
    },

    // Where the set came from, for the ... menu (the breadcrumb already leads back to a cluster).
    _menuLinks() {
        const s = this._set;
        if (!s.batch) return [];
        const coll = s.collection || (s.md5s[0] ? this._split(s.md5s[0]).coll : '');
        return [['Batch files', `${window.Nav.buildUIUrl(coll, ['files'])}?batch_uuid=${encodeURIComponent(s.batch)}`, 'fa-solid fa-boxes-stacked']];
    },

    // The page head of a file set (table and lineage pages): icon, name, size, shared-code meter, cohesion, warnings, then
    // the Table | Lineage switch, Edit set (table page) and the ... menu slot. Every server string goes through escapeHtml.
    fileHead(d, s, page) {
        const files = d.file_columns || d.columns.filter(c => !c.kind);
        const st = d.pair_stats, cnt = d.counts || {};
        const plural = (n, w) => `${Number(n).toLocaleString()} ${w}${n === 1 ? '' : 's'}`;
        const sc = d.shared_cluster;
        const name = s.cluster_uuid ? (sc && sc.cluster_uuid === s.cluster_uuid && sc.cluster_name ? sc.cluster_name : `Cluster ${UI.shortId(s.cluster_uuid)}`)
            : s.batch ? `Batch ${UI.shortId(s.batch)}` : plural(files.length, 'file');
        const full = s.cluster_uuid ? `Binary cluster ${s.cluster_uuid}` : s.batch ? `Batch ${s.batch}` : 'Your file selection';
        const colls = [...new Set(files.map(f => f.collection).filter(Boolean))];
        const archs = [...new Set(files.map(f => (f.language_id || '').split(':')[0]).filter(Boolean))];
        const funcs = files.reduce((n, f) => n + (Number(f.functions) || 0), 0);
        const tot = t => (cnt[t] ? cnt[t].code + cnt[t].library : 0);
        const core = tot('core'), part = tot('partial'), uniq = tot('unique'), all = core + part + uniq;
        const seg = (n, c) => `<i style="--c:${c};width:${((n / all) * 100).toFixed(1)}%"></i>`;
        const meter = all ? `<span class="ui-meter nway-meter" title="${escapeAttr(`Shared code: core ${core} · partial ${part} · unique ${uniq}`)}">${seg(core, 'var(--ok)')}${seg(part, 'var(--accent)')}${seg(uniq, 'var(--token-address)')}</span>` : '';
        let coh = '';
        if (st) {
            const cls = st.median >= 0.7 ? 'ok' : st.median >= 0.4 ? 'run' : 'fail';
            coh = `<span class="ui-chip ${cls}" title="${escapeAttr(`File-pair cohesion: min ${st.min.toFixed(2)} · median ${st.median.toFixed(2)} · max ${st.max.toFixed(2)}; ${st.scored} of ${st.total} pairs scored`)}">cohesion ${st.median.toFixed(2)}</span>`;
        }
        const warns = [];
        if (st && st.median < 0.4) warns.push(['weak', 'Weak cohesion: the files may be unrelated']);
        if (st && st.scored < st.total) warns.push([`${st.total - st.scored} unscored`, `${st.total - st.scored} file pairs have no score`]);
        const meta = [plural(files.length, 'file'), plural(funcs, 'function')].join(' · ');
        const metaTip = [full, plural(colls.length, 'collection'), colls.join(', '), archs.join(' · ')].filter(Boolean).join(' · ');
        const fsBtn = `<button type="button" class="ui-button icon" data-nway-full aria-pressed="${this.isFull()}" title="${this.isFull() ? 'Small screen' : 'Full screen'}"><i class="fa-solid fa-expand"></i><i class="fa-solid fa-compress"></i></button>`;
        const sw = `<span class="ui-seg" role="group" aria-label="View"><button type="button" data-nway-page="table" aria-pressed="${page === 'table'}" title="The N-way table"><i class="fa-solid fa-table"></i> Table</button><button type="button" data-nway-page="lineage" aria-pressed="${page === 'lineage'}" title="The lineage of these files: who inherited what from whom"><i class="fa-solid fa-sitemap"></i> Lineage</button></span>`;
        const edit = page === 'table' && !s.cluster_uuid ? `<button type="button" class="ui-button" data-nway-edit title="${escapeAttr(`${s.md5s.length} files${s.batch ? ' + 1 batch' : ''}`)}"><i class="fa-solid fa-pen"></i> Edit set</button>` : '';
        return `<span class="ui-ico"><i class="fa-solid fa-table-columns"></i></span><h2 title="${escapeAttr(full)}">${escapeHtml(name)}</h2>
            <span class="ui-muted" title="${escapeAttr(metaTip)}">${escapeHtml(meta)}</span>${meter}${coh}${warns.map(([t, tip]) => `<span class="ui-chip run" title="${escapeAttr(tip)}">${escapeHtml(t)}</span>`).join('')}
            <span class="end">${sw}${edit}${fsBtn}<span data-hero-actions></span></span>`;
    },

    _renderFileHero(d) {
        const el = document.getElementById('nway-file-hero');
        if (!el || !d) return;
        // the panel's ... menu is parked here: keep it across head redraws
        const actions = el.querySelector('[data-hero-actions] > *');
        el.hidden = false;
        el.innerHTML = this.fileHead(d, this._set, 'table');
        if (actions) el.querySelector('[data-hero-actions]').appendChild(actions);
        el.onclick = e => {
            if (e.target.closest('[data-nway-edit]')) return this._openEdit();
            const pg = e.target.closest('[data-nway-page]');
            if (pg && pg.dataset.nwayPage === 'lineage' && this._panel) this.go('lineage', e);
        };
    },

    // Table | Lineage in the same container: no route reload, the app bars stay, the big answers come from NwayPanel.cached.
    async go(page, e) {
        const url = page === 'lineage' ? this._panel && this._panel.lineageUrl() : this._lin && this._lin.tableHref && this._lin.tableHref();
        if (!url) return;
        if (e && (e.ctrlKey || e.metaKey || e.shiftKey || e.button === 1)) return window.Nav.openPath(url, e, { title: page === 'lineage' ? 'Lineage' : 'N-way', type: 'bin_sim' });
        const host = this._container, id = this._containerId;
        this._swapping = true;
        host.style.transition = 'opacity .12s';
        host.style.opacity = '0.35';
        try {
            history.pushState(null, '', url);
            this.destroy();
            host.innerHTML = '';
            await this.init({}, id);
            if (window.Breadcrumbs && window.getRoutingState) window.Breadcrumbs.render(window.Breadcrumbs.generate(window.getRoutingState(), null));
        } finally {
            this._swapping = false;
            host.style.opacity = '';
        }
        window.dispatchEvent(new Event('resize'));
    },

    // Full screen: the browser's full screen when it allows it, and the app's top bar and tabs hidden either way.
    isFull() { return document.body.classList.contains('nway-full'); },
    setFull(on) {
        on = !!on;
        if (on === this.isFull()) return;
        document.body.classList.toggle('nway-full', on);
        document.querySelectorAll('[data-nway-full]').forEach(b => { b.setAttribute('aria-pressed', String(on)); b.title = on ? 'Small screen' : 'Full screen'; });
        try {
            if (on && !document.fullscreenElement) document.documentElement.requestFullscreen().catch(() => { });
            else if (!on && document.fullscreenElement) document.exitFullscreen().catch(() => { });
        } catch (e) { /* the hidden bars alone are enough */ }
        setTimeout(() => window.dispatchEvent(new Event('resize')), 60);
    },
    toggleFull() { this.setFull(!this.isFull()); },

    _openEdit() {
        const dlg = document.getElementById('nway-edit-dlg');
        this._placeEdit();
        if (dlg && !dlg.open) dlg.showModal();
    },

    // `coll:md5` (or a bare md5) -> its collection and md5.
    _split(token) {
        const i = token.lastIndexOf(':');
        return { coll: i > 0 ? token.slice(0, i) : this._set.collection, md5: token.slice(i + 1) };
    },

    async _loadCollections() {
        if (this._collections) return this._collections;
        try {
            const res = await fetch('/api/collection/search?limit=10000');
            const data = await res.json();
            this._collections = (data.collections || []).map(c => c.name);
        } catch (e) {
            this._collections = [];
        }
        return this._collections;
    },

    async _renderSet() {
        const el = document.getElementById('nway-set');
        if (!el) return;
        const colls = await this._loadCollections();
        const editBtn = document.querySelector('[data-nway-edit]');
        if (editBtn) editBtn.title = `${this._set.md5s.length} files${this._set.batch ? ' + 1 batch' : ''}`;
        const pick = this._set.collection || (window.getRoutingState ? window.getRoutingState().collection : '') || '';
        const opts = sel => colls.map(c => `<option value="${escapeAttr(c)}" ${c === sel ? 'selected' : ''}>${escapeHtml(c)}</option>`).join('');
        const chip = (inner, title, i, kind) => `<span class="ui-chip nway-setchip" title="${escapeAttr(title)}">${inner}<button type="button" class="x" data-rm="${kind}" data-i="${i}" title="Remove" aria-label="Remove">&times;</button></span>`;
        const members = this._set.md5s.map((t, i) => {
            const { coll, md5 } = this._split(t);
            return chip(`${window.EntityRenderer.renderMd5(md5, { collection: coll })}${coll ? `<span>${escapeHtml(coll)}</span>` : ''}`, t, i, 'md5');
        }).join('')
            + (this._set.batch ? chip(`<span>batch ${escapeHtml(this._set.batch.slice(0, 8))}</span>`, this._set.batch, 0, 'batch') : '');
        const basket = window.NwayBasket ? window.NwayBasket.items() : [];
        el.innerHTML = `
            <div class="nway-chips">${members || '<span class="ui-muted">No files yet.</span>'}</div>
            <div class="nway-edit-grid">
                <label class="ui-field"><span class="lbl" title="collection:md5, or a bare md5 with the collection below">Paste md5s</span><textarea id="nway-paste" rows="3"></textarea></label>
                <div class="ui-row">
                    <select id="nway-paste-coll" title="Collection for bare md5s">${opts(pick)}</select>
                    <button type="button" id="nway-add-md5" class="ui-button primary">Add files</button>
                </div>
                <label class="ui-field"><span class="lbl" title="All the files of a batch">Batch UUID</span><input id="nway-batch" type="text" value="${escapeAttr(this._set.batch)}"></label>
                <div class="ui-row">
                    <select id="nway-batch-coll" title="Collection of the batch"><option value="">any collection</option>${opts(this._set.collection)}</select>
                    <button type="button" id="nway-add-batch" class="ui-button">Use batch</button>
                </div>
                ${basket.length ? `<div class="ui-row"><button type="button" id="nway-use-basket" class="ui-button">Add ${basket.length} from compare set</button></div>` : ''}
            </div>
            <div id="nway-set-msg" class="ui-muted"></div>`;

        const msg = t => { el.querySelector('#nway-set-msg').textContent = t; };
        const apply = () => { this._renderSet(); this._writeUrl(this._state); this._mount(); };
        const addTokens = tokens => {
            this._set.md5s = [...new Set([...this._set.md5s, ...tokens])];
            apply();
        };

        el.querySelectorAll('[data-rm]').forEach(btn => btn.addEventListener('click', () => {
            if (btn.dataset.rm === 'batch') this._set.batch = '';
            else this._set.md5s.splice(Number(btn.dataset.i), 1);
            this.destroy();
            apply();
        }));
        el.querySelector('#nway-add-md5').addEventListener('click', () => {
            const coll = el.querySelector('#nway-paste-coll').value;
            const out = [];
            for (const t of el.querySelector('#nway-paste').value.split(/[\s,]+/).filter(Boolean)) {
                if (!/^([^\s:]+:)?[0-9a-f]{32}$/i.test(t)) return msg(`Not an md5 or collection:md5: ${t.slice(0, 60)}`);
                if (!t.includes(':') && !coll) return msg('Pick a collection for bare md5s.');
                out.push(t.includes(':') ? t.toLowerCase() : `${coll}:${t.toLowerCase()}`);
            }
            if (!out.length) return msg('Nothing to add.');
            this.destroy();
            addTokens(out);
        });
        el.querySelector('#nway-add-batch').addEventListener('click', () => {
            const uuid = el.querySelector('#nway-batch').value.trim();
            if (!/^[0-9a-f-]{8,40}$/i.test(uuid)) return msg('Not a batch UUID.');
            this._set.batch = uuid;
            this._set.collection = el.querySelector('#nway-batch-coll').value;
            this.destroy();
            apply();
        });
        const useBasket = el.querySelector('#nway-use-basket');
        if (useBasket) useBasket.addEventListener('click', () => { this.destroy(); addTokens(basket); });
    },
};

// One listener for the full screen button (it lives in the page head of both pages); Esc leaves the browser's
// full screen, Ctrl+K needs the top bar back.
document.addEventListener('click', e => { if (e.target.closest('[data-nway-full]')) window.NwayView.toggleFull(); });
document.addEventListener('fullscreenchange', () => { if (!document.fullscreenElement) window.NwayView.setFull(false); });
document.addEventListener('keydown', e => { if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k') window.NwayView.setFull(false); }, true);
