/**
 * N-way lineage view (full page):
 * /diff/nway/lineage?<same set params as /diff/nway>[&layout=tree|chain|star][&root=<file id>][&lview=tree|tracks|ring|timeline|births][&table=1]
 *
 * Routing, URL state and fetching only; the chart is nway_lineage.js
 * (NwayLineage.mount). The page reads and writes the N-way table's own params
 * (q, scope, tab, group = the lens preset, columns = files | twins, track, column,
 * order=lineage) plus its own layout, root and lview, so both pages hand every
 * filter to each other. A filter or a lens refetches (rows.match and the lens groups change, the tree
 * stays); a track does not. `lview`: the tree, the group tracks (a group
 * list beside it), or split: a compact tree over a real NwayPanel on the same URL
 * state (a row hover outlines its nodes, a node click sets the table's column,
 * tracking in either pane lights the other).
 */
window.NwayLineageView = {
    _inst: null,
    _panel: null,
    _tok: 0,

    destroy() {
        this._tok++;
        clearTimeout(this._typing);
        if (this._panel) this._panel.destroy();
        this._panel = null;
        if (this._inst) this._inst.destroy();
        this._inst = null;
    },

    async init(params, containerId, opts) {
        this.destroy();
        const host = document.getElementById(containerId);
        if (!host) return;
        const tok = this._tok;
        // embedded (the cluster's Functions tab): the cluster page owns the header and the URL; the set and the
        // page's state live in emb.search instead of window.location
        const emb = opts && opts.embedded;
        const locSearch = () => (emb ? emb.search : window.location.search);
        const setSearch = qs => { if (emb) emb.search = `?${qs}`; else history.replaceState(history.state, '', `${window.location.pathname}?${qs}`); };
        const NL = window.NwayLineage;
        NL.ensureCss();
        // the table's defaults: a value equal to one stays out of the URL, as the table does
        const D = { q: '', scope: 'code', tab: 'all', group: 'lane', columns: 'twins', track: '', ...(window.NwayPanel ? window.NwayPanel.DEFAULTS : {}), lview: 'tree', tfield: 'first_seen', rnest: '1', rarc: window.NwayRing ? window.NwayRing.RING.ARC_DEFAULT : 'group', rmin: '0.5', rlist: '', rtier: '', rbundle: '', bgrp: 'month', baxis: 'rank', bsel: '', table: '', bcol: 'lens', tmove: '', tsrc: 'meta' };
        // rnest, rarc, rmin, rlist, rtier, rbundle: the Ring view's settings (lineage-only keys, like lview); tfield: the Timeline's date;
        // bgrp, baxis, bsel, bcol: the Births view's grouping (file | week | month), axis (rank | cal), selected birth and colour (lens | birth)
        // tmove: the Timeline's moved files (`a,b;c,d` = a placed before b's day), in the answer only, never stored
        // tsrc: where the Timeline's first / last seen come from: meta (the file's own) or intel (also the cached ext cards)
        const KEYS = ['q', 'scope', 'tab', 'group', 'columns', 'track', 'lview', 'tfield', 'rnest', 'rarc', 'rmin', 'rlist', 'rtier', 'rbundle', 'bgrp', 'baxis', 'bsel', 'bcol', 'table', 'tmove', 'tsrc'];
        const q = new URLSearchParams(locSearch());
        // `order` is the table's column order and passes through; an old link's order=tree|chain|star is the layout
        const legacy = ['tree', 'chain', 'star'].includes(q.get('order')) ? q.get('order') : '';
        const st = { layout: q.get('layout') || legacy || 'tree', root: q.get('root') || '', column: q.get('column') || '' };
        // the view picked last and the Ring's settings are remembered (a URL param always wins); storage may be unavailable
        const RING_KEYS = ['rnest', 'rarc', 'rmin', 'rlist', 'rtier', 'rbundle'];
        const store = {
            get: k => { try { return localStorage.getItem(k); } catch (e) { return null; } },
            set: (k, v2) => { try { localStorage.setItem(k, v2); } catch (e) { /* ignore */ } },
        };
        // no lview in the URL and no remembered pick: the page chooses once the doc is here (Ring.autoView), and never stores it
        st.auto = !q.has('lview') && !store.get('nway.lview');
        let mem = {};
        try { mem = JSON.parse(store.get('nway.ring') || '{}') || {}; } catch (e) { mem = {}; }
        for (const k of KEYS) st[k] = q.has(k) ? q.get(k) : RING_KEYS.includes(k) && typeof mem[k] === 'string' ? mem[k] : k === 'lview' && store.get('nway.lview') ? store.get('nway.lview') : String(D[k] ?? '');
        // Split used to be a view (tree only): it is the table toggle now, under any view
        if (st.lview === 'split') { st.lview = 'tree'; st.table = '1'; }
        const table0 = st.table, tmove0 = st.tmove;
        // the lens a group string stands for: its preset, else the lens of its first level
        const lensOf = g => {
            const first = (g || '').split(',')[0];
            const l = NL.LENSES.find(x => x[2] === g) || NL.LENSES.find(x => x[2].split(',')[0] === first);
            return l ? l[0] : 'lanes';
        };
        let twinsOk = true, childrenOk = true;
        // Merge files: Cluster needs a cluster to open (the table's rule: the page's cluster_uuid or the shared cluster the panel found)
        const hasCluster = () => !!new URLSearchParams(locSearch()).get('cluster_uuid') || !!(this._panel && this._panel.data && this._panel.data.shared_cluster);
        const cols = () => (st.columns === 'children' && childrenOk && hasCluster() ? 'children' : st.columns === 'twins' && twinsOk ? 'twins' : 'files');
        // what the panel's Merge files menu may offer: only what the server answered for
        const modes = () => ['files', ...(childrenOk ? ['children'] : []), ...(twinsOk ? ['twins'] : [])];
        const timed = () => st.lview === 'timeline' || st.lview === 'births';
        const apiQs = extra => {
            const out = new URLSearchParams(locSearch());
            for (const k of ['order', 'layout', 'lview', 'tfield', 'rhold', 'rnest', 'rfocus', 'rarc', 'rmin', 'rlist', 'rtier', 'rbundle', 'tfocus', 'track_only', 'root', 'file', 'offset', 'track', 'lane_names', 'lane_graph', 'bgrp', 'baxis', 'bsel', 'bcol', 'table', 'tmove', 'tsrc']) out.delete(k);
            for (const k of ['q', 'scope', 'tab', 'group']) if (st[k]) out.set(k, st[k]); else out.delete(k);
            // match, columns and groups must be the table's: the server's own defaults differ (tab=core, no twin tree, no merge)
            for (const k of Object.keys(D)) if ((['k', 'core_min', 'mode', 'twin_depth', 'twin_link', 'child_presence', 'sort_dir'].includes(k) || k.startsWith('group_')) && !out.has(k) && D[k] !== undefined && D[k] !== '') out.set(k, String(D[k]));
            out.set('columns', cols());
            // the Timeline (and Births, over its lanes) is the tree drawn over a time-ordered tree: parents dated before their children
            if (timed()) { out.set('order', 'time'); out.set('tfield', st.tfield); if (st.tmove) out.set('tmove', st.tmove); if (st.tsrc === 'intel') out.set('tsrc', 'intel'); } else out.set('order', st.layout);
            if (st.root && !timed()) out.set('root', st.root);
            for (const [k, v] of Object.entries(extra || {})) out.set(k, v);
            return out;
        };
        const get = async extra => {
            const res = await (window.NwayPanel ? NwayPanel.cached : fetch)(`/api/bin_sim/nway/lineage?${apiQs(extra).toString()}`, { signal: AbortSignal.timeout(180000) });
            const doc = await res.json();
            // a server without Same code lineage answers 400 "needs file columns": fall back to files
            if (res.status === 400 && cols() === 'twins' && /columns/.test(doc.message || doc.error || '')) { twinsOk = false; if (this._panel) { this._panel.fileModes = modes(); this._panel.render(); } return get(extra); }
            // the same for Cluster: an old server, or files that share no stored cluster
            if (res.status === 400 && cols() === 'children') { childrenOk = false; if (this._panel) { this._panel.fileModes = modes(); this._panel.render(); } return get(extra); }
            if (!res.ok) throw new Error(doc.message || doc.error || `HTTP ${res.status}`);
            return doc;
        };

        const mk = (tag, attrs = {}, text) => {
            const e = document.createElement(tag);
            for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
            if (text !== undefined) e.textContent = text;
            return e;
        };
        const layoutSel = mk('select', { 'aria-label': 'Lineage layout' });
        for (const [v, t] of [['tree', 'Tree'], ['chain', 'Chain'], ['star', 'Star']]) {
            const o = mk('option', { value: v }, t);
            o.selected = v === st.layout;
            layoutSel.append(o);
        }
        const rootSel = mk('select', { 'aria-label': 'Lineage root file' });
        const tfieldSel = mk('select', { 'aria-label': 'Timeline date', title: 'The date each file is placed by' });
        for (const [v, t] of [['first_seen', 'First seen'], ['last_seen', 'Last seen'], ['entry_date', 'Uploaded']]) {
            const o = mk('option', { value: v }, t);
            o.selected = v === st.tfield;
            tfieldSel.append(o);
        }
        // the Timeline's date source: the file's own (meta) or also the cached ext cards (intel), and Fetch dates that fills them
        const tsrcSeg = mk('span', { class: 'ui-seg sm', role: 'group', 'aria-label': 'Date source', title: 'Meta: the dates given at upload. Intel: also the MalwareBazaar / MWDB / VT / MISP lookups cached here (oldest first seen, latest last seen)' });
        for (const [v, t] of [['meta', 'Meta'], ['intel', 'Intel']]) tsrcSeg.append(mk('button', { type: 'button', 'data-tsrc': v }, t));
        const paintTsrc = () => tsrcSeg.querySelectorAll('button').forEach(b => b.setAttribute('aria-pressed', String(b.dataset.tsrc === st.tsrc)));
        paintTsrc();
        tsrcSeg.addEventListener('click', e => { const b = e.target.closest('button[data-tsrc]'); if (!b || b.dataset.tsrc === st.tsrc) return; st.tsrc = b.dataset.tsrc; paintTsrc(); writeUrl(); load(); });
        const fetchBtn = mk('button', { type: 'button', class: 'ui-button sm primary', title: 'Look up every file of this set on MalwareBazaar, MWDB, MISP (and VirusTotal if checked). Sends their hashes out' });
        fetchBtn.innerHTML = '<i class="fa-solid fa-cloud-arrow-down"></i> Fetch dates';
        let lastDoc = null;
        fetchBtn.addEventListener('click', async () => {
            if (!lastDoc || !lastDoc.files_by_coll || !window.ExtIntel) return;
            const jobs = await window.ExtIntel.fetchDates(lastDoc.files_by_coll);
            if (!jobs || !jobs.length) return;
            fetchBtn.disabled = true;
            const done = new Set(['completed', 'failed', 'cancelled']);
            for (;;) {
                const js = await Promise.all(jobs.map(id => fetch(`/api/jobs/${encodeURIComponent(id)}`).then(r => r.json()).catch(() => ({ status: 'failed' }))));
                if (js.every(j => done.has(j.status))) {
                    const bad = js.filter(j => j.status !== 'completed').length;
                    window.showToast?.(bad ? `Fetch dates: ${bad} job(s) did not finish` : 'Dates fetched', bad ? 'error' : 'success');
                    break;
                }
                const pct = Math.round(js.reduce((a, j) => a + (done.has(j.status) ? 100 : Number(j.progress) || 0), 0) / js.length);
                status.textContent = `Fetching dates ${pct}%`;
                await new Promise(r => setTimeout(r, 3000));
            }
            fetchBtn.disabled = false;
            st.tsrc = 'intel'; paintTsrc(); writeUrl(); load();
        });
        const backHref = () => {
            const bq = NL.tableQs(locSearch());
            return window.NwayPanel ? window.NwayPanel.tableUrl(bq) : `/diff/nway?${bq.toString()}`;
        };

        this.tableHref = backHref;
        const writeUrl = () => {
            const u = new URLSearchParams(locSearch());
            if (st.layout !== 'tree') u.set('layout', st.layout); else u.delete('layout');
            if (u.get('order') !== 'lineage') u.delete('order');
            if (st.root) u.set('root', st.root); else u.delete('root');
            // an explicit view always goes into the URL, Tree included (without it the link would be auto-chosen); the automatic one writes nothing
            for (const k of KEYS) if (k === 'lview' ? !st.auto : st[k] !== String(D[k] ?? '')) u.set(k, st[k]); else u.delete(k);
            u.delete('rhold'); u.delete('rfocus');
            setSearch(u.toString());
        };

        // ---- the view picker: a .ui-seg in the tab bar's tools; "auto" while the page chose for you ----
        const VIEWS = [
            ['tree', 'Tree', 'fa-solid fa-sitemap', 'A few similar builds of one family'],
            ['tracks', 'Tracks', 'fa-solid fa-route', 'Follow one lens group through the tree'],
            ['ring', 'Ring', 'fa-solid fa-circle-nodes', 'Many builds and clusters: shared code between them'],
            ['timeline', 'Timeline', 'fa-solid fa-timeline', 'Files in date order, each off its closest earlier relative'],
            ['births', 'Births', 'fa-solid fa-seedling', 'What code first appears when, and how long it lasts'],
        ];
        const viewPick = mk('span', { class: 'nway-viewpick' });
        let recommended = '';
        const renderPicker = () => {
            const tip = st.auto ? 'Chosen for you: Tree for a few similar builds, Ring for many builds and clusters. Pick one to keep it.' : 'How the lineage is drawn';
            viewPick.innerHTML = `<span class="ui-seg sm" role="group" aria-label="View" title="${escapeAttr(tip)}">${VIEWS.map(([k, t, icon, why]) => `<button type="button" data-view="${k}" aria-pressed="${st.lview === k}" title="${escapeAttr(why + (st.auto && k === recommended ? ' (chosen for you)' : ''))}"><i class="${icon}"></i> ${t}</button>`).join('')}</span>${st.auto ? `<span class="ui-chip" title="${escapeAttr(tip)}">auto</span>` : ''}`;
        };
        const pickView = k => {
            if (st.lview === k && !st.auto) return;
            st.auto = false;
            st.lview = k;
            store.set('nway.lview', k);
            writeUrl();
            applyView();
        };
        viewPick.addEventListener('click', ev => { const t = ev.target.closest && ev.target.closest('[data-view]'); if (t) pickView(t.dataset.view); });

        // ---- the table's own controls (NwayPanel, lean): search, filters, code axis, tabs, merge files, lenses.
        // The panel owns the filter state; the chart sits in its stage slot, under the controls. ----
        const status = mk('span', { class: 'ui-muted' });
        host.replaceChildren();
        const panelHost = mk('div', { class: 'nway-view nway-fill' });
        panelHost.style.cssText = 'flex:1;min-height:0;padding:0 12px';
        const wrap = mk('div');
        wrap.style.cssText = 'flex:1;min-height:0;width:100%;position:relative;display:flex;flex-direction:column;overflow:hidden';
        const chart = mk('div');
        chart.style.cssText = 'display:flex;flex-direction:column;flex:1;min-height:0';
        const msg = mk('div', {}, 'Loading lineage...');
        msg.style.cssText = 'padding:20px;color:var(--dim)';
        // the page head, the same as the table's (Table | Lineage, here on Lineage); the breadcrumb leads back to a cluster
        const head = mk('div', { class: 'ui-page-head one-row nway-phead' });
        head.hidden = true;
        head.style.cssText = 'padding:0 12px';
        head.addEventListener('click', ev => { const pg = ev.target.closest('[data-nway-page]'); if (pg && pg.dataset.nwayPage === 'table') window.NwayView.go('table', ev); });
        const headSet = () => { const u = new URLSearchParams(locSearch()); return { md5s: (u.get('md5s') || '').split(',').filter(Boolean), batch: u.get('batch_uuid') || '', cluster_uuid: u.get('cluster_uuid') || '' }; };
        const menuLinks = () => {
            const u = new URLSearchParams(locSearch()), b = u.get('batch_uuid');
            return b ? [['Batch files', `${window.Nav.buildUIUrl(u.get('collection') || (u.get('md5s') || '').split(',')[0].split(':')[0], ['files'])}?batch_uuid=${encodeURIComponent(b)}`, 'fa-solid fa-boxes-stacked']] : [];
        };
        if (!emb) host.append(head);
        host.append(panelHost);
        wrap.append(chart);
        chart.append(msg);

        const setTrack = t => {
            st.track = t;
            writeUrl();
            if (this._inst) this._inst.setTrack(t);
            if (this._panel) this._panel.setTrack(t);
        };
        // the N-way table under the chart, in any view (the toolbar's Table button, `table=1`)
        const split = () => st.table === '1';
        const tableBtn = mk('button', { type: 'button', class: 'ui-button sm', title: 'The N-way table under the chart, synced with it (works in every view)' });
        const paintTable = () => { tableBtn.setAttribute('aria-pressed', String(split())); tableBtn.innerHTML = '<i class="fa-solid fa-table"></i> Table'; };
        tableBtn.addEventListener('click', () => { st.table = split() ? '' : '1'; writeUrl(); applyView(); });
        paintTable();
        const chartView = () => (['tracks', 'ring', 'births'].includes(st.lview) ? st.lview : 'tree');
        let started = false;
        // the panel's state is the page's (URL), read the way its Lineage tab hands it over (with the
        // columns it auto-opened); a filter or column change refetches the tree
        const fromTable = () => {
            const p = this._panel, s = p.state, u = p._lineageQs(), cur = new URLSearchParams(locSearch());
            for (const k of ['layout', 'lview', 'tfield', 'rnest', 'rarc', 'rmin', 'rlist', 'rtier', 'rbundle', 'bgrp', 'baxis', 'bsel', 'bcol', 'table', 'tmove', 'tsrc', 'root']) if (cur.get(k)) u.set(k, cur.get(k));
            setSearch(u.toString());
            for (const k of ['q', 'scope', 'tab', 'group', 'columns', 'track']) st[k] = String(s[k] ?? D[k] ?? '');
            st.column = s.column || '';
            if (!started) return;
            const stale = apiQs().toString() !== loadedQs;
            if (this._inst) { if (!stale) this._inst.setLens(lensOf(st.group)); this._inst.setTrack(st.track); this._inst.select(split() ? st.column : null); }
            if (stale) load();
        };
        // the view picker, date field, Table toggle and status, then the chart's search hits and Back / Reset view
        let tools = null;
        const placeTools = () => {
            if (tools && tools.slot) tools.slot.replaceChildren(viewPick, tfieldSel, tableBtn, status, ...(this._inst ? this._inst.toolsEls : []));
            if (tools && tools.chips && this._inst) tools.chips.replaceChildren(this._inst.chipsEl);
            if (window.SearchPalette) SearchPalette.setList({ label: 'Files', q: this._inst ? this._inst.findQ() : '', apply: text => { if (this._inst) this._inst.find(text); } });
        };
        let ready;
        const stageReady = new Promise(r => { ready = r; });
        const mountPanel = () => {
            const u = new URLSearchParams(locSearch()), source = {}, state = {};
            for (const k of ['md5s', 'batch_uuid', 'collection', 'pool', 'cluster_uuid', 'axis']) if (u.get(k)) source[k] = u.get(k);
            for (const k of Object.keys(window.NwayPanel.DEFAULTS)) if (u.has(k)) state[k] = u.get(k);
            for (const k of KEYS) if (u.has(k) && !['lview', 'tfield', 'rnest', 'rarc', 'rmin', 'rlist', 'rtier', 'rbundle', 'bgrp', 'baxis', 'bsel', 'bcol', 'table', 'tmove', 'tsrc'].includes(k)) state[k] = u.get(k);
            this._panel = new window.NwayPanel(panelHost, {
                source, state,
                lean: true,
                noTable: !split(),
                fileModes: ['files', 'children', 'twins'],
                backHref,
                menuLinks,
                // the top-bar box finds files here (placeTools), not table rows
                searchList: false,
                // the chart is re-parented into the slot after every render of the controls
                onStage: slot => { (slot || panelHost).append(wrap); ready(); },
                // the view's tools and the chart's state chips go into the tab bar's tools and filter box
                onTools: (slot, chips) => { tools = { slot, chips }; placeTools(); },
                onState: fromTable,
                // the ... menu sits at the right of the page head, kept across head redraws
                onSlot: (slot, actions) => { const h = head.querySelector('[data-hero-actions]'); if (h && actions) h.replaceChildren(actions); },
                onData: d => {
                    const kept = head.querySelector('[data-hero-actions] > *');
                    head.hidden = false;
                    head.innerHTML = window.NwayView.fileHead(d, headSet(), 'lineage');
                    if (kept) head.querySelector('[data-hero-actions]').appendChild(kept);
                    fromTable();
                },
                onTrack: t => { if (t !== st.track) setTrack(t); },
                onRowHover: row => { if (this._inst) this._inst.hover(row); },
                // a clicked row stays marked on the chart (its files outlined or ringed) until another row or Esc
                onRowPick: row => { if (this._inst) this._inst.markRow(row); },
            });
            this._panel.load();
        };
        const applyView = () => {
            renderPicker();
            paintTable();
            wrap.classList.toggle('lin-split', split());
            if (this._panel) this._panel.setTable(split());
            const tl = timed();
            tfieldSel.style.display = tl ? '' : 'none';
            tsrcSeg.style.display = fetchBtn.style.display = tl && st.tfield !== 'entry_date' ? '' : 'none';
            layoutSel.style.display = rootSel.style.display = tl ? 'none' : '';
            if (this._inst) { this._inst.setView(chartView()); this._inst.select(split() ? st.column : null); this._inst.sync(); }
            // in or out of the Timeline the server's tree changes (order=time): fetch it again
            if (started && apiQs().toString() !== loadedQs) load();
        };

        const advanced = () => { const R = window.NwayRing ? window.NwayRing.RING : { ARC_DEFAULT: 'group' }; return st.layout !== 'tree' || !!st.root || st.rnest === '0' || st.rarc !== R.ARC_DEFAULT || st.rlist === '1' || st.rtier === 'hide' || st.rbundle === '0'; };
        let seq = 0, loadedQs = '';
        // The Ring opens merged (twin) files of a cluster: the server opens the column groups listed in col_open, so send the ones
        // already open (the group ids on the nodes' paths, as the table spells out its `*` wildcard) plus these, keep the answer's
        // state in the URL and the panel (no navigation), and hand the doc back for the Ring to merge into what it shows.
        const openNodes = async ids => {
            const doc0 = this._inst.state.doc, open = new Set();
            for (const n of doc0.nodes) for (const g of n.path || []) open.add(g.id);
            for (const id of ids) open.add(id);
            const colOpen = JSON.stringify([...open]);
            const doc = await get({ col_open: colOpen });
            doc.scope = st.scope;
            const u = new URLSearchParams(locSearch());
            u.set('col_open', colOpen);
            setSearch(u.toString());
            if (this._panel) this._panel.state.col_open = colOpen;
            loadedQs = apiQs().toString();
            return doc;
        };
        const load = async () => {
            const my = ++seq;
            loadedQs = apiQs().toString();
            status.textContent = 'Loading…';
            let doc;
            try {
                doc = await get();
            } catch (err) {
                if (tok !== this._tok || my !== seq) return;
                status.textContent = '';
                if (this._inst) { this._inst.destroy(); this._inst = null; }
                chart.replaceChildren();
                const m = mk('div', { class: 'ui-notice error' }, `${err.message || err}${cols() === 'twins' ? ' (Same code merged the files: try Merge files: None.)' : ''}`);
                m.style.cssText = 'margin:20px';
                chart.append(m);
                return;
            }
            if (tok !== this._tok || my !== seq) return;
            lastDoc = doc;
            // the Timeline says how many nodes its date field covers (undated ones sit last, after a mark)
            const dated = doc.order === 'time' ? doc.nodes.filter(n => n.t != null).length : -1;
            status.textContent = dated < 0 ? '' : `${dated} of ${doc.nodes.length} dated`;
            rootSel.replaceChildren(mk('option', { value: '' }, 'root: largest file'));
            for (const n of doc.nodes) {
                const o = mk('option', { value: n.id }, `${n.file_name || n.id}${(n.members || []).length > 1 ? ` ×${n.members.length}` : ''}`);
                o.selected = n.id === st.root;
                rootSel.append(o);
            }
            if (window.NwayRing) recommended = window.NwayRing.autoView(doc);
            if (!this._inst && st.auto && window.NwayRing) { st.lview = window.NwayRing.chooseView('', '', doc).view; applyView(); }
            if (!this._inst) {
                chart.replaceChildren();
                this._inst = NL.mount(chart, {
                    // the search box was cleared from the state bar: the top-bar box follows
                    onFind: () => placeTools(),
                    // the state bar shows the table, and Reset view puts it back as the page opened
                    chips: () => [...(split() && table0 !== '1' ? [['Table', 'open', () => { st.table = ''; writeUrl(); applyView(); }]] : !split() && table0 === '1' ? [['Table', 'closed', () => { st.table = '1'; writeUrl(); applyView(); }]] : []),
                        ...(st.tmove && timed() ? [['Dates moved', `${st.tmove.split(';').length} file(s), view only`, () => { st.tmove = ''; writeUrl(); load(); }]] : [])],
                    onReset: () => { if (st.table !== table0) { st.table = table0; writeUrl(); applyView(); } if (st.tmove !== tmove0) { st.tmove = tmove0; writeUrl(); load(); } },
                    // a Timeline file placed before node b's day in this view (b null: back on its own date); one move per file, nothing is stored
                    onMoveDate: (a, b) => {
                        const list = (st.tmove ? st.tmove.split(';') : []).filter(p => p.split(',')[0] !== a);
                        st.tmove = (b ? [...list, `${a},${b}`] : list).join(';');
                        writeUrl(); load();
                    },
                    // the tree's layout and root, and every other control of the view, sit behind "More"; it starts open when the URL carries a non-default one
                    more: [layoutSel, rootSel],
                    // the Timeline's date source and Fetch dates float in the canvas, beside zoom
                    toolbar: [tsrcSeg, fetchBtn],
                    moreOpen: advanced(),
                    fetchFile: id => get({ file: id }),
                    lens: lensOf(st.group),
                    track: st.track,
                    view: chartView(),
                    // a function tab other than All: a module's badge is how widely its functions are held, not how many files hold one
                    rowTier: () => st.tab !== 'all' && st.tab !== 'unique',
                    ring: { nest: st.rnest !== '0', arc: st.rarc, min: Number(st.rmin), list: st.rlist === '1', tier: st.rtier, bundle: st.rbundle !== '0', openNodes },
                    onRing: o => { st.rnest = o.nest ? '1' : '0'; st.rarc = o.arc; st.rmin = String(o.min); st.rlist = o.list ? '1' : ''; st.rtier = o.tier === 'hide' ? 'hide' : ''; st.rbundle = o.bundle ? '' : '0'; store.set('nway.ring', JSON.stringify(Object.fromEntries(RING_KEYS.map(k => [k, st[k]])))); writeUrl(); },
                    births: { bucket: st.bgrp, axis: st.baxis, sel: st.bsel, color: st.bcol },
                    onBirths: o => { st.bgrp = o.bucket; st.baxis = o.axis; st.bsel = o.sel || ''; st.bcol = o.color; writeUrl(); },
                    laneNames: q.get('lane_names') !== 'off',
                    // split: a group's call graph or its table opens in the table below, not on a new page
                    onGroup: (what, tk) => {
                        const p = split() ? this._panel : null;
                        if (!p) return false;
                        if (what === 'graph') p.laneGraph(tk);
                        else setTrack(tk);
                        return true;
                    },
                    // the chart selected a group: the table brings its rows in, scrolls to them and pulses them
                    onTrack: t => { st.track = t; writeUrl(); if (this._panel) { if (split() && t && !t.startsWith('fn:')) this._panel.focusTrack(t); else this._panel.setTrack(t); } },
                    // a function picked on the chart: the table scrolls to its row when that row is loaded
                    onFn: (fid, fids) => { if (this._panel && split()) fids.some(f => this._panel.showFn(f)); },
                    // split: a node is the table's column filter (a second click clears it), not the dock
                    onNode: n => {
                        if (!split()) return false;
                        this._panel._set({ column: st.column === n.id ? '' : n.id, offset: 0 });
                        return true;
                    },
                });
                placeTools();
            }
            for (const w of doc.warnings || []) console.warn('lineage:', w);
            doc.scope = st.scope;
            this._inst.setDoc(doc, lensOf(st.group));
            if (split()) this._inst.select(st.column);
        };
        layoutSel.addEventListener('change', () => { st.layout = layoutSel.value; writeUrl(); load(); });
        rootSel.addEventListener('change', () => { st.root = rootSel.value; writeUrl(); load(); });
        tfieldSel.addEventListener('change', () => { st.tfield = tfieldSel.value; writeUrl(); applyView(); });
        mountPanel();
        applyView();
        await stageReady;
        started = true;
        await load();
    },
};
