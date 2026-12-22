/**
 * ui_components.js
 * Centralized UI components and managers.
 */

window.UI = {
    /**
     * Tooltip Manager
     */
    Tooltip: {
        show: function(el, event, content) {
            if (!el) return;
            if (typeof content === 'function') content = content();
            el.innerHTML = content;
            el.style.display = 'block';
            this.position(el, event);
        },
        position: function(el, event) {
            if (!el || el.style.display === 'none') return;
            const x = event.clientX + 15;
            const y = event.clientY + 15;
            el.style.left = x + 'px';
            el.style.top = y + 'px';
            const rect = el.getBoundingClientRect();
            if (rect.right > window.innerWidth) el.style.left = (event.clientX - rect.width - 15) + 'px';
            if (rect.bottom > window.innerHeight) el.style.top = (event.clientY - rect.height - 15) + 'px';
        },
        hide: function(el) {
            if (el) el.style.display = 'none';
        }
    },

    /**
     * Extensible Button Component
     */
    Button: {
        render: function(options = {}) {
            const classes = ['ui-button', options.className || ''].join(' ').trim();
            const titleAttr = options.tooltip ? `title="${escapeAttr(options.tooltip)}"` : '';
            const styleAttr = options.style ? `style="${escapeAttr(options.style)}"` : '';
            let extraAttrs = '';
            if (options.attr) {
                // Values may be JS handler code; HTML-escaping them keeps the
                // attribute intact and the browser unescapes before parsing.
                for (const [key, val] of Object.entries(options.attr)) extraAttrs += ` ${key}="${escapeAttr(val)}"`;
            }
            let innerHtml = '';
            if (options.icon) innerHtml += `<i class="${escapeAttr(options.icon)}"></i>`;
            if (options.label) innerHtml += `<span>${escapeHtml(options.label)}</span>`;
            if (options.helperText) innerHtml += `<small>${escapeHtml(options.helperText)}</small>`;
            if (options.badge) innerHtml += `<div class="ui-button-badge">${escapeHtml(options.badge)}</div>`;
            if (options.extraHtml) innerHtml += options.extraHtml;
            return `<button class="${escapeAttr(classes)}" onclick="${escapeAttr(options.onClick || '')}" ${titleAttr} ${styleAttr} ${extraAttrs}>${innerHtml}</button>`;
        }
    },

    /**
     * The "⋯" overflow menu of a page header. Items: { label, icon, onClick, danger } or '-' for a rule.
     * Primary and neutral header buttons use UI.Button with className 'hdr-btn' / 'hdr-btn primary'.
     */
    MoreMenu: {
        render: function(items) {
            const rows = items.map(it => it === '-' ? '<hr>' : UI.Button.render({
                className: it.danger ? 'danger' : '',
                icon: it.icon,
                label: it.label,
                tooltip: it.tooltip,
                onClick: it.onClick,
            })).join('');
            return `<details class="more-menu"><summary title="More actions"><i class="fa-solid fa-ellipsis"></i></summary>
                <div class="more-menu-list" onclick="this.closest('details').removeAttribute('open')">${rows}</div></details>`;
        },
    },

    /**
     * Collection tab strip: one header for every collection-scoped page.
     */
    EntityTabs: {
        counts: {},
        tabs: [
            { key: 'overview', label: 'Overview', path: '' },
            { key: 'batches', label: 'Batches', path: '/batches', count: 'total_batches' },
            { key: 'files', label: 'Files', path: '/files', count: 'total_files' },
            { key: 'binary-similarity', count: 'file_sims', label: 'Similarities', path: '/files/similarities' },
            { key: 'bin-clusters', count: 'file_clusters', label: 'Clusters', path: '/files/clusters' },
            { key: 'functions', label: 'Functions', path: '/functions', count: 'total_functions', gap: true },
            { key: 'features-global', label: 'Features', path: '/features', count: 'features' },
            { key: 'strings', label: 'Strings', path: '/strings', count: 'strings' },
            { key: 'function-similarity', count: 'function_sims', label: 'Func sims', path: '/functions/similarities' },
            { key: 'clusters', count: 'function_clusters', label: 'Func clusters', path: '/functions/clusters' },
            { key: 'search', label: 'Searches', path: '/searches' },
            { key: 'tags', label: 'Tags', path: '/tags', hide: true },
            { key: 'jobs', label: 'Jobs', path: '/jobs', hide: true },
            { key: 'upload', label: 'Upload', path: '/upload', push: true },
        ],
        // Detail pages light up the tab of the list they belong to.
        parent: {
            'collection-detail': 'overview', 'search-detail': 'search', 'pool-detail': 'overview', dashboard: 'files', file: 'files', 'file-strings': 'files', function: 'functions', call_graph: 'functions',
            function_features: 'functions', diff: 'function-similarity', bin_sim: 'binary-similarity',
            feature: 'features-global', 'cluster-detail': 'clusters', 'bin-cluster-detail': 'bin-clusters',
        },

        render: function() {
            const el = document.getElementById('entity-tabs');
            if (!el) return;
            const { viewKey, collection, pool } = getRoutingState();
            const active = this.parent[viewKey] || viewKey;
            const id = pool || collection;
            this.paths = [];
            document.body.classList.remove('has-entity-tabs');
            if (!id || !this.tabs.some(t => t.key === active)) {
                el.innerHTML = '';
                this.tlpKey = null;
                this.renderTlp();
                return;
            }
            const key = (pool ? 'pool:' : 'coll:') + id;
            this.tlpKey = key;
            this.load(key, id, !!pool);
            this.renderTlp();
            if (['file', 'file-strings', 'function', 'call_graph', 'function_features', 'feature', 'diff', 'bin_sim', 'cluster-detail', 'bin-cluster-detail', 'search-detail', 'scan-detail'].includes(viewKey)) {
                el.innerHTML = '';
                return;
            }
            const base = `/${pool ? 'pools' : 'collections'}/${encodeURIComponent(id)}`;
            const c = this.counts[key] || {};
            const link = t => {
                const n = t.count && c[t.count] != null ? `<span class="entity-tab-count">${escapeHtml(Number(c[t.count]).toLocaleString())}</span>` : '';
                return `<a class="entity-tab${t.key === active ? ' current' : ''}${t.gap ? ' gap' : ''}" href="${escapeAttr(base + t.path)}" onclick="UI.EntityTabs.go(this, event, ${escapeAttr(jsString(t.key))})">${escapeHtml(t.label)}${n}</a>`;
            };
            // Crumbs and the page title skip what the strip already shows.
            const shown = this.tabs.filter(t => !t.hide && t.path);
            this.paths = shown.map(t => base + t.path);
            document.body.classList.toggle('has-entity-tabs', shown.some(t => t.key === active));
            // Tabs scroll on narrow screens; the pinned links (Upload) stay in view beside them.
            el.innerHTML = `<div class="entity-tabs-scroll">${this.tabs.filter(t => !t.hide && !t.push).map(link).join('')}</div>${this.tabs.filter(t => t.push).map(link).join('')}`;
        },

        // Tabs open clean; a click on the current tab clears its filters.
        go: function(a, e, view) {
            if (e.ctrlKey || e.metaKey) return;
            e.preventDefault();
            if (getRoutingState().viewKey === view && typeof clearFilters === 'function') clearFilters();
            else Nav.openPath(a.href, e);
        },

        renderTlp: function() {
            const el = document.getElementById('topbar-tlp');
            if (!el) return;
            const key = this.tlpKey;
            el.hidden = true;
            document.body.removeAttribute('data-tlp');
            if (!key || !window.authMe) return;
            authMe().then(me => {
                if (this.tlpKey !== key) return;
                const c = this.counts[key] || {};
                const tlp = me?.auth && ['amber', 'red'].includes(c.tlp) ? c.tlp : '';
                el.hidden = !tlp;
                el.innerHTML = tlp ? tlpChip(tlp) : '';
                el.title = tlp && c.tlp_sources?.length ? `Set by ${c.tlp_sources.join(', ')}` : '';
                if (tlp) document.body.dataset.tlp = tlp;
            });
        },

        // Counts are cheap cardinality reads; refetch at most every 15s and repaint.
        load: function(key, id, isPool) {
            const old = this.counts[key];
            if (old && Date.now() - old.__ts < 15000) return;
            this.counts[key] = { ...old, __ts: Date.now() };
            const q = encodeURIComponent(id);
            const get = (url, pick) => fetch(url).then(r => r.ok ? r.json() : {}).then(pick).catch(() => ({}));
            const fetched = isPool
                ? get(`/api/pool/${q}`, async d => {
                    const names = d.collections || [];
                    const rows = names.length ? await get('/api/collection/search?limit=10000', x => x.collections || []) : [];
                    const members = rows.filter(x => names.includes(x.name));
                    const levels = ['clear', 'green', 'amber', 'red'];
                    const tlp = members.reduce((v, x) => levels.indexOf(x.tlp) > levels.indexOf(v) ? x.tlp : v, 'clear');
                    return {
                    total_files: d.total_files, total_functions: d.total_functions,
                    function_sims: d.total_func_similarities, file_sims: d.total_file_similarities,
                    function_clusters: d.total_func_clusters, file_clusters: d.total_file_clusters,
                    tlp, tlp_sources: members.filter(x => x.tlp === tlp).map(x => x.name),
                    };
                })
                : Promise.all([
                    get(`/api/collection/search?q=${q}`, d => (d.collections || []).find(x => x.name === id) || {}),
                    get(`/api/collection/counts?collection=${q}`, d => d),
                ]).then(([coll, extra]) => ({ ...coll, ...extra }));
            fetched.then(c => {
                this.counts[key] = { ...c, __ts: Date.now() };
                this.render();
            });
        },
    },

    /**
     * Filter box for a detail tab (AGENTS.md "Navigation and page layout"): the active
     * cells of the tables' `tr.filter-row` inside `scope` as chips, a chevron that shows
     * the row. Open/closed per `key` in localStorage. A chip's x empties its cell and
     * fires input/change/Enter, so the view's own filter handlers re-apply.
     *   box.innerHTML = ''; UI.FilterBox.bind(box, panelEl, 'file-functions');
     */
    FilterBox: {
        isOpen(key) { try { return localStorage.getItem(`ui.filters.${key}`) === '1'; } catch (e) { return false; } },
        html(key) { return `<span class="ui-filterbox" data-fbox="${escapeAttr(key)}"></span>`; },
        // extra() = [{ label, v, remove }]: filters kept outside the filter row (the top-bar search).
        bind(box, scope, key, onClear, extra) {
            if (!box || !scope) return;
            box._fboxClear = onClear;
            box._fboxExtra = extra;
            const refresh = () => UI.FilterBox.render(box, scope, key);
            if (scope._fboxOff) scope._fboxOff();
            let t = null;
            const on = () => { clearTimeout(t); t = setTimeout(refresh, 150); };
            scope.addEventListener('input', on); scope.addEventListener('change', on);
            scope._fboxOff = () => { scope.removeEventListener('input', on); scope.removeEventListener('change', on); };
            box._fboxRefresh = refresh;
            refresh();
            // Inputs filled by code (URL restore, saved state) fire no event: watch the active set.
            // ponytail: 400 ms poll, stops when the box leaves the page; use a MutationObserver if it ever costs.
            clearInterval(box._fboxTimer);
            let sig = UI.FilterBox.sig(scope, box);
            box._fboxTimer = setInterval(() => {
                if (!box.isConnected || !scope.isConnected) return clearInterval(box._fboxTimer);
                const now = UI.FilterBox.sig(scope, box);
                if (now !== sig) { sig = now; refresh(); }
            }, 400);
        },
        sig(scope, box) { return UI.FilterBox.cells(scope).map(c => c.label + '=' + c.v).join('|') + '#' + UI.FilterBox.extras(box).map(c => c.v).join('|'); },
        extras(box) { return (box && box._fboxExtra && box._fboxExtra()) || []; },
        cells(scope) {
            const out = [];
            scope.querySelectorAll('tr.filter-row').forEach(row => {
                const head = row.parentElement.querySelector('tr:not(.filter-row):not(.band)');
                [...row.cells].forEach((td, i) => {
                    if (!window.filterCellActive || !filterCellActive(td)) return;
                    const els = [...td.querySelectorAll('input:not([type=checkbox]):not([type=hidden]), select')];
                    const el = els.find(e => e.value) || els[0]; // a cell can stack several filters
                    const v = el ? (el.tagName === 'SELECT' ? el.options[el.selectedIndex]?.text : el.value) : 'set';
                    const label = td.dataset.label || (head && head.cells[i] ? head.cells[i].textContent.trim() : '') || 'Filter';
                    out.push({ td, label, v, th: head && head.cells[i] });
                });
            });
            return out;
        },
        render(box, scope, key) {
            const open = UI.FilterBox.isOpen(key);
            scope.dataset.filters = open ? 'open' : 'closed';
            const ex = UI.FilterBox.extras(box);
            const cells = UI.FilterBox.cells(scope).concat(ex.map(e => ({ ...e, extra: e })));
            scope.querySelectorAll('th.filtered').forEach(th => th.classList.remove('filtered'));
            cells.forEach(c => c.th && c.th.classList.add('filtered'));
            box.classList.toggle('open', open);
            box.innerHTML = `<span class="chips">${cells.map((c, i) => `<span class="ui-chip" title="${escapeAttr(c.label + ': ' + c.v)}"><span class="ui-chip-t">${escapeHtml(c.label)}: ${escapeHtml(c.v)}</span><button type="button" class="x" data-i="${i}" title="Remove">&times;</button></span>`).join('')}</span>
                <button type="button" class="toggle" aria-expanded="${open}" title="${open ? 'Hide' : 'Show'} column filters">${cells.length ? `<span class="cnt">${cells.length}</span>` : 'Filters'}<i class="fa-solid fa-chevron-down"></i></button>
                ${cells.length ? '<button type="button" class="ui-button sm ghost" data-clear title="Clear all filters">Clear</button>' : ''}`;
            const all = box.querySelector('[data-clear]');
            if (all) all.onclick = () => { cells.forEach(c => c.extra ? c.extra.remove() : UI.FilterBox.clear(c.td)); if (box._fboxClear) box._fboxClear(); };
            box.querySelector('.toggle').onclick = () => {
                try { localStorage.setItem(`ui.filters.${key}`, open ? '0' : '1'); } catch (e) { /* storage blocked */ }
                UI.FilterBox.render(box, scope, key);
            };
            box.querySelectorAll('.x').forEach(x => x.onclick = () => { const c = cells[+x.dataset.i]; if (c.extra) c.extra.remove(); else UI.FilterBox.clear(c.td); });
        },
        clear(td) {
            td.querySelectorAll('input:not([type=checkbox]):not([type=hidden]), select').forEach(el => {
                el.value = el.tagName === 'SELECT' ? (el.options[0]?.value ?? '') : (el.dataset.default ?? '');
                ['input', 'change'].forEach(n => el.dispatchEvent(new Event(n, { bubbles: true })));
                ['keydown', 'keyup'].forEach(n => el.dispatchEvent(new KeyboardEvent(n, { key: 'Enter', bubbles: true })));
            });
            td.querySelectorAll('.tag-filter-card .remove, .tag-filter-card [onclick*="remove"]').forEach(b => b.click());
        },
    },

    /** Side pane (.ui-split > .ui-pane): open/closed per key in localStorage. */
    Pane: {
        isOpen(key) { try { return localStorage.getItem(`ui.pane.${key}`) !== '0'; } catch (e) { return true; } },
        toggleBtn(key) {
            return `<button type="button" class="ui-button sm icon ghost ui-pane-toggle" title="Show / hide pane" onclick="UI.Pane.toggle(this, ${escapeAttr(JSON.stringify(key))})"><i class="fa-solid fa-table-columns"></i></button>`;
        },
        toggle(btn, key) {
            const split = btn.closest('.ui-split');
            const closed = split.classList.toggle('closed');
            try { localStorage.setItem(`ui.pane.${key}`, closed ? '0' : '1'); } catch (e) { /* storage blocked */ }
            setTimeout(() => window.dispatchEvent(new Event('resize')), 50);
        },
        cls(key) { return UI.Pane.isOpen(key) ? 'ui-split' : 'ui-split closed'; },
    },

    /**
     * Tree table: rows of a .ui-treetable. A row is { id, depth, kind: 'group' | 'leaf' | 'more' | 'note',
     * open, icon, label (html), count, cells: [html, ...], attrs: { 'data-x': v } }. A group row toggles on a
     * click, its `open` button (onOpen) opens the node's own page, a `more` row loads more. The view owns the
     * open / closed state and calls fill() again.  UI.TreeTable.bind(tbody, { toggle, open, more }) once.
     */
    TreeTable: {
        row(r, cols, opts = {}) {
            const d = Number(r.depth) || 0, id = escapeAttr(String(r.id ?? ''));
            const attrs = Object.entries(r.attrs || {}).map(([k, v]) => ` ${k}="${escapeAttr(String(v))}"`).join('');
            if (r.kind === 'more' || r.kind === 'note') {
                return `<tr class="tt-${r.kind}" data-tt="${id}" data-kind="${r.kind}"${attrs}><td class="tt-label" colspan="${cols}" style="--d:${d}"><span class="tt-caret"></span>${r.label}</td></tr>`;
            }
            const group = r.kind === 'group';
            const caret = group ? `<i class="fa-solid fa-chevron-${r.open ? 'down' : 'right'} tt-caret"></i>` : '<span class="tt-caret"></span>';
            const ico = r.icon ? `<i class="fa-solid ${escapeAttr(r.icon)} tt-ico${r.dim ? ' dim' : ''}"></i>` : '';
            const n = r.count != null ? `<span class="tt-n" title="${escapeAttr(r.countTitle || 'Members')}">${escapeHtml(Number(r.count).toLocaleString())}</span>` : '';
            const open = group && r.openable ? `<button type="button" class="ui-button sm icon ghost tt-open" title="${escapeAttr(r.openTitle || 'Open')}"><i class="fa-solid fa-arrow-up-right-from-square"></i></button>` : '';
            const act = opts.act ? `<td class="act">${open}</td>` : '';
            const cells = (r.cells || []).map((c, i) => `<td${r.cellCls && r.cellCls[i] ? ` class="${escapeAttr(r.cellCls[i])}"` : ''}>${c ?? ''}</td>`).join('');
            const pad = '<td></td>'.repeat(Math.max(0, cols - 1 - (opts.act ? 1 : 0) - (r.cells || []).length));
            return `<tr class="tt-${group ? 'group' : 'leaf'}${r.cls ? ' ' + escapeAttr(r.cls) : ''}" data-tt="${id}" data-kind="${r.kind || 'leaf'}"${attrs}><td class="tt-label" style="--d:${d}">${caret}${ico}${r.label}${n}${opts.act ? '' : open}</td>${cells}${pad}${act}</tr>`;
        },
        fill(tbody, rows, cols, opts) { tbody.innerHTML = rows.map(r => UI.TreeTable.row(r, cols, opts)).join(''); },
        bind(tbody, h) {
            if (tbody._tt) return;
            tbody._tt = true;
            tbody.addEventListener('click', e => {
                const tr = e.target.closest('tr[data-tt]');
                if (!tr || !tbody.contains(tr)) return;
                if (e.target.closest('.tt-open')) return h.open && h.open(tr.dataset.tt, e);
                if (e.target.closest('a, button, input')) return;
                if (tr.dataset.kind === 'group') return h.toggle && h.toggle(tr.dataset.tt, e);
                if (tr.dataset.kind === 'more') return h.more && h.more(tr.dataset.tt, e);
            });
        },
    },

    /**
     * Timeline: members over time from a stored `{first, last, n, days: [[day_ms, n], ...]}` (one per date field of
     * cluster_utils.timeline_stats). chart() draws the running count (line + area) and one bar per day; marks are
     * [{ t, label, tip, color }] drawn as a vertical line with its label. seg() is the date picker: `fn` is the JS
     * the buttons call with the field name. Used by the file and function overviews and the cluster overview.
     */
    Timeline: {
        FIELDS: { entry_date: 'Uploaded', first_seen: 'First seen', last_seen: 'Last seen' },
        DAY: 86400000,
        day(ms) { return new Date(+ms).toISOString().slice(0, 10); },
        /** The fields a timeline carries dates for, in picker order. */
        fields(tl) { return Object.keys(UI.Timeline.FIELDS).filter(f => tl && tl[f]); },
        /** The field to open on: in the wild first when known, else the upload date. */
        pick(tl) { return UI.Timeline.fields(tl).sort((a, b) => (a === 'entry_date') - (b === 'entry_date'))[0] || ''; },
        seg(tl, field, fn) {
            const fields = UI.Timeline.fields(tl);
            if (fields.length < 2) return '';
            return `<span class="ui-seg sm" role="group" aria-label="Date">${fields.map(f => `<button type="button" aria-pressed="${f === field}" onclick="${fn}('${f}')">${UI.Timeline.FIELDS[f]}</button>`).join('')}</span>`;
        },
        chart(t, marks = []) {
            const T = UI.Timeline, days = (t && t.days) || [];
            if (!days.length) return '<div class="ui-muted">No dates.</div>';
            const ms = marks.filter(m => m.t);
            let a = days[0][0] - T.DAY, b = Math.max(days[days.length - 1][0], Date.now()) + T.DAY;
            ms.forEach(m => { a = Math.min(a, m.t - T.DAY); b = Math.max(b, m.t + T.DAY); });
            const W = 1000, H = 100, x = d => ((d - a) / (b - a) * W);
            const total = days.reduce((s, d) => s + d[1], 0), peak = Math.max(...days.map(d => d[1]));
            let cum = 0, path = `M${x(a).toFixed(1)},${H}`;
            const bars = days.map(([d, n]) => {
                path += ` H${x(d).toFixed(1)} V${(H - (cum + n) / total * H * 0.95).toFixed(1)}`;
                cum += n;
                const h = Math.max(2, n / peak * H * 0.3);
                return `<rect class="br" x="${x(d).toFixed(1)}" y="${(H - h).toFixed(1)}" width="${Math.max(3, W / 250)}" height="${h.toFixed(1)}"><title>${T.day(d)}: +${n} (${cum} total)</title></rect>`;
            }).join('');
            path += ` H${W}`;
            const lines = ms.map(m => `<line class="mk" x1="${x(m.t).toFixed(1)}" x2="${x(m.t).toFixed(1)}" y1="0" y2="${H}"${m.color ? ` style="stroke:${escapeAttr(m.color)}"` : ''}></line>`).join('');
            const labels = ms.map(m => {
                const p = x(m.t) / W * 100;
                return `<span class="mk-l" style="left:${p.toFixed(1)}%;${p > 75 ? 'transform:translateX(-100%);' : ''}${m.color ? `color:${escapeAttr(m.color)}` : ''}" title="${escapeAttr(m.tip || '')}">${escapeHtml(m.label)}</span>`;
            }).join('');
            return `<div class="ui-tl">${labels ? `<div class="mks">${labels}</div>` : ''}<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" role="img" aria-label="Members over time">
                <path class="ar" d="${path} V${H} Z"></path><path class="ln" d="${path}"></path>${bars}${lines}</svg>
                <div class="ax"><span>${T.day(a + T.DAY)}</span><span>${total.toLocaleString()} dated</span><span>today</span></div></div>`;
        },
    },

    /**
     * Full screen: one switch for the whole app. On, the top bar and the tabs row are hidden and the browser goes
     * full screen when it allows it; off, both come back. Esc (the browser's) and Ctrl+K also leave it.
     * Put UI.Full.button() in a head or a tab's tools; a view that leaves calls UI.Full.set(false).
     */
    Full: {
        is() { return document.body.classList.contains('ui-full'); },
        button() {
            const on = UI.Full.is();
            return `<button type="button" class="ui-button icon" data-ui-full aria-pressed="${on}" title="${on ? 'Small screen' : 'Full screen'}"><i class="fa-solid fa-expand"></i><i class="fa-solid fa-compress"></i></button>`;
        },
        set(on) {
            on = !!on;
            if (on === UI.Full.is()) return;
            document.body.classList.toggle('ui-full', on);
            document.querySelectorAll('[data-ui-full]').forEach(b => { b.setAttribute('aria-pressed', String(on)); b.title = on ? 'Small screen' : 'Full screen'; });
            try {
                if (on && !document.fullscreenElement) document.documentElement.requestFullscreen().catch(() => { });
                else if (!on && document.fullscreenElement) document.exitFullscreen().catch(() => { });
            } catch (e) { /* the hidden bars alone are enough */ }
            setTimeout(() => window.dispatchEvent(new Event('resize')), 60);
        },
        toggle() { UI.Full.set(!UI.Full.is()); },
    },

    /** A long id shortened for a page head or crumb; put the full one in title="". */
    shortId(id, n = 8) { const s = String(id || ''); return s.length > n + 2 ? s.slice(0, n) + '…' : s; },

    /**
     * Sidebar Component
     */
    Sidebar: {
        render: function() {
            const routing = getRoutingState();
            const { viewKey } = routing;
            // No scope in the URL: fall back to the last one visited rather than breaking the whole navbar.
            let { collection, pool } = routing;
            if (!collection && !pool) {
                try {
                    collection = localStorage.getItem('lastCollectionContext') || null;
                    pool = localStorage.getItem('lastPoolContext') || null;
                } catch (e) { /* storage blocked */ }
            }

            const buildNavUrl = (view) => {
                if (view === 'home') return '/';
                if (view === 'collections') return '/collections';
                if (view === 'pools') return '/pools';
                if (view === 'jobs') return '/jobs';
                if (!collection && !pool && view === 'searches') return '/searches';
                if (!collection && !pool && !['nway', 'scan'].includes(view)) return '/collections';
                if (view === 'nway' || view === 'scan') {
                    const k = pool ? `pool=${encodeURIComponent(pool)}` : collection ? `collection=${encodeURIComponent(collection)}` : '';
                    return `${view === 'nway' ? '/diff/nway' : '/scans'}${k ? `?${k}` : ''}`;
                }

                if (pool) {
                    if (view === 'upload') return `/pools/${encodeURIComponent(pool)}/upload`;
                    if (view === 'batches') return `/pools/${encodeURIComponent(pool)}/batches`;
                    if (view === 'files') return `/pools/${encodeURIComponent(pool)}/files`;
                    if (view === 'functions') return `/pools/${encodeURIComponent(pool)}/functions`;
                    if (view === 'features-global') return `/pools/${encodeURIComponent(pool)}/features`;
                    if (view === 'function-similarity') return `/pools/${encodeURIComponent(pool)}/functions/similarities`;
                    if (view === 'binary-similarity') return `/pools/${encodeURIComponent(pool)}/files/similarities`;
                    if (view === 'clusters') return `/pools/${encodeURIComponent(pool)}/functions/clusters`;
                    if (view === 'bin-clusters') return `/pools/${encodeURIComponent(pool)}/files/clusters`;
                    return `/pools/${encodeURIComponent(pool)}/${view}`;
                }

                if (view === 'upload') return `/collections/${encodeURIComponent(collection)}/upload`;
                if (view === 'batches') return `/collections/${encodeURIComponent(collection)}/batches`;
                if (view === 'files') return `/collections/${encodeURIComponent(collection)}/files`;
                if (view === 'functions') return `/collections/${encodeURIComponent(collection)}/functions`;
                if (view === 'features-global') return `/collections/${encodeURIComponent(collection)}/features`;
                if (view === 'function-similarity') return `/collections/${encodeURIComponent(collection)}/functions/similarities`;
                if (view === 'binary-similarity') return `/collections/${encodeURIComponent(collection)}/files/similarities`;
                if (view === 'clusters') return `/collections/${encodeURIComponent(collection)}/functions/clusters`;
                if (view === 'bin-clusters') return `/collections/${encodeURIComponent(collection)}/files/clusters`;
                return `/collections/${encodeURIComponent(collection)}/${view}`;
            };

            const isActive = (view) => {
                if (viewKey === view) return 'active';
                if (viewKey === 'dashboard' && view === 'files') return 'active';
                
                if (view === 'files' && viewKey === 'file') return 'active';
                if (view === 'functions' && (viewKey === 'function' || viewKey === 'call_graph' || viewKey === 'function_features')) return 'active';
                if (view === 'function-similarity' && viewKey === 'diff') return 'active';
                if (view === 'binary-similarity' && viewKey === 'bin_sim') return 'active';
                if (view === 'features-global' && viewKey === 'feature') return 'active';
                if (view === 'collections' && viewKey === 'collection-detail') return 'active';
                if (view === 'pools' && viewKey === 'pool-detail') return 'active';
                if (view === 'search' && viewKey === 'search-detail') return 'active';
                if (view === 'nway' && viewKey === 'nway') return 'active';
                if (view === 'yara' && viewKey === 'yara') return 'active';
                if (view === 'scan' && viewKey === 'scan-detail') return 'active';

                return '';
            };

            // Set on <html> by the server from the git branch (app/__init__.py)
            const branch = document.documentElement.dataset.branch;
            const hue = Number(document.documentElement.dataset.branchHue) || 0;
            const branchBadge = branch ? `<span class="branch-badge" style="--branch-hue:${hue}" title="Branch: ${escapeAttr(branch)}">${escapeHtml(branch)}</span>` : '';

            return `
                <details class="more-menu global-menu">
                    <summary title="Menu"><img src="/logo.svg${branch ? `?h=${hue}` : ''}" alt=""><span>BSimVis</span>${branchBadge} <i class="fa-solid fa-chevron-down"></i></summary>
                    <div class="more-menu-list global-menu-list" onclick="this.closest('details').removeAttribute('open')">
                        <a href="/" id="nav-home" class="${isActive('home')}" onclick="Nav.openPath(this.href, event)"><i class="fa-solid fa-house"></i> Home</a>
                        <a href="${buildNavUrl('collections')}" id="nav-collections" class="${isActive('collections')}" onclick="Nav.openPath(this.href, event)"><i class="fa-solid fa-layer-group"></i> Collections</a>
                        <a href="${buildNavUrl('pools')}" id="nav-pools" class="${isActive('pools')}" onclick="Nav.openPath(this.href, event)"><i class="fa-solid fa-diagram-project"></i> Pools</a>
                        <hr>
                        <a href="${buildNavUrl('scan')}" id="nav-scans" title="Scan a file without ingesting it" class="${isActive('scan')}" onclick="Nav.openPath(this.href, event)"><i class="fa-solid fa-microscope"></i> Scan</a>
                        <a href="/yara" id="nav-yara" title="Write and test YARA rules against file sets (experimental)" class="${isActive('yara')}" onclick="Nav.openPath(this.href, event)"><i class="fa-solid fa-shield-halved"></i> YARA</a>
                        <a href="${buildNavUrl('nway')}" id="nav-nway" title="N-way file diff" class="${isActive('nway')}" onclick="Nav.openPath(this.href, event)"><i class="fa-solid fa-table-columns"></i> N-way diff</a>
                        <a href="${buildNavUrl('jobs')}" id="nav-jobs" class="${isActive('jobs')}" onclick="Nav.openPath(this.href, event)"><i class="fa-solid fa-server"></i> Jobs</a>
                        <hr>
                        <a href="#" id="nav-search" onclick="event.preventDefault(); SearchPalette.show();"><i class="fa-solid fa-magnifying-glass"></i> Search <kbd>Ctrl+K</kbd></a>
                        <a href="/api/" target="_blank" id="nav-api"><i class="fa-solid fa-book"></i> API</a>
                    </div>
                </details>
            `;
        },

        init: function(containerId = 'sidebar-container') {
            if (window.parent && window.parent !== window) document.body.classList.add('in-iframe');
            const container = document.getElementById(containerId);
            if (!container) return;
            container.innerHTML = this.render();
        },

        updateActiveState: function() {
            const container = document.getElementById('sidebar-container');
            if (container) container.innerHTML = this.render();
        }
    }
};

// Close any open header overflow menu on an outside click.
document.addEventListener("click", e => document.querySelectorAll("details.more-menu[open]").forEach(d => d.contains(e.target) || d.removeAttribute("open")));

document.addEventListener('click', e => { if (e.target.closest('[data-ui-full]')) UI.Full.toggle(); });
document.addEventListener('fullscreenchange', () => { if (!document.fullscreenElement) UI.Full.set(false); });
document.addEventListener('keydown', e => { if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k') UI.Full.set(false); }, true);
