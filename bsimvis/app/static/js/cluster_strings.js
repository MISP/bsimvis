/**
 * Strings of a cluster (file cluster: its member files; function cluster: its
 * member functions): the Strings tab and the Overview's Notable strings card.
 *
 *   ClusterStrings.toolsHtml()            band switch, count and filter box for the tab row
 *   ClusterStrings.render(el, view)       the tab (view = ClusterDetailView)
 *   ClusterStrings.mountNotable(host, view, after)   the Overview card
 *
 * One table of the distinct strings with how many members hold each one
 * (/api/strings/cluster), classified like the file Overview's Notable strings.
 * Compare (A / B in the filter row) shows what one member has that the other
 * lacks, without an N-way build. Filters are server-side. Strings come off
 * uploaded samples, so every value is escaped.
 */
window.ClusterStrings = (function () {
    const PAGE = 100;
    const BANDS = [
        ['', 'All', 'fa-layer-group', 'var(--info)'],
        ['common', 'Common', 'fa-bullseye', 'var(--success)'],
        ['partial', 'Partial', 'fa-circle-half-stroke', 'var(--warning)'],
        ['unique', 'Unique', 'fa-fingerprint', 'var(--token-instruction)'],
    ];
    const BAND_TITLE = { '': 'Every string', common: 'Held by every member', partial: 'Held by some members', unique: 'Held by one member only' };
    const KIND_ORDER = ['exploit', 'dropper', 'url', 'ip', 'domain', 'registry', 'cmd', 'ua', 'path', 'rule'];
    const S = { uuid: null, q: '', pendingQ: '', band: '', offset: 0, sort: 'held', order: 'desc', data: null, members: null, seq: 0 };

    const hue = k => (window.FileOverview && FileOverview.STRING_HUE[k]) || 'var(--dim)';
    const day = ms => (ms ? new Date(ms).toISOString().slice(0, 10) : '');
    const cluster = v => v.clusterMapByUuid[v.selectedClusterUuid];

    /** Pools are not supported by the endpoint; containers hold no strings of their own. */
    function available(v) {
        return !(v.params && v.params.pool) && !(v.isBinary && v.nodeType === 'container') && !!cluster(v);
    }

    function base(v) {
        const qs = new URLSearchParams({ collection: v.collection, kind: v.isBinary ? 'file' : 'func', cluster_id: cluster(v).cluster_id });
        if (v.isBinary) qs.set('axis', v.axis);
        return qs;
    }

    function kindChip(k) {
        return k ? `<span class="ui-chip sq" style="--c:${hue(k)};">${escapeHtml(k)}</span>` : '';
    }

    function fail(host, res, data) {
        host.innerHTML = res.status === 428
            ? `<div class="ui-notice warn"><i class="fa-solid fa-triangle-exclamation"></i><div>${Number(data.members).toLocaleString()} members, over the ${Number(data.cap).toLocaleString()} limit.</div></div>`
            : `<div class="ui-notice error"><i class="fa-solid fa-circle-xmark"></i><div>${escapeHtml((data && data.error) || 'Could not load strings.')}</div></div>`;
    }

    // ── tab ─────────────────────────────────────────────────────────────
    function toolsHtml() {
        const seg = BANDS.map(([k, label, icon, c]) => `<button type="button" data-band="${k}" style="--c:${c};" aria-pressed="${k === ''}" title="${BAND_TITLE[k]}" onclick="ClusterStrings.setBand('${k}')"><i class="fa-solid ${icon}"></i> ${label}</button>`).join('');
        return `<span class="ui-seg sm" id="cs-band" role="group" aria-label="Strings held by">${seg}</span>
            <span class="ui-muted" id="cs-count"></span>
            <span class="ui-filterbox" id="cs-fbox"></span>`;
    }

    function render(el, v) {
        const c = cluster(v);
        if (!el || !c) return;
        if (S.uuid !== c.cluster_uuid) Object.assign(S, { uuid: c.cluster_uuid, q: '', band: '', offset: 0, sort: 'held', order: 'desc', data: null, members: null });
        S.view = v;
        if (S.pendingQ) { S.q = S.pendingQ; S.pendingQ = ''; }
        el.innerHTML = `<div class="ui-tablebox"><table class="ui-table compact" id="cs-table">
            <thead>
                <tr>
                    <th>Kind</th>
                    <th class="sortable" data-sort="value">String</th>
                    <th class="sortable" data-sort="held" title="Members holding the string">Held</th>
                    <th title="Functions referencing the string: in this cluster / in the collection">Functions</th>
                    <th title="Files holding the string: in this cluster / in the collection">Files</th>
                    <th class="sortable" data-sort="first" title="Earliest first seen, else uploaded, among the holders">First seen</th>
                    <th>Tags</th>
                    <th>In</th>
                </tr>
                <tr class="filter-row">
                    <th data-label="Kind"><select id="cs-kind"><option value="">All kinds</option></select></th>
                    <th></th>
                    <th data-label="Held from"><input type="number" id="cs-min" min="0" data-default="0" placeholder="min" title="Held by at least this many members"></th>
                    <th></th>
                    <th></th>
                    <th data-label="Since"><input type="date" id="cs-since" title="First seen on or after"></th>
                    <th></th>
                    <th data-label="Compare"><select id="cs-a" title="Member A"><option value="">A</option></select> <select id="cs-b" title="Member B"><option value="">B</option></select> <select id="cs-side" title="Rows to keep"><option value="">Both sides</option><option value="a">Only in A</option><option value="b">Only in B</option><option value="both">In both</option></select></th>
                </tr>
            </thead>
            <tbody id="cs-body"><tr><td colspan="8" class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i></td></tr></tbody>
        </table></div>
        <div id="cs-pager" style="display:flex; align-items:center; justify-content:center; gap:10px; padding:6px 0;"></div>`;
        const table = el.querySelector('#cs-table');
        if (window.TableSelection) new TableSelection('cs-table');
        table.querySelectorAll('th.sortable').forEach(th => {
            th.style.cursor = 'pointer';
            th.onclick = () => {
                S.order = S.sort === th.dataset.sort && S.order === 'desc' ? 'asc' : 'desc';
                S.sort = th.dataset.sort;
                S.offset = 0;
                load();
            };
        });
        const reload = () => { S.offset = 0; load(); };
        table.querySelectorAll('.filter-row select, .filter-row input').forEach(x => x.addEventListener('change', reload));
        if (window.UI && UI.FilterBox) UI.FilterBox.bind(document.getElementById('cs-fbox'), table, 'cluster-strings', null, () => (S.q ? [{ label: 'Search', v: S.q, remove: () => { S.q = ''; setList(); reload(); } }] : []));
        window.Paging.bind(el.querySelector('#cs-pager'), () => ({ offset: S.offset, total: (S.data && S.data.total) || 0, size: PAGE }), o => { S.offset = o; load(); });
        setList();
        load();
    }

    function setList() {
        if (!window.SearchPalette) return;
        SearchPalette.setList({ label: 'Strings', q: S.q, apply: q => { S.q = (q || '').trim(); S.offset = 0; load(); } });
    }

    function setBand(b) {
        S.band = b;
        S.offset = 0;
        document.querySelectorAll('#cs-band > button').forEach(x => x.setAttribute('aria-pressed', String(x.dataset.band === b)));
        load();
    }

    const val = id => { const x = document.getElementById(id); return x ? x.value : ''; };

    async function load() {
        const v = S.view, body = document.getElementById('cs-body');
        if (!v || !body || !cluster(v)) return;
        const seq = ++S.seq;
        const qs = base(v);
        const f = { string_kind: val('cs-kind'), band: S.band, q: S.q, a: val('cs-a'), b: val('cs-b'), side: val('cs-side'), min_held: val('cs-min'), since: val('cs-since') ? Date.parse(val('cs-since')) : '' };
        Object.entries(f).forEach(([k, x]) => { if (x) qs.set(k, x); });
        if (!(f.a && f.b)) qs.delete('side');
        qs.set('sort_by', S.sort); qs.set('sort_order', S.order); qs.set('offset', S.offset); qs.set('limit', PAGE);
        if (!S.members) qs.set('with_members', '1');
        let res, data;
        try {
            res = await fetch(`/api/strings/cluster?${qs}`);
            data = await res.json();
        } catch (e) {
            if (seq === S.seq) body.innerHTML = `<tr><td colspan="8" class="ui-empty">Could not load strings.</td></tr>`;
            return;
        }
        if (seq !== S.seq || !document.getElementById('cs-body')) return;
        if (!res.ok) return fail(document.getElementById('cs-table').parentElement, res, data);
        S.data = data;
        if (data.members) { S.members = data.members; fillMembers(); }
        fillKinds(data);
        draw(data);
    }

    function fillMembers() {
        const name = m => escapeHtml(m.function_name ? `${m.function_name} (${m.file_name || m.file_md5})` : m.file_name || m.id);
        for (const id of ['cs-a', 'cs-b']) {
            const sel = document.getElementById(id), first = sel.options[0].outerHTML;
            sel.innerHTML = first + S.members.map(m => `<option value="${escapeAttr(m.id)}">${name(m)}</option>`).join('');
        }
    }

    /** The Kind options carry the counts the server took before this filter. */
    function fillKinds(d) {
        const sel = document.getElementById('cs-kind'), cur = sel.value;
        const total = Object.values(d.kinds).reduce((a, b) => a + b, 0);
        sel.innerHTML = `<option value="">All kinds</option>` + (total ? `<option value="notable">Notable (${total})</option>` : '')
            + KIND_ORDER.filter(k => d.kinds[k]).map(k => `<option value="${k}">${k} (${d.kinds[k]})</option>`).join('');
        sel.value = [...sel.options].some(o => o.value === cur) ? cur : '';
    }

    /** `in the cluster / in the collection`: each count opens the Functions / Files search view on exactly those rows (`overall` score axis: the views default to Code, which hides library functions). */
    function pair(s, entity) {
        const v = S.view, c = cluster(v), f = entity === 'functions';
        const scope = v.isBinary ? { bin_cluster_uuid: c.cluster_uuid } : f ? { cluster_uuid: c.cluster_uuid } : { func_cluster_uuid: c.cluster_uuid };
        const url = sc => `${Nav.buildUIUrl(v.collection, [entity])}?${new URLSearchParams({ string_id: s.id, ...(sc ? scope : {}), score_axis: 'overall' })}`;
        const link = (n, sc, title) => n
            ? `<a class="clickable-count" href="${escapeAttr(url(sc))}" title="${title}" onclick="Nav.openPath(this.getAttribute('href'), event)">${Number(n).toLocaleString()}</a>`
            : '<span class="dim">0</span>';
        return `${link(f ? s.funcs : s.files, true, `${f ? 'Functions' : 'Files'} of this cluster that reference the string`)} <span class="ui-muted">/</span> ${link(f ? s.funcs_total : s.files_total, false, `${f ? 'Functions' : 'Files'} of the collection that reference the string`)}`;
    }

    function draw(d) {
        const diff = !!(val('cs-a') && val('cs-b'));
        document.getElementById('cs-count').textContent = `${d.total.toLocaleString()} of ${d.n.toLocaleString()} ${S.view.isBinary ? 'files' : 'functions'}`;
        const inChip = x => ({ a: ['A', 'var(--info)'], b: ['B', 'var(--warning)'], both: ['A+B', 'var(--success)'] }[x]);
        document.getElementById('cs-body').innerHTML = d.strings.length ? d.strings.map(s => {
            const pct = Math.round((100 * s.held) / s.of);
            const tags = s.tags || [];
            const ic = diff ? inChip(s.in) : null;
            return `<tr class="sim-row" data-id="${escapeAttr(s.id)}">
                <td>${kindChip(s.kind)}</td>
                <td style="max-width:520px;">${TableRenderers.stringValueCell(s.value)}</td>
                <td><span class="fo-score" style="display:inline-block; vertical-align:middle;"><i style="width:${pct}%"></i></span> <span class="mono" title="${escapeAttr(`${s.band}: ${s.held} of ${s.of}`)}">${s.held}/${s.of}</span></td>
                <td class="mono">${pair(s, 'functions')}</td>
                <td class="mono">${pair(s, 'files')}</td>
                <td class="ui-muted mono">${escapeHtml(day(s.first))}</td>
                <td>${TableRenderers.stringTagBadges(tags.slice(0, 4))}${tags.length > 4 ? ` <span class="ui-muted" title="${escapeAttr(tags.slice(4).join(', '))}">+${tags.length - 4}</span>` : ''}</td>
                <td>${ic ? `<span class="ui-chip sq" style="--c:${ic[1]};">${ic[0]}</span>` : ''}</td>
            </tr>`;
        }).join('') : '<tr><td colspan="8" class="ui-empty">No strings match.</td></tr>';
        const pager = document.getElementById('cs-pager');
        pager.innerHTML = d.total > PAGE ? `${window.Paging.controls({ offset: S.offset, total: d.total, size: PAGE })}<span class="table-footer-badge">${d.total.toLocaleString()} rows</span>` : '';
    }

    // ── Overview card ───────────────────────────────────────────────────
    /** Notable strings of the whole cluster, in the file Overview's card: kind chip, value, held n/N. */
    async function mountNotable(host, v, after) {
        if (!host || !available(v)) return;
        let box = host.querySelector('#cs-notable');
        if (!box) {
            box = document.createElement('div');
            box.id = 'cs-notable';
            box.className = 'ui-panel';
            if (after) after.after(box); else { box.style.marginTop = '12px'; host.appendChild(box); }
        }
        const head = (count) => `<div class="ui-panel-head"><span class="ui-ico"><i class="fa-solid fa-quote-right"></i></span><b>Notable strings</b>${count ? `<span class="ui-chip">${escapeHtml(String(count))}</span>` : ''}<span class="end"><button type="button" class="ui-button sm ghost" onclick="ClusterDetailView.switchTab('strings')">Open <i class="fa-solid fa-arrow-right"></i></button></span></div>`;
        box.innerHTML = head() + '<div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i></div>';
        const uuid = v.selectedClusterUuid;
        try {
            const qs = base(v);
            qs.set('limit', 1);
            const res = await fetch(`/api/strings/cluster?${qs}`);
            const d = await res.json();
            if (v.selectedClusterUuid !== uuid || !box.isConnected) return;
            if (!res.ok) return fail(box, res, d);
            S.notable = d.notable;
            box.innerHTML = head(d.notable_total) + (d.notable.length
                ? `<div class="fo-list">${d.notable.map((s, i) => `<div>${kindChip(s.kind)}
                    <a href="#" class="fo-t fo-str mono" title="${escapeAttr(s.value)} (open in Strings)" onclick="ClusterStrings.openNotable(${i}); return false;">${escapeHtml(s.value)}</a>
                    <span class="ui-muted mono" title="Members holding it">${s.held}/${s.of}</span></div>`).join('')}</div>`
                : '<div class="ui-empty">No urls, addresses, paths or commands.</div>');
        } catch (e) {
            box.innerHTML = head() + '<div class="ui-empty">Could not load.</div>';
        }
    }

    function openNotable(i) {
        const s = (S.notable || [])[i];
        if (!s) return;
        S.pendingQ = s.value;
        S.offset = 0;
        ClusterDetailView.switchTab('strings');
    }

    return { available, toolsHtml, render, setBand, mountNotable, openNotable };
})();
