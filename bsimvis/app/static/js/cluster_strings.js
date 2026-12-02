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
                    <th class="act"></th>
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
                    <th></th>
                </tr>
            </thead>
            <tbody id="cs-body"><tr><td colspan="9" class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i></td></tr></tbody>
        </table></div>
        <div id="cs-pager" style="display:flex; align-items:center; justify-content:center; gap:10px; padding:6px 0;"></div>`;
        const table = el.querySelector('#cs-table');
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
            if (seq === S.seq) body.innerHTML = `<tr><td colspan="9" class="ui-empty">Could not load strings.</td></tr>`;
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

    /** `in the cluster / in the collection`, each a link to the list behind it. */
    function pair(s, entity) {
        const f = entity === 'functions';
        const link = (n, scope, title) => n
            ? `<a class="clickable-count" href="#" title="${title}" onclick="ClusterStrings.refs('${escapeAttr(s.id)}', '${entity}', '${scope}'); return false;">${Number(n).toLocaleString()}</a>`
            : '<span class="dim">0</span>';
        return `${link(f ? s.funcs : s.files, 'cluster', 'In this cluster')} <span class="ui-muted">/</span> ${link(f ? s.funcs_total : s.files_total, 'all', 'In the whole collection')}`;
    }

    /** Rows of functions or files, as the Members tab shows them. */
    function listTable(items, entity, coll) {
        const fn = entity === 'functions';
        const rows = items.map(h => `<tr>
            <td>${fn ? EntityRenderer.renderFunction({ function_id: h.id, function_name: h.function_name, name: h.function_name, entrypoint_address: h.entrypoint_address, file_md5: h.file_md5, file_name: h.file_name, collection: coll })
                : EntityRenderer.renderFileName(h.file_name || h.file_md5, h.file_md5, coll)}</td>
            <td>${EntityRenderer.renderMd5(h.file_md5, { collection: coll })}</td>
            ${fn ? `<td class="dim">${escapeHtml(h.file_name || '---')}</td>` : ''}</tr>`).join('');
        return `<table class="ui-table compact">
            <thead><tr><th>${fn ? 'Function' : 'File Name'}</th><th>MD5</th>${fn ? '<th>File Name</th>' : ''}</tr></thead>
            <tbody>${rows}</tbody></table>`;
    }

    function draw(d) {
        const diff = !!(val('cs-a') && val('cs-b'));
        document.getElementById('cs-count').textContent = `${d.total.toLocaleString()} of ${d.n.toLocaleString()} ${S.view.isBinary ? 'files' : 'functions'}`;
        const inChip = x => ({ a: ['A', 'var(--info)'], b: ['B', 'var(--warning)'], both: ['A+B', 'var(--success)'] }[x]);
        document.getElementById('cs-body').innerHTML = d.strings.length ? d.strings.map(s => {
            const pct = Math.round((100 * s.held) / s.of);
            const tags = s.tags || [];
            const ic = diff ? inChip(s.in) : null;
            return `<tr class="sim-row" data-sid="${escapeAttr(s.id)}">
                <td>${kindChip(s.kind)}</td>
                <td style="max-width:520px;">${TableRenderers.stringValueCell(s.value)}</td>
                <td><span class="fo-score" style="display:inline-block; vertical-align:middle;"><i style="width:${pct}%"></i></span> <span class="mono" title="${escapeAttr(`${s.band}: ${s.held} of ${s.of}`)}">${s.held}/${s.of}</span></td>
                <td class="mono">${pair(s, 'functions')}</td>
                <td class="mono">${pair(s, 'files')}</td>
                <td class="ui-muted mono">${escapeHtml(day(s.first))}</td>
                <td>${TableRenderers.stringTagBadges(tags.slice(0, 4))}${tags.length > 4 ? ` <span class="ui-muted" title="${escapeAttr(tags.slice(4).join(', '))}">+${tags.length - 4}</span>` : ''}</td>
                <td>${ic ? `<span class="ui-chip sq" style="--c:${ic[1]};">${ic[0]}</span>` : ''}</td>
                <td class="act"><button type="button" class="ui-button sm icon ghost" title="Who holds it" onclick="ClusterStrings.holders(this)"><i class="fa-solid fa-chevron-down"></i></button></td>
            </tr>`;
        }).join('') : '<tr><td colspan="9" class="ui-empty">No strings match.</td></tr>';
        const pager = document.getElementById('cs-pager');
        pager.innerHTML = d.total > PAGE ? `${window.Paging.controls({ offset: S.offset, total: d.total, size: PAGE })}<span class="table-footer-badge">${d.total.toLocaleString()} rows</span>` : '';
    }

    /** Expand a row under itself with the members that hold the string. */
    async function holders(btn) {
        const tr = btn.closest('tr'), sid = tr.dataset.sid, next = tr.nextElementSibling;
        if (next && next.classList.contains('cs-holders')) {
            next.remove();
            btn.firstElementChild.className = 'fa-solid fa-chevron-down';
            return;
        }
        btn.firstElementChild.className = 'fa-solid fa-chevron-up';
        const row = document.createElement('tr');
        row.className = 'cs-holders';
        row.innerHTML = `<td colspan="9"><div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i></div></td>`;
        tr.after(row);
        const v = S.view, qs = base(v);
        qs.set('id', sid);
        try {
            const res = await fetch(`/api/strings/cluster/holders?${qs}`);
            const d = await res.json();
            if (!res.ok) throw new Error(d.error || res.status);
            const shown = d.holders.slice(0, 50);
            row.firstElementChild.innerHTML = `<div class="ui-scroll" style="max-height:320px; overflow-y:auto;">${listTable(shown, v.isBinary ? 'files' : 'functions', v.collection)}${d.total > 50 ? `<div class="ui-muted">First 50 of ${d.total.toLocaleString()}</div>` : ''}</div>`;
        } catch (e) {
            row.firstElementChild.innerHTML = `<div class="ui-empty">Could not load holders.</div>`;
        }
    }

    // ── functions / files referencing a string ──────────────────────────
    const R = { size: 100, seq: 0 };

    /** A dialog with the functions or files that reference a string, in this cluster or in the collection. */
    function refs(sid, entity, scope) {
        const v = S.view, row = S.data.strings.find(x => x.id === sid);
        if (!v || !row) return;
        Object.assign(R, { sid, entity, scope, offset: 0, value: row.value });
        const d = document.createElement('dialog');
        d.className = 'ui-dialog pool-dialog';
        d.onclose = () => d.remove();
        document.body.appendChild(d);
        R.dlg = d;
        window.Paging.bind(d, () => ({ offset: R.offset, total: R.total || 0, size: R.size }), o => { R.offset = o; loadRefs(); });
        d.showModal();
        loadRefs();
    }

    function setRefsScope(scope) {
        R.scope = scope;
        R.offset = 0;
        loadRefs();
    }

    async function loadRefs() {
        const d = R.dlg, v = S.view;
        if (!d || !d.isConnected) return;
        const seq = ++R.seq;
        const fn = R.entity === 'functions';
        const qs = base(v);
        Object.entries({ id: R.sid, entity: R.entity, scope: R.scope, offset: R.offset, limit: R.size }).forEach(([k, x]) => qs.set(k, x));
        let res, data;
        try {
            res = await fetch(`/api/strings/cluster/refs?${qs}`);
            data = await res.json();
        } catch (e) { data = { error: 'Could not load.' }; res = { ok: false }; }
        if (seq !== R.seq || !d.isConnected) return;
        R.total = res.ok ? data.total : 0;
        const q = TableRenderers.stringFilterQuery(R.value);
        const open = R.scope === 'all' ? Nav.buildUIUrl(v.collection, [fn ? 'functions' : 'files']) + q : '';
        const seg = [['cluster', 'This cluster'], ['all', 'Collection']].map(([k, label]) => `<button type="button" aria-pressed="${R.scope === k}" onclick="ClusterStrings.setRefsScope('${k}')">${label}</button>`).join('');
        d.innerHTML = `<div style="padding:14px 16px; display:flex; flex-direction:column; gap:12px;">
            <div class="ui-dialog-head"><i class="fa-solid ${fn ? 'fa-code' : 'fa-file'}"></i><b>${fn ? 'Functions' : 'Files'} referencing</b>${res.ok ? `<span class="ui-chip">${data.total.toLocaleString()}</span>` : ''}
                <span class="end"><span class="ui-seg sm" role="group" aria-label="Scope">${seg}</span>
                ${open ? `<a class="ui-button sm ghost" href="${escapeAttr(open)}" onclick="document.querySelector('dialog.pool-dialog')?.close(); Nav.openPath(this.getAttribute('href'), event)" title="Open in the search view">Open <i class="fa-solid fa-arrow-up-right-from-square"></i></a>` : ''}
                <button type="button" class="ui-button sm icon ghost" title="Close" onclick="this.closest('dialog').close()"><i class="fa-solid fa-xmark"></i></button></span></div>
            <div>${TableRenderers.stringValueCell(R.value)}</div>
            ${res.ok ? `<div class="ui-scroll" style="max-height:60vh; overflow-y:auto;">${data.items.length ? listTable(data.items, R.entity, v.collection) : '<div class="ui-empty">None.</div>'}</div>
                ${data.total > R.size ? `<div style="display:flex; align-items:center; justify-content:center; gap:10px;">${window.Paging.controls({ offset: R.offset, total: data.total, size: R.size })}</div>` : ''}`
                : `<div class="ui-notice error"><i class="fa-solid fa-circle-xmark"></i><div>${escapeHtml(data.error || 'Could not load.')}</div></div>`}
        </div>`;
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

    return { available, toolsHtml, render, setBand, holders, refs, setRefsScope, mountNotable, openNotable };
})();
