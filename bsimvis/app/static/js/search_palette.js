/**
 * search_palette.js
 * The one search box, in the top bar (#top-search). Unified search across
 * batches, files, functions, clusters, tags, features, collections and pools
 * drops down under it; fans out server-side via /api/search/unified/stream —
 * no client-side index.
 *
 * Scopes (Tab or the scope chip cycles them):
 *  - list: the list view on screen registered itself with setList(); Enter
 *    filters it (its own `q` / apply function), the dropdown still shows
 *    results from everywhere below the "Filter <list>" row.
 *  - collection: the collection in the URL.
 *  - all: the whole instance.
 *
 * Results paint as they arrive: the endpoint emits NDJSON, one group per line,
 * cheap entity types first.
 */

window.SearchPalette = (function () {
    const KIND_META = {
        collections: { label: 'Collections', icon: 'fa-layer-group', color: '#ffab2e' },
        pools: { label: 'Pools', icon: 'fa-diagram-project', color: '#a78bfa' },
        batches: { label: 'Batches', icon: 'fa-boxes-stacked', color: '#60a5fa' },
        files: { label: 'Files', icon: 'fa-file-code', color: '#22c55e' },
        functions: { label: 'Functions', icon: 'fa-code', color: '#38bdf8' },
        strings: { label: 'Strings', icon: 'fa-font', color: '#e6db74' },
        function_strings: { label: 'Functions by string', icon: 'fa-font', color: '#e6db74' },
        features: { label: 'Features', icon: 'fa-fingerprint', color: '#f472b6' },
        function_clusters: { label: 'Function Clusters', icon: 'fa-bullseye', color: '#fb923c' },
        binary_clusters: { label: 'Binary Clusters', icon: 'fa-bullseye', color: '#f87171' },
        tags: { label: 'Tags', icon: 'fa-tags', color: '#facc15' }
    };

    const LIMIT = 5;    // first page per group; "See more" fetches LIMIT more of one kind
    let flat = [];      // rows in render order: result item, {more: groupIdx} or {apply: true}
    let groups = [];    // painted groups: {kind, items, more, loading}
    let lastQ = '';
    let cursor = 0;
    let seq = 0;        // request sequence, guards out-of-order responses
    let debounce = null;
    let inflight = null; // AbortController for the running stream
    let list = null;    // {label, q, apply(text), onKey(e, input), hint} from the list view on screen
    let scope = 'all';  // 'list' | 'coll' | 'all'
    let status = '';    // '', 'loading', 'empty', 'error:<msg>'
    let syntaxOpen = false;
    let held = false;   // the fan-out is not run yet; the dropdown proposes it
    const MIN_Q = 3;    // shorter queries are not searched live

    const $ = id => document.getElementById(id);

    function ctxColl() {
        const m = location.pathname.match(/^\/collections\/([^/]+)/);
        return m ? decodeURIComponent(m[1]) : null;
    }

    function scopes() {
        return [list && 'list', ctxColl() && 'coll', 'all'].filter(Boolean);
    }

    function scopeLabel(s) {
        return s === 'list' ? list.label : s === 'coll' ? ctxColl() : 'All';
    }

    /** Server-side scope of the unified results: a list's results come from everywhere. */
    function scopeArg() {
        return scope === 'coll' && ctxColl() ? `&collection=${encodeURIComponent(ctxColl())}` : '';
    }

    function renderScope() {
        const chip = $('top-search-scope'), input = $('top-search-input');
        if (!chip) return;
        if (!scopes().includes(scope)) scope = scopes()[0];
        chip.hidden = false;
        chip.textContent = scopeLabel(scope);
        chip.title = `${scope === 'list' ? 'Enter filters this list' : scope === 'coll' ? 'Searching this collection' : 'Searching everything'}. Tab switches scope.`;
        input.placeholder = scope === 'list' ? `Filter ${list.label.toLowerCase()}`
            : scope === 'coll' ? 'Search this collection' : 'Search everything';
        const chips = $('top-search-chips');
        if (chips) chips.innerHTML = scope === 'list' && list.chips ? list.chips : '';
    }

    function setScope(s) {
        scope = s;
        renderScope();
        const input = $('top-search-input');
        input.focus();
        run(input.value);
    }

    function cycleScope() {
        const all = scopes();
        setScope(all[(all.indexOf(scope) + 1) % all.length]);
    }

    /**
     * Called by a list view on every render (dashboard refreshData), null on
     * pages that list nothing. The box then defaults to that list.
     */
    function setList(opts) {
        const was = list && list.label;
        list = opts;
        if (opts && (opts.label !== was || scope !== 'list')) scope = 'list';
        if (!opts && scope === 'list') scope = ctxColl() ? 'coll' : 'all';
        if (!opts && !scopes().includes(scope)) scope = scopes()[0];
        const input = $('top-search-input');
        if (input && scope === 'list' && document.activeElement !== input) input.value = opts.q || '';
        if (input && !opts && was && document.activeElement !== input) input.value = '';
        renderScope();
    }

    /** The list's chips (file filters) change without a re-render of the list. */
    function setChips(html) {
        if (list) list.chips = html;
        renderScope();
    }

    function listValue() {
        const input = $('top-search-input');
        return scope === 'list' && input ? input.value : (list && list.q) || '';
    }

    function openDrop() {
        const d = $('top-search-drop');
        if (d) d.hidden = false;
    }

    function close() {
        const d = $('top-search-drop');
        if (d) d.hidden = true;
        if (inflight) inflight.abort();
        inflight = null;
    }

    function isOpen() {
        const d = $('top-search-drop');
        return !!d && !d.hidden;
    }

    function schedule(q) {
        clearTimeout(debounce);
        if (inflight) inflight.abort();     // stale as soon as the text changes
        debounce = setTimeout(() => run(q), 350);
    }

    async function run(q, force) {
        q = (q || '').trim();
        if (inflight) inflight.abort();     // a stale stream costs server work
        inflight = null;
        groups = [];
        lastQ = q;
        cursor = 0;
        openDrop();
        if (!q) { status = ''; held = false; render(); return; }
        // The fan-out scans every registry: not live in a list (Enter filters it) or on a short query.
        held = !force && (scope === 'list' || q.length < MIN_Q);
        if (held) { status = ''; render(); return; }

        const mine = ++seq;
        status = 'loading';
        render();
        const ctl = new AbortController();
        inflight = ctl;
        try {
            const res = await fetch(
                `/api/search/unified/stream?q=${encodeURIComponent(q)}&limit=${LIMIT}${scopeArg()}`, { signal: ctl.signal });
            if (!res.ok) throw new Error(`HTTP ${res.status}`);
            const reader = res.body.getReader();
            const decoder = new TextDecoder();
            let buf = '';
            for (;;) {
                const { value, done } = await reader.read();
                if (done) break;
                buf += decoder.decode(value, { stream: true });
                // Everything up to the last newline is a set of complete records.
                const lines = buf.split('\n');
                buf = lines.pop();
                for (const line of lines) {
                    if (!line.trim()) continue;
                    if (mine !== seq) return;   // a newer query already started
                    let msg;
                    try { msg = JSON.parse(line); } catch (_) { continue; }
                    // collections / pools are not scoped server-side
                    if (msg.type === 'group' && !(scope === 'coll' && (msg.kind === 'collections' || msg.kind === 'pools'))) appendGroup(msg);
                }
            }
        } catch (e) {
            if (e.name === 'AbortError' || mine !== seq) return;
            status = 'error:' + e.message;
            render();
            return;
        } finally {
            if (inflight === ctl) inflight = null;
        }
        if (mine !== seq) return;
        status = groups.length ? '' : 'empty';
        render();
    }

    const ORDER = ['binary_clusters', 'files', 'functions', 'function_clusters', 'tags', 'strings',
        'function_strings', 'batches', 'features', 'collections', 'pools'];
    const rank = (k) => { const i = ORDER.indexOf(k); return i < 0 ? ORDER.length : i; };

    /** Appends one streamed group, keeping the current selection where it is. */
    function appendGroup(g) {
        if (!g.items || !g.items.length) return;
        groups.push({ kind: g.kind, items: g.items, views: g.views || [], more: g.items.length >= LIMIT, loading: false });
        // Display order, whatever order the stream delivers in (cheap kinds arrive first).
        groups.sort((x, y) => rank(x.kind) - rank(y.kind));
        render();
    }

    /** Repaints the dropdown from the current state; indices shift when a group grows. */
    function render() {
        const box = $('top-search-drop');
        if (!box) return;
        flat = [];
        let html = '';
        if (scope === 'list') {
            flat.push({ apply: true });
            html += `<div class="drop-label">Enter filters this list</div>
                <div class="drop-row" data-idx="0"><i class="fa-solid fa-filter"></i><div><div class="t">${lastQ
                    ? `Filter <b>${escapeHtml(list.label)}</b> for “${escapeHtml(lastQ)}”`
                    : `Show all <b>${escapeHtml(list.label)}</b>`}</div></div></div>`;
        }
        if (!lastQ) {
            html += (scope === 'list' && list.hint) || hint();
        } else if (held) {
            if (scope === 'list') {
                flat.push({ search: true });
                html += `<div class="drop-row" data-idx="1"><i class="fa-solid fa-magnifying-glass"></i><div><div class="t">Search everywhere for “${escapeHtml(lastQ)}”</div><div class="s">Slow on large instances</div></div></div>`;
            } else html += `<div class="drop-note">Type ${MIN_Q}+ characters to search.</div>`;
        } else {
            if (groups.length) html += `<div class="drop-label">${scope === 'coll' ? escapeHtml(ctxColl()) : 'Everywhere'}${scope === 'list' ? ' <span class="end">Tab: scope</span>' : ''}</div>`;
            html += groups.map((g, gi) => {
                const meta = KIND_META[g.kind] || { label: g.kind, icon: 'fa-circle', color: 'var(--accent)' };
                let h = `<div class="drop-label" style="--c:${meta.color}"><span>${escapeHtml(meta.label)}</span>${viewLinks(g, meta)}</div>`;
                h += g.items.map(it => { flat.push(it); return rowHtml(it, flat.length - 1, meta); }).join('');
                if (g.more) {
                    flat.push({ more: gi });
                    h += `<div class="drop-row" data-idx="${flat.length - 1}"><i class="fa-solid fa-angle-down"></i><div><div class="s">${g.loading
                        ? 'Loading…' : `See more ${escapeHtml(meta.label.toLowerCase())}`}</div></div></div>`;
                }
                return h;
            }).join('');
            if (status === 'loading') html += `<div class="drop-note"><i class="fa-solid fa-spinner fa-spin"></i> Searching…</div>`;
            else if (status === 'empty') html += `<div class="drop-note">No results for “${escapeHtml(lastQ)}”.</div>`;
            else if (status.startsWith('error:')) html += `<div class="drop-note">Search failed: ${escapeHtml(status.slice(6))}</div>`;
        }
        html += `<div class="drop-foot"><span><b>↑↓</b> move</span><span><b>Enter</b> open</span><span><b>Ctrl+Enter</b> new tab</span><span><b>Tab</b> scope</span></div>`;
        box.innerHTML = html;
        if (cursor >= flat.length) cursor = 0;
        highlight();
    }

    /** Refetches one kind with a bigger limit (each route pages from 0) and keeps the new tail. */
    async function loadMore(gi) {
        const g = groups[gi];
        if (!g || g.loading) return;
        const mine = seq, shown = g.items.length, want = shown + LIMIT;
        g.loading = true;
        render();
        try {
            const res = await fetch(`/api/search/unified?q=${encodeURIComponent(lastQ)}&kind=${encodeURIComponent(g.kind)}&limit=${want}${scopeArg()}`);
            if (!res.ok) throw new Error(`HTTP ${res.status}`);
            const data = await res.json();
            if (mine !== seq) return;
            const all = ((data.groups || []).find(x => x.kind === g.kind) || {}).items || [];
            g.items = g.items.concat(all.slice(shown));
            const v = ((data.groups || []).find(x => x.kind === g.kind) || {}).views;
            if (v && v.length) g.views = v;
            g.more = all.length >= want;
        } catch (e) {
            if (mine !== seq) return;
            g.more = false;
        }
        g.loading = false;
        render();
    }

    /** "Files in A · B": one link per collection with hits, to that collection's full list view. */
    function viewLinks(g, meta) {
        // Only same-origin collection paths; anything else from the server is dropped.
        const ok = g.views.filter(v => typeof v.url === 'string' && v.url.startsWith('/collections/'));
        if (!ok.length) return '';
        const links = ok.map(v => `<a href="${escapeHtml(v.url)}" onclick="SearchPalette.go(event, this)"
            title="Open the ${escapeHtml(meta.label.toLowerCase())} view">${escapeHtml(v.collection)}</a>`);
        return `<span class="end">in ${links.join(' · ')} →</span>`;
    }

    function go(e, a) {
        if (e.ctrlKey || e.metaKey || e.shiftKey || e.button === 1) return; // browser opens a new tab
        e.preventDefault();
        close();
        $('top-search-input')?.blur();
        const url = a.getAttribute('href');
        if (window.Nav) Nav.openPath(url, null); else window.location.href = url;
    }

    function rowHtml(it, idx, meta) {
        return `<div class="drop-row" data-idx="${idx}" style="--c:${meta.color}">
            <i class="fa-solid ${meta.icon}"></i>
            <div><div class="t">${escapeHtml(it.title || '')}</div><div class="s">${escapeHtml(it.subtitle || '')}</div></div>
        </div>`;
    }

    const EXAMPLES = ['mirai', 'tag:mirai', 'name:busybox', 'md5:b7680c69', 'cluster:gafgyt',
        'string:"/bin/busybox"', 'tag:yara:mirai name:arm', '"tag:mirai"'];
    const SYNTAX = [
        ['word', 'Names, MD5s, cluster names'],
        ['tag:x', 'Tag (file or function)'],
        ['name:x', 'File or function name'],
        ['md5:x', 'File MD5'],
        ['cluster:x', 'Cluster name'],
        ['string:x', 'Strings in the binary'],
        ['field:x', 'Any indexed field'],
        ['a b', 'Both (AND)'],
        ['x*', 'Wildcard'],
        ['"a b"', 'Literal phrase'],
        ['"a \\"b\\""', 'Quote inside a phrase'],
    ];

    function hint() {
        const chip = (q) => `<code class="palette-ex" data-q="${escapeHtml(q)}">${escapeHtml(q)}</code>`;
        const rows = SYNTAX.map(([k, v]) => `<tr><td><code>${escapeHtml(k)}</code></td><td class="dim">${escapeHtml(v)}</td></tr>`).join('');
        return `<div class="drop-note"><div class="ui-row" style="gap:6px; align-items:center;">${EXAMPLES.map(chip).join('')}
                <button type="button" class="ui-button sm ghost palette-syntax end" aria-expanded="${syntaxOpen}"><i class="fa-solid fa-circle-question"></i> Syntax</button></div>
            ${syntaxOpen ? `<table class="ui-table compact" style="margin-top:8px; width:auto;">${rows}</table>` : ''}
        </div>`;
    }

    function escapeHtml(s) {
        return String(s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
    }

    function highlight() {
        document.querySelectorAll('#top-search-drop .drop-row').forEach(row => {
            const on = Number(row.dataset.idx) === cursor;
            row.classList.toggle('on', on);
            if (on) row.scrollIntoView({ block: 'nearest' });
        });
    }

    function onKey(e) {
        const input = e.currentTarget;
        // Keys the box handles must not reach the page behind it: the table
        // selection layer listens on window and would take arrow keys.
        const handled = () => { e.preventDefault(); e.stopPropagation(); };
        if (scope === 'list' && list.onKey && (!isOpen() || cursor === 0) && list.onKey(e, input)) { handled(); return; }
        if (e.key === 'Escape') { handled(); close(); input.blur(); return; }
        if (e.key === 'Tab' && !e.shiftKey && scopes().length > 1) { handled(); cycleScope(); return; }
        if (e.key === 'ArrowDown') { handled(); if (!isOpen()) run(input.value); else if (flat.length) { cursor = (cursor + 1) % flat.length; highlight(); } }
        else if (e.key === 'ArrowUp') { handled(); if (flat.length) { cursor = (cursor - 1 + flat.length) % flat.length; highlight(); } }
        else if (e.key === 'Enter') { handled(); open(isOpen() ? cursor : 0, e); }
    }

    function open(idx, event) {
        const it = flat[idx];
        if (it && it.search) { run(lastQ, true); return; }
        if (scope === 'list' && (!it || it.apply)) {
            close();
            list.apply($('top-search-input').value);
            return;
        }
        if (!it) return;
        if (it.more !== undefined) { loadMore(it.more); return; }
        close();
        $('top-search-input').blur();
        if (event && (event.ctrlKey || event.metaKey)) { window.open(it.url, '_blank'); return; }
        if (window.Nav) Nav.openPath(it.url, null);
        else window.location.href = it.url;
    }

    /** Focuses the box. opts.collection picks the collection scope. */
    function show(initial, opts) {
        const input = $('top-search-input');
        if (!input) return;
        if (opts && opts.collection && scopes().includes('coll')) scope = 'coll';
        renderScope();
        if (initial !== undefined) input.value = initial;
        input.focus();
        input.select();
        run(input.value);
    }

    function init() {
        const input = $('top-search-input');
        if (!input || input.dataset.ready) return;
        input.dataset.ready = '1';
        input.addEventListener('input', () => schedule(input.value));
        input.addEventListener('keydown', onKey);
        input.addEventListener('focus', () => run(input.value));
        input.addEventListener('blur', () => setTimeout(() => { if (document.activeElement !== input) close(); }, 150));
        $('top-search-scope').addEventListener('mousedown', e => { e.preventDefault(); cycleScope(); });
        $('top-search-clear').addEventListener('mousedown', e => {
            e.preventDefault();
            const had = scope === 'list' && (list.q || '');
            input.value = '';
            if (had) { close(); list.apply(''); return; }
            input.focus();
            run('');
        });
        const drop = $('top-search-drop');
        // mousedown keeps focus in the input, so blur does not close the drop first.
        drop.addEventListener('mousedown', e => {
            if (e.target.closest('a')) return;
            e.preventDefault();
            const ex = e.target.closest('.palette-ex'), sx = e.target.closest('.palette-syntax'), fx = e.target.closest('[data-field]');
            if (sx) { syntaxOpen = !syntaxOpen; render(); return; }
            if (ex) { input.value = ex.dataset.q; run(input.value); return; }
            if (fx && list && list.onField) { list.onField(fx.dataset.field, input); return; }
            const row = e.target.closest('.drop-row');
            if (row) open(Number(row.dataset.idx), e);
        });
        renderScope();
    }

    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init); else init();

    document.addEventListener('keydown', (e) => {
        if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k') {
            e.preventDefault();
            show();
        }
    });

    return { show, close, open, isOpen, go, setList, setChips, listValue };
})();
