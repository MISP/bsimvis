/**
 * Function cards: the coloured signature, the facts rail, the code preview and the
 * Overview cards shared by the function page and the function cluster Overview.
 * Read-only renderers that return HTML; the views fetch and bind.
 */
window.FnCards = {
    // ── shared bits ─────────────────────────────────────────────────────
    head(icon, title, count, end = '') {
        return `<div class="ui-panel-head"><span class="ui-ico"><i class="${icon}"></i></span><b>${escapeHtml(title)}</b>${count !== undefined && count !== null ? `<span class="ui-chip">${escapeHtml(String(count))}</span>` : ''}<span class="end">${end}</span></div>`;
    },
    btn(label, onclick, title = '') {
        return `<button type="button" class="ui-button sm ghost" onclick="${onclick}"${title ? ` title="${escapeAttr(title)}"` : ''}>${label}</button>`;
    },
    panel(id, html, cls = '') { return `<div class="ui-panel ${cls}" id="${id}">${html}</div>`; },
    empty(text) { return `<div class="ui-empty">${escapeHtml(text)}</div>`; },
    day(ms) { return new Date(ms).toISOString().slice(0, 10); },

    /** Render the stored signature with the code view's token colours. */
    sigTokens(meta) {
        const name = fnName(meta) || 'unknown';
        const sig = formatSigComponent(meta?.namespace, meta?.return_type, name, meta?.parameters);
        const params = sig.params.length ? sig.params : ['void'];
        return `<span class="token token-type">${escapeHtml(sig.ret)}</span> <span class="token token-func_call">${sig.ns ? `${escapeHtml(sig.ns)}::` : ''}${escapeHtml(name)}</span>(<span class="token token-type">${params.map(escapeHtml).join(', ')}</span>)`;
    },

    // ── facts rail ──────────────────────────────────────────────────────
    STATS: [
        ['bytes', m => m.size_bytes, 'Function size in bytes'],
        ['instructions', m => m.instruction_count ?? m.instructions_count],
        ['blocks', m => m.basic_blocks_count, 'Basic blocks'],
        ['complexity', m => m.cyclomatic_complexity, 'Cyclomatic complexity: independent paths through the function'],
        ['features', m => m.bsim_features_count, 'BSim features'],
        ['calls', m => `${(m.callers || []).length} / ${(m.callees || []).length}`, 'Callers / callees'],
    ],
    stats(m) {
        const cells = this.STATS.map(([label, get, tip]) => {
            const v = get(m);
            if (v === undefined || v === null || v === '') return '';
            return `<div class="ui-stat"${tip ? ` title="${escapeAttr(tip)}"` : ''}><b>${escapeHtml(typeof v === 'number' ? v.toLocaleString() : String(v))}</b><span>${label}</span></div>`;
        }).join('');
        return `<div class="ui-stats fn-stats">${cells}</div>`;
    },

    _callRow(t, dir, coll) {
        const f = { ...t, function_name: t.name || t.function_name, function_id: t.id || t.function_id, entrypoint_address: t.entrypoint || t.entrypoint_address, collection: coll };
        return `<div title="${dir === '←' ? 'Caller' : 'Callee'}"><span class="ui-muted">${dir}</span><div class="fo-t">${EntityRenderer.renderFunction(f, { showActions: false, noNav: !!t.is_external })}</div></div>`;
    },
    calls(m, coll, end = '') {
        const callers = m.callers || [], callees = m.callees || [], max = 8;
        const rows = [...callers.slice(0, max).map(t => this._callRow(t, '←', coll)), ...callees.slice(0, max).map(t => this._callRow(t, '→', coll))].join('');
        const rest = Math.max(0, callers.length - max) + Math.max(0, callees.length - max);
        const body = callers.length || callees.length
            ? `<div class="fo-list">${rows}</div>${rest ? `<div class="ui-muted">+${rest} more</div>` : ''}`
            : this.empty('No calls.');
        return this.head('fa-solid fa-right-left', 'Calls', callers.length + callees.length, end) + body;
    },

    tags(m, fid) {
        const html = window.EntityRenderer ? EntityRenderer.renderTag('function', fid, m.tags || [], m.user_tags || []) : '';
        const cl = (m.clusters || []).length && window.EntityRenderer ? EntityRenderer.renderClusterCard(m.clusters) : '';
        return this.head('fa-solid fa-tags', 'Tags') + `<div class="fo-chips">${html}${cl}</div>`;
    },

    notes(fid, m) {
        const n = (m.note_owners || []).length;
        return this.head('fa-regular fa-note-sticky', 'Notes', n || undefined, this.btn('Open', `window.showNotes && showNotes(${escapeAttr(jsString(fid))}, true)`, 'Open the notes panel'))
            + (n ? `<div class="ui-muted">${escapeHtml((m.note_owners || []).join(', '))}</div>` : '');
    },

    rail(m, fid, coll) {
        return `${this.stats(m)}${this.panel('fn-rail-calls', this.calls(m, coll))}${this.panel('fn-rail-tags', this.tags(m, fid))}${this.panel('fn-rail-notes', this.notes(fid, m))}`;
    },

    // ── code preview ────────────────────────────────────────────────────
    PREVIEW: 14,
    GROW_MAX: 600, // ponytail: past this the preview hands over to the virtualized Code tab
    lines(rows) {
        return rows.map(row => `<div class="code-line"><div class="gutter" contenteditable="false"><div class="line-num">${Number(row.line_idx)}</div></div><div class="line-content">${row.tokens.map(t => window.renderTokenHtml(t, { inlineHoverHandlers: false })).join('')}</div></div>`).join('');
    },
    /** opts: { id, title, open: js for Open, copy: js for Copy } */
    codePreview(rows, opts = {}) {
        const n = rows.length, cut = n > this.PREVIEW;
        const grow = cut ? `<div class="fn-peek-fade"><button type="button" class="ui-button sm primary" onclick="FnCards.grow(this, ${escapeAttr(jsString(opts.id))}, ${escapeAttr(jsString(opts.open || ''))})">Full code</button></div>` : '';
        const end = `${opts.copy ? this.btn('Copy', opts.copy, 'Copy code with colours') : ''}${opts.open ? this.btn('Open', opts.open, opts.openTitle || 'Open the Code tab') : ''}`;
        return `${this.head('fa-solid fa-code', opts.title || 'Code', cut ? `${this.PREVIEW} / ${n}` : n, end)}
            <div class="fn-peek${cut ? ' cut' : ''}" id="${escapeAttr(opts.id)}-peek"><div class="c-code-container">${this.lines(rows.slice(0, this.PREVIEW))}</div>${grow}</div>`;
    },
    _rows: {},
    setRows(id, rows) { this._rows[id] = rows; },
    grow(btn, id, openJs) {
        const rows = this._rows[id] || [];
        if (rows.length > this.GROW_MAX && openJs) { new Function(openJs)(); return; }
        const box = document.getElementById(`${id}-peek`);
        if (!box) return;
        box.classList.remove('cut');
        box.querySelector('.c-code-container').innerHTML = this.lines(rows);
        btn.parentElement.remove();
        if (window.applyLocks) window.applyLocks(box);
    },

    // ── cluster tree ────────────────────────────────────────────────────
    /** The function's best cluster: the deepest (smallest) one, stability breaking ties. */
    best(clusters) {
        return [...(clusters || [])].sort((a, b) => (a.member_count || 0) - (b.member_count || 0) || (b.cluster_stability || 0) - (a.cluster_stability || 0))[0] || null;
    },
    /** slice: /api/cluster/list?slice= results (the best cluster, its ancestors and a few children), as the cluster page's tree rows. */
    tree(slice, best) {
        const head = this.head('fa-solid fa-sitemap', 'Cluster tree', undefined, best ? this.btn('Open', `openCluster(${escapeAttr(jsString(best.cluster_uuid))}, false, event)`, 'Open the best cluster') : '');
        if (!best) return head + this.empty('Not in a cluster.');
        if (!slice || !slice.length) return head + '<div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i></div>';
        const byId = new Map(slice.map(c => [String(c.cluster_id), c]));
        const kids = new Map();
        slice.forEach(c => { if (c.parent != null && byId.has(String(c.parent))) (kids.get(String(c.parent)) || kids.set(String(c.parent), []).get(String(c.parent))).push(c); });
        const roots = slice.filter(c => c.parent == null || !byId.has(String(c.parent)));
        const bestId = String(best.cluster_id), rows = [];
        const walk = (c, d) => {
            const id = String(c.cluster_id), name = c.cluster_name || `Cluster #${c.cluster_id}`, has = (kids.get(id) || []).length > 0;
            const caret = has ? '<i class="fa-solid fa-caret-down bsim-caret"></i>' : c.has_children ? '<i class="fa-solid fa-caret-right bsim-caret"></i>' : '<div class="bsim-caret"></div>';
            rows.push(`<div class="bsim-node${id === bestId ? ' selected' : ''}" title="${escapeAttr(id === bestId ? `${name} (the deepest cluster holding this function)` : name)}" style="padding-left:${12 + d * 16}px;" onclick="openCluster(${escapeAttr(jsString(c.cluster_uuid))}, false, event)">
                ${caret}<i class="fa-solid fa-bullseye cl-node-ico"></i><span class="bsim-node-label">${escapeHtml(name)}</span>
                ${c.cohesion_score != null ? `<span class="bsim-node-count" style="margin-left:8px;" title="Cohesion">${Number(c.cohesion_score).toFixed(2)}</span>` : ''}<span class="bsim-node-count" title="Functions">${Number(c.count || 0).toLocaleString()}</span></div>`);
            (kids.get(id) || []).sort((a, b) => (b.count || 0) - (a.count || 0)).forEach(k => walk(k, d + 1));
        };
        roots.forEach(r => walk(r, 0));
        return head + `<div class="bsim-tree" style="margin:0 -16px;">${rows.join('')}</div>`;
    },

    // ── cluster timeline ────────────────────────────────────────────────
    /** ctx: /api/function/context `cluster`; withFile: mark this file and say where it lands. */
    _tl: {},
    /** ctx: /api/function/context `cluster`; host: the panel's element id (the date switch redraws it); withFile marks this file. */
    timeline(ctx, withFile, host, field) {
        const head = (extra) => this.head('fa-solid fa-clock-rotate-left', 'Timeline', ctx && ctx.files ? `${ctx.files} files` : undefined, extra);
        const tl = (ctx && ctx.timeline) || {};
        if (!UI.Timeline.fields(tl).length) return head('') + this.empty('No dated member files.');
        field = tl[field] ? field : UI.Timeline.pick(tl);
        FnCards._tl[host] = { ctx, withFile };
        const t = tl[field], own = withFile ? ((ctx.file || {})[field] || {}).first : null;
        let chip = '', marks = [];
        if (own) {
            const before = (t.days || []).reduce((s, [d, n]) => s + (d < own - own % UI.Timeline.DAY ? n : 0), 0), share = before / Math.max(t.n, 1);
            const months = Math.round((own - t.first) / (30 * UI.Timeline.DAY));
            const tip = `${UI.Timeline.day(own)}: ${before} of ${t.n} member files are dated before this file; the cluster starts ${months} months earlier`;
            marks = [{ t: own, label: 'this file', tip }];
            chip = share >= 0.75 && months >= 3 ? `<span class="ui-chip run" title="${escapeAttr(tip)}">old code</span>` : share <= 0.25 ? `<span class="ui-chip ok" title="${escapeAttr(tip)}">early</span>` : '';
        }
        const seg = UI.Timeline.seg(tl, field, `FnCards.tlSet.bind(null,'${host}')`);
        return `${head(chip + seg)}${UI.Timeline.chart(t, marks)}${ctx.sampled ? '<div class="ui-muted" title="Large cluster: a random sample of its members">sampled</div>' : ''}`;
    },
    tlSet(host, field) {
        const s = FnCards._tl[host], el = document.getElementById(host);
        if (s && el) el.innerHTML = FnCards.timeline(s.ctx, s.withFile, host, field);
    },

    // ── similar + spread ────────────────────────────────────────────────
    other(p, fid) {
        const a = p.id1 === fid || String(p.id1).endsWith(fid);
        return { id: a ? p.id2 : p.id1, name: a ? p.name2 : p.name1, meta: (a ? p.meta2 : p.meta1) || {} };
    },
    similar(items, fid, total, openJs) {
        const head = this.head('fa-solid fa-clone', 'Similar', total, openJs ? this.btn(`All`, openJs, 'Open the Similar tab') : '');
        if (!items.length) return head + this.empty('No stored matches.');
        return head + `<div class="fo-list">${items.slice(0, 5).map(p => {
            const o = this.other(p, fid), sc = Number(p.score || 0);
            const parts = String(o.id).split(':'), off = parts[0] === 'idx' ? 1 : 0, md5 = parts[2 + off], coll = o.meta.collection || parts[off];
            const f = { ...o.meta, function_name: o.name, function_id: o.id, entrypoint_address: parts[3 + off], file_md5: md5, collection: coll };
            return `<div class="fo-srow"><b style="color:var(--success); cursor:pointer;" title="Diff against this function" onclick="openDiffDirectly(${escapeAttr(jsString(p.id1))}, ${escapeAttr(jsString(p.name1 || ''))}, ${escapeAttr(jsString(p.id2))}, ${escapeAttr(jsString(p.name2 || ''))}, event)">${sc.toFixed(2)}</b>
                <div class="fo-t">${EntityRenderer.renderFunction(f, { showActions: false })}</div>
                <span style="flex:0 1 36%; min-width:0; overflow:hidden; text-overflow:ellipsis; white-space:nowrap;">${EntityRenderer.renderFileName(o.meta.file_name, md5, coll)}</span></div>`;
        }).join('')}</div>`;
    },
    spread(items, fid) {
        const head = this.head('fa-solid fa-chart-simple', 'Spread');
        if (!items.length) return head + this.empty('No matches.');
        const files = new Set(), arch = new Map(), fam = new Map();
        items.forEach(p => {
            const o = this.other(p, fid), m = o.meta;
            const md5 = String(o.id).split(':func:')[1]?.split(':')[0];
            if (!md5 || files.has(md5)) return;
            files.add(md5);
            const a = String(m.language_id || m.architecture || '?').split(':').slice(0, 3).join(':');
            arch.set(a, (arch.get(a) || 0) + 1);
            (m.file_tags || []).filter(t => /^(family|malware|mb|mwdb):/.test(t)).slice(0, 1).forEach(t => fam.set(t, (fam.get(t) || 0) + 1));
        });
        const rows = [...(fam.size ? fam : arch)].sort((a, b) => b[1] - a[1]).slice(0, 5);
        const max = Math.max(...rows.map(r => r[1]), 1);
        return head + `<div class="fo-list">${rows.map(([k, n]) => `<div><span class="fo-t" title="${escapeAttr(k)}">${escapeHtml(k)}</span><span class="fo-score"><i style="width:${Math.round(100 * n / max)}%"></i></span><span class="ui-muted">${n}</span></div>`).join('')}</div>
            <div class="ui-muted" title="Over the matches loaded here">${files.size} files · ${arch.size} arch</div>`;
    },

    // ── origin, strings, capabilities, features ─────────────────────────
    origin(o, m) {
        const head = this.head('fa-solid fa-book', 'Origin');
        if (!o) return head + this.empty('Not loaded.');
        const kind = { library: ['library', 'ok', 'Tagged as library code'], bundle: ['bundle', 'warn', 'Tagged as bundled third-party or known malware code'], original: ['own', '', 'No library or bundle tag'] }[o.kind] || ['own', '', ''];
        const libs = [...(m.tags || []), ...(m.user_tags || [])].filter(t => /^(lib|stdlib|origin|fid):/.test(t)).slice(0, 4);
        const fidChip = o.funcid_hash ? `<span class="ui-chip" title="Functions sharing this FunctionID hash in the collection">FID ×${Number(o.funcid_bucket || 0)}</span>` : '<span class="ui-chip" title="No FunctionID hash stored">no FID</span>';
        return head + `<div class="fo-chips"><span class="ui-chip ${kind[1]}" title="${escapeAttr(kind[2])}">${kind[0]}</span>${fidChip}${libs.map(t => `<span class="ui-chip sq">${escapeHtml(t)}</span>`).join('')}</div>`;
    },
    strings(list, openJs) {
        const head = this.head('fa-solid fa-quote-right', 'Strings', list ? list.length : undefined, openJs ? this.btn('All', openJs, 'Open the Strings tab') : '');
        if (!list) return head + '<div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i></div>';
        if (!list.length) return head + this.empty('No strings.');
        return head + `<div class="fo-list">${list.slice(0, 5).map(s => `<div><a href="#" class="fo-t fo-str mono" title="${escapeAttr(s.value || '')} (open in Strings)" onclick="${openJs || ''}; return false;">${escapeHtml(s.value || '')}</a><span class="mono dim">${escapeHtml(s.address || s.addr || '')}</span></div>`).join('')}</div>`;
    },
    CAPS: /^(capa|yara|mbc|mitre|attack|category|severity):/,
    caps(m) {
        const list = [...new Set([...(m.tags || []), ...(m.user_tags || [])])].filter(t => this.CAPS.test(t));
        return this.head('fa-solid fa-shield-halved', 'Capabilities', list.length || undefined)
            + (list.length ? `<div class="fo-chips">${list.slice(0, 12).map(t => `<span class="ui-chip sq" title="${escapeAttr(t)}">${escapeHtml(t)}</span>`).join('')}</div>` : this.empty('No capa or YARA hits.'));
    },
    // ── file summary (diff page handles) ────────────────────────────────
    /** The family cluster's timeline with this file's date on it: a dot on a line plus its rank. */
    _where(f, c) {
        const tl = c && c.timeline && (c.timeline.first_seen || c.timeline.entry_date);
        const own = FileOverview.ms(f.first_seen) || FileOverview.ms(f.entry_date);
        if (!tl || !own || tl.last <= tl.first) return null;
        const before = (tl.days || []).reduce((s, [d, n]) => s + (d < own - own % 86400000 ? n : 0), 0);
        return { pos: Math.max(0, Math.min(1, (own - tl.first) / (tl.last - tl.first))), pct: Math.round(100 * before / Math.max(tl.n, 1)), day: this.day(own) };
    },
    FS_TIPS: { Verdict: 'Best family evidence: inferred tag, intel, AV label or cluster', Code: 'Functions by origin', Family: 'Closest file cluster, and this file\'s date among its members', Behaviours: 'Top capa behaviours', Function: 'The compared function in this file', Notes: 'Notes and bookmarks on this file' },
    /** s: { side, file, clusters, inferredMeta, comp, fn: { origin, callers, lane? }, collection } -> HTML of one handle panel. */
    fileSummary(s) {
        const f = s.file;
        if (!f) return `<div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i></div>`;
        const v = FileOverview.verdictOf(f, s.clusters, s.inferredMeta);
        const sec = (t, body) => `<div class="fs-sec" title="${escapeAttr(this.FS_TIPS[t] || '')}"><div class="fs-t">${t}</div>${body}</div>`;
        const fmt = (f.file_format || {})['Executable Format'] || f.filetype || '';
        const arch = String(f.language_id || '').split(':').slice(0, 3).join(':');
        const chips = [fmt, arch, f.file_size ? `${Math.round(f.file_size / 1024).toLocaleString()} KB` : ''].filter(Boolean).map(x => `<span class="ui-chip sq">${escapeHtml(x)}</span>`).join('');
        const ev = [...v.yara.slice(0, 2), ...v.av.slice(0, 1), ...(v.found || []).map(([k, c]) => c.family || k)].slice(0, 3).map(t => `<span class="ui-chip sq">${escapeHtml(t)}</span>`).join('');
        const c = s.comp;
        const mix = c && c.total ? (() => {
            const o = c.origin, pc = n => Math.round(100 * n / c.total);
            return `<div class="fo-bar"><i style="width:${pc(o.library)}%; background:var(--info);"></i><i style="width:${pc(o.bundle)}%; background:var(--warning);"></i><i style="width:${pc(o.original)}%; background:var(--dim);"></i></div><div class="ui-muted" title="Library / bundle / own functions">${pc(o.library)}% lib · ${pc(o.bundle)}% bundle · ${pc(o.original)}% own</div>`;
        })() : '<div class="ui-muted">-</div>';
        const top = v.topCluster, w = this._where(f, top);
        const fam = top ? `<div><a href="#" onclick="openCluster(${escapeAttr(jsString(top.cluster_uuid))}, true, event, ${escapeAttr(jsString(top.axis || 'overall'))}); return false;">${escapeHtml(top.cluster_name || UI.shortId(top.cluster_uuid))}</a> <span class="ui-muted">${Number(top.member_count || 0)} files</span></div>
            ${w ? `<div class="fs-line" title="${escapeAttr(`Older than ${w.pct}% of the cluster's files`)}"><i style="left:${(w.pos * 100).toFixed(0)}%"></i></div><div class="ui-muted">${w.day} · ${w.pct}%</div>` : ''}` : '<div class="ui-muted">No cluster</div>';
        const beh = c && (c.behaviors || []).length ? `<div class="fo-chips">${c.behaviors.slice(0, 3).map(b => `<span class="ui-chip sq" title="${escapeAttr(b.tag)}">${escapeHtml(b.tag.replace(/^[a-z]+:/, ''))}</span>`).join('')}</div>` : '<div class="ui-muted">-</div>';
        const fn = s.fn ? `<div>${[s.fn.origin === 'original' ? 'own' : s.fn.origin, `${s.fn.callers} callers`].filter(Boolean).join(' · ')}</div>` : '<div class="ui-muted">-</div>';
        const notes = (f.note_owners || []).length;
        const star = (f.user_tags || []).includes('bookmark');
        return `<div class="fs-head"><span class="ui-chip" style="--c:${s.side === 'A' ? 'var(--accent)' : 'var(--token-address)'};">${s.side}</span><span class="fo-t" style="display:flex;">${EntityRenderer.renderFileName(f.file_name, f.file_md5, s.collection)}</span></div>
            <div class="fo-chips">${chips}</div>
            ${sec('Verdict', `<div class="fs-fam" data-fam="${escapeAttr(v.line)}">${escapeHtml(v.line)}</div><div class="ui-muted">${escapeHtml(v.sub.split(',')[0])}</div><div class="fo-chips">${ev}</div>`)}
            ${sec('Code', mix)}${sec('Family', fam)}${sec('Behaviours', beh)}${sec('Function', fn)}
            ${sec('Notes', `<div class="ui-muted">${notes || star ? [notes ? `${notes} note${notes === 1 ? '' : 's'}` : '', star ? '★' : ''].filter(Boolean).join(' · ') : 'none'}</div>`)}`;
    },

    features(m, fid) {
        const n = m.bsim_features_count, u = m.bsim_unique_features_count;
        return this.head('fa-solid fa-fingerprint', 'Features', undefined, this.btn('Open', `navigateToFeatures(${escapeAttr(jsString(fid))}, event)`, 'Open the features view'))
            + `<div class="ui-stats fn-stats"><div class="ui-stat"><b>${escapeHtml(String(n ?? '-'))}</b><span>features</span></div><div class="ui-stat"><b>${escapeHtml(String(u ?? '-'))}</b><span>unique</span></div></div>`;
    },
};
