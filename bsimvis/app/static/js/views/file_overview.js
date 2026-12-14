/**
 * File view Overview cards, under the stats strip. Answers, in order: what is
 * it (verdict + evidence), what is it made of (code mix), how is it tagged,
 * where does it sit in time and in its clusters, and what should I open next
 * (functions, strings, closest files, intel).
 *
 * Reuses the app's own renderers: tag badges (`renderTagEditor`), cluster pills
 * and tooltips (`EntityRenderer.renderClusterCard`), function rows with code
 * preview (`EntityRenderer.renderFunction`), file names (`renderFileName`).
 * Read-only; Intel only shows what is cached.
 */
const FileOverview = {
    TAG_GROUPS: [
        ['Detections', ['yara', 'av', 'packer', 'ruleset']],
        ['Capabilities', ['capa', 'mitre', 'mbc', 'category']],
        ['Origin', ['origin', 'fid', 'bsim', 'boilerplate', 'pkg', 'malware', 'lib', 'stdlib', 'bundle']],
        ['Network', ['ip', 'domain', 'url']],
    ],
    SOURCES: { mb: 'MalwareBazaar', mwdb: 'MWDB', vt: 'VirusTotal', kunai: 'Kunai' },
    STRING_HUE: { exploit: 'var(--danger)', dropper: 'var(--danger)', url: 'var(--info)', ip: 'var(--warning)', domain: 'var(--info)', registry: 'var(--warning)', cmd: 'var(--warning)', ua: 'var(--dim)', path: 'var(--dim)', rule: 'var(--ok)' },

    async render(fv, host) {
        this.fv = fv;
        this.comp = undefined;
        this.intel = {};
        this.tlPick = null;
        const f = fv.file, coll = fv.params.collection || '', md5 = f.file_md5;
        host.innerHTML = `
            <div class="fo-grid fo-two"><div class="ui-panel" id="fo-verdict"></div><div class="ui-panel" id="fo-mix"></div></div>
            <div class="ui-panel" id="fo-tags"></div>
            <div class="fo-grid fo-two"><div class="ui-panel" id="fo-timeline"></div><div class="ui-panel" id="fo-clusters"></div></div>
            <div class="fo-grid">${['functions', 'strings', 'similar', 'intel'].map(k => `<div class="ui-panel" id="fo-${k}"></div>`).join('')}</div>`;
        this.host = host;
        this.alive = () => fv.file === f && fv.container;

        this.drawVerdict();
        this.drawMix();
        this.drawTags();
        this.drawTimeline();
        this.drawClusters();
        for (const [k, icon, title, tab] of [['functions', 'fa-list', 'Notable functions', 'functions'], ['strings', 'fa-quote-right', 'Notable strings', 'strings'], ['similar', 'fa-code-compare', 'Closest files', 'neighbors'], ['intel', 'fa-globe', 'External intel', 'intel']]) {
            this.set(`fo-${k}`, this.head(`fa-solid ${icon}`, title, tab) + '<div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i></div>');
        }

        fetch(`/api/file/${md5}/overview?collection=${encodeURIComponent(coll)}`)
            .then(r => r.ok ? r.json() : null).then(d => {
                if (!this.alive()) return;
                this.comp = d ? d.composition : null;
                this.strs = d ? d.strings || [] : [];
                this.drawVerdict();
                this.drawMix();
                this.drawFunctions();
                this.drawStrings(d && d.strings_notable_total);
            }).catch(console.error);
        this.loadSimilar(coll, md5);
        this.loadIntel(coll, md5);
    },

    set(id, html) { const el = this.host && this.host.querySelector('#' + id); if (el) el.innerHTML = html; },

    head(icon, title, tab, count, extra = '') {
        const go = tab ? `<button type="button" class="ui-button sm ghost" onclick="FileView.switchTab('${tab}')">Open <i class="fa-solid fa-arrow-right"></i></button>` : '';
        return `<div class="ui-panel-head"><span class="ui-ico"><i class="${icon}"></i></span><b>${escapeHtml(title)}</b>${count !== undefined && count !== null ? `<span class="ui-chip">${escapeHtml(String(count))}</span>` : ''}<span class="end">${extra}${go}</span></div>`;
    },

    // ── shared bits ─────────────────────────────────────────────────────
    eid() { const f = this.fv.file; return f.file_id || `${this.fv.params.collection}:file:${f.file_md5}`; },

    // The app's tag badges (colour, provenance popup, context menu) without the editor buttons.
    tags(list, userList = [], etype = 'file', eid = this.eid()) {
        if (window.renderTagEditor) return renderTagEditor(etype, eid, list, userList, { bare: true });
        return list.map(t => `<span class="ui-chip sq">${escapeHtml(t)}</span>`).join('');
    },

    tagChipBtn(tag, n) {
        const c = window.tagInk && window.getTagMetadata ? tagInk(getTagMetadata(tag).color) : 'var(--accent)';
        return `<button type="button" class="ui-chip sq" style="--c:${escapeAttr(c)};" title="${escapeAttr(tag)}: show these functions" onclick="FileOverview.filterFns(${escapeAttr(jsString(tag))})">${escapeHtml(tag.replace(/^(category|origin):/, ''))} <b class="mono">${n.toLocaleString()}</b></button>`;
    },

    // Open Functions scoped to a tag, the same way the Functions tag tree does.
    filterFns(tag) {
        FileView.switchTab('functions');
        FileView.selectTreeNode(tag);
    },

    day(ms) { return new Date(ms).toISOString().slice(0, 10); },
    ms(v) { return v ? (window.toEpochMs ? window.toEpochMs(v) : Number(v)) : null; },
    utc(s) { const t = Date.parse(String(s).replace(' ', 'T') + (/[zZ]|[+-]\d\d:?\d\d$/.test(s) ? '' : 'Z')); return Number.isNaN(t) ? null : t; },

    // Inferred tag -> best {percent, cluster_uuid} over every axis of inferred_meta.
    inferredInfo(tag, meta = this.fv.inferredMeta) {
        let best = null;
        for (const ax of Object.values(meta || {})) {
            for (const vals of Object.values((ax || {}).tags || {})) {
                const it = vals[tag];
                if (it && (!best || it.percent > best.percent)) best = it;
            }
        }
        return best;
    },
    ownTags() { const f = this.fv.file; return [...new Set([...(f.tags || []), ...(f.user_tags || [])])]; },
    pendingInferred() { const own = new Set(this.ownTags()); return (this.fv.file.inferred_tags || []).filter(t => !own.has(t)); },

    inferredBadge(tag) {
        const info = this.inferredInfo(tag);
        const src = info && info.cluster_uuid ? `cluster ${info.cluster_uuid}` : 'its clusters';
        return `<span class="analysis-tag-badge" style="border-style:dashed; border-color:var(--info); color:var(--info); background:color-mix(in srgb, var(--info) 8%, transparent);" title="Inferred from ${escapeAttr(src)}${info ? ` (${info.percent}% cohesion)` : ''}">${escapeHtml(tag)}${info ? ` <span class="mono" style="opacity:.8;">${info.percent}%</span>` : ''}<span class="remove-tag-btn" role="button" tabindex="0" title="Save as a tag on this file" aria-label="Save ${escapeAttr(tag)} as a tag" onclick="FileOverview.promote(${escapeAttr(jsString(tag))})" onkeydown="if (event.key === 'Enter') this.click()" style="background:color-mix(in srgb, var(--info) 20%, transparent);">+</span></span>`;
    },

    // ── verdict + evidence ──────────────────────────────────────────────
    /** The file's best family guess and its evidence; shared with the function diff's file summary. */
    verdictOf(f, clusters, inferredMeta, intel = {}) {
        const own = new Set([...(f.tags || []), ...(f.user_tags || [])]);
        const inferred = (f.inferred_tags || []).filter(t => !own.has(t))
            .map(t => ({ t, info: this.inferredInfo(t, inferredMeta) }))
            .filter(x => !/^(origin|severity|category):/.test(x.t))
            .sort((a, b) => ((b.info || {}).percent || 0) - ((a.info || {}).percent || 0));
        const found = Object.entries(intel).filter(([, c]) => c && c.found);
        const intelFamily = (found.find(([, c]) => c.family) || [])[1];
        const tags = f.tags || [];
        const topCluster = Object.values(clusters || {}).sort((a, b) => (b.cohesion_score || 0) - (a.cohesion_score || 0))[0];
        const av = tags.filter(t => t.startsWith('av:')), yara = tags.filter(t => t.startsWith('yara:')), pk = tags.filter(t => t.startsWith('packer:'));

        let line, sub = '';
        if (inferred[0]) { line = inferred[0].t; sub = `inferred${inferred[0].info ? `, ${inferred[0].info.percent}% cohesion` : ''}`; }
        else if (intelFamily) { line = intelFamily.family; sub = 'from external intel'; }
        else if (av[0]) { line = av[0]; sub = 'from an AV label'; }
        else if (topCluster) { line = topCluster.cluster_name || topCluster.cluster_uuid; sub = `closest cluster, ${Math.round((topCluster.cohesion_score || 0) * 100)}% cohesion`; }
        else { line = 'No family attribution'; sub = 'no gated tag, intel, AV label or cluster'; }
        return { line, sub, inferred, found, av, yara, pk, topCluster };
    },

    drawVerdict() {
        const f = this.fv.file, comp = this.comp;
        const { line, sub, inferred, found, av, yara, pk } = this.verdictOf(f, this.fv.clusters, this.fv.inferredMeta, this.intel);

        const rows = [];
        if (inferred.length) rows.push(['Inferred', inferred.slice(0, 3).map(x => this.inferredBadge(x.t)).join('')]);
        if (found.length) rows.push(['Intel', found.map(([s, c]) => `<span class="ui-chip sq" title="${escapeAttr(this.SOURCES[s] || s.replace(/^misp:/, 'MISP '))}${c.detections ? `: ${escapeAttr(String(c.detections))} detections` : ''}"><i class="fa-solid fa-dna"></i> ${escapeHtml(c.family || (c.tags || [])[0] || 'found')} <span class="ui-muted">${escapeHtml(s)}</span></span>`).join('')]);
        if (av.length) rows.push(['AV', this.tags(av.slice(0, 3))]);
        if (yara.length) rows.push(['YARA', this.tags(yara.slice(0, 3))]);
        if (pk.length) rows.push(['Packer', this.tags(pk)]);
        if (comp && comp.total) {
            const known = comp.origin.library + comp.origin.bundle;
            rows.push(['Code', `<span class="ui-muted" style="font-size:.8rem;">${Math.round(100 * known / comp.total)}% matches known code, <b>${comp.origin.original.toLocaleString()}</b> functions are its own</span>`]);
        }
        this.set('fo-verdict', `${this.head('fa-solid fa-fingerprint', 'Verdict')}
            <div><div style="font-size:1.1rem; font-weight:600; overflow-wrap:anywhere;">${escapeHtml(line)}</div><div class="ui-muted">${escapeHtml(sub)}</div></div>
            <div>${rows.map(([k, v]) => `<div class="fo-trow"><span class="ui-muted">${k}</span><div class="fo-chips">${v}</div></div>`).join('') || '<div class="ui-empty">No evidence yet.</div>'}</div>`);
    },

    // ── code mix ────────────────────────────────────────────────────────
    drawMix() {
        const comp = this.comp;
        const head = this.head('fa-solid fa-chart-simple', 'Code mix', 'functions', comp && comp.total ? comp.total.toLocaleString() : undefined);
        if (comp === undefined) { this.set('fo-mix', head + '<div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i></div>'); return; }
        if (!comp || !comp.total) { this.set('fo-mix', head + '<div class="ui-empty">No function data (containers list their children).</div>'); return; }
        const bar = (items) => `<div class="fo-bar" onmousemove="FileOverview.tip(event)" onmouseleave="FileOverview.tip()">${items.filter(i => i.n).map(i => `<i ${i.tag ? `role="button" tabindex="0" onclick="FileOverview.filterFns(${escapeAttr(jsString(i.tag))})"` : ''} data-tip="${escapeAttr(`<b>${escapeHtml(i.l)}</b><br>${i.n.toLocaleString()} functions · ${(100 * i.n / comp.total).toFixed(1)}%${i.tag ? '<br>click to list them' : ''}`)}" style="width:${(100 * i.n / comp.total).toFixed(2)}%; background:${i.c};${i.tag ? 'cursor:pointer;' : ''}"></i>`).join('')}</div>
            <div class="fo-legend">${items.map(i => `<span><i style="background:${i.c};"></i>${escapeHtml(i.l)} <b>${i.n.toLocaleString()}</b></span>`).join('')}</div>`;
        const o = comp.origin, s = comp.severity;
        const chips = (list, label) => list.length ? `<div class="ui-section-head" style="margin:6px 0 4px;">${label}</div><div class="fo-chips">${list.map(x => this.tagChipBtn(x.tag, x.n)).join('')}</div>` : '';
        this.set('fo-mix', `${head}
            <div><div class="ui-section-head" style="margin:0;">Origin</div>
            ${bar([{ l: 'Bundle', n: o.bundle, c: 'var(--warning)' }, { l: 'Library', n: o.library, c: 'var(--info)' }, { l: 'Original', n: o.original, c: 'var(--dim)' }])}
            ${chips(comp.sources || [], 'Known code from')}</div>
            <div><div class="ui-section-head" style="margin:0;">Severity</div>
            ${bar([{ l: 'None', n: s.none, c: 'var(--border)' }, { l: 'Low', n: s.low, c: 'var(--token-warning)', tag: 'severity:low' }, { l: 'Medium', n: s.medium, c: 'var(--warning)', tag: 'severity:medium' }, { l: 'High', n: s.high, c: 'var(--danger)', tag: 'severity:high' }])}
            ${chips(comp.behaviors || [], 'Behaviours')}</div>`);
    },

    // ── tags ────────────────────────────────────────────────────────────
    drawTags() {
        const f = this.fv.file;
        const user = (f.user_tags || []).filter(t => t !== 'bookmark' && t !== 'ignore');
        const rows = [];
        if (user.length) rows.push(['Yours', this.tags([], user)]);
        const rest = (f.tags || []).filter(t => !user.includes(t));
        const taken = new Set();
        for (const [label, nss] of this.TAG_GROUPS) {
            const hit = rest.filter(t => nss.includes(t.split(':')[0]));
            hit.forEach(t => taken.add(t));
            if (hit.length) rows.push([label, this.tags(hit)]);
        }
        const other = rest.filter(t => !taken.has(t));
        if (other.length) rows.push(['Other', this.tags(other)]);
        const inf = this.pendingInferred();
        if (inf.length) rows.push(['Inferred', inf.map(t => this.inferredBadge(t)).join('')]);
        this.set('fo-tags', `<div class="ui-panel-head"><span class="ui-ico"><i class="fa-solid fa-tags"></i></span><b>Tags</b>
            <span class="ui-chip">${this.ownTags().length}</span>${inf.length ? `<span class="ui-chip" style="--c:var(--info)" title="Inferred by clusters, not saved on the file">${inf.length} inferred</span>` : ''}
            <span class="end"><button type="button" class="ui-button sm" onclick="FileView.startAddFileTag(event)"><i class="fa-solid fa-plus"></i> Add</button>
            <button type="button" class="ui-button sm ghost" onclick="FileView.switchTab('tags')">Open <i class="fa-solid fa-arrow-right"></i></button></span></div>
            ${rows.map(([l, h]) => `<div class="fo-trow"><span class="ui-muted">${l}</span><div class="fo-chips">${h}</div></div>`).join('') || '<div class="ui-empty">No tags yet.</div>'}`);
    },

    async promote(tag) {
        const fv = this.fv;
        try {
            const res = await fetch('/api/tags/add', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ collection: fv.params.collection || '', entity_type: 'file', entity_id: this.eid(), tag }),
            });
            if (!res.ok) throw new Error(`HTTP ${res.status}`);
            await fv.init(fv.params, fv.container.id);
            fv.switchTab('overview', false);
        } catch (e) {
            if (window.showToast) showToast(`Could not save tag: ${e.message}`);
            console.error(e);
        }
    },

    // ── timeline ────────────────────────────────────────────────────────
    timelineClusters() {
        return Object.values(this.fv.clusters || {})
            .filter(c => c.timeline && (c.timeline.first_seen || c.timeline.entry_date))
            .sort((a, b) => (b.cohesion_score || 0) - (a.cohesion_score || 0)).slice(0, 4);
    },

    axisLabel(axis) {
        const t = (window.BinSimScoreTypes || {})[!axis || axis === 'overall' ? 'score' : `score_${axis}`];
        return t ? t.label : (axis || 'overall');
    },

    pickCluster(uuid) { this.tlPick = uuid; this.drawTimeline(); },
    pickField(field) { this.tlField = field; this.drawTimeline(); },

    drawTimeline() {
        const f = this.fv.file;
        const cands = this.timelineClusters();
        const head = (extra) => this.head('fa-solid fa-clock-rotate-left', 'Timeline', 'clusters', undefined, extra);
        const c = cands.find(x => x.cluster_uuid === this.tlPick) || cands[0];
        if (!c) { this.set('fo-timeline', head('') + '<div class="ui-empty">No dated cluster members.</div>'); return; }
        const field = c.timeline[this.tlField] ? this.tlField : UI.Timeline.pick(c.timeline);
        const tl = c.timeline[field];
        const clusterSeg = cands.length > 1 ? `<span class="ui-seg sm" role="group" aria-label="Cluster">${cands.map(x => `<button type="button" aria-pressed="${x === c}" title="${escapeAttr(`${x.cluster_name || x.cluster_uuid} (${x.axis || 'overall'})`)}" onclick="FileOverview.pickCluster(${escapeAttr(jsString(x.cluster_uuid))})">${escapeHtml(this.axisLabel(x.axis))} ${Number(x.member_count || 0).toLocaleString()}</button>`).join('')}</span>` : '';

        // This file's date on the picked field, then what external intel says about the same sample.
        const own = this.ms(f[field]);
        const before = t => (tl.days || []).reduce((s, [d, n]) => s + (d < t - t % UI.Timeline.DAY ? n : 0), 0);
        const total = tl.n || 0;
        const marks = [];
        if (own) marks.push({ t: own, label: 'this file', tip: `${UI.Timeline.day(own)}: older than ${Math.round(100 * before(own) / Math.max(total, 1))}% of members` });
        for (const [s, card] of Object.entries(this.intel)) {
            if (card && card.found && card.first_seen && this.utc(card.first_seen)) marks.push({ t: this.utc(card.first_seen), label: `${this.SOURCES[s] || s.replace(/^misp:/, 'MISP ')}`, color: 'var(--accent)', tip: `${this.SOURCES[s] || s.replace(/^misp:/, 'MISP ')} first seen ${String(card.first_seen).slice(0, 10)}` });
        }
        const rank = own && total ? ` · older than ${Math.round(100 * before(own) / total)}%` : '';
        this.set('fo-timeline', `${head(clusterSeg + UI.Timeline.seg(c.timeline, field, 'FileOverview.pickField'))}<div class="ui-muted" style="font-size:.78rem;">${escapeHtml(c.cluster_name || c.cluster_uuid)} · ${total.toLocaleString()} members${rank}</div>
            ${UI.Timeline.chart(tl, marks)}`);
    },


    // One shared tooltip for every [data-tip] under the Overview.
    tip(e) {
        let el = document.getElementById('fo-tip');
        const t = e && e.target && e.target.closest ? e.target.closest('[data-tip]') : null;
        if (!t) { if (el) el.style.display = 'none'; return; }
        if (!el) { el = document.createElement('div'); el.id = 'fo-tip'; el.className = 'fo-tip'; document.body.appendChild(el); }
        el.innerHTML = t.dataset.tip;
        el.style.display = 'block';
        const r = el.getBoundingClientRect();
        el.style.left = Math.max(4, Math.min(e.clientX + 14, window.innerWidth - r.width - 4)) + 'px';
        el.style.top = Math.max(4, Math.min(e.clientY + 14, window.innerHeight - r.height - 4)) + 'px';
    },

    // ── clusters ────────────────────────────────────────────────────────
    drawClusters() {
        const cl = Object.values(this.fv.clusters || {}).sort((a, b) => (b.cohesion_score || 0) - (a.cohesion_score || 0));
        const head = this.head('fa-solid fa-diagram-project', 'Clusters', 'clusters', cl.length);
        if (!cl.length) { this.set('fo-clusters', head + '<div class="ui-empty">Not in a cluster.</div>'); return; }
        const rows = cl.slice(0, 5).map(c => {
            const coh = Math.round((c.cohesion_score || 0) * 100);
            const tl = (c.timeline || {}).first_seen || (c.timeline || {}).entry_date;
            const span = tl ? `${this.day(tl.first)} → ${this.day(tl.last)}` : '';
            const name = c.cluster_name || c.cluster_uuid;
            return `<div class="fo-crow">
                ${window.EntityRenderer ? EntityRenderer.renderClusterCard([c], true) : ''}
                <a class="fo-t" href="#" onclick="openCluster(${escapeAttr(jsString(c.cluster_uuid))}, true, event, ${escapeAttr(jsString(c.axis || 'overall'))}); return false;" title="${escapeAttr(name)}">${escapeHtml(name)}</a>${window.clusterNameSource ? clusterNameSource(c, c.axis) : ''}
                <span class="ui-muted mono" title="Cohesion">${coh}%</span><span class="fo-score" title="Cohesion ${coh}%"><i style="width:${coh}%"></i></span>
                ${span ? `<span class="ui-muted mono fo-span" title="Members dated ${escapeAttr(span)}">${span}</span>` : ''}</div>`;
        }).join('');
        this.set('fo-clusters', `${head}<div class="fo-list">${rows}</div>${cl.length > 5 ? `<div class="ui-muted">+${cl.length - 5} more</div>` : ''}`);
    },

    // ── teaser cards ────────────────────────────────────────────────────
    drawFunctions() {
        const bySize = this.comp && this.comp.notable_by === 'size';
        const head = this.head('fa-solid fa-list', bySize ? 'Largest own functions' : 'Notable functions', 'functions');
        const items = (this.comp && this.comp.notable) || [];
        this.set('fo-functions', head + (items.length ? `<div class="fo-list">${items.map(n => `<div class="fo-frow">
            <div class="fo-t">${window.EntityRenderer ? EntityRenderer.renderFunction(n, { showActions: false }) : escapeHtml(n.function_name)}</div>
            ${this.tags([...(bySize ? [] : [`severity:${n.severity}`]), ...(n.categories || [])], [], 'function', n.function_id)}</div>`).join('')}</div>`
            : '<div class="ui-empty">No own functions.</div>'));
    },

    openString(i) {
        const s = (this.strs || [])[i];
        if (!s) return;
        FileView.strQ = s.value;
        FileView.switchTab('strings');
        if (FileView.loadStringsPanel) FileView.loadStringsPanel(true);
    },

    drawStrings(total) {
        const head = this.head('fa-solid fa-quote-right', 'Notable strings', 'strings', total || undefined);
        const items = this.strs || [];
        this.set('fo-strings', head + (items.length ? `<div class="fo-list">${items.map((s, i) => `<div>
            <span class="ui-chip sq" style="--c:${this.STRING_HUE[s.kind] || 'var(--dim)'};">${escapeHtml(s.kind)}</span>
            <a href="#" class="fo-t fo-str mono" title="${escapeAttr(s.value)} (open in Strings)" onclick="FileOverview.openString(${i}); return false;">${escapeHtml(s.value)}</a>
            <span class="ui-muted mono">${escapeHtml(s.addr || '')}</span></div>`).join('')}</div>`
            : '<div class="ui-empty">No urls, addresses, paths or commands.</div>'));
    },

    async loadSimilar(coll, md5) {
        const head = (n) => this.head('fa-solid fa-code-compare', 'Closest files', 'neighbors', n);
        try {
            const key = this.fv.scoreSort();
            const qs = new URLSearchParams({ md5, collection: coll, limit: '4', sort: key, min_score: window.defaultFileMinScore ? window.defaultFileMinScore() : '0' });
            const res = await fetch(`/api/bin_sim/search?${qs}`);
            const data = res.ok ? await res.json() : null;
            if (!this.alive()) return;
            const items = (data && (data.items || data.results)) || [];
            const total = data && data.total != null ? data.total.toLocaleString() : undefined;
            this.set('fo-similar', head(total) + (items.length ? `<div class="fo-list">${items.map(it => {
                const o = it.md5_a === md5 ? 'b' : 'a';
                const sc = Math.round(Number(it[key] ?? it.score ?? 0) * 100);
                const ocoll = it[`coll_${o}`] || coll;
                const diff = window.buildFileDiffUrl ? buildFileDiffUrl(coll, md5, ocoll, it[`md5_${o}`]) : '';
                const tags = [...(it[`file_tags_${o}`] || [])].slice(0, 2);
                return `<div class="fo-srow"><div class="fo-t">${window.EntityRenderer ? EntityRenderer.renderFileName(it[`file_name_${o}`], it[`md5_${o}`], ocoll) : escapeHtml(it[`md5_${o}`])}
                    <span class="ui-muted mono" style="font-size:.7rem;">${escapeHtml(it[`architecture_${o}`] || '')}</span></div>
                    ${tags.length ? `<div class="fo-chips">${this.tags(tags, [], 'file', `${ocoll}:file:${it[`md5_${o}`]}`)}</div>` : ''}
                    <span class="ui-muted mono">${sc}%</span><span class="fo-score"><i style="width:${sc}%"></i></span>
                    ${diff ? `<a class="ui-button sm icon ghost" href="${escapeAttr(diff)}" onclick="Nav.openPath(this.getAttribute('href'), event)" title="Diff against this file"><i class="fa-solid fa-code-compare"></i></a>` : ''}</div>`;
            }).join('')}</div>` : '<div class="ui-empty">No similar files above the score floor.</div>'));
        } catch (e) { this.set('fo-similar', head() + '<div class="ui-empty">Could not load.</div>'); }
    },

    async loadIntel(coll, md5) {
        const head = this.head('fa-solid fa-globe', 'External intel', 'intel');
        try {
            const res = await fetch(`/api/file/${md5}/ext?collection=${encodeURIComponent(coll)}`);
            const data = res.ok ? await res.json() : null;
            if (!this.alive()) return;
            this.intel = (data && data.cards) || {};
            const cards = Object.entries(this.intel);
            this.set('fo-intel', head + (cards.length ? `<div class="fo-list">${cards.map(([s, c]) => {
                const name = this.SOURCES[s] || s.replace(/^misp:/, 'MISP ');
                if (c.pending) return `<div><b>${escapeHtml(name)}</b><span class="ui-muted fo-t">analysis ${escapeHtml(c.status || 'queued')}</span></div>`;
                if (c.error) return `<div><b>${escapeHtml(name)}</b><span class="ui-muted fo-t">${escapeHtml(c.error)}</span></div>`;
                if (!c.found) return `<div><b>${escapeHtml(name)}</b><span class="ui-muted fo-t">not found</span></div>`;
                return `<div><b>${escapeHtml(name)}</b>${c.family ? `<span class="ui-chip sq"><i class="fa-solid fa-dna"></i> ${escapeHtml(c.family)}</span>` : ''}
                    <span class="ui-muted fo-t">${escapeHtml([c.detections ? `${c.detections} detections` : '', c.first_seen ? `first seen ${String(c.first_seen).slice(0, 10)}` : '', (c.tags || []).length ? `${c.tags.length} tags` : ''].filter(Boolean).join(' · '))}</span>
                    ${c.url ? `<a href="${escapeAttr(c.url)}" target="_blank" rel="noopener noreferrer" referrerpolicy="no-referrer" title="Open on ${escapeAttr(name)}"><i class="fa-solid fa-arrow-up-right-from-square"></i></a>` : ''}</div>`;
            }).join('')}</div>` : '<div class="ui-empty">Not looked up. The hash stays on this instance until you ask.</div>'));
            // Intel adds attribution to the verdict and marks to the timeline.
            this.drawVerdict();
            this.drawTimeline();
        } catch (e) { this.set('fo-intel', head + '<div class="ui-empty">Could not load.</div>'); }
    },
};
window.FileOverview = FileOverview;
