/**
 * File view Overview tab: verdict, key facts, grouped tags (own, detected and
 * inferred), cluster timeline, code mix, and a teaser card for each other tab.
 * Everything is read-only; Intel only shows what is already cached.
 */
const FileOverview = {
    TAG_GROUPS: [
        ['Detections', ['yara', 'av', 'packer', 'ruleset']],
        ['Capabilities', ['capa', 'mitre', 'mbc', 'category']],
        ['Origin', ['origin', 'fid', 'bsim', 'boilerplate', 'pkg', 'malware', 'lib', 'stdlib', 'bundle']],
        ['Network', ['ip', 'domain', 'url']],
    ],

    async render(fv, host) {
        this.fv = fv;
        const f = fv.file;
        const coll = fv.params.collection || '';
        const md5 = f.file_md5;
        host.innerHTML = `
            <div class="fo-grid fo-two">
                <div class="ui-panel" id="fo-verdict"></div>
                <div class="ui-panel" id="fo-mix"></div>
            </div>
            <div class="ui-panel" id="fo-tags"></div>
            <div class="fo-grid fo-two">
                <div class="ui-panel" id="fo-timeline"></div>
                <div class="ui-panel" id="fo-card-clusters"></div>
            </div>
            <div class="fo-grid">
                ${['functions', 'strings', 'similar', 'intel'].map(k => `<div class="ui-panel" id="fo-card-${k}"></div>`).join('')}
            </div>`;
        const set = (id, html) => { const el = host.querySelector('#' + id); if (el) el.innerHTML = html; };
        this.set = set;

        this.drawTags(set);
        this.drawTimeline(set);
        this.drawClusters(set);
        this.drawVerdict(set, null);
        set('fo-mix', this.head('fa-solid fa-chart-simple', 'Code mix', 'functions') + '<div class="ui-empty">Loading…</div>');
        set('fo-card-functions', this.head('fa-solid fa-list', 'Notable functions', 'functions') + '<div class="ui-empty">Loading…</div>');
        set('fo-card-strings', this.head('fa-solid fa-quote-right', 'Notable strings', 'strings') + '<div class="ui-empty">Loading…</div>');
        set('fo-card-similar', this.head('fa-solid fa-code-compare', 'Closest files', 'neighbors') + '<div class="ui-empty">Loading…</div>');
        set('fo-card-intel', this.head('fa-solid fa-globe', 'External intel', 'intel') + '<div class="ui-empty">Loading…</div>');

        const alive = () => fv.file === f && fv.container;
        fetch(`/api/file/${md5}/overview?collection=${encodeURIComponent(coll)}`)
            .then(r => r.ok ? r.json() : null).then(d => {
                if (!d || !alive()) return;
                this.drawMix(set, d.composition);
                this.drawVerdict(set, d.composition);
                this.drawNotableFunctions(set, d.composition);
                this.drawStrings(set, d);
            }).catch(console.error);
        this.loadSimilar(set, coll, md5, alive);
        this.loadIntel(set, coll, md5, alive);
    },

    head(icon, title, tab, count) {
        const go = tab ? `<span class="end"><button class="ui-button sm ghost" onclick="FileView.switchTab('${tab}')">Open <i class="fa-solid fa-arrow-right"></i></button></span>` : '';
        return `<div class="ui-panel-head"><span class="ui-ico"><i class="${icon}"></i></span><b>${escapeHtml(title)}</b>${count !== undefined ? `<span class="ui-chip">${escapeHtml(String(count))}</span>` : ''}${go}</div>`;
    },

    // ── helpers ─────────────────────────────────────────────────────────
    chip(tag, extra = '') {
        const c = window.metadataColor ? metadataColor({ tag_id: tag }, 0, 'tag_id') : 'var(--accent)';
        return `<span class="ui-chip sq" style="--c:${escapeAttr(c)};${extra}" title="${escapeAttr(tag)}">${escapeHtml(tag)}</span>`;
    },

    // Inferred tag -> best {percent, cluster_uuid} over every axis of inferred_meta.
    inferredInfo(tag) {
        let best = null;
        for (const ax of Object.values(this.fv.inferredMeta || {})) {
            for (const vals of Object.values((ax || {}).tags || {})) {
                const it = vals[tag];
                if (it && (!best || it.percent > best.percent)) best = it;
            }
        }
        return best;
    },

    ownTags() {
        const f = this.fv.file;
        return [...new Set([...(f.tags || []), ...(f.user_tags || [])])];
    },

    pendingInferred() {
        const own = new Set(this.ownTags());
        return (this.fv.file.inferred_tags || []).filter(t => !own.has(t));
    },

    // ── cards ───────────────────────────────────────────────────────────
    drawVerdict(set, comp) {
        const inferred = this.pendingInferred()
            .map(t => ({ t, info: this.inferredInfo(t) }))
            .filter(x => !/^(origin|severity|category):/.test(x.t))
            .sort((a, b) => ((b.info || {}).percent || 0) - ((a.info || {}).percent || 0));
        const top = inferred[0];
        const clusters = Object.values(this.fv.clusters || {});
        const best = clusters.slice().sort((a, b) => (b.cohesion_score || 0) - (a.cohesion_score || 0))[0];
        let line, sub = '';
        if (top) {
            line = `Likely ${escapeHtml(top.t)}`;
            sub = `Inferred from its clusters${top.info ? ` · ${top.info.percent}% cohesion` : ''}`;
        } else if (best) {
            line = 'No confident inferred family';
            sub = `Closest cluster: ${escapeHtml(best.cluster_name || best.cluster_uuid || '')}`;
        } else {
            line = 'Not in any cluster yet';
        }
        let mix = '';
        if (comp && comp.total) {
            const pct = n => Math.round(100 * n / comp.total);
            const shared = comp.origin.library + comp.origin.bundle;
            mix = `<p class="ui-muted">${pct(shared)}% of its ${comp.total.toLocaleString()} functions match known code (${pct(comp.origin.library)}% library, ${pct(comp.origin.bundle)}% bundle). ${comp.severity.high} high severity.</p>`;
        }
        set('fo-verdict', `${this.head('fa-solid fa-fingerprint', 'Verdict')}
            <div style="font-size:1.1rem; font-weight:600;">${line}</div>
            ${sub ? `<div class="ui-muted">${sub}</div>` : ''}${mix}
            <div style="display:flex; flex-wrap:wrap; gap:6px;">${inferred.slice(0, 3).map(x => this.inferredChip(x.t, x.info)).join('')}</div>`);
    },

    inferredChip(tag, info) {
        const pct = info ? `<span class="mono" style="opacity:.8;">${info.percent}%</span>` : '';
        const src = info && info.cluster_uuid ? `from cluster ${info.cluster_uuid}` : 'inferred';
        return `<span class="ui-chip sq" style="--c:var(--info); border-style:dashed;" title="${escapeAttr(tag + ' · ' + src)}">${escapeHtml(tag)}${pct}<button class="x" title="Save as a tag on this file" aria-label="Save ${escapeAttr(tag)} as a tag" onclick="FileOverview.promote(${escapeAttr(jsString(tag))})"><i class="fa-solid fa-plus"></i></button></span>`;
    },

    drawTags(set) {
        const f = this.fv.file;
        const user = new Set(f.user_tags || []);
        const rows = [];
        if (user.size) rows.push(['Yours', [...user].map(t => this.chip(t))]);
        const rest = (f.tags || []).filter(t => !user.has(t));
        const taken = new Set();
        for (const [label, nss] of this.TAG_GROUPS) {
            const hit = rest.filter(t => nss.includes(t.split(':')[0]));
            hit.forEach(t => taken.add(t));
            if (hit.length) rows.push([label, hit.map(t => this.chip(t))]);
        }
        const other = rest.filter(t => !taken.has(t));
        if (other.length) rows.push(['Other', other.map(t => this.chip(t))]);
        const inf = this.pendingInferred();
        if (inf.length) rows.push(['Inferred', inf.map(t => this.inferredChip(t, this.inferredInfo(t)))]);
        const body = rows.length
            ? rows.map(([l, chips]) => `<div class="fo-trow"><span class="ui-muted">${l}</span><div class="fo-chips">${chips.join('')}</div></div>`).join('')
            : '<div class="ui-empty">No tags yet.</div>';
        set('fo-tags', `<div class="ui-panel-head"><span class="ui-ico"><i class="fa-solid fa-tags"></i></span><b>Tags</b>
            <span class="ui-chip">${this.ownTags().length}</span>${inf.length ? `<span class="ui-chip" style="--c:var(--info)">${inf.length} inferred</span>` : ''}
            <span class="end"><button class="ui-button sm" onclick="FileView.startAddFileTag(event)">Add</button>
            <button class="ui-button sm ghost" onclick="FileView.switchTab('tags')">Open <i class="fa-solid fa-arrow-right"></i></button></span></div>${body}`);
    },

    async promote(tag) {
        const fv = this.fv, f = fv.file;
        try {
            const res = await fetch('/api/tags/add', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ collection: fv.params.collection || '', entity_type: 'file', entity_id: f.file_id || `${fv.params.collection}:file:${f.file_md5}`, tag }),
            });
            if (!res.ok) throw new Error(`HTTP ${res.status}`);
            await fv.init(fv.params, fv.container.id);
            fv.switchTab('overview', false);
        } catch (e) {
            if (window.showToast) showToast(`Could not save tag: ${e.message}`);
            console.error(e);
        }
    },

    // The densest-cohesion cluster that carries a timeline, drawn per month.
    drawTimeline(set) {
        const f = this.fv.file;
        const toMs = v => v ? (window.toEpochMs ? window.toEpochMs(v) : Number(v)) : null;
        const cands = Object.values(this.fv.clusters || {})
            .filter(c => c.timeline && (c.timeline.first_seen || c.timeline.entry_date))
            .sort((a, b) => (b.cohesion_score || 0) - (a.cohesion_score || 0));
        const c = cands[0];
        const head = this.head('fa-solid fa-clock-rotate-left', 'Timeline', 'clusters');
        if (!c) {
            set('fo-timeline', head + '<div class="ui-empty">No dated cluster members.</div>');
            return;
        }
        const field = c.timeline.first_seen ? 'first_seen' : 'entry_date';
        const tl = c.timeline[field];
        const marks = [
            ['first seen', toMs(f.first_seen), 'var(--info)'],
            ['last seen', toMs(f.last_seen), 'var(--dim)'],
            ['uploaded', toMs(f.entry_date), 'var(--accent)'],
        ].filter(m => m[1]);
        let lo = tl.first, hi = tl.last;
        marks.forEach(m => { lo = Math.min(lo, m[1]); hi = Math.max(hi, m[1]); });
        const span = Math.max(hi - lo, 86400000), W = 640, H = 120, x0 = 8, x1 = W - 8, y0 = 16, y1 = 86, N = 36;
        const X = t => x0 + (t - lo) / span * (x1 - x0);
        const bins = new Array(N).fill(0);
        (tl.days || []).forEach(([d, n]) => { bins[Math.min(N - 1, Math.floor((d - lo) / span * N))] += n; });
        const mx = Math.max(...bins, 1), bw = (x1 - x0) / N;
        const bars = bins.map((n, i) => `<rect x="${(x0 + i * bw + 1).toFixed(1)}" y="${(y1 - n / mx * (y1 - y0)).toFixed(1)}" width="${(bw - 2).toFixed(1)}" height="${(n / mx * (y1 - y0)).toFixed(1)}" rx="1.5" fill="var(--accent)" opacity=".35"/>`).join('');
        const yr = t => new Date(t).getUTCFullYear();
        const ticks = [lo, hi].map((t, i) => `<text x="${i ? x1 : x0}" y="${y1 + 14}" text-anchor="${i ? 'end' : 'start'}">${new Date(t).toISOString().slice(0, 10)}</text>`).join('');
        const lines = marks.map(([lbl, t, col], i) => {
            const x = X(t), right = x > W * 0.7;
            return `<line x1="${x.toFixed(1)}" x2="${x.toFixed(1)}" y1="${10 + i * 12}" y2="${y1}" stroke="${col}" stroke-width="1.5"/>
                <text x="${(x + (right ? -4 : 4)).toFixed(1)}" y="${18 + i * 12}" text-anchor="${right ? 'end' : 'start'}" style="fill:${col}">${lbl} · ${new Date(t).toISOString().slice(0, 10)}</text>`;
        }).join('');
        const fs = marks.find(m => m[0] === 'first seen') || marks.find(m => m[0] === 'uploaded');
        let rank = '';
        if (fs && tl.n) {
            const before = (tl.days || []).reduce((s, [d, n]) => s + (d < fs[1] - fs[1] % 86400000 ? n : 0), 0);
            rank = ` · older than ${Math.round(100 * before / tl.n)}% of members`;
        }
        set('fo-timeline', `${head}<div class="ui-muted">${escapeHtml(c.cluster_name || c.cluster_uuid)} · ${tl.n.toLocaleString()} members by ${field.replace('_', ' ')}${rank}</div>
            <svg viewBox="0 0 ${W} ${H}" width="100%" role="img" aria-label="Cluster members over time with this file's dates marked" class="fo-svg">${bars}<line x1="${x0}" x2="${x1}" y1="${y1}" y2="${y1}" stroke="var(--border)"/>${ticks}${lines}</svg>`);
    },

    drawMix(set, comp) {
        const head = this.head('fa-solid fa-chart-simple', 'Code mix', 'functions');
        if (!comp || !comp.total) {
            set('fo-mix', head + '<div class="ui-empty">No function data (containers show their children).</div>');
            return;
        }
        const bar = (items) => `<div class="fo-bar">${items.filter(i => i.n).map(i => `<i style="width:${(100 * i.n / comp.total).toFixed(2)}%; background:${i.c};" title="${escapeAttr(i.l + ': ' + i.n.toLocaleString())}"></i>`).join('')}</div>
            <div class="fo-legend">${items.map(i => `<span><i style="background:${i.c};"></i>${escapeHtml(i.l)} <b>${i.n.toLocaleString()}</b></span>`).join('')}</div>`;
        const o = comp.origin, s = comp.severity;
        set('fo-mix', `${head}
            <div class="ui-section-head">Origin</div>
            ${bar([{ l: 'Bundle', n: o.bundle, c: 'var(--token-warning)' }, { l: 'Library', n: o.library, c: 'var(--info)' }, { l: 'Original', n: o.original, c: 'var(--dim)' }])}
            <div class="ui-section-head" style="margin-top:6px;">Severity</div>
            ${bar([{ l: 'None', n: s.none, c: 'var(--border)' }, { l: 'Low', n: s.low, c: 'var(--token-warning)' }, { l: 'Medium', n: s.medium, c: 'var(--warning)' }, { l: 'High', n: s.high, c: 'var(--danger)' }])}`);
    },

    drawNotableFunctions(set, comp) {
        const head = this.head('fa-solid fa-list', 'Notable functions', 'functions');
        const items = (comp && comp.notable) || [];
        const coll = this.fv.params.collection || '', md5 = this.fv.file.file_md5;
        set('fo-card-functions', head + (items.length ? `<div class="fo-list">${items.map(n => {
            const url = `/collections/${encodeURIComponent(coll)}/files/${md5}/functions/${n.address}`;
            return `<div><a href="${escapeAttr(url)}" onclick="Nav.openPath(${escapeAttr(jsString(url))}, event)" class="mono fo-t">${escapeHtml(n.name)}</a><span class="ui-chip ${n.severity === 'high' ? 'fail' : 'run'}">${n.severity}</span></div>`;
        }).join('')}</div>` : '<div class="ui-empty">No medium or high severity functions.</div>'));
    },

    drawStrings(set, d) {
        const head = this.head('fa-solid fa-quote-right', 'Notable strings', 'strings', d.strings_notable_total || undefined);
        const items = d.strings || [];
        set('fo-card-strings', head + (items.length ? `<div class="fo-list">${items.map(s => `<div><span class="ui-chip">${escapeHtml(s.kind)}</span><span class="mono fo-t" title="${escapeAttr(s.value)}">${escapeHtml(s.value)}</span></div>`).join('')}</div>` : '<div class="ui-empty">No urls, addresses, paths or commands.</div>'));
    },

    drawClusters(set) {
        const cl = Object.values(this.fv.clusters || {}).sort((a, b) => (b.cohesion_score || 0) - (a.cohesion_score || 0));
        const head = this.head('fa-solid fa-diagram-project', 'Clusters', 'clusters', cl.length);
        set('fo-card-clusters', head + (cl.length ? `<div class="fo-list">${cl.slice(0, 4).map(c => `<div><span class="fo-t">${escapeHtml(c.cluster_name || c.cluster_uuid)}</span>
            <span class="ui-muted mono">${Number(c.member_count || 0).toLocaleString()}</span><span class="fo-score" title="cohesion ${Math.round((c.cohesion_score || 0) * 100)}%"><i style="width:${Math.round((c.cohesion_score || 0) * 100)}%"></i></span></div>`).join('')}</div>` : '<div class="ui-empty">Not in a cluster.</div>'));
    },

    async loadSimilar(set, coll, md5, alive) {
        const head = this.head('fa-solid fa-code-compare', 'Closest files', 'neighbors');
        try {
            const qs = new URLSearchParams({ md5, collection: coll, limit: '3', sort: this.fv.scoreSort(), min_score: window.defaultFileMinScore ? window.defaultFileMinScore() : '0' });
            const res = await fetch(`/api/bin_sim/search?${qs}`);
            const data = res.ok ? await res.json() : null;
            if (!alive()) return;
            const items = (data && (data.items || data.results)) || [];
            const key = this.fv.scoreSort();
            set('fo-card-similar', this.head('fa-solid fa-code-compare', 'Closest files', 'neighbors', data && data.total != null ? data.total.toLocaleString() : undefined) + (items.length ? `<div class="fo-list">${items.map(it => {
                const other = it.md5_a === md5 ? 'b' : 'a';
                const name = it[`file_name_${other}`] || it[`md5_${other}`];
                const sc = Number(it[key] ?? it.score ?? 0);
                const url = `/collections/${encodeURIComponent(coll)}/files/${it['md5_' + other]}`;
                return `<div><a href="${escapeAttr(url)}" onclick="Nav.openPath(${escapeAttr(jsString(url))}, event)" class="fo-t mono">${escapeHtml(name)}</a><span class="ui-muted mono">${Math.round(sc * 100)}%</span><span class="fo-score"><i style="width:${Math.round(sc * 100)}%"></i></span></div>`;
            }).join('')}</div>` : '<div class="ui-empty">No similar files above the score floor.</div>'));
        } catch (e) { set('fo-card-similar', head + '<div class="ui-empty">Could not load.</div>'); }
    },

    async loadIntel(set, coll, md5, alive) {
        const head = this.head('fa-solid fa-globe', 'External intel', 'intel');
        try {
            const res = await fetch(`/api/file/${md5}/ext?collection=${encodeURIComponent(coll)}`);
            const data = res.ok ? await res.json() : null;
            if (!alive()) return;
            const cards = Object.entries((data && data.cards) || {});
            set('fo-card-intel', head + (cards.length
                ? `<div class="fo-list">${cards.map(([src, c]) => `<div><span class="ui-chip">${escapeHtml(src)}</span><span class="fo-t">${escapeHtml(c.found === false ? 'not found' : (c.signature || c.family || (c.tags || []).slice(0, 3).join(', ') || 'found'))}</span></div>`).join('')}</div>`
                : '<div class="ui-empty">Not looked up. The hash stays on this instance until you ask.</div>'));
        } catch (e) { set('fo-card-intel', head + '<div class="ui-empty">Could not load.</div>'); }
    },
};
window.FileOverview = FileOverview;
