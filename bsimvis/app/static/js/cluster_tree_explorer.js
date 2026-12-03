/**
 * Cluster tree explorer: cards on a pan/zoom canvas, one level per column, inspector docked right.
 * File and function clusters share the core; ADAPTERS holds what differs.
 * Use: ClusterTreeExplorer.render(el, { kind: 'file' | 'fn', collection, pool, axis, nodeType, uuid }).
 */
window.ClusterTreeExplorer = (() => {
    const UP = 2, DOWN = 2, WIDTH = 8, CAP = 8, CW = 236, GX = 96, GY = 22, GH = 44, FADE = 84;
    const E = s => escapeHtml(String(s ?? '')), A = s => escapeAttr(String(s ?? ''));
    const pct = x => (x.coverage !== undefined ? Number(x.coverage || 0) : Number(x.percent || 0) / 100);
    const dist = list => (list || []).map(x => [x.value ?? x.tag_id, pct(x)]).filter(x => x[0] != null).sort((a, b) => b[1] - a[1]);
    const tagDist = by => Object.values(by || {}).flat().map(x => [x.tag_id, pct(x)]).sort((a, b) => b[1] - a[1]);
    const day = ms => (ms ? new Date(ms).toISOString().slice(0, 7) : '');
    const span = n => (n.first ? `${day(n.first)} → ${day(n.last)}` : '');
    const scale = t => `hsl(${Math.round(Math.max(0, Math.min(1, t)) * 120)} 62% 44%)`;

    // Per kind: list endpoint, extra query, noun, how to open a cluster page.
    const ADAPTERS = {
        file: {
            url: '/api/bin_cluster/list', noun: 'files', ctx: 'bin_cluster',
            query: o => ({ axis: o.axis || 'overall', ...(o.nodeType ? { node_type: o.nodeType } : {}) }),
            path: o => ['files', 'clusters'],
        },
        fn: { url: '/api/cluster/list', noun: 'functions', ctx: 'cluster', query: () => ({}), path: () => ['functions', 'clusters'] },
    };

    function norm(c, fn) {
        const tl = c.timeline || {}, seen = tl.first_seen || tl.last_seen ? 'first_seen' : 'entry_date';
        const days = ((tl[seen] || tl.entry_date || {}).days || []);
        const first = c.first_seen ?? c.first_added, last = c.last_seen ?? c.last_added;
        const bins = new Array(12).fill(0);
        if (first && last && days.length) days.forEach(([d, k]) => { bins[Math.min(11, Math.floor((d - first) / Math.max(1, last - first) * 12))] += k; });
        const smp = (c.sample_members || [])[0] || {};
        return {
            id: String(c.cluster_id), uuid: c.cluster_uuid, name: c.cluster_name || `Cluster ${c.cluster_uuid}`,
            src: c.name_source || (c.is_custom_name ? 'analyst' : ''), n: c.count || 0, coh: c.cohesion_score || 0,
            bm: (c.user_tags || []).includes('bookmark'), note: c.note_count || 0, total: c.child_total || 0, par: c.parent != null ? String(c.parent) : null,
            tags: [...tagDist(c.tag_distribution), ...tagDist(c.file_tag_distribution)].sort((a, b) => b[1] - a[1]),
            arch: dist(c.architecture_distribution), fmt: dist(c.executable_format_distribution),
            first, last, bins, new30: c.new_members || 0, rep: smp.file_md5 && smp.entrypoint_address ? { id: smp.function_id, md5: smp.file_md5, addr: smp.entrypoint_address, col: smp.collection || '' } : null, fn, raw: c,
        };
    }

    function render(el, o) {
        const ad = ADAPTERS[o.kind || 'file'], fn = o.kind === 'fn';
        const S = { idx: {}, kids: {}, sibs: {}, fetched: {}, sibX: new Set(), sigs: {}, hiddenAbove: 0 };
        let focus = o.uuid, focusId = null, sel = null, hist = [], colorBy = 'coh', view = { x: 20, y: 20, k: 1 }, HM = {}, size = [0, 0];
        el.innerHTML = `<div class="cte">
            <div class="cte-bar"><div class="cte-crumbs"></div>
                <label class="ui-muted" for="cte-c${A(o.uuid)}">Colour</label>
                <select class="cte-color" id="cte-c${A(o.uuid)}"><option value="coh">Cohesion</option>${fn ? '' : '<option value="age">Last seen</option>'}<option value="size">Size</option></select>
                <button class="ui-button sm cte-back" disabled>Back</button><button class="ui-button sm cte-fit">Fit</button></div>
            <div class="cte-main"><div class="cte-canvas" aria-label="Cluster tree, drag to pan, wheel to zoom"><div class="cte-world"><svg class="cte-edges"></svg></div>
                <div class="cte-note">click select · double-click centre · right-click menu</div>
                <div class="cte-zoom"><button class="ui-button sm icon cte-zin" aria-label="Zoom in">+</button><button class="ui-button sm icon cte-zout" aria-label="Zoom out">&minus;</button></div>
                <div class="cte-legend"></div></div>
                <aside class="ui-panel cte-insp"></aside></div><div class="cte-tip"></div></div>`;
        const $ = s => el.querySelector(s), world = $('.cte-world'), svg = $('.cte-edges'), cv = $('.cte-canvas'), tipEl = $('.cte-tip');
        const nodeUrl = n => {
            const q = o.kind === 'fn' || !o.axis || o.axis === 'overall' ? '' : `?axis=${encodeURIComponent(o.axis)}`;
            return Nav.buildUIUrl(o.collection, ad.path().concat([n.uuid])) + q;
        };

        function ingest(results, pid) {
            results.forEach(c => {
                const n = norm(c, fn);
                if (pid != null) n.par = String(pid);
                S.idx[n.id] = n;
                if (n.par) (S.kids[n.par] = S.kids[n.par] || new Set()).add(n.id);
            });
        }
        const kidsOf = id => [...(S.kids[id] || [])].map(k => S.idx[k]).sort((a, b) => b.n - a.n);
        async function get(extra) {
            const qs = new URLSearchParams({ collection: o.collection, ...ad.query(o), ...extra });
            if (o.pool) qs.set('pool', o.pool);
            const res = await fetch(`${ad.url}?${qs}`);
            if (!res.ok) throw new Error(`Cluster tree failed (${res.status})`);
            return res.json();
        }
        async function load(uuid) {
            const d = await get({ slice: uuid, up: UP, down: DOWN, width: WIDTH });
            ingest(d.results || []);
            focusId = String(d.center_cluster_id);
            S.hiddenAbove = d.hidden_above || 0;
            (d.results || []).forEach(c => { const id = String(c.cluster_id); S.fetched[id] = Math.max(S.fetched[id] || 0, (S.kids[id] || new Set()).size); });
            if (!S.idx[focusId]) throw new Error('Cluster not found');
        }
        async function page(id, extra) {
            const d = await get({ parent: id, ...extra });
            return d.results || [];
        }

        // The cut: up to UP ancestors, the focus, DOWN levels below, siblings of path nodes when opened.
        function cut() {
            const nodes = [], edges = [], ghosts = [], anc = [];
            let c = S.idx[focusId].par;
            while (c && S.idx[c] && anc.length < UP) { anc.unshift(c); c = S.idx[c].par; }
            const hiddenAbove = c || S.hiddenAbove ? 1 : 0, chain = [...anc, focusId];
            const add = (id, depth, pid) => { nodes.push({ id, depth, pid }); if (pid) edges.push({ from: pid, to: id }); };
            chain.forEach((id, i) => add(id, i - anc.length, i ? chain[i - 1] : null));
            chain.forEach((id, i) => {
                if (!i) return;
                const p = S.idx[chain[i - 1]], d = i - anc.length, open = S.sibX.has(p.id), total = Math.max(0, p.total - 1);
                if (!total) return;
                if (open) (S.sibs[p.id] || []).forEach(k => add(k, d, p.id));
                ghosts.push({ pid: p.id, child: id, depth: d, kind: 'sib', open, total, share: 1 - S.idx[id].n / (p.n || 1), more: Math.max(0, total - (S.sibs[p.id] || []).length) });
            });
            const walk = (id, d) => {
                const shown = kidsOf(id);
                if (d > DOWN) return;
                shown.forEach(k => { add(k.id, d, id); walk(k.id, d + 1); });
                const hid = S.idx[id].total - shown.length;
                if (hid > 0) ghosts.push({ pid: id, depth: d, kind: 'more', hid });
            };
            walk(focusId, 1);
            return { nodes, edges, ghosts, hiddenAbove, anc };
        }

        // Layout: leaves stacked, parents centred on their children.
        function layout(c) {
            const kids = {}, gh = {};
            c.nodes.forEach(n => { kids[n.id] = []; });
            c.edges.forEach(e => kids[e.from].push(e.to));
            Object.keys(kids).forEach(k => kids[k].sort((a, b) => S.idx[b].n - S.idx[a].n));
            c.ghosts.forEach(g => { (gh[g.pid] = gh[g.pid] || []).push(g); });
            const pos = {}, nh = id => HM[id];
            let y = 0;
            const place = (id, depth) => {
                const ks = kids[id], extra = (gh[id] || []).filter(g => g.kind === 'more' || g.open);
                if (!ks.length && !extra.length) { pos[id] = { x: depth, y }; y += nh(id) + GY; return; }
                ks.forEach(k => place(k, depth + 1));
                extra.forEach(g => { g.y = y; g.x = depth + 1; y += GH + GY; });
                const ys = ks.map(k => pos[k].y + nh(k) / 2).concat(extra.map(g => g.y + GH / 2));
                pos[id] = { x: depth, y: (Math.min(...ys) + Math.max(...ys)) / 2 - nh(id) / 2 };
            };
            place(c.nodes[0].id, c.nodes[0].depth);
            c.ghosts.filter(g => g.kind === 'sib' && !g.open).forEach(g => {
                const ch = kids[g.pid].find(k => c.nodes.find(n => n.id === k && n.depth <= 0));
                g.x = g.depth; g.y = pos[ch].y + nh(ch) + GY + 20;
            });
            return { pos, nh };
        }

        function colorOf(n) {
            if (colorBy === 'size') return `hsl(215 70% ${Math.round(72 - Math.min(1, Math.log10(Math.max(1, n.n)) / 3.4) * 38)}%)`;
            if (colorBy === 'age') return n.last ? scale(1 - Math.min(1, (Date.now() - n.last) / 864e5 / 540)) : 'var(--dim)';
            return scale(n.coh);
        }
        const spark = (n, col) => {
            if (!n.bins.some(v => v)) return '';
            const w = 212, h = 22, m = Math.max(...n.bins, 1), bw = w / n.bins.length;
            return `<svg class="cte-spark" viewBox="0 0 ${w} ${h}" preserveAspectRatio="none">${n.bins.map((v, i) => `<rect x="${i * bw + 1}" y="${h - v / m * (h - 2) - 1}" width="${bw - 2}" height="${v / m * (h - 2) + 1}" rx="1" fill="${col}" opacity="${v ? 0.85 : 0.2}"/>`).join('')}</svg>`;
        };
        const sigHtml = n => {
            const m = n.rep && S.sigs[n.rep.id];
            return m ? `<div class="cte-sig" title="${A(formatSigComponent(m.namespace, m.return_type, fnName(m) || '', m.parameters).fullSig)}">${FnCards.sigTokens(m)}</div>` : '';
        };
        const dists = n => `<div class="ui-muted cte-row"><span>${E(n.arch[0] ? `${n.arch[0][0]} ${Math.round(n.arch[0][1] * 100)}%` : '')}${n.fmt[0] ? ' · ' + E(n.fmt[0][0]) : ''}</span>${fn ? '' : `<span>${E(span(n))}</span>`}</div>`;
        function cardHtml(n, root) {
            const tags = n.tags.filter(x => x[1] >= 0.1).slice(0, 3).map(x => `<span class="ui-chip">${E(x[0])} ${Math.round(x[1] * 100)}%</span>`).join('');
            return `<span class="cte-strip" style="background:${colorOf(n)}"></span>
                <h4>${n.bm ? '<span title="Bookmarked">★</span>' : ''}<span class="t" title="${A(n.name)}">${E(n.name)}</span>${n.src ? `<span class="ui-chip" title="Name source">${E(n.src)}</span>` : ''}${n.note ? `<span title="${n.note} notes">✎${n.note}</span>` : ''}</h4>
                <div class="cte-row"><b class="mono">${n.n.toLocaleString()}</b><span class="ui-muted">${ad.noun}</span><div class="cte-bar2"><i style="width:${Math.max(3, n.n / root.n * 100)}%"></i></div><b class="mono" title="Cohesion">${Math.round(n.coh * 100)}%</b></div>
                ${fn ? sigHtml(n) : ''}<div class="cte-chips">${tags}</div>${dists(n)}${fn ? '' : spark(n, colorOf(n))}
                ${!fn && n.new30 ? `<div class="cte-chips"><span class="ui-chip ok">+${n.new30} in 30 d</span></div>` : ''}`;
        }

        function draw() {
            const c = cut(), root = S.idx[c.nodes[0].id], els = {};
            world.querySelectorAll('.cte-card,.cte-ghost,.cte-pill').forEach(e => e.remove());
            svg.innerHTML = ''; HM = {};
            c.nodes.forEach(n => {
                const d = document.createElement('div');
                d.className = 'cte-card' + (n.id === focusId ? ' focus' : '') + (n.id === sel ? ' sel' : '');
                d.dataset.id = n.id; d.innerHTML = cardHtml(S.idx[n.id], root);
                world.appendChild(d); els[n.id] = d; HM[n.id] = d.offsetHeight;
            });
            const L = layout(c), X = d => (d - c.nodes[0].depth) * (CW + GX), dmap = {};
            c.nodes.forEach(n => { dmap[n.id] = n; });
            let maxX = 0, maxY = 0, paths = '';
            c.nodes.forEach(n => {
                const p = L.pos[n.id], t = S.idx[n.id], d = els[n.id];
                d.style.left = X(n.depth) + 'px'; d.style.top = p.y + 'px';
                maxX = Math.max(maxX, X(n.depth) + CW); maxY = Math.max(maxY, p.y + L.nh(n.id));
                d.onclick = () => select(n.id); d.ondblclick = () => go(n.id);
                d.onmouseenter = e => tip(e, t); d.onmousemove = moveTip; d.onmouseleave = () => { tipEl.style.display = 'none'; };
                d.oncontextmenu = e => { if (window.showGraphContextMenu) { e.preventDefault(); showGraphContextMenu(e, ad.ctx, { ...t.raw, uuid: t.uuid, name: t.name, size: t.n }); } };
            });
            const pill = (x, y, html, title) => {
                const lb = document.createElement('div');
                lb.className = 'cte-pill mono'; lb.style.left = x + 'px'; lb.style.top = y + 'px'; lb.innerHTML = html; lb.title = title; world.appendChild(lb); return lb;
            };
            c.edges.forEach(e => {
                const a = dmap[e.from], b = dmap[e.to], pa = S.idx[e.from], pb = S.idx[e.to];
                const x1 = X(a.depth) + CW, y1 = L.pos[e.from].y + L.nh(e.from) / 2, x2 = X(b.depth), y2 = L.pos[e.to].y + L.nh(e.to) / 2, mx = (x1 + x2) / 2;
                const share = pb.n / (pa.n || 1), dc = pb.coh - pa.coh;
                paths += `<path d="M${x1},${y1} C${mx},${y1} ${mx},${y2} ${x2},${y2}" class="cte-edge" stroke-width="${(1 + share * 9).toFixed(1)}"/>`;
                pill(mx, (y1 + y2) / 2, `<b>${Math.round(share * 100)}%</b> <span class="${dc >= 0 ? 'up' : 'down'}">${dc >= 0 ? '▲' : '▼'}${Math.abs(Math.round(dc * 100))}</span>`,
                    `${pb.name}: ${Math.round(share * 100)}% of ${pa.name}; cohesion ${dc >= 0 ? '+' : ''}${(dc * 100).toFixed(0)} pts vs parent`);
            });
            // A node with clusters below the cut (no children drawn, no "more" ghost) fades out; a leaf has no stub.
            const hasOut = new Set([...c.edges.map(e => e.from), ...c.ghosts.filter(g => g.kind === 'more').map(g => g.pid)]);
            c.nodes.forEach(n => {
                const t = S.idx[n.id];
                if (!t.total || hasOut.has(n.id)) return;
                const x = X(n.depth) + CW, y = L.pos[n.id].y + L.nh(n.id) / 2;
                paths += `<rect x="${x}" y="${y - 1.25}" width="${FADE}" height="2.5" rx="1.25" fill="url(#cte-fade)"/>`;
                maxX = Math.max(maxX, x + FADE);
                const p = pill(x + FADE / 2, y - 12, `⋯${t.total.toLocaleString()}`, `${t.total.toLocaleString()} cluster${t.total > 1 ? 's' : ''} below: double-click to centre here`);
                p.classList.add('faint'); p.onclick = () => go(n.id);
            });
            c.ghosts.forEach(g => {
                const d = document.createElement('div'), gx = X(g.x), gy = g.y, pa = dmap[g.pid];
                const x1 = X(pa.depth) + CW, y1 = L.pos[g.pid].y + L.nh(g.pid) / 2, y2 = gy + GH / 2, mx = (x1 + gx) / 2;
                d.className = 'cte-ghost';
                if (g.kind === 'more' || g.open) {
                    paths += `<path d="M${x1},${y1} C${mx},${y1} ${mx},${y2} ${gx},${y2}" class="cte-edge dash thin"/>`;
                    if (g.open) {
                        d.innerHTML = `↩ hide siblings<br><small>${g.more ? `${g.more} more not shown (cap ${CAP})` : 'click to collapse'}</small>`;
                        d.onclick = () => { S.sibX.delete(g.pid); draw(); };
                    } else {
                        d.innerHTML = `+${g.hid.toLocaleString()} more children<br><small>load next ${WIDTH}</small>`;
                        d.onclick = () => more(g.pid);
                    }
                } else {
                    paths += `<path d="M${x1},${y1} C${mx},${y1} ${mx},${y2} ${gx},${y2}" class="cte-edge dash" stroke-width="${(1 + g.share * 9).toFixed(1)}"/>`;
                    pill(mx, (y1 + y2) / 2, `<b>${Math.round(g.share * 100)}%</b> <span class="ui-muted">hidden</span>`, `Siblings hold ${Math.round(g.share * 100)}% of ${S.idx[g.pid].name}`);
                    d.innerHTML = `+${g.total} sibling${g.total > 1 ? 's' : ''} <small>▸ show</small><br><small>same parent</small>`;
                    d.title = 'Other children of the same parent';
                    d.onclick = () => siblings(g.pid, g.child);
                }
                d.style.left = gx + 'px'; d.style.top = gy + 'px'; d.style.height = GH + 'px'; world.appendChild(d);
                maxX = Math.max(maxX, gx + CW); maxY = Math.max(maxY, gy + GH);
            });
            if (c.hiddenAbove) {
                const t = document.createElement('div');
                t.className = 'cte-ghost'; t.style.cssText = 'left:0;top:-60px;height:40px'; t.innerHTML = '↑ more ancestors<br><small>centre on the top card</small>';
                t.onclick = () => go(c.nodes[0].id); world.appendChild(t);
            }
            svg.innerHTML = `<defs><linearGradient id="cte-fade" x1="0" x2="1" y1="0" y2="0"><stop offset="0" class="cte-fade0"/><stop offset="1" class="cte-fade1"/></linearGradient></defs>${paths}`; svg.setAttribute('width', maxX + 40); svg.setAttribute('height', maxY + 40);
            size = [maxX, maxY];
            crumbs(c); legend(); $('.cte-back').disabled = !hist.length; apply(); inspect(); sigs(c.nodes);
        }

        // Lazy signature of each visible cluster's first sample function (cached, one small search each).
        async function sigs(nodes) {
            if (!fn) return;
            const need = nodes.map(n => S.idx[n.id]).filter(n => n.rep && !(n.rep.id in S.sigs));
            if (!need.length) return;
            need.forEach(n => { S.sigs[n.rep.id] = null; });
            await Promise.all(need.map(async n => {
                try {
                    const qs = new URLSearchParams({ limit: 1, collection: n.rep.col || o.collection, file_md5: n.rep.md5, entrypoint_address: n.rep.addr });
                    const res = await fetch(`/api/function/search?${qs}`);
                    if (res.ok) S.sigs[n.rep.id] = ((await res.json()).functions || [])[0] || null;
                } catch (e) { /* signature is optional */ }
            }));
            if (el.isConnected) draw();
        }

        function crumbs(c) {
            const chain = [...c.anc, focusId].map(i => S.idx[i]);
            $('.cte-crumbs').innerHTML = (c.hiddenAbove ? '<span>…</span> › ' : '') + chain.map((n, i) => (i < chain.length - 1 ? `<a data-r="${A(n.id)}">${E(n.name)}</a>` : `<b>${E(n.name)}</b>`)).join(' › ');
            $('.cte-crumbs').querySelectorAll('a').forEach(a => { a.onclick = () => go(a.dataset.r); });
        }
        function legend() {
            const m = { coh: ['low cohesion', 'high'], size: ['small', 'large'], age: ['stale', 'recent'] }[colorBy];
            const g = [0, 0.5, 1].map(t => (colorBy === 'size' ? `hsl(215 70% ${72 - t * 34}%)` : scale(t))).join(',');
            $('.cte-legend').innerHTML = `<span>${m[0]}</span><span class="cte-ramp" style="background:linear-gradient(90deg,${g})"></span><span>${m[1]}</span>`;
        }
        const apply = () => { world.style.transform = `translate(${view.x}px,${view.y}px) scale(${view.k})`; };
        function fit() {
            const r = cv.getBoundingClientRect(), w = size[0] + 80, h = size[1] + 120;
            view.k = Math.min(1, r.width / w, r.height / h);
            view.x = (r.width - w * view.k) / 2 + 20 * view.k; view.y = (r.height - h * view.k) / 2 + 50 * view.k; apply();
        }
        function select(id) {
            sel = id;
            el.querySelectorAll('.cte-card').forEach(e => e.classList.toggle('sel', e.dataset.id === id));
            inspect();
        }
        async function go(id) {
            if (id === focusId) return;
            hist.push({ f: focusId, s: sel });
            await recentre(id);
        }
        async function recentre(id) {
            S.sibX.clear(); sel = id;
            try { await load(S.idx[id].uuid); } catch (e) { return toast(e.message); }
            draw(); fit();
        }
        async function more(id) {
            try {
                const n = S.fetched[id] || kidsOf(id).length;
                const rs = await page(id, { width: WIDTH, offset: n });
                ingest(rs, id); S.fetched[id] = n + rs.length;
            } catch (e) { return toast(e.message); }
            draw(); fit();
        }
        async function siblings(pid, child) {
            try {
                if (!S.sibs[pid]) {
                    const rs = await page(pid, { width: CAP + 1, offset: 0 });
                    ingest(rs, pid);
                    S.sibs[pid] = rs.map(c => String(c.cluster_id)).filter(k => k !== child).slice(0, CAP);
                }
            } catch (e) { return toast(e.message); }
            S.sibX.add(pid); draw(); fit();
        }
        const toast = m => (window.showToast ? showToast(m, 'error') : null);

        // Tooltip: small, own.
        function tip(e, n) {
            tipEl.innerHTML = `<b>${E(n.name)}</b>${fn ? sigHtml(n) : ''}<div class="cte-g"><span>UUID</span><b class="mono">${E(UI.shortId ? UI.shortId(n.uuid) : n.uuid)}</b>
                <span>${fn ? 'Functions' : 'Files'}</span><b class="mono">${n.n.toLocaleString()}</b>
                <span>Cohesion</span><b class="mono">${Math.round(n.coh * 100)}%</b>${n.first ? `<span>Seen</span><b>${E(span(n))}</b>` : ''}</div>`;
            tipEl.style.display = 'block'; moveTip(e);
        }
        function moveTip(e) { tipEl.style.left = Math.min(innerWidth - 280, e.clientX + 14) + 'px'; tipEl.style.top = Math.min(innerHeight - 200, e.clientY + 14) + 'px'; }

        // Inspector.
        const distRows = (a, col) => a.slice(0, 6).map(x => `<div class="cte-dist"><span class="n" title="${A(x[0])}">${E(x[0])}</span><div class="cte-bar2"><i style="width:${x[1] * 100}%;background:${col}"></i></div><b class="mono">${Math.round(x[1] * 100)}%</b></div>`).join('');
        function shifts(n, p) {
            const pm = Object.fromEntries(p.tags.concat(p.arch.map(a => ['arch:' + a[0], a[1]])));
            return n.tags.concat(n.arch.map(a => ['arch:' + a[0], a[1]])).map(([k, v]) => [k, v, v - (pm[k] || 0)])
                .filter(x => Math.abs(x[2]) >= 0.05).sort((a, b) => Math.abs(b[2]) - Math.abs(a[2])).slice(0, 4);
        }
        function inspect() {
            const n = S.idx[sel || focusId], p = n.par && S.idx[n.par], col = colorOf(n), sh = p ? shifts(n, p) : [];
            const sec = (t, body) => `<div class="cte-sec"><div class="ui-muted">${t}</div>${body}</div>`;
            const row = (l, v) => `<div class="cte-shift"><span>${l}</span><b class="mono">${v}</b></div>`;
            $('.cte-insp').innerHTML = `<div><div class="ui-muted">${n.id === focusId ? 'Focus' : 'Selected'} · ${fn ? 'function' : 'file'} cluster</div><h3>${n.bm ? '★ ' : ''}${E(n.name)}</h3><div class="ui-muted mono">${E(n.uuid)}</div></div>
                <div class="cte-kv"><div><small>${fn ? 'Functions' : 'Files'}</small><b>${n.n.toLocaleString()}</b></div><div><small>Cohesion</small><b style="color:${col}">${Math.round(n.coh * 100)}%</b></div></div>
                ${fn && n.rep && S.sigs[n.rep.id] ? sec('Sample signature', `<div class="cte-sig full">${FnCards.sigTokens(S.sigs[n.rep.id])}</div>`) : ''}
                ${p ? sec(`Split from “${E(p.name)}”`, row('Share of parent', `${Math.round(n.n / (p.n || 1) * 100)}% · ${n.n}/${p.n}`)
                    + row('Cohesion vs parent', `<span class="${n.coh >= p.coh ? 'up' : 'down'}">${n.coh >= p.coh ? '+' : ''}${Math.round((n.coh - p.coh) * 100)} pts</span>`)
                    + (sh.length ? sh.map(s => row(`${E(s[0])} <span class="ui-muted">${Math.round(s[1] * 100)}%</span>`, `<span class="${s[2] > 0 ? 'up' : 'down'}">${s[2] > 0 ? '▲ +' : '▼ '}${Math.round(s[2] * 100)} pts</span>`)).join('') : '<div class="ui-muted">No shifts above 5 pts.</div>')) : ''}
                ${fn ? '' : sec(`Timeline <span class="mono">${E(span(n))}</span>`, spark(n, col) + row('New in last 30 d', n.new30))}
                ${n.arch.length ? sec('Architecture', distRows(n.arch, 'var(--accent)')) : ''}
                ${n.fmt.length ? sec(fn ? 'File format' : 'Format', distRows(n.fmt, 'var(--accent)')) : ''}
                ${n.tags.length ? sec(fn ? 'Tags (functions, files)' : 'Tags', distRows(n.tags, 'var(--ok)')) : ''}
                <div class="cte-acts"><button class="ui-button sm primary cte-centre" ${n.id === focusId ? 'disabled' : ''}>Centre here</button><button class="ui-button sm cte-open">Open</button></div>`;
            $('.cte-centre').onclick = () => go(n.id);
            $('.cte-open').onclick = e => Nav.openPath(nodeUrl(n), e, { title: 'Cluster', type: 'cluster' });
        }

        // Wiring.
        $('.cte-back').onclick = () => { const h = hist.pop(); if (h) { sel = h.s; recentre(S.idx[h.f].id); } };
        $('.cte-fit').onclick = fit;
        $('.cte-zin').onclick = () => { view.k = Math.min(2, view.k * 1.2); apply(); };
        $('.cte-zout').onclick = () => { view.k = Math.max(0.25, view.k / 1.2); apply(); };
        $('.cte-color').onchange = e => { colorBy = e.target.value; draw(); };
        let drag = null;
        cv.addEventListener('pointerdown', e => {
            if (e.target.closest('.cte-card,.cte-ghost,.cte-pill,.ui-button')) return;
            drag = { x: e.clientX - view.x, y: e.clientY - view.y }; cv.classList.add('drag'); cv.setPointerCapture(e.pointerId);
        });
        cv.addEventListener('pointermove', e => { if (drag) { view.x = e.clientX - drag.x; view.y = e.clientY - drag.y; apply(); } });
        cv.addEventListener('pointerup', () => { drag = null; cv.classList.remove('drag'); });
        cv.addEventListener('wheel', e => {
            e.preventDefault();
            const r = cv.getBoundingClientRect(), k = Math.max(0.25, Math.min(2, view.k * (e.deltaY < 0 ? 1.1 : 0.9))), px = e.clientX - r.left, py = e.clientY - r.top;
            view.x = px - (px - view.x) * k / view.k; view.y = py - (py - view.y) * k / view.k; view.k = k; apply();
        }, { passive: false });

        $('.cte-insp').innerHTML = '<div class="ui-empty">Loading...</div>';
        load(focus).then(() => { sel = focusId; draw(); fit(); })
            .catch(e => { el.innerHTML = `<div class="ui-notice error"><div>${E(e.message)}</div></div>`; });
    }

    // Overview card: the focus with its ancestors and children as indented rows.
    async function mini(el, o) {
        const ad = ADAPTERS[o.kind || 'file'], fn = o.kind === 'fn', idx = {}, kids = {};
        const qs = new URLSearchParams({ collection: o.collection, ...ad.query(o), slice: o.uuid, up: UP, down: 1, width: 6 });
        if (o.pool) qs.set('pool', o.pool);
        try {
            const res = await fetch(`${ad.url}?${qs}`);
            if (!res.ok) throw new Error(`Cluster tree failed (${res.status})`);
            const d = await res.json(), fid = String(d.center_cluster_id);
            (d.results || []).forEach(c => { const n = norm(c, fn); idx[n.id] = n; if (n.par) (kids[n.par] = kids[n.par] || []).push(n); });
            if (!idx[fid]) throw new Error('Cluster not found');
            const chain = [];
            for (let c = fid; c && idx[c] && chain.length <= UP; c = idx[c].par) chain.unshift(c);
            const sub = (kids[fid] || []).sort((a, b) => b.n - a.n), hid = Math.max(0, idx[fid].total - sub.length);
            // Same look as the Hierarchy view: d3.cluster, bezier links, cohesion-coloured circles, haloed labels.
            const W = 300, H = 170, ML = 12, MR = 100;
            const data = id => ({ n: idx[id], children: id === fid ? sub.map(k => ({ n: k })) : chain[chain.indexOf(id) + 1] ? [data(chain[chain.indexOf(id) + 1])] : [] });
            const root = d3.hierarchy(data(chain[0]));
            d3.cluster().size([H - 40, W - ML - MR])(root);
            const lab = n => (n.name.length > 20 ? n.name.slice(0, 19) + '…' : n.name);
            const svg = d3.create('svg').attr('class', 'cte-msvg').attr('viewBox', `0 0 ${W} ${H}`);
            const g = svg.append('g').attr('transform', `translate(${ML},20)`);
            g.selectAll('path').data(root.links()).join('path').attr('fill', 'none').attr('stroke', 'var(--border)').attr('stroke-width', 1.5)
                .attr('d', d3.linkHorizontal().x(d => d.y).y(d => d.x));
            const nd = g.selectAll('g').data(root.descendants()).join('g').attr('class', d => 'cte-mn' + (d.data.n.id === fid ? ' cur' : '')).attr('transform', d => `translate(${d.y},${d.x})`).attr('data-u', d => d.data.n.uuid);
            nd.append('circle').attr('r', 7).attr('stroke', d => scale(d.data.n.coh)).attr('fill', d => scale(d.data.n.coh)).attr('stroke-width', 2);
            nd.append('title').text(d => `${d.data.n.name} · ${d.data.n.n.toLocaleString()} ${ad.noun}`);
            nd.append('text').attr('dy', '.35em').attr('x', d => (d.children ? 0 : 13)).attr('y', d => (d.children ? -14 : 0)).attr('text-anchor', d => (d.children ? 'middle' : 'start'))
                .attr('class', 'cte-mtxt').text(d => lab(d.data.n)).clone(true).lower().attr('class', 'cte-mhalo');
            el.innerHTML = '';
            el.appendChild(svg.node());
            if (hid) el.insertAdjacentHTML('beforeend', `<div class="ui-muted cte-mmore">+${hid} more children</div>`);
            // Hover a node: grow it and show its figures. Click anywhere: o.onOpen (the Tree tab).
            const tipEl = document.createElement('div');
            tipEl.className = 'cte-tip';
            el.appendChild(tipEl);
            nd.on('mouseover', function (e, d) {
                const n = d.data.n;
                d3.select(this).select('circle').attr('r', 10);
                tipEl.innerHTML = `<b>${E(n.name)}</b><div class="cte-g"><span>${fn ? 'Functions' : 'Files'}</span><b class="mono">${n.n.toLocaleString()}</b><span>Cohesion</span><b class="mono">${Math.round(n.coh * 100)}%</b>${n.first ? `<span>Seen</span><b>${E(span(n))}</b>` : ''}</div>`;
                tipEl.style.display = 'block';
            }).on('mousemove', e => { tipEl.style.left = Math.min(innerWidth - 280, e.clientX + 14) + 'px'; tipEl.style.top = Math.min(innerHeight - 140, e.clientY + 14) + 'px'; })
                .on('mouseout', function () { d3.select(this).select('circle').attr('r', 7); tipEl.style.display = 'none'; });
            svg.style('cursor', 'pointer').attr('role', 'button').attr('aria-label', 'Open the Tree tab');
            el.onclick = () => o.onOpen && o.onOpen();
        } catch (e) { el.innerHTML = `<div class="ui-muted">${E(e.message)}</div>`; }
    }

    return { render, mini };
})();
