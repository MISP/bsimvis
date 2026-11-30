/**
 * Overview tab of a file cluster: one card per tab (Members, Metadata,
 * Functions), then the presence matrix (shared lanes x member files) and the
 * code map (each file's lanes in fixed slots, so a gap is a lane the file lacks).
 *
 *   ClusterOverview.render(el, ClusterDetailView);
 *
 * Members and Metadata come from what the view already loaded (the cluster
 * summary, its direct members and its sample of the subtree). The lanes come from one
 * /api/bin_sim/nway call (`columns=files`, lanes closed, no page limit: the
 * groups without their rows), drawn when it answers. A lane or a file opens the
 * Functions tab on the N-way Focus that holds exactly its functions. Colors and
 * icons are the Functions tab's own. Names come off uploaded samples, so every
 * value is escaped.
 */
(function () {
    const MAX_LANES = 15;
    const TOP = 5;
    const MEMBERS = 8;
    const LANE_TIER = 0.8; // the Functions tab's default lane tier
    const RARE = 'color-mix(in srgb, var(--warning, #d97706) 55%, var(--card-bg))';
    // Same icon + color as the Functions tab's All / Core / Partial / Unique.
    const LOOK = {
        all: ['fa-solid fa-layer-group', 'var(--info, #3b82f6)', 'All'],
        core: ['fa-solid fa-bullseye', 'var(--success)', 'Core'],
        partial: ['fa-solid fa-circle-half-stroke', 'var(--warning, #d97706)', 'Partial'],
        unique: ['fa-solid fa-fingerprint', 'var(--token-instruction, #e11d48)', 'Unique'],
    };
    const TIER = { core: LOOK.core[1], common: LOOK.partial[1], rare: RARE };

    const CSS = `
.cov { display:flex; flex-direction:column; gap:14px; padding-bottom:20px; }
.cov-hub { display:grid; grid-template-columns:minmax(0,1fr); gap:12px; align-items:start; }
.cov-dists { display:grid; grid-template-columns:repeat(auto-fit, minmax(190px, 1fr)); gap:12px 18px; }
@media (min-width:1000px) {
  .cov-hub { grid-template-columns:repeat(12, minmax(0,1fr)); }
  .cov-hub > .cov-c-coh { grid-column:span 4; }
  .cov-hub > .cov-c-mem { grid-column:span 8; }
  .cov-hub > .cov-c-meta { grid-column:span 7; }
  .cov-hub > .cov-c-tl { grid-column:span 5; }
  .cov-hub > .cov-c-fn { grid-column:span 12; }
  .cov-hub > .cov-c-mem .cov-list { display:grid; grid-template-columns:repeat(2, minmax(0,1fr)); column-gap:16px; }
}
.cov-card { background:var(--card-bg); border:1px solid var(--border); border-radius:10px; padding:14px 16px; display:flex; flex-direction:column; gap:12px; min-width:0; }
.cov-title { display:flex; align-items:center; gap:9px; min-width:0; flex-wrap:wrap; }
.cov-title b { font-size:0.95rem; }
.cov-ico { width:28px; height:28px; border-radius:7px; display:grid; place-items:center; flex-shrink:0; color:var(--c); background:color-mix(in srgb, var(--c) 16%, transparent); font-size:0.85rem; }
.cov-info { color:var(--dim); font-size:0.78rem; cursor:help; }
.cov-info:hover { color:var(--text); }
.cov-big { margin-left:auto; font-size:1.35rem; font-weight:700; font-variant-numeric:tabular-nums; }
.ui-panel-head > .cov-big + .end { margin-left:8px; }
.cov-big small { font-size:0.7rem; color:var(--dim); font-weight:400; margin-left:4px; }
.cov-duo { display:grid; grid-template-columns:minmax(0,1fr); gap:14px; align-items:start; }
@media (min-width:1500px) { .cov-duo { grid-template-columns:minmax(0,1fr) minmax(0,1fr); } .cov-duo > .cov-card, .cov-duo > .ui-panel { grid-column:2; grid-row:1; position:sticky; top:8px; } .cov-duo > #cov-lanes { grid-column:1; grid-row:1; } .cov-duo .cov-lin { height:480px; } }
.cov-lin { height:300px; border:1px solid var(--border); border-radius:8px; overflow:hidden; display:flex; flex-direction:column; }
.cov-lin .lin-root { flex:1; min-height:0; }
.cov-lin svg, .cov-lin canvas { cursor:pointer; }
.cov-lin .lin-tb, .cov-lin .lin-glist { display:none; }
.cov-foot { margin-top:auto; display:flex; gap:6px; flex-wrap:wrap; }
.cov-btn { display:inline-flex; align-items:center; gap:6px; }
.cov-btn i { color:var(--c, inherit); }
.cov-list { display:flex; flex-direction:column; gap:2px; font-size:0.8rem; }
.cov-row { display:grid; grid-template-columns:16px minmax(0,1fr) auto 44px; gap:8px; align-items:center; min-width:0; padding:3px 4px; border-radius:5px; }
.cov-row:hover { background:var(--hover); }
.cov-row > * { min-width:0; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.cov-arch { font-size:0.66rem; padding:1px 6px; border-radius:4px; border:1px solid var(--border); color:var(--dim); }
.cov-more { font-size:0.72rem; color:var(--dim); padding-left:28px; }
.cov-sbar { display:flex; gap:2px; height:10px; border-radius:4px; overflow:hidden; background:var(--hover); }
.cov-sbar > span { display:block; min-width:3px; }
.cov-sbar.big { height:12px; border-radius:6px; background:none; }
.cov-sbar.big > span { border-radius:3px; min-width:4px; }
.cov-sbar.big > span:hover { filter:brightness(1.2); }
.cov-mleg { display:flex; flex-wrap:wrap; gap:3px 12px; font-size:0.74rem; color:var(--dim); margin-top:6px; }
.cov-mleg span { display:inline-flex; align-items:center; gap:5px; min-width:0; max-width:100%; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
.cov-mleg i { width:8px; height:8px; border-radius:50%; flex-shrink:0; }
.cov-mleg b { color:var(--text); font-weight:600; }
.cov-h3 { font-size:0.62rem; text-transform:uppercase; letter-spacing:1px; color:var(--dim); margin-bottom:5px; }
.cov-fpm { display:flex; gap:8px 16px; flex-wrap:wrap; font-size:0.78rem; color:var(--dim); }
.cov-fpm i, .cov-h3 i { margin-right:3px; }
.cov-fpm b { color:var(--text); }
.cov-chips { display:flex; gap:5px; flex-wrap:wrap; }
.cov-chip { font-size:0.68rem; padding:1px 7px 1px 5px; border-radius:10px; border:1px solid var(--border); white-space:nowrap; max-width:100%; overflow:hidden; text-overflow:ellipsis; display:inline-flex; align-items:center; gap:5px; }
.cov-chip::before { content:''; width:7px; height:7px; border-radius:50%; background:var(--c); flex-shrink:0; }
.cov-tiles { display:grid; grid-template-columns:repeat(3, minmax(0,1fr)); gap:6px; }
.cov-tile { text-align:left; font:inherit; color:var(--text); cursor:pointer; border:1px solid color-mix(in srgb, var(--c) 40%, var(--border)); background:color-mix(in srgb, var(--c) 9%, transparent); border-radius:7px; padding:7px 9px; display:flex; flex-direction:column; gap:1px; min-width:0; }
.cov-tile:hover { background:color-mix(in srgb, var(--c) 18%, transparent); }
.cov-tile span { font-size:0.7rem; color:var(--c); white-space:nowrap; }
.cov-tile b { font-size:1.15rem; font-variant-numeric:tabular-nums; }
.cov-lane { display:grid; grid-template-columns:minmax(50%,1fr) minmax(0,max-content) 36px; gap:8px; align-items:center; font-size:0.78rem; padding:3px 4px; border-radius:5px; cursor:pointer; }
.cov-lane:hover { background:var(--hover); }
.cov-lane > span:first-child { overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.cov-dots { display:flex; gap:1px; min-width:0; }
.cov-dots i { flex:0 1 5px; min-width:1px; height:11px; border-radius:1px; background:var(--hover); display:block; }
.cov-legend { display:flex; gap:12px; flex-wrap:wrap; font-size:0.72rem; color:var(--dim); }
.cov-legend span { display:inline-flex; align-items:center; gap:5px; }
.cov-legend .sw { width:10px; height:10px; border-radius:2px; display:inline-block; }
.cov-scroll { overflow-x:auto; }
.cov-mx { display:grid; font-size:0.76rem; width:max-content; }
.cov-mx > div { min-width:0; }
.cov-mx .bar { display:flex; flex-direction:column; justify-content:flex-end; align-items:center; gap:2px; height:92px; cursor:pointer; font-size:0.66rem; color:var(--dim); border-radius:4px 4px 0 0; }
.cov-mx .bar:hover { background:var(--hover); color:var(--text); }
.cov-mx .bar i { display:block; width:16px; border-radius:3px 3px 0 0; }
.cov-mx .name { display:flex; align-items:center; gap:5px; padding:0 10px 0 4px; height:24px; overflow:hidden; white-space:nowrap; }
.cov-mx .tot { display:flex; align-items:center; gap:5px; justify-content:flex-end; padding-right:10px; height:24px; color:var(--dim); font-size:0.68rem; font-variant-numeric:tabular-nums; }
.cov-mx .tot i { display:block; height:8px; border-radius:2px; background:var(--dim); opacity:.55; }
.cov-mx .cell { position:relative; height:24px; display:flex; align-items:center; justify-content:center; cursor:pointer; }
.cov-mx .cell:hover { background:var(--hover); }
.cov-mx .cell::before { content:''; position:absolute; left:50%; width:2px; margin-left:-1px; background:var(--ln); }
.cov-mx .cell.full::before { top:0; bottom:0; }
.cov-mx .cell.lo::before { top:50%; bottom:0; }
.cov-mx .cell.hi::before { top:0; bottom:50%; }
.cov-mx .cell b { position:relative; width:11px; height:11px; border-radius:50%; background:var(--ln); box-shadow:0 0 0 2px var(--card-bg); }
.cov-mx .cell s { position:relative; width:5px; height:5px; border-radius:50%; background:var(--border); }
.cov-mx .uq { height:24px; display:flex; align-items:center; justify-content:center; gap:4px; color:${LOOK.unique[1]}; font-size:0.7rem; cursor:pointer; font-variant-numeric:tabular-nums; border-left:1px solid var(--border); }
.cov-mx .uq:hover { background:var(--hover); }
.cov-mx .uqh { height:92px; display:flex; align-items:flex-end; justify-content:center; padding-bottom:4px; color:${LOOK.unique[1]}; border-left:1px solid var(--border); }
.cov-mx .lbl { writing-mode:vertical-rl; transform:rotate(180deg); white-space:nowrap; overflow:hidden; text-overflow:ellipsis; max-height:160px; padding:8px 0 0; color:var(--dim); font-size:0.7rem; justify-self:center; cursor:pointer; }
.cov-mx .lbl:hover { color:var(--text); }
.cov-mx .stripe { background:color-mix(in srgb, var(--hover) 55%, transparent); }
.cov-fp { display:flex; flex-direction:column; gap:4px; min-width:560px; }
.cov-fp .r { display:grid; grid-template-columns:210px minmax(0,1fr) 48px; gap:10px; align-items:center; font-size:0.78rem; }
.cov-fp .r > span:first-child { overflow:hidden; white-space:nowrap; display:flex; gap:5px; align-items:center; }
.cov-fp .hdr { color:var(--dim); font-size:0.62rem; text-transform:uppercase; letter-spacing:1px; }
.cov-track { display:flex; gap:2px; height:18px; }
.cov-track > span { height:100%; border-radius:3px; min-width:4px; cursor:pointer; }
.cov-track > span:hover { filter:brightness(1.2); outline:1px solid var(--text); }
.cov-track > span.miss { background:repeating-linear-gradient(135deg, transparent 0 3px, color-mix(in srgb, var(--dim) 35%, transparent) 3px 4px); border:1px dashed color-mix(in srgb, var(--dim) 60%, transparent); }
.cov-lanehdr { display:flex; gap:2px; }
.cov-lanehdr > span { min-width:4px; border-top:3px solid; border-radius:2px; }
.cov-wait { color:var(--dim); font-size:0.78rem; padding:6px 0; }
.cov-tl svg { display:block; width:100%; height:120px; }
.cov-tl .ln { fill:none; stroke:var(--info, #3b82f6); stroke-width:2; vector-effect:non-scaling-stroke; }
.cov-tl .ar { fill:color-mix(in srgb, var(--info, #3b82f6) 14%, transparent); }
.cov-tl .br { fill:color-mix(in srgb, var(--success) 70%, transparent); }
.cov-tl .br:hover { fill:var(--success); }
.cov-tl .ax { display:flex; justify-content:space-between; font-size:0.68rem; color:var(--dim); }
.cov-tl-facts { display:grid; grid-template-columns:repeat(2, minmax(0,1fr)); }
.cov-tl-seg { display:flex; gap:4px; flex-wrap:wrap; }
.cov-tl-seg button { font:inherit; font-size:0.7rem; padding:2px 8px; border-radius:10px; border:1px solid var(--border); background:none; color:var(--dim); cursor:pointer; }
.cov-tl-seg button[aria-pressed="true"] { color:var(--text); border-color:var(--info, #3b82f6); background:color-mix(in srgb, var(--info, #3b82f6) 12%, transparent); }
.cov .nway-busy.inline { width:auto; }
`;

    function css() {
        if (document.getElementById('cov-css')) return;
        const s = document.createElement('style');
        s.id = 'cov-css';
        s.textContent = CSS;
        document.head.appendChild(s);
    }

    let cur = null; // the drawn lanes model, for the click handlers

    const num = v => Number(v || 0).toLocaleString();
    const ones = mask => mask.split('1').length - 1;
    const share = (v, total) => `${total ? (v / total * 100).toFixed(2) : 0}%`;
    const spin = text => `<div class="cov-wait"><i class="fa-solid fa-spinner fa-spin"></i> ${escapeHtml(text)}</div>`;
    const go = js => `onclick="${escapeAttr(js)}"`;

    // Same bands as the server's lane tiers (nway_group_service._lane_tiers).
    function tierOf(files, n) {
        const core = Math.max(2, Math.ceil(LANE_TIER * n));
        const common = Math.max(2, Math.ceil(core / 2));
        return files >= core ? 'core' : files >= common ? 'common' : 'rare';
    }

    // Panel head: icon, name, an (i) with the long explanation, `right` (a figure), then `end` (its one link).
    const title = (icon, color, name, info, right, end) => `<div class="ui-panel-head">
        <span class="ui-ico" style="--c:${color}"><i class="${icon}"></i></span><b>${name}</b>
        ${info ? `<details class="ui-info"><summary aria-label="About ${escapeAttr(name)}">i</summary><div>${escapeHtml(info)}</div></details>` : ''}${right || ''}
        ${end ? `<span class="end">${end}</span>` : ''}</div>`;
    const btn = (icon, color, label, js, tip) => `<button type="button" class="ui-button sm" ${tip ? `title="${escapeAttr(tip)}"` : ''} ${go(js)}><i class="${icon}"></i> ${escapeHtml(label)}</button>`;
    // Core / partial / unique share bar.
    const meter = parts => {
        const total = parts.reduce((s, p) => s + (Number(p[1]) || 0), 0);
        return `<span class="ui-meter" style="width:100%" title="${escapeAttr(parts.map(([, v, l]) => `${l} ${num(v)}`).join(' · '))}">${parts.filter(p => p[1] > 0)
            .map(([color, v]) => `<i style="--c:${color}; width:${(v / total * 100).toFixed(2)}%"></i>`).join('')}</span>`;
    };

    // ---- Members: the main file, the most central direct members, then the summary's sample of the subtree ----
    // ponytail: no file search here -- its bin_cluster_uuid index is empty for any node with children.
    function membersCard(v, c) {
        const direct = v.memberCache[c.cluster_uuid] || [];
        const kids = (v.childrenMap[c.cluster_id] || []).length;
        const med = c.medoid || '';
        const mf = (v._medoidFiles || {})[med] || {};
        const named = Object.fromEntries([...(c.sample_members || []), ...direct].map(m => [m.id, m.file_name || m.name]));
        const known = Object.fromEntries(direct.map(m => [m.id, m]));
        const seen = new Set(), files = [];
        const add = (id, name, arch, cen) => {
            if (!id || seen.has(id)) return;
            seen.add(id);
            const k = known[id] || {};
            files.push({ id, name: name || named[id], arch: arch || k.language_id, cen: cen ?? k.centrality });
        };
        if (med) add(med, mf.file_name, mf.language_id);
        [...direct].sort((a, b) => (b.centrality ?? -1) - (a.centrality ?? -1)).forEach(m => add(m.id, m.name, m.language_id, m.centrality));
        (c.sample_members || []).forEach(m => add(m.id, m.file_name || m.name));
        const total = Number(c.count || 0);
        const rows = files.slice(0, MEMBERS).map(f => {
            const at = String(f.id).lastIndexOf(':file:');
            const coll = at > 0 ? f.id.slice(0, at) : v.collection || '';
            const md5 = String(f.id).split(':').pop();
            const arch = String(f.arch || '').split(':')[0];
            return `<div class="cov-row">
                <span style="color:var(--accent)" ${f.id === med ? 'title="Main file (medoid)"' : ''}>${f.id === med ? '★' : ''}</span>
                ${EntityRenderer.renderFileName(f.name || md5, md5, coll)}
                <span>${arch ? `<span class="ui-chip sq">${escapeHtml(arch)}</span>` : ''}</span>
                <span class="dim" style="text-align:right" ${f.cen == null ? '' : 'title="Centrality"'}>${f.cen == null ? '' : Number(f.cen).toFixed(2)}</span></div>`;
        }).join('');
        const more = [total > Math.min(MEMBERS, files.length) ? `+${num(total - Math.min(MEMBERS, files.length))} more` : '', kids ? `${num(kids)} sub-cluster${kids > 1 ? 's' : ''}` : ''].filter(Boolean).join(' · ');
        return `<div class="ui-panel cov-c-mem">
            ${title('fa-solid fa-users', 'var(--accent)', 'Members', 'Every file of this cluster and its sub-clusters. ★ is the main file, the most central one.', `<span class="cov-big">${num(total)}<small>files</small></span>`, btn('fa-solid fa-list', '', 'All', "ClusterDetailView.switchTab('members')", 'All members'))}
            <div class="cov-list">${rows || '<div class="dim">No members listed.</div>'}${more ? `<div class="cov-more">${more}</div>` : ''}</div>
        </div>`;
    }

    // `AARCH64:LE:64:v8A` -> `AARCH64 64-bit`; `Executable and Linking Format (ELF)` -> `ELF`.
    const shortValue = (key, value) => {
        const v = String(value ?? '');
        if (key === 'arch') {
            const p = v.split(':');
            return p.length > 2 ? `${p[0]} ${p[2]}-bit` : v;
        }
        return (v.match(/\(([^)]+)\)\s*$/) || [null, v])[1];
    };

    // One distribution as a stacked coverage bar, with a legend of its top values (none for uuid-valued ones).
    function distBlock(label, icon, key, d) {
        const sorted = [...d].sort((a, b) => b.count - a.count);
        const color = (it, i) => escapeAttr(metadataColor(it, i));
        const bar = `<div class="cov-sbar big">${sorted.map((it, i) => `<span style="flex:${Number(it.count)}; background:${color(it, i)}" title="${escapeAttr(`${it.value}: ${it.count} (${metadataPercent(it).toFixed(0)}%)`)}"></span>`).join('')}</div>`;
        const leg = key === 'batch' ? '' : `<div class="cov-mleg">${sorted.slice(0, 3).map((it, i) => `<span title="${escapeAttr(String(it.value))}"><i style="background:${color(it, i)}"></i>${escapeHtml(shortValue(key, it.value))} <b>${metadataPercent(it).toFixed(0)}%</b></span>`).join('')}${sorted.length > 3 ? `<span class="dim">+${num(sorted.length - 3)}</span>` : ''}</div>`;
        return `<div><div class="cov-h3"><i class="${icon}"></i> ${label} <span style="float:right">${num(d.length)}</span></div>${bar}${leg}</div>`;
    }

    // ---- Metadata: the cluster summary ----
    function metadataCard(c) {
        const rows = [['Architecture', 'fa-solid fa-microchip', 'arch', c.architecture_distribution], ['Format', 'fa-solid fa-file-code', 'format', c.executable_format_distribution], ['Batch', 'fa-solid fa-box', 'batch', c.batch_uuid_distribution]]
            .filter(([, , , d]) => d && d.length).map(a => distBlock(...a)).join('');
        const tags = [c.tag_distribution, c.file_tag_distribution].flatMap(by => Object.values(by || {}).flat())
            .sort((a, b) => metadataPercent(b) - metadataPercent(a)).slice(0, 6);
        const s = c.function_count_stats || {};
        const fpm = s.min === undefined ? '' : `<div class="cov-fpm"><span title="Functions per member"><i class="fa-solid fa-list-ol"></i> ${[['min', s.min], ['avg', s.avg], ['max', s.max]].map(([l, x]) => `${l} <b>${num(Math.round(x))}</b>`).join(' · ')}</span></div>`;
        const archs = (c.architecture_distribution || []).length;
        return `<div class="ui-panel cov-c-meta">
            ${title('fa-solid fa-chart-pie', 'var(--info)', 'Metadata', 'How the member files split by architecture, format and upload batch, and the tags most of them carry.', archs ? `<span class="cov-big">${num(archs)}<small>arch${archs > 1 ? 's' : ''}</small></span>` : '', btn('fa-solid fa-chart-pie', '', 'All', "ClusterDetailView.switchTab('metadata')", 'All distributions'))}
            ${rows ? `<div class="cov-dists">${rows}</div>` : `<div class="ui-muted" title="A cluster below the configured min_cohesion reports none.">No distributions stored.</div>`}
            ${fpm}
            ${tags.length ? `<div class="cov-chips">${tags.map((t, i) => `<span class="ui-chip" style="--c:${escapeAttr(metadataColor(t, i, 'tag_id'))}" title="${escapeAttr(t.tag_id)}">${escapeHtml(t.tag_id)} <span class="dim">${metadataPercent(t).toFixed(0)}%</span></span>`).join('')}</div>` : ''}
        </div>`;
    }

    // ---- Timeline: cumulative members over time, from the cluster's stored day counts ----
    const DAY = 86400000;
    const TL = { entry_date: 'Uploaded', first_seen: 'First seen', last_seen: 'Last seen' };
    const day = ms => new Date(+ms).toISOString().slice(0, 10);
    let tlCluster = null;

    // Step curve of the running member count, plus one bar per day sized by that day's new members.
    function timelineChart(t) {
        const days = t.days || [];
        if (!days.length) return '<div class="dim" style="font-size:0.78rem;">No dates.</div>';
        const a = days[0][0] - DAY, b = Math.max(days[days.length - 1][0], Date.now()) + DAY;
        const W = 1000, H = 100, x = d => ((d - a) / (b - a) * W).toFixed(1);
        const total = days.reduce((s, d) => s + d[1], 0), peak = Math.max(...days.map(d => d[1]));
        let cum = 0, path = `M${x(a)},${H}`;
        const bars = days.map(([d, n]) => {
            path += ` H${x(d)} V${(H - (cum + n) / total * H * 0.95).toFixed(1)}`;
            cum += n;
            const h = Math.max(2, n / peak * H * 0.3);
            return `<rect class="br" x="${x(d)}" y="${(H - h).toFixed(1)}" width="${Math.max(3, W / 250)}" height="${h.toFixed(1)}"><title>${day(d)}: +${n} (${cum} total)</title></rect>`;
        }).join('');
        path += ` H${W}`;
        return `<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" role="img" aria-label="Members over time">
            <path class="ar" d="${path} V${H} Z"></path><path class="ln" d="${path}"></path>${bars}</svg>
            <div class="ax"><span>${day(a + DAY)}</span><span>${num(total)} members dated</span><span>today</span></div>`;
    }

    // Date field picker, in the Timeline panel head.
    function timelineSeg(c, field) {
        const tl = c.timeline || {};
        const fields = Object.keys(TL).filter(f => tl[f]);
        return fields.length > 1 ? `<span class="ui-seg sm" id="cov-tl-seg" role="group" aria-label="Date">${fields.map(f => `<button type="button" data-f="${f}" aria-pressed="${f === field}" ${go(`ClusterOverview.timeline('${f}')`)}>${TL[f]}</button>`).join('')}</span>` : '';
    }

    function timelineBody(c, field) {
        const tl = c.timeline || {};
        const t = tl[field] || {};
        const facts = [
            ['First added', c.first_added], ['Last added', c.last_added], ['First seen', c.first_seen], ['Last seen', c.last_seen],
        ].filter(([, v]) => v).map(([l, v]) => `<span>${l} <b>${day(v)}</b></span>`).join('');
        return `<div class="cov-tl">${timelineChart(t)}</div>${facts ? `<div class="cov-fpm cov-tl-facts">${facts}</div>` : ''}`;
    }

    function timelineCard(v, c) {
        tlCluster = c;
        const tl = c.timeline || {};
        const field = Object.keys(TL).find(f => tl[f]);
        const fresh = Number(c.new_members || 0);
        const body = field ? timelineBody(c, field)
            : `<div class="ui-muted" title="Rebuild its clusters, or run: bsimvis metadata backfill-timeline -c ${escapeAttr(v.collection || '<collection>')}">No member dates stored.</div>`;
        return `<div class="ui-panel cov-c-tl">
            ${title('fa-solid fa-chart-line', 'var(--info)', 'Timeline', 'Members over time: the line is the running count, a bar is one day\'s new members. Uploaded is the upload date; First and Last seen are the in-the-wild dates an upload can carry.', field ? `<span class="cov-big" title="Members uploaded in the last 30 days">+${num(fresh)}<small>30 d</small></span>` : '', field ? timelineSeg(c, field) : '')}
            <div id="cov-tl-body" style="display:flex; flex-direction:column; gap:8px;">${body}</div>
        </div>`;
    }

    // ---- Functions: N-way counts and the biggest lanes ----
    function functionsCard(c) {
        return `<div class="ui-panel cov-c-fn">
            ${title(LOOK.all[0], LOOK.all[1], 'Functions', 'Code functions aligned across the member files. Core: in every file. Partial: in some. Unique: in one file only.', `<span class="cov-big" id="cov-fn-total"></span>`, btn(LOOK.all[0], '', 'N-way table', "ClusterOverview.openFunctions({ tab: 'all' })"))}
            <div id="cov-fn-body" style="display:flex; flex-direction:column; gap:10px;">${spin(`Aligning functions across ${num(c.count)} files…`)}</div>
        </div>`;
    }

    function lineageCard() {
        return `<div class="ui-panel">
            ${title('fa-solid fa-sitemap', 'var(--accent)', 'Lineage', 'Who inherited what from whom: a preview of the lineage tree of this cluster\'s files. Drag to pan, scroll to zoom, click to open the full lineage.', '', btn('fa-solid fa-sitemap', '', 'Full lineage', 'ClusterDetailView.openLineage(event)'))}
            <div id="cov-lin" class="cov-lin">${spin('Building the lineage…')}</div>
        </div>`;
    }

    // ponytail: the lineage page's widget with its toolbar hidden; a node click is swallowed, no dock here.
    let linInst = null;
    async function loadLineage(el, v, c) {
        const host = el.querySelector('#cov-lin');
        const uuid = c.cluster_uuid;
        const qs = new URLSearchParams({ cluster_uuid: uuid, axis: v.axis, columns: 'files', order: 'tree', scope: 'code', tab: 'all', group: 'lane' });
        // the table's group_* tuning (lane tiers, fold, merge), as the lineage page sends it: the Lanes lens matches its tab
        for (const [k, val] of Object.entries(NwayPanel.DEFAULTS)) if (k.startsWith('group_') && val !== '' && val != null) qs.set(k, String(val));
        if (v.params && v.params.pool) qs.set('pool', v.params.pool);
        else qs.set('collection', v.collection || '');
        try {
            const res = await fetch(`/api/bin_sim/nway/lineage?${qs}`, { signal: AbortSignal.timeout(180000) });
            const doc = await res.json();
            if (!res.ok) throw new Error(doc.message || doc.error || `HTTP ${res.status}`);
            if (v.selectedClusterUuid !== uuid || !host.isConnected) return;
            if (linInst) linInst.destroy();
            doc.scope = 'code';
            // same default as the lineage page: the remembered pick, else Ring for a wide enough set (NwayRing.autoView)
            let mem = ''; try { mem = localStorage.getItem('nway.lview') || ''; } catch (e) { /* ignore */ }
            const pick = window.NwayRing ? window.NwayRing.chooseView('', mem, doc).view : 'tree';
            linInst = window.NwayLineage.mount(host, { view: pick === 'tracks' || pick === 'ring' ? pick : 'tree', lens: 'lanes', laneNames: false, onNode: () => true });
            linInst.setDoc(doc, 'lanes');
            // a click in the graph opens the full lineage; a pan or drag (moved > 5 px) and the zoom buttons do not
            let p0 = null;
            host.onpointerdown = e => { p0 = [e.clientX, e.clientY]; };
            host.onclick = e => {
                if (e.target.closest('.lin-zoom, button, input, select')) return;
                if (p0 && Math.hypot(e.clientX - p0[0], e.clientY - p0[1]) > 5) return;
                ClusterDetailView.openLineage(e);
            };
        } catch (e) {
            if (host.isConnected) host.innerHTML = `<div class="dim" style="font-size:0.78rem; padding:10px;">${escapeHtml(e.message || String(e))}</div>`;
        }
    }

    const laneName = (names, g) => (names[g.id] && !/^unnamed/i.test(names[g.id])) ? names[g.id] : g.hint ? `${g.hint}…` : `${ones(g.mask)}-file lane`;
    const laneTip = (g, n) => `${g.rows} functions in ${ones(g.mask)} of ${n} files. Click to open them.`;
    const laneGo = g => go(`ClusterOverview.openLane(${jsString(g.id)})`);

    function fnCardBody(m) {
        const tile = (key, v) => `<button class="cov-tile" style="--c:${LOOK[key][1]}" ${go(`ClusterOverview.openFunctions({ tab: '${key}' })`)}><span><i class="${LOOK[key][0]}"></i> ${LOOK[key][2]}</span><b>${num(v)}</b></button>`;
        const k = m.counts;
        const dots = g => `<span class="cov-dots">${[...g.mask].map(b => `<i style="${b === '1' ? `background:${TIER[g.tier]}` : ''}"></i>`).join('')}</span>`;
        const top = [...m.lanes].sort((a, b) => b.rows - a.rows).slice(0, TOP);
        return `<div class="cov-tiles">${tile('core', k.core)}${tile('partial', k.partial)}${tile('unique', k.unique)}</div>
            ${meter([[LOOK.core[1], k.core, 'Core'], [LOOK.partial[1], k.partial, 'Partial'], [LOOK.unique[1], k.unique, 'Unique']])}
            ${top.length ? `<div><div class="cov-h3">Biggest shared lanes</div>${top.map(g => `<div class="cov-lane" title="${escapeAttr(laneTip(g, m.n))}" ${laneGo(g)}>
                <span data-cov-lname="${escapeAttr(g.id)}">${escapeHtml(laneName(m.names, g))}</span>${m.n <= 40 ? dots(g) : `<span class="dim">${ones(g.mask)}/${m.n}</span>`}<span class="dim" style="text-align:right">${num(g.rows)}</span></div>`).join('')}</div>` : ''}`;
    }

    function legend(withMiss) {
        return `<div class="cov-legend">${[['Core lane', TIER.core], ['Common', TIER.common], ['Rare', TIER.rare]].map(([l, c]) => `<span><i class="sw" style="background:${c}"></i>${l}</span>`).join('')}
            <span style="color:${LOOK.unique[1]}"><i class="${LOOK.unique[0]}"></i>Only this file</span>${withMiss ? '<span><i class="sw" style="border:1px dashed var(--dim)"></i>Missing</span>' : ''}</div>`;
    }

    const tableLink = () => btn(LOOK.all[0], '', 'N-way table', "ClusterOverview.openFunctions({ tab: 'all' })");

    function matrix(m, medoid) {
        const { n, cols, lanes, names } = m;
        const maxRows = Math.max(1, ...lanes.map(g => g.rows));
        const maxTot = Math.max(1, ...m.totals);
        const span = lanes.map(g => [g.mask.indexOf('1'), g.mask.lastIndexOf('1')]);
        let h = `<div></div><div class="tot" style="align-items:flex-end; height:92px; padding-bottom:4px;">functions</div>`;
        h += lanes.map(g => `<div class="bar" title="${escapeAttr(laneTip(g, n))}" ${laneGo(g)}><span>${num(g.rows)}</span><i style="height:${Math.max(3, g.rows / maxRows * 66)}px; background:${TIER[g.tier]}"></i></div>`).join('');
        h += `<div class="uqh" title="Functions only this file has"><i class="${LOOK.unique[0]}"></i></div>`;
        cols.forEach((col, i) => {
            const st = i % 2 ? '' : ' stripe';
            h += `<div class="name${st}">${col.id === medoid ? '<span style="color:var(--accent)" title="Main file (medoid)">★</span>' : ''}${EntityRenderer.renderFileName(col.label, col.md5, col.coll)}</div>`;
            h += `<div class="tot${st}"><i style="width:${m.totals[i] / maxTot * 38}px"></i>${num(m.totals[i])}</div>`;
            h += lanes.map((g, j) => {
                const [a, b] = span[j];
                const line = a === b ? '' : i === a ? ' lo' : i === b ? ' hi' : i > a && i < b ? ' full' : '';
                return `<div class="cell${st}${line}" style="--ln:${TIER[g.tier]}" title="${escapeAttr(`${laneName(names, g)}: ${g.mask[i] === '1' ? 'present' : 'absent'} in ${col.label}`)}" ${laneGo(g)}>${g.mask[i] === '1' ? '<b></b>' : '<s></s>'}</div>`;
            }).join('');
            h += `<div class="uq${st}" title="${escapeAttr(`${m.uniq[i]} functions only in ${col.label}. Click to open them.`)}" ${go(`ClusterOverview.openFile(${i})`)}>${m.uniq[i] ? num(m.uniq[i]) : ''}</div>`;
        });
        h += `<div></div><div></div>` + lanes.map(g => `<div class="lbl" title="${escapeAttr(laneName(names, g))}" data-cov-lname="${escapeAttr(g.id)}" ${laneGo(g)}>${escapeHtml(laneName(names, g))}</div>`).join('') + `<div class="lbl" style="color:${LOOK.unique[1]}">Unique</div>`;
        const info = `Each column is a lane: functions found in exactly the dotted files. Files are in lineage order, most similar next to each other. Click a column, a dot or a label to open that lane's functions in the table; click a red count for the functions only that file has.${m.hidden ? ` The ${MAX_LANES} biggest of ${m.lanes.length + m.hidden} shared lanes are shown.` : ''}`;
        return `<div class="ui-panel">
            ${title('fa-solid fa-diagram-project', 'var(--success)', 'Shared code', info, '', tableLink())}
            ${legend()}
            <div class="cov-scroll"><div class="cov-mx" style="grid-template-columns:minmax(150px, 250px) 84px repeat(${lanes.length}, 28px) 44px;">${h}</div></div>
        </div>`;
    }

    function codeMap(m, medoid) {
        const { cols, lanes, uniq, names } = m;
        const total = lanes.reduce((s, g) => s + g.rows, 0) + Math.max(0, ...uniq);
        const head = `<div class="r hdr"><span>File</span><div class="cov-lanehdr">${lanes.map(g => `<span style="width:${share(g.rows, total)}; border-color:${TIER[g.tier]}" title="${escapeAttr(laneName(names, g))}"></span>`).join('')}<span style="flex:1; border-color:${LOOK.unique[1]}"></span></div><span style="text-align:right">fn</span></div>`;
        const rows = cols.map((col, i) => `<div class="r">
            <span>${col.id === medoid ? '<span style="color:var(--accent)">★</span>' : ''}${EntityRenderer.renderFileName(col.label, col.md5, col.coll)}</span>
            <div class="cov-track">${lanes.map(g => g.mask[i] === '1'
                ? `<span style="width:${share(g.rows, total)}; background:${TIER[g.tier]}" title="${escapeAttr(`${laneName(names, g)} · ${g.rows}`)}" ${laneGo(g)}></span>`
                : `<span class="miss" style="width:${share(g.rows, total)}" title="${escapeAttr(`Missing: ${laneName(names, g)}`)}" ${laneGo(g)}></span>`).join('')}<span style="width:${share(uniq[i], total)}; background:${LOOK.unique[1]}" title="${escapeAttr(`Only in this file: ${uniq[i]}`)}" ${go(`ClusterOverview.openFile(${i})`)}></span></div>
            <span class="dim" style="text-align:right">${num(m.totals[i])}</span></div>`).join('');
        return `<div class="ui-panel">
            ${title('fa-solid fa-barcode', LOOK.partial[1], 'Code map', "Each file's lanes in fixed slots, Core, Common, Rare, related lanes side by side; files in lineage order. A hatched slot is a lane the file lacks; red is code only that file has. Click a slot to open its functions.", '', tableLink())}
            ${legend(true)}
            <div class="cov-scroll"><div class="cov-fp">${head}${rows}</div></div>
        </div>`;
    }

    // Core, Common, Rare; inside a tier a greedy chain from its biggest lane, each next lane the one
    // whose files overlap the last one's most (Jaccard), so related lanes sit side by side.
    function relatedOrder(lanes) {
        const jac = (a, b) => {
            let both = 0, any = 0;
            for (let i = 0; i < a.length; i++) { both += a[i] === '1' && b[i] === '1'; any += a[i] === '1' || b[i] === '1'; }
            return any ? both / any : 0;
        };
        return ['core', 'common', 'rare'].flatMap(t => {
            const left = lanes.filter(g => g.tier === t).sort((a, b) => b.rows - a.rows);
            const out = left.splice(0, 1);
            while (left.length) {
                const last = out[out.length - 1].mask;
                let k = 0, best = -1;
                left.forEach((g, i) => { const j = jac(last, g.mask); if (j > best) { best = j; k = i; } });
                out.push(...left.splice(k, 1));
            }
            return out;
        });
    }

    // Lanes and per-file sums of one /nway answer.
    function model(d) {
        const cols = (d.columns || []).map(c => {
            const at = c.id.lastIndexOf(':');
            const coll = c.id.slice(0, at), md5 = c.id.slice(at + 1);
            return { key: c.id, id: `${coll}:file:${md5}`, coll, md5, label: c.file_name || c.label || md5, base: c.base };
        });
        const n = cols.length;
        const all = Object.values(d.groups || {}).filter(g => g.kind === 'lane' && g.mask);
        all.forEach(g => { g.tier = tierOf(ones(g.mask), n); });
        const shared = all.filter(g => ones(g.mask) > 1).sort((a, b) => b.rows - a.rows);
        const lanes = relatedOrder(shared.slice(0, MAX_LANES));
        const uniq = cols.map((_, i) => all.filter(g => ones(g.mask) === 1 && g.mask[i] === '1').reduce((s, g) => s + g.rows, 0));
        const totals = cols.map((_, i) => shared.filter(g => g.mask[i] === '1').reduce((s, g) => s + g.rows, 0) + uniq[i]);
        const k = d.counts || {};
        const code = t => (k[t] || {}).code || 0;
        return {
            n, cols, lanes, uniq, totals, names: {},
            byId: Object.fromEntries(lanes.map(g => [g.id, g])),
            hidden: shared.length - lanes.length,
            // partial counts every row in 2+ files, core included
            counts: { core: code('core'), partial: Math.max(0, code('partial') - code('core')), unique: code('unique') },
        };
    }

    // The last lanes call, shared while it runs and kept once it answered, so leaving and
    // re-entering the tab never sends it twice. A failed call is dropped, the next render retries.
    let flight = null;
    function lanesCall(qs) {
        const key = qs.toString();
        if (flight && flight.key === key) return flight;
        const pid = NwayPanel.progressId(), stop = new AbortController(), t0 = Date.now();
        const f = flight = { key, pid, stop, answer: null };
        f.promise = fetch(`/api/bin_sim/nway?${key}&progress_id=${pid}`, { signal: AbortSignal.any([stop.signal, AbortSignal.timeout(NwayPanel.TIMEOUT_MS)]) })
            .then(async res => ({ ok: res.ok, d: await res.json().catch(() => ({})) }))
            .catch(e => ({ ok: false, d: { message: stop.signal.aborted ? 'Cancelled.' : e.name === 'TimeoutError' ? `Timed out after ${NwayPanel.TIMEOUT_MS / 1000}s matching functions.` : String(e) } }))
            .then(r => {
                if (r.ok) { f.answer = r; NwayPanel._lastMs = Date.now() - t0; }
                else if (flight === f) flight = null;
                return r;
            });
        return f;
    }

    async function loadLanes(el, v, c) {
        const uuid = c.cluster_uuid;
        // No name/call merge: a merged function spans rows of several file sets, and lane sizes would stop adding up to the tab counts.
        const qs = new URLSearchParams({
            cluster_uuid: uuid, axis: v.axis, columns: 'files', tab: 'all', scope: 'code',
            group: 'lane', group_merge: '', group_lane_depth: '1', group_lane_tier: '0', group_lane_fold: '0', limit: '0',
            // rows in lineage DFS order: most similar files sit next to each other
            order: 'lineage',
        });
        if (v.params && v.params.pool) qs.set('pool', v.params.pool);
        else qs.set('collection', v.collection || '');
        const stale = () => v.selectedClusterUuid !== uuid || !el.isConnected;
        const f = lanesCall(qs);
        let done = null;
        if (!f.answer) {
            const host = el.querySelector('#cov-fn-body');
            host.innerHTML = '';
            done = NwayPanel.busy(host, f.pid, { inline: true, onCancel: () => f.stop.abort() });
        }
        const { ok, d } = await f.promise;
        if (done) done();
        if (stale()) return;
        if (!ok && d.error === 'needs_build') {
            NwayPanel.buildGate(el.querySelector('#cov-fn-body'), d, qs, () => ClusterDetailView.renderOverviewTab());
            return;
        }
        if (!ok) {
            const msg = d.error === 'too_large'
                ? `Too many files to align here (${num(d.members)}). The Functions tab groups them by sub-cluster.`
                : d.message || 'N-way diff failed.';
            el.querySelector('#cov-fn-body').innerHTML = `<div class="ui-muted">${escapeHtml(msg)} ${btn('fa-solid fa-rotate-right', '', 'Retry', 'ClusterDetailView.renderOverviewTab()')}</div>`;
            return;
        }
        const m = cur = model(d);
        const medoid = c.medoid || '';
        el.querySelector('#cov-fn-total').innerHTML = `${num(m.counts.core + m.counts.partial + m.counts.unique)}<small>code fn</small>`;
        el.querySelector('#cov-fn-body').innerHTML = fnCardBody(m);
        el.querySelector('#cov-lanes').innerHTML = m.lanes.length ? matrix(m, medoid) : `<div class="ui-panel ui-muted">These files share no lane of functions.</div>`;
        el.querySelector('#cov-map').innerHTML = m.lanes.length ? codeMap(m, medoid) : '';
        nameLanes(el, m, stale);
    }

    // LLM lane names, as the Functions tab asks for them; the server caches them, the fallback label stays meanwhile.
    async function nameLanes(el, m, stale) {
        const lanes = m.lanes.filter(g => (g.sample || []).length || g.hint || (g.tags || []).length || (g.fids || []).length)
            .map(g => ({ id: g.id, files: ones(g.mask), total: g.mask.length, rows: g.rows, sample: g.sample || [], hint: g.hint || '', tags: g.tags || [], fids: g.fids || [] }));
        if (!lanes.length) return;
        for (let i = 0; i < 60 && !stale(); i++) {
            let body = null;
            try {
                const res = await fetch('/api/bin_sim/nway/lane_names', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ lanes }) });
                body = res.ok ? await res.json() : null;
            } catch (e) { body = null; }
            if (stale() || !body) return;
            Object.assign(m.names, body.names || {});
            el.querySelectorAll('[data-cov-lname]').forEach(x => {
                const g = m.byId[x.dataset.covLname];
                if (!g) return;
                x.textContent = laneName(m.names, g);
                x.title = x.textContent;
            });
            if (body.status !== 'pending') return;
            await new Promise(r => setTimeout(r, 1000));
        }
    }

    // A lane pivot: the table tracks the lane's rows (Focus stays the user's, in More options).
    const PIVOT_KEYS = ['track', 'tfocus', 'columns'];
    // The table's track key of a file mask over this card's columns (lineage order, `base` = default index).
    // The table opens on file columns too: over twin columns the same lane has another mask.
    const laneTrack = mask => window.NwayGroups.trackKey(null, `lane:${mask}`, i => (cur.cols[i].base != null ? cur.cols[i].base : i));

    // ---- Cohesion: the axis score card, then the other axes ----
    function cohesionCard(v, c) {
        if (c.cohesion_score == null || !window.binSimScoreCards) return '';
        const key = v.axisKey();
        return `<div class="ui-panel cov-c-coh">
            ${title('fa-solid fa-bullseye', 'var(--ok)', 'Cohesion', 'How similar the member files are to each other, on the score axis this cluster was built on; the table gives the other axes.')}
            ${binSimScoreCards({ [key]: c.cohesion_score }, key)}
            ${v.renderSecondaryAxes(c)}
        </div>`;
    }

    window.ClusterOverview = {
        ensureCss: css, // the cov-* cards, reused by the collection overview
        render(el, v) {
            const c = v.clusterMapByUuid[v.selectedClusterUuid];
            if (!el || !c) return;
            css();
            cur = null;
            const fn = v.hasFunctionsTab();
            el.innerHTML = `<div class="cov">
                ${v.renderStats(c)}
                <div class="cov-hub">${cohesionCard(v, c)}${membersCard(v, c)}${metadataCard(c)}${timelineCard(v, c)}${fn ? functionsCard(c) : ''}</div>
                ${fn ? `<div class="cov-duo">${lineageCard()}<div id="cov-lanes" style="display:flex; flex-direction:column; gap:14px; min-width:0;"></div></div>
                <div id="cov-map" style="display:flex; flex-direction:column; gap:14px;"></div>` : ''}
            </div>`;
            if (linInst) { linInst.destroy(); linInst = null; }
            if (fn) loadLanes(el, v, c).then(() => loadLineage(el, v, c)); // after lanes: same /nway build, so it hits the cache instead of racing it
        },

        /** Redraw the Timeline card on another date field. */
        timeline(field) {
            const el = document.getElementById('cov-tl-body');
            if (el && tlCluster) el.innerHTML = timelineBody(tlCluster, field);
            document.querySelectorAll('#cov-tl-seg > button').forEach(b => b.setAttribute('aria-pressed', String(b.dataset.f === field)));
        },

        /** The N-way table on its own page with these controls (`tab` is its All / Core / Partial / Unique). */
        openFunctions(state) {
            const out = { tab: state.tab || 'all' };
            PIVOT_KEYS.forEach(k => { if (state[k] != null) out[k] = state[k]; });
            window.ClusterDetailView.openFunctionsFull(window.event, out);
        },

        /** A lane's functions: the table with that lane tracked. */
        openLane(id) {
            const g = cur && cur.byId[id];
            if (!g) return this.openFunctions({ tab: 'all' });
            this.openFunctions({ tab: 'all', columns: 'files', track: laneTrack(g.mask), tfocus: '1' });
        },

        /** The functions only one file has: its one-file lane, tracked. */
        openFile(i) {
            const col = cur && cur.cols[i];
            if (!col || cur.n < 2) return this.openFunctions({ tab: 'unique' });
            const mask = cur.cols.map((_, j) => (j === i ? '1' : '0')).join('');
            this.openFunctions({ tab: 'unique', columns: 'files', track: laneTrack(mask), tfocus: '1' });
        },
    };
})();
