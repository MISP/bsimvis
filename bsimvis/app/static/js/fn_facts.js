/**
 * Function facts: the coloured signature, key-figure strip, cards and the A | B
 * compare shared by the function view and the function diff view. Relations,
 * tags and clusters come from renderFunctionMetadata's `parts` mode, so entity
 * menus and the diff's pair hover keep working.
 */
window.FnFacts = {
    FIELDS: [
        { k: 'ret', label: 'returns', get: m => m.return_type || 'void', ty: true },
        { k: 'size', label: 'bytes', get: m => m.size_bytes },
        { k: 'insn', label: 'instructions', get: m => m.instruction_count ?? m.instructions_count },
        { k: 'bb', label: 'blocks', get: m => m.basic_blocks_count },
        { k: 'cc', label: 'complexity', tip: 'Cyclomatic complexity: independent code paths (branches + 1)', get: m => m.cyclomatic_complexity },
        { k: 'feat', label: 'features', tip: 'BSim vector features', get: m => m.bsim_features_count },
        { k: 'callers', label: 'callers', get: m => (m.callers || []).length },
        { k: 'callees', label: 'callees', get: m => (m.callees || []).length },
    ],

    _params(m) {
        return (m.parameters || []).map(p => escapeHtml(typeof p === 'object' && p !== null ? (p.name || JSON.stringify(p)) : p)).join(', ');
    },

    // Return type, namespace, name and parameters, one colour each.
    sig(m) {
        if (!m) return '';
        const ns = m.namespace ? `<span class="meta-namespace">${escapeHtml(m.namespace)}::</span>` : '';
        return `<span class="meta-return-type">${escapeHtml(m.return_type || 'void')}</span> ${ns}<span class="meta-func-name">${escapeHtml(fnName(m) || 'unknown_func')}</span><span class="meta-params">(${this._params(m)})</span>`;
    },

    _val(f, m) {
        const v = f.get(m);
        return v === undefined || v === null || v === '' ? null : String(v);
    },

    stats(m) {
        const cells = this.FIELDS.map(f => {
            const v = this._val(f, m);
            if (v === null) return '';
            return `<div class="ui-stat" ${f.tip ? `title="${escapeAttr(f.tip)}"` : ''}><b${f.ty ? ' class="meta-return-type"' : ''}>${escapeHtml(v)}</b><span>${f.label}</span></div>`;
        }).join('');
        return `<div class="ui-stats">${cells}</div>`;
    },

    // Same strip with both sides in each cell; a cell that differs is amber.
    pairStats(a, b) {
        const cells = this.FIELDS.map(f => {
            const x = this._val(f, a), y = this._val(f, b);
            if (x === null && y === null) return '';
            return `<div class="ui-stat${x !== y ? ' warn' : ''}" ${f.tip ? `title="${escapeAttr(f.tip)}"` : ''}><b>${escapeHtml(x ?? '-')} <span class="ui-muted">|</span> ${escapeHtml(y ?? '-')}</b><span>${f.label}</span></div>`;
        }).join('');
        return `<div class="ui-stats">${cells}</div>`;
    },

    _kv(rows) {
        return `<dl class="ui-kv">${rows.filter(r => r[1] !== undefined && r[1] !== null && r[1] !== '').map(r => `<dt>${r[0]}</dt><dd>${r[2] ? r[1] : escapeHtml(String(r[1]))}</dd>`).join('')}</dl>`;
    },

    _card(title, body, n) {
        return `<details class="ui-panel fn-card" open><summary>${title}${n ? `<span class="n">${n}</span>` : ''}</summary>${body}</details>`;
    },

    // BSim features of the open function: tokens carrying a feature hash, from the code rows.
    featCard(rows, total) {
        const seen = new Map();
        for (const row of rows || []) for (const t of row.tokens || []) for (const h of (t.hash_list || [])) {
            const e = seen.get(h) || { n: 0, t: t.text };
            e.n++; seen.set(h, e);
        }
        const top = [...seen.entries()].sort((a, b) => b[1].n - a[1].n).slice(0, 8);
        const rep = [...seen.values()].filter(e => e.n > 1).length;
        const chips = top.map(([h, e]) => `<span class="ui-chip fn-fchip" data-h="${escapeAttr(h)}" title="${escapeAttr(h)}"><code>${escapeHtml(String(h).slice(0, 8))}</code> ${escapeHtml(String(e.t).slice(0, 14))} <b>x${e.n}</b></span>`).join('');
        return this._card('BSim features', `<label class="ui-check" style="margin-bottom:6px;"><input type="checkbox" id="fn-feat-toggle" checked onchange="FunctionView.toggleFeatures(this.checked)"> Mark feature tokens in code</label><div>${chips || '<span class="ui-muted">none</span>'}</div>`,
            `${total ?? seen.size} · ${rep} repeat`);
    },

    // Identity, tags, calls and clusters as cards. `opts` goes to renderFunctionMetadata (relationNav for the diff).
    cards(m, fullId, opts = {}) {
        if (!m) return '';
        const p = window.renderFunctionMetadata(null, m, fullId, { ...opts, parts: true });
        const only = opts.only || ['identity', 'features', 'tags', 'calls', 'clusters'];
        const feat = m.bsim_features_count !== undefined
            ? `<a href="#" onclick="navigateToFeatures(${escapeAttr(jsString(fullId))}, event); return false;" title="Show features">${escapeHtml(String(m.bsim_features_count))}</a>` : null;
        const ident = this._kv([
            ['namespace', m.namespace], ['convention', m.calling_convention],
            ['function hash', m.function_id_hash], ['features', feat, true],
            ['address', m.entrypoint_address || p.addr],
        ]);
        const rel = (label, html, list) => `<div class="ui-muted" style="margin:6px 0 2px;">${label} (${(list || []).length})</div>${html}`;
        return (only.includes('identity') ? this._card('Identity', ident) : '')
            + (only.includes('features') && opts.featHtml ? opts.featHtml : '')
            + (only.includes('tags') ? this._card('Tags', `${p.tagsHtml || '<span class="ui-muted">none</span>'}`) : '')
            + (only.includes('calls') ? this._card(opts.callsTitle || 'Calls', rel('Callers', p.callersHtml, m.callers) + rel('Callees', p.calleesHtml, m.callees)) : '')
            + (only.includes('clusters') && p.clustersHtml ? this._card('Clusters', p.clustersHtml) : '');
    },

    _names(list) {
        return (list || []).map(t => String(typeof t === 'object' && t !== null ? (t.name || t.tag || JSON.stringify(t)) : t));
    },

    // A | B | delta table; differing rows are tinted, `onlyDiff` hides the rest.
    compare(a, b, onlyDiff) {
        const rows = this.FIELDS.map(f => [f.label, this._val(f, a), this._val(f, b)]);
        rows.push(['convention', a.calling_convention ?? null, b.calling_convention ?? null]);
        rows.push(['namespace', a.namespace || null, b.namespace || null]);
        const ta = this._names([...(a.tags || []), ...(a.user_tags || [])]), tb = this._names([...(b.tags || []), ...(b.user_tags || [])]);
        rows.push(['tags only in A', ta.filter(t => !tb.includes(t)).join(', ') || null, null]);
        rows.push(['tags only in B', null, tb.filter(t => !ta.includes(t)).join(', ') || null]);
        const body = rows.filter(r => r[1] !== null || r[2] !== null).map(r => {
            const diff = r[1] !== r[2];
            if (onlyDiff && !diff) return '';
            let d = '';
            const x = Number(r[1]), y = Number(r[2]);
            if (diff && r[1] !== null && r[2] !== null && !isNaN(x) && !isNaN(y)) d = (y - x > 0 ? '+' : '') + (y - x);
            return `<tr class="${diff ? 'fn-diffrow' : ''}"><td>${r[0]}</td><td class="mono">${escapeHtml(r[1] ?? '')}</td><td class="mono">${escapeHtml(r[2] ?? '')}</td><td class="num">${d}</td></tr>`;
        }).join('');
        return `<table class="ui-table compact"><thead><tr><th></th><th>A</th><th>B</th><th class="num">Δ</th></tr></thead><tbody>${body || '<tr><td colspan="4" class="ui-muted">No differences</td></tr>'}</tbody></table>`;
    },
};
