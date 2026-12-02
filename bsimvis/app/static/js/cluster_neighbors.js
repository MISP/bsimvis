/** Local cut of the cluster tree: parent, this cluster, its children (cluster slice API, up=1 down=1). */
window.ClusterNeighbors = {
    WIDTH: 20,

    async fetch({ collection, pool, axis, nodeType, uuid }) {
        const qs = new URLSearchParams({ collection, axis: axis || 'overall', slice: uuid, up: '1', down: '1', width: String(this.WIDTH) });
        if (pool) qs.set('pool', pool);
        if (nodeType) qs.set('node_type', nodeType);
        const res = await fetch(`/api/bin_cluster/list?${qs}`);
        if (!res.ok) throw new Error(`Cluster slice failed (${res.status})`);
        return res.json();
    },

    rowHtml(c, role, o) {
        const name = c.cluster_name || `Cluster ${c.cluster_uuid}`;
        let url = Nav.buildUIUrl(o.collection, ['files', 'clusters', c.cluster_uuid]);
        const q = [];
        if (o.axis && o.axis !== 'overall') q.push(`axis=${encodeURIComponent(o.axis)}`);
        if (o.nodeType) q.push(`node_type=${encodeURIComponent(o.nodeType)}`);
        if (q.length) url += `?${q.join('&')}`;
        const coh = Math.max(0, Math.min(1, Number(c.cohesion_score || 0)));
        const pad = role === 'child' ? 'padding-left:28px;' : '';
        const label = role === 'self' ? `<b>${escapeHtml(name)}</b>` : `<a href="${escapeAttr(url)}" onclick="Nav.openPath(this.href, event)">${escapeHtml(name)}</a>`;
        return `<tr${role === 'self' ? ' class="sel"' : ''}>
            <td class="ui-muted">${role === 'parent' ? 'Parent' : role === 'self' ? 'This' : 'Child'}</td>
            <td style="${pad}">${label} <span class="mono ui-muted">${escapeHtml(String(c.cluster_uuid || '').slice(0, 8))}</span></td>
            <td class="num mono">${Number(c.count || 0).toLocaleString()}</td>
            <td class="num mono">${(coh * 100).toFixed(0)}%</td></tr>`;
    },

    /** Fills `el` with one table for cluster `o.uuid`. */
    async render(el, o) {
        el.innerHTML = '<div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i> Loading...</div>';
        try {
            const d = await this.fetch(o);
            const all = d.results || [];
            const self = all.find(c => String(c.cluster_id) === String(d.center_cluster_id));
            if (!self) { el.innerHTML = '<div class="ui-empty">Cluster not found.</div>'; return; }
            const parent = self.parent && all.find(c => String(c.cluster_id) === String(self.parent));
            const kids = all.filter(c => String(c.parent) === String(self.cluster_id)).sort((a, b) => (b.count || 0) - (a.count || 0));
            const more = Math.max(0, (self.child_total || 0) - kids.length);
            const rows = [parent && this.rowHtml(parent, 'parent', o), this.rowHtml(self, 'self', o), ...kids.map(c => this.rowHtml(c, 'child', o))].filter(Boolean);
            if (d.hidden_above) rows.unshift(`<tr><td colspan="4" class="ui-muted">+${d.hidden_above} more above the parent</td></tr>`);
            if (more) rows.push(`<tr><td colspan="4" class="ui-muted" style="padding-left:28px;">+${more.toLocaleString()} more children</td></tr>`);
            el.innerHTML = `<div class="ui-scroll"><table class="ui-table compact"><thead><tr><th></th><th>Cluster</th><th class="num">Members</th><th class="num">Cohesion</th></tr></thead><tbody>${rows.join('')}</tbody></table></div>`;
        } catch (e) {
            el.innerHTML = `<div class="ui-notice error"><div>${escapeHtml(e.message)}</div></div>`;
        }
    },
};
