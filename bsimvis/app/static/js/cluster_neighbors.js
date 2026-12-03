/** Local cut of the cluster tree as a dendrogram: parent, this cluster, its children (slice API, up=1 down=1). */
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

    /** Fills `el` with the dendrogram of cluster `o.uuid`. */
    async render(el, o) {
        el.innerHTML = '<div class="ui-empty"><i class="fa-solid fa-spinner fa-spin"></i> Loading...</div>';
        try {
            const d = await this.fetch(o);
            const all = d.results || [];
            const self = all.find(c => String(c.cluster_id) === String(d.center_cluster_id));
            if (!self) { el.innerHTML = '<div class="ui-empty">Cluster not found.</div>'; return; }
            const sid = String(self.cluster_id);
            const parent = self.parent && all.find(c => String(c.cluster_id) === String(self.parent));
            const kids = all.filter(c => String(c.parent) === sid).sort((a, b) => (b.count || 0) - (a.count || 0));
            const wrap = (c, pid) => ({
                id: String(c.cluster_id), parent: pid,
                data: { ...c, id: String(c.cluster_id), uuid: c.cluster_uuid, name: c.cluster_name || `Cluster ${c.cluster_uuid}`, cohesion: c.cohesion_score || 0, size: c.count || 0 },
            });
            const nodes = [
                ...(parent ? [wrap(parent, null)] : []),
                wrap(self, parent ? String(parent.cluster_id) : null),
                ...kids.map(c => wrap(c, sid)),
            ];
            el.innerHTML = '';
            this.draw(el, nodes, sid, o, Math.max(0, (self.child_total || 0) - kids.length), d.hidden_above);
        } catch (e) {
            el.innerHTML = `<div class="ui-notice error"><div>${escapeHtml(e.message)}</div></div>`;
        }
    },

    // Same look as the hierarchy view: d3.cluster, horizontal links, cohesion-coloured nodes.
    draw(el, nodes, sid, o, more, above) {
        const W = Math.max(el.clientWidth, 400), H = Math.min(520, Math.max(220, nodes.length * 28 + 60));
        const svg = d3.select(el).append('svg').attr('viewBox', `0 0 ${W} ${H}`).attr('width', '100%').attr('height', H)
            .attr('style', 'background:var(--window-bg); cursor:grab; border:1px solid var(--border); border-radius:6px;');
        const g = svg.append('g');
        const zoom = d3.zoom().scaleExtent([0.3, 4]).on('zoom', e => g.attr('transform', e.transform));
        svg.call(zoom);
        const root = d3.stratify().id(n => n.id).parentId(n => n.parent)(nodes);
        d3.cluster().nodeSize([30, 260])(root);
        const col = c => `hsl(${Math.max(0, Math.min(120, (c || 0) * 120))}, var(--color-s-high), var(--color-l-high))`;
        const isSelf = d => d.data.id === sid;
        g.selectAll('path').data(root.links()).enter().append('path').attr('fill', 'none').attr('stroke', 'var(--border)').attr('stroke-width', 1.5)
            .attr('d', d3.linkHorizontal().x(l => l.y).y(l => l.x));
        const node = g.selectAll('g').data(root.descendants()).enter().append('g').attr('transform', d => `translate(${d.y},${d.x})`)
            .style('cursor', 'pointer')
            .on('click', (e, d) => {
                if (isSelf(d)) return;
                let url = Nav.buildUIUrl(o.collection, ['files', 'clusters', d.data.data.uuid]);
                if (o.axis && o.axis !== 'overall') url += `?axis=${encodeURIComponent(o.axis)}`;
                Nav.openPath(url, e, { title: 'Cluster', type: 'cluster' });
            })
            .on('contextmenu', (e, d) => { if (window.showGraphContextMenu) { e.preventDefault(); window.showGraphContextMenu(e, 'bin_cluster', d.data.data); } });
        node.append('circle').attr('r', d => isSelf(d) ? 11 : 8).attr('fill', d => col(d.data.data.cohesion))
            .attr('stroke', d => isSelf(d) ? 'var(--accent)' : col(d.data.data.cohesion)).attr('stroke-width', d => isSelf(d) ? 3 : 2);
        node.append('title').text(d => `${d.data.data.name}\n${d.data.data.size} members, cohesion ${(d.data.data.cohesion * 100).toFixed(0)}%`);
        node.append('text').attr('dy', '.35em').attr('x', d => d.children ? -15 : 15).attr('text-anchor', d => d.children ? 'end' : 'start')
            .style('fill', 'var(--text)').style('font-size', '12px').style('font-weight', d => isSelf(d) ? 700 : 400).style('pointer-events', 'none')
            .text(d => `${d.data.data.name} (${d.data.data.size})`).clone(true).lower().attr('stroke', 'var(--window-tray)').attr('stroke-width', 3);
        const note = [above && `+${above} above`, more && `+${more} more children`].filter(Boolean).join(' · ');
        if (note) svg.append('text').attr('x', 8).attr('y', H - 8).style('fill', 'var(--meta-text-muted)').style('font-size', '11px').text(note);
        const xs = root.descendants().map(d => d.x), ys = root.descendants().map(d => d.y);
        const x0 = Math.min(...xs), x1 = Math.max(...xs), y0 = Math.min(...ys), y1 = Math.max(...ys);
        const s = Math.min(1, W / (y1 - y0 + 360), H / (x1 - x0 + 60));
        svg.call(zoom.transform, d3.zoomIdentity.translate(W / 2 - (y0 + y1) / 2 * s, H / 2 - (x0 + x1) / 2 * s).scale(s));
    },
};
