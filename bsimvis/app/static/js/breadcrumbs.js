// bsimvis/app/static/js/breadcrumbs.js

window.Breadcrumbs = {
    lastRoutingState: null,
    lastRoute: null,

    poolNameCache: { __loading: {} },
    funcNameCache: {},
    clusterNameCache: {},

    setPoolName: function(id, name) {
        this.poolNameCache[id] = name;
    },
    setClusterName: function(uuid, name) {
        if (uuid) this.clusterNameCache[uuid] = name;
    },
    /**
     * An N-way page that comes from a cluster (a file cluster's set, a function cluster's family) runs its trail
     * down that cluster's namespace: Files (or Functions) > Clusters > <cluster>. Returns whether it did.
     */
    nwayClusterTrail(q, collection, segments) {
        const nav = window.Nav || window.parent.Nav;
        let uuid = q.get('cluster_uuid') || '', kind = ['files', 'clusters'], coll = q.get('collection') || collection, pool = q.get('pool') || '';
        const ref = (q.get('fx_ref') || '').split(':');
        if (!uuid && ref.length >= 3 && (ref[0] === 'cluster' || ref[0] === 'pool')) {
            kind = ['functions', 'clusters'];
            if (ref[0] === 'cluster') coll = ref[1]; else pool = ref[1];
            uuid = ref.slice(2).join(':');
        }
        if (!uuid) return false;
        const at = parts => (pool ? `/pools/${encodeURIComponent(pool)}/${parts.map(encodeURIComponent).join('/')}` : nav.buildUIUrl(coll, parts));
        const files = kind[0] === 'files';
        segments.push({ label: files ? 'Files' : 'Functions', url: at([kind[0]]), icon: files ? 'fa-solid fa-file-code' : 'fa-solid fa-code' });
        segments.push({ label: 'Clusters', url: at(kind), icon: 'fa-solid fa-bullseye' });
        segments.push({ label: this.getClusterLabel(uuid), url: at([...kind, uuid]) + (files ? '#functions' : ''), icon: 'fa-solid fa-bullseye' });
        return true;
    },

    getClusterLabel: function(uuid) {
        if (!uuid) return 'Cluster';
        // The view fills the cache once it has loaded; until then show a short
        // uuid rather than the bare word "Cluster".
        return this.clusterNameCache[uuid] || String(uuid).slice(0, 8);
    },
    setFilename: function(md5, name) {
        window.filenameCache = window.filenameCache || {};
        window.filenameCache[md5] = name;
    },
    setFuncName: function(coll, md5, addr, name) {
        this.funcNameCache[`${coll}:${md5}:${addr}`] = name;
    },
    getPoolLabel: function(id) {
        return this.poolNameCache[id] || 'Pool';
    },
    getFileLabel: function(md5) {
        return window.filenameCache?.[md5] || 'File';
    },
    getFuncLabel: function(coll, md5, addr) {
        return this.funcNameCache[`${coll}:${md5}:${addr}`] || 'Function';
    },
    ensurePoolName: async function(id) {
        if (this.poolNameCache[id]) return;
        if (this.poolNameCache.__loading[id]) return;
        try {
            const r = await fetch(`/api/pool/${encodeURIComponent(id)}`);
            if (!r.ok) return;
            const d = await r.json();
            this.setPoolName(id, d.name || id);
            this.refresh();
        } catch(e) {}
        delete this.poolNameCache.__loading[id];
    },

    generate: function (routingState, route) {
        this.lastRoutingState = routingState;
        this.lastRoute = route;
        const { viewKey, collection, params } = routingState;
        const restful = window.parseRestfulPath ? window.parseRestfulPath() : {};
        let segments = [];

        if (viewKey !== 'collections' && viewKey !== 'pools' && viewKey !== 'pool-detail' && viewKey !== 'collection-detail' && (collection || routingState.pool)) {
            const pool = routingState.pool;
            const rawCollection = stripPoolPrefix(collection);
            if (pool) {
                segments.push({
                    label: 'Pools',
                    url: '/pools',
                    icon: 'fa-solid fa-diagram-project'
                });
                this.ensurePoolName(pool);
                segments.push({
                    label: this.getPoolLabel(pool),
                    url: `/pools/${encodeURIComponent(pool)}`,
                    icon: 'fa-solid fa-diagram-project'
                });
                if (rawCollection) {
                    segments.push({
                        label: rawCollection,
                        url: `/pools/${encodeURIComponent(pool)}/collections/${encodeURIComponent(rawCollection)}`,
                        icon: 'fa-solid fa-layer-group'
                    });
                }
            } else if (rawCollection) {
                segments.push({
                    label: 'Collections',
                    url: '/collections',
                    icon: 'fa-solid fa-layer-group'
                });
                segments.push({
                    label: rawCollection,
                    url: `/collections/${encodeURIComponent(rawCollection)}`,
                    icon: 'fa-solid fa-layer-group'
                });
            }
        }

        switch (viewKey) {
            case 'home':
                segments.push({ label: 'Home', url: '/', icon: 'fa-solid fa-house' });
                break;
            case 'collections':
                segments.push({
                    label: 'Collections',
                    url: '/collections',
                    icon: 'fa-solid fa-layer-group'
                });
                break;
            case 'batches':
                segments.push({
                    label: route ? route.title : 'Batches',
                    url: window.location.pathname + window.location.search,
                    icon: 'fa-solid fa-boxes-stacked'
                });
                break;
            case 'files':
                segments.push({
                    label: route ? route.title : 'Files',
                    url: window.location.pathname + window.location.search,
                    icon: 'fa-solid fa-file-code'
                });
                break;
            case 'functions':
                segments.push({
                    label: route ? route.title : 'Functions',
                    url: window.location.pathname + window.location.search,
                    icon: 'fa-solid fa-code'
                });
                break;
            case 'features-global':
                segments.push({
                    label: route ? route.title : 'Global Features',
                    url: window.location.pathname + window.location.search,
                    icon: 'fa-solid fa-fingerprint'
                });
                break;
            case 'function-similarity':
                segments.push({
                    label: 'Functions',
                    url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['functions']),
                    icon: 'fa-solid fa-code'
                });
                segments.push({
                    label: route ? route.title : 'Similarities',
                    url: window.location.pathname + window.location.search,
                    icon: 'fa-solid fa-code-compare'
                });
                break;
            case 'binary-similarity':
                segments.push({
                    label: 'Files',
                    url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['files']),
                    icon: 'fa-solid fa-file-code'
                });
                segments.push({
                    label: route ? route.title : 'Similarities',
                    url: window.location.pathname + window.location.search,
                    icon: 'fa-solid fa-code-compare'
                });
                break;
            case 'clusters':
                segments.push({
                    label: 'Functions',
                    url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['functions']),
                    icon: 'fa-solid fa-code'
                });
                segments.push({
                    label: route ? route.title : 'Clusters',
                    url: window.location.pathname + window.location.search,
                    icon: 'fa-solid fa-bullseye'
                });
                break;
            case 'bin-clusters':
                segments.push({
                    label: 'Files',
                    url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['files']),
                    icon: 'fa-solid fa-file-code'
                });
                segments.push({
                    label: route ? route.title : 'Clusters',
                    url: window.location.pathname + window.location.search,
                    icon: 'fa-solid fa-bullseye'
                });
                break;
            case 'cluster-detail':
            case 'bin-cluster-detail': {
                const isBin = viewKey === 'bin-cluster-detail';
                const parentSegs = isBin ? ['files'] : ['functions'];
                const nav = (window.Nav || window.parent.Nav);
                segments.push({
                    label: isBin ? 'Files' : 'Functions',
                    url: nav.buildUIUrl(collection, parentSegs),
                    icon: isBin ? 'fa-solid fa-file-code' : 'fa-solid fa-code'
                });
                segments.push({
                    label: 'Clusters',
                    url: nav.buildUIUrl(collection, parentSegs.concat(['clusters'])),
                    icon: 'fa-solid fa-bullseye'
                });
                segments.push({
                    label: this.getClusterLabel(params.get('cluster_uuid') || restful.cluster_uuid),
                    url: window.location.pathname + window.location.search,
                    icon: 'fa-solid fa-bullseye'
                });
                break;
            }
            case 'pools':
                segments.push({
                    label: 'Pools',
                    url: '/pools',
                    icon: 'fa-solid fa-diagram-project'
                });
                break;
            case 'pool-detail':
                segments.push({
                    label: 'Pools',
                    url: '/pools',
                    icon: 'fa-solid fa-diagram-project'
                });
                if (routingState.pool) {
                    this.ensurePoolName(routingState.pool);
                    segments.push({
                        label: this.getPoolLabel(routingState.pool),
                        url: `/pools/${encodeURIComponent(routingState.pool)}`,
                        icon: 'fa-solid fa-diagram-project'
                    });
                }
                break;
            case 'collection-detail':
                if (routingState.pool) {
                    segments.push({ label: 'Pools', url: '/pools', icon: 'fa-solid fa-diagram-project' });
                    this.ensurePoolName(routingState.pool);
                    segments.push({ label: this.getPoolLabel(routingState.pool), url: `/pools/${encodeURIComponent(routingState.pool)}`, icon: 'fa-solid fa-diagram-project' });
                } else {
                    segments.push({ label: 'Collections', url: '/collections', icon: 'fa-solid fa-layer-group' });
                }
                if (collection) {
                    segments.push({
                        label: stripPoolPrefix(collection),
                        url: routingState.pool ? `/pools/${encodeURIComponent(routingState.pool)}/collections/${encodeURIComponent(stripPoolPrefix(collection))}` : `/collections/${encodeURIComponent(collection)}`,
                        icon: 'fa-solid fa-layer-group'
                    });
                }
                break;
            case 'tags':
                segments.push({ label: 'Tags', url: window.location.pathname + window.location.search, icon: 'fa-solid fa-tags' });
                break;
            case 'jobs':
                segments.push({
                    label: route ? route.title : 'Jobs',
                    url: window.location.pathname + window.location.search,
                    icon: 'fa-solid fa-server'
                });
                break;
            case 'search':
                segments.push({
                    label: 'Searches',
                    url: window.location.pathname,
                    icon: 'fa-solid fa-list-check'
                });
                break;
            case 'search-detail':
                segments.push({
                    label: 'Searches',
                    url: window.location.pathname.replace(/\/[^/]+$/, ''),
                    icon: 'fa-solid fa-list-check'
                });
                segments.push({
                    label: (restful.search_id || '').slice(0, 8) || 'Search',
                    url: window.location.pathname,
                    icon: 'fa-solid fa-list-check'
                });
                break;
            case 'scan':
                segments.push({
                    label: 'Scan',
                    url: '/scans',
                    icon: 'fa-solid fa-microscope'
                });
                break;
            case 'users':
                segments.push({ label: 'Users', url: '/users', icon: 'fa-solid fa-users' });
                break;
            case 'yara':
                segments.push({
                    label: 'YARA',
                    url: '/yara',
                    icon: 'fa-solid fa-shield-halved'
                });
                break;
            case 'scan-detail':
                segments.push({
                    label: 'Scan',
                    url: '/scans',
                    icon: 'fa-solid fa-microscope'
                });
                segments.push({
                    label: (restful.scan_id || '').slice(0, 8) || 'Scan',
                    url: window.location.pathname,
                    icon: 'fa-solid fa-microscope'
                });
                break;
            case 'nway':
                if (window.location.pathname.endsWith('/nway/function') && window.NwayPanel) {
                    const q = new URLSearchParams(window.location.search);
                    const back = q.get('fx_back') || '';
                    if (!this.nwayClusterTrail(q, collection, segments) && q.get('scope') !== 'functions') segments.push({
                        label: 'N-way diff',
                        url: back.startsWith('/') && !back.startsWith('//') ? back : window.NwayPanel.backUrl(q),
                        icon: 'fa-solid fa-code-compare'
                    });
                    segments.push({
                        label: `Function: ${(window.NwayView && window.NwayView._familyName) || ''}`,
                        url: window.location.pathname + window.location.search,
                        icon: 'fa-solid fa-code-compare'
                    });
                    break;
                }
                if (window.location.pathname.endsWith('/nway/lineage') && window.NwayPanel) {
                    const q = new URLSearchParams(window.location.search);
                    q.delete('order'); q.delete('root');
                    if (!this.nwayClusterTrail(q, collection, segments)) segments.push({ label: 'N-way diff', url: window.NwayPanel.backUrl(q), icon: 'fa-solid fa-code-compare' });
                    segments.push({ label: 'Lineage', url: window.location.pathname + window.location.search, icon: 'fa-solid fa-sitemap' });
                    break;
                }
                if (window.location.pathname.endsWith('/nway/graph') && window.NwayPanel) {
                    const q = new URLSearchParams(window.location.search);
                    if (!this.nwayClusterTrail(q, collection, segments)) segments.push({
                        label: 'N-way diff',
                        url: window.NwayPanel.backUrl(q),
                        icon: 'fa-solid fa-code-compare'
                    });
                    segments.push({
                        label: `Call graph: ${q.get('cg_name') || ''}`,
                        url: window.location.pathname + window.location.search,
                        icon: 'fa-solid fa-diagram-project'
                    });
                    break;
                }
                {
                    // From a cluster the trail runs down the cluster; a bare set sits under Files.
                    const q = new URLSearchParams(window.location.search);
                    if (!this.nwayClusterTrail(q, collection, segments) && !params.get('pool') && collection) {
                        segments.push({ label: 'Files', url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['files']), icon: 'fa-solid fa-file-code' });
                    }
                }
                segments.push({
                    label: 'N-way diff',
                    url: window.location.pathname + window.location.search,
                    icon: 'fa-solid fa-code-compare'
                });
                break;
            case 'upload':
                segments.push({
                    label: route ? route.title : 'Upload',
                    url: window.location.pathname + window.location.search,
                    icon: 'fa-solid fa-cloud-arrow-up'
                });
                break;

            // Module views
            case 'file':
                segments.push({
                    label: 'Files',
                    url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['files']),
                    icon: 'fa-solid fa-file-code'
                });
                const fmd5Val = params.get('md5') || restful.md5;
                segments.push({
                    label: this.getFileLabel(fmd5Val),
                    url: window.location.pathname,
                    icon: 'fa-solid fa-file-code'
                });
                break;
            case 'function':
                segments.push({
                    label: 'Files',
                    url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['files']),
                    icon: 'fa-solid fa-file-code'
                });
                const funcMd5 = params.get('md5') || restful.md5;
                if (funcMd5) {
                    segments.push({
                        label: this.getFileLabel(funcMd5),
                        url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['file', funcMd5]),
                        icon: 'fa-solid fa-file-code'
                    });
                }
                segments.push({
                    label: 'Functions',
                    url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['file', funcMd5, 'functions']),
                    icon: 'fa-solid fa-code'
                });
                const funcAddr = params.get('address');
                segments.push({
                    label: funcAddr ? this.getFuncLabel(collection, funcMd5, funcAddr) : 'Details',
                    url: window.location.pathname,
                    icon: 'fa-solid fa-code'
                });
                break;
            case 'strings':
                segments.push({
                    label: 'Strings',
                    url: window.location.pathname + window.location.search,
                    icon: 'fa-solid fa-font'
                });
                break;
            case 'file-strings': {
                segments.push({
                    label: 'Files',
                    url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['files']),
                    icon: 'fa-solid fa-file-code'
                });
                const strMd5 = params.get('md5') || restful.md5;
                if (strMd5) {
                    segments.push({
                        label: this.getFileLabel(strMd5),
                        url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['file', strMd5]),
                        icon: 'fa-solid fa-file-code'
                    });
                }
                segments.push({ label: 'Strings', url: window.location.pathname + window.location.search, icon: 'fa-solid fa-font' });
                break;
            }
            case 'function_features':
                segments.push({
                    label: 'Files',
                    url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['files']),
                    icon: 'fa-solid fa-file-code'
                });
                const featMd5 = params.get('md5') || restful.md5;
                if (featMd5) {
                    segments.push({
                        label: this.getFileLabel(featMd5),
                        url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['file', featMd5]),
                        icon: 'fa-solid fa-file-code'
                    });
                }
                segments.push({
                    label: 'Functions',
                    url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['file', featMd5, 'functions']),
                    icon: 'fa-solid fa-code'
                });
                if (params.get('md5') && params.get('address')) {
                    segments.push({
                        label: this.getFuncLabel(collection, featMd5, params.get('address')),
                        url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['function', params.get('md5'), params.get('address')]),
                        icon: 'fa-solid fa-code'
                    });
                }
                segments.push({
                    label: `Features`,
                    url: window.location.pathname,
                    icon: 'fa-solid fa-wand-magic-sparkles'
                });
                break;
            case 'diff':
                const sourceMd5 = restful.md5 || params.get('md5') || params.get('file_md5');
                const sourceAddr = restful.address || params.get('address');
                if (sourceMd5 && sourceAddr) {
                    segments.push({
                        label: 'Files',
                        url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['files']),
                        icon: 'fa-solid fa-file-code'
                    });
                    segments.push({
                        label: this.getFileLabel(sourceMd5),
                        url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['file', sourceMd5]),
                        icon: 'fa-solid fa-file-code'
                    });
                    segments.push({
                        label: 'Functions',
                        url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['file', sourceMd5, 'functions']),
                        icon: 'fa-solid fa-code'
                    });
                    segments.push({
                        label: this.getFuncLabel(collection, sourceMd5, sourceAddr),
                        url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['function', sourceMd5, sourceAddr]),
                        icon: 'fa-solid fa-code'
                    });
                    const targetColl = restful.coll_b || collection;
                    const targetMd5 = restful.md5_b;
                    const targetAddr = restful.addr_b;
                    let targetLabel = 'VS';
                    if (targetMd5 && targetAddr) {
                        targetLabel = `VS ${this.getFuncLabel(targetColl, targetMd5, targetAddr)}`;
                    }
                    segments.push({
                        label: targetLabel,
                        url: window.location.pathname,
                        icon: 'fa-solid fa-right-left'
                    });
                } else if (sourceMd5) {
                    segments.push({
                        label: 'Files',
                        url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['files']),
                        icon: 'fa-solid fa-file-code'
                    });
                    segments.push({
                        label: this.getFileLabel(sourceMd5),
                        url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['file', sourceMd5]),
                        icon: 'fa-solid fa-file-code'
                    });
                    const targetMd5 = restful.md5_b;
                    let targetLabel = 'VS';
                    if (targetMd5) {
                        targetLabel = `VS ${this.getFileLabel(targetMd5)}`;
                    }
                    segments.push({
                        label: targetLabel,
                        url: window.location.pathname,
                        icon: 'fa-solid fa-right-left'
                    });
                }
                if (!sourceMd5) segments.push({ label: 'Diff', url: window.location.pathname + window.location.search, icon: 'fa-solid fa-right-left' });
                break;
            case 'call_graph':
                segments.push({
                    label: 'Files',
                    url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['files']),
                    icon: 'fa-solid fa-file-code'
                });
                const cgMd5 = params.get('md5') || restful.md5;
                if (cgMd5) {
                    segments.push({
                        label: this.getFileLabel(cgMd5),
                        url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['file', cgMd5]),
                        icon: 'fa-solid fa-file-code'
                    });
                    segments.push({
                        label: 'Functions',
                        url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['file', cgMd5, 'functions']),
                        icon: 'fa-solid fa-code'
                    });
                }
                segments.push({ label: 'Call graph', url: window.location.pathname + window.location.search, icon: 'fa-solid fa-diagram-project' });
                break;
            case 'feature':
                segments.push({
                    label: 'Global Features',
                    url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['features']),
                    icon: 'fa-solid fa-fingerprint'
                });
                segments.push({
                    label: params.get('hash') ? (params.get('hash').substring(0, 12) + '…') : 'Feature',
                    url: window.location.pathname,
                    icon: 'fa-solid fa-hashtag'
                });
                break;
            case 'bin_sim':
                segments.push({
                    label: 'Files',
                    url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['files']),
                    icon: 'fa-solid fa-file-code'
                });
                const fmd5 = restful.md5 || params.get('md5');
                if (fmd5) {
                    segments.push({
                        label: this.getFileLabel(fmd5),
                        url: (window.Nav || window.parent.Nav).buildUIUrl(collection, ['file', fmd5]),
                        icon: 'fa-solid fa-file-code'
                    });
                }
                const bMd5 = restful.md5_b;
                let bLabel = 'VS';
                if (bMd5) {
                    bLabel = this.getFileLabel(bMd5) !== 'File' ? `VS ${this.getFileLabel(bMd5)}` : 'VS File';
                }
                segments.push({
                    label: bLabel,
                    url: window.location.pathname,
                    icon: 'fa-solid fa-right-left'
                });
                break;
        }
        return segments;
    },

    render: function (segments) {
        if (window.UI && UI.EntityTabs) UI.EntityTabs.render();
        const container = document.getElementById('breadcrumbs-list');
        if (!container) return;

        if (segments.length === 0) {
            container.innerHTML = '';
            return;
        }

        let html = '<nav class="breadcrumb" aria-label="breadcrumb">';
        segments.forEach((segment, index) => {
            if (index > 0) {
                html += '<span class="breadcrumb-sep"><i class="fa-solid fa-chevron-right"></i></span>';
            }
            const iconHtml = segment.icon ? `<i class="${escapeAttr(segment.icon)}"></i>` : '';
            if (index === segments.length - 1) {
                html += `<span class="breadcrumb-item current" title="${escapeAttr(segment.label)}">${iconHtml}<span>${escapeHtml(segment.label)}</span></span>`;
            } else {
                html += `<a href="${escapeAttr(segment.url)}" class="breadcrumb-item" title="${escapeAttr(segment.label)}" onclick="Nav.openPath(${escapeAttr(jsString(segment.url))}, event)">${iconHtml}<span>${escapeHtml(segment.label)}</span></a>`;
            }
        });
        html += '</nav>';
        container.innerHTML = html;
    },

    refresh: function () {
        if (this.lastRoutingState) {
            const segments = this.generate(this.lastRoutingState, this.lastRoute);
            this.render(segments);
        }
    }
};
