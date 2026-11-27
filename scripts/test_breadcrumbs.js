const assert = require('node:assert/strict');

global.window = global;
global.location = { pathname: '/tags', search: '' };
global.stripPoolPrefix = x => x;
global.escapeHtml = x => String(x);
global.escapeAttr = x => String(x);
global.jsString = JSON.stringify;
global.Nav = { buildUIUrl: (coll, parts) => `/collections/${coll}/${parts.join('/')}` };
global.UI = { EntityTabs: { render: () => {} } };
const container = { innerHTML: '' };
global.document = { getElementById: () => container };
require('../bsimvis/app/static/js/breadcrumbs.js');

const params = new URLSearchParams();
const trail = viewKey => Breadcrumbs.generate({ viewKey, collection: null, pool: null, params }, null);
assert.equal(trail('tags').at(-1).label, 'Tags');
assert.equal(trail('home').at(-1).label, 'Home');
Breadcrumbs.render(trail('tags'));
assert.match(container.innerHTML, /class="breadcrumb-item current" title="Tags"/);

location.pathname = '/pool/p/files';
Breadcrumbs.poolNameCache.p = 'Pool P';
const poolTrail = Breadcrumbs.generate({ viewKey: 'files', collection: null, pool: 'p', params }, { title: 'Files' });
assert.equal(poolTrail[1].url, '/pools/p');
assert.equal(poolTrail.at(-1).label, 'Files');

location.pathname = '/collections/c/files/abc/callgraph';
const graphTrail = Breadcrumbs.generate({ viewKey: 'call_graph', collection: 'c', pool: null, params }, null);
assert.equal(graphTrail.at(-1).label, 'Call graph');
console.log('breadcrumbs: ok');
