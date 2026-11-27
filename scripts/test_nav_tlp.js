const assert = require('node:assert/strict');

global.window = global;
global.document = { addEventListener: () => {} };
global.fetch = async url => ({
    ok: true,
    json: async () => url.startsWith('/api/pool/')
        ? { collections: ['green-set', 'red-set'], total_files: 4 }
        : { collections: [{ name: 'green-set', tlp: 'green' }, { name: 'red-set', tlp: 'red' }] },
});
require('../bsimvis/app/static/js/ui_components.js');

(async () => {
    const tabs = UI.EntityTabs;
    tabs.render = () => {};
    tabs.load('pool:p', 'p', true);
    await new Promise(setImmediate);
    assert.equal(tabs.counts['pool:p'].tlp, 'red');
    assert.deepEqual(tabs.counts['pool:p'].tlp_sources, ['red-set']);

    const chip = { hidden: true, innerHTML: '', title: '' };
    const body = { dataset: {}, removeAttribute: () => { delete body.dataset.tlp; } };
    global.document = { getElementById: () => chip, body };
    global.tlpChip = tlp => `<span>${tlp}</span>`;
    tabs.tlpKey = 'pool:p';
    global.authMe = async () => ({ auth: true });
    tabs.renderTlp();
    await new Promise(setImmediate);
    assert.equal(chip.hidden, false);
    assert.equal(chip.title, 'Set by red-set');
    assert.equal(body.dataset.tlp, 'red');

    global.authMe = async () => ({ auth: false });
    tabs.renderTlp();
    await new Promise(setImmediate);
    assert.equal(chip.hidden, true);
    assert.equal(body.dataset.tlp, undefined);
    console.log('navigation TLP: ok');
})().catch(e => { console.error(e); process.exitCode = 1; });
