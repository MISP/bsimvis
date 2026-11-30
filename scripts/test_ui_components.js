#!/usr/bin/env node
// Fails when a frontend file gains UI drift that components.css replaces:
// legacy button classes, the hand-typed inline card, hex colours in inline
// styles. Each file keeps its count in scripts/ui_baseline.json and may only
// go down. After migrating a file: node scripts/test_ui_components.js --update
// Rules: AGENTS.md "UI components".
const fs = require('fs');
const path = require('path');

const ROOT = path.join(__dirname, '..', 'bsimvis', 'app', 'static');
const BASELINE = path.join(__dirname, 'ui_baseline.json');

const RULES = {
    // Use .ui-button (.sm / .lg / .primary / .ghost / .danger / aria-pressed).
    legacy_button: /\b(?:top-action-btn|toggle-btn|home-btn|home-btn-primary|btn-primary|settings-panel-btn|maintenance-btn|hdr-btn)\b/g,
    // Use .ui-panel.
    inline_card: /style="[^"]*border:\s*1px solid var\(--border\)[^"]*border-radius[^"]*"/g,
    // Links are styled by components.css (bare <a> / .ui-link); an anchor never carries its own text-decoration.
    inline_link: /<a\b[^>]*style="[^"]*text-decoration[^"]*"/g,
    // Use a token (var(--...)) or a component class.
    inline_hex: /style="[^"]*#[0-9a-fA-F]{3,8}\b[^"]*"/g,
};

function files(dir) {
    return fs.readdirSync(dir, { withFileTypes: true }).flatMap(e => {
        const p = path.join(dir, e.name);
        if (e.isDirectory()) return e.name === 'vendor' ? [] : files(p);
        return /\.(js|html)$/.test(e.name) ? [p] : [];
    });
}

function count() {
    const out = {};
    for (const f of [...files(path.join(ROOT, 'js')), path.join(ROOT, 'index.html'), path.join(ROOT, 'login.html')]) {
        const src = fs.readFileSync(f, 'utf8');
        const rel = path.relative(ROOT, f);
        for (const [rule, re] of Object.entries(RULES)) {
            const n = (src.match(re) || []).length;
            if (n) (out[rel] = out[rel] || {})[rule] = n;
        }
    }
    return out;
}

const now = count();
if (process.argv.includes('--update')) {
    fs.writeFileSync(BASELINE, JSON.stringify(now, null, 1) + '\n');
    console.log(`baseline written: ${Object.keys(now).length} files`);
    process.exit(0);
}
const base = fs.existsSync(BASELINE) ? JSON.parse(fs.readFileSync(BASELINE, 'utf8')) : {};
let bad = 0, better = 0;
for (const [file, rules] of Object.entries(now)) {
    for (const [rule, n] of Object.entries(rules)) {
        const was = (base[file] || {})[rule] || 0;
        if (n > was) { bad++; console.log(`FAIL ${file}: ${rule} ${was} -> ${n}`); }
        else if (n < was) better++;
    }
}
for (const [file, rules] of Object.entries(base)) {
    for (const [rule, was] of Object.entries(rules)) if (!(now[file] || {})[rule] && was) better++;
}
if (better) console.log(`${better} count(s) went down: run with --update to lock them in`);
console.log(bad ? `ui components: ${bad} regression(s)` : 'ui components: ok');
process.exit(bad ? 1 : 0);
