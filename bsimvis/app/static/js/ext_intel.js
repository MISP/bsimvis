// External intel for one file: hash links (no API call) and the MalwareBazaar /
// MWDB lookup cards. A lookup sends the hash to a third party, so it runs only on
// an explicit click; opening the page reads the server's cache and nothing else.
window.ExtIntel = (() => {
    const NAMES = { mb: 'MalwareBazaar', mwdb: 'MWDB', vt: 'VirusTotal', kunai: 'Kunai Sandbox' };
    const KEYS = { mb: 'MB_API_KEY', mwdb: 'MWDB_API_KEY', vt: 'VT_API_KEY' };
    const SANDBOX = ['vt', 'kunai']; // sources that also take the file itself
    let mwdbUrl = 'https://mwdb.cert.pl';
    let kunaiUrl = 'https://sandbox.kunai.rocks';
    let curColl = '';
    let curTlp = 'clear';
    let misp = {}; // misp:<name> -> {name, url, trusted, key_env}, from the server
    const isMisp = (s) => s.startsWith('misp:');
    const nameOf = (s) => NAMES[s] || (misp[s] ? `MISP ${misp[s].name}` : s);
    // MISP cards hold finished tag ids (misp-galaxy:..., tlp:...); the rest are prefixed.
    const tagIdOf = (s, t) => isMisp(s) ? t : `${s}:${t}`;
    const TLP_RANK = { clear: 0, white: 0, green: 1, amber: 2, 'amber-strict': 3, red: 4 };
    const stricter = (t) => (TLP_RANK[t] ?? 0) > (TLP_RANK[curTlp] ?? 0);

    const sha256Of = (file) =>
        (file.sha256 || (file.file_format || {})['Executable SHA256'] || '').toLowerCase();

    function links(file, collection) {
        if (collection) curColl = collection;
        const md5 = file.file_md5, sha = sha256Of(file), h = sha || md5;
        return [
            { key: 'mb', label: 'MB', title: 'MalwareBazaar',
              url: sha ? `https://bazaar.abuse.ch/sample/${sha}/`
                       : `https://bazaar.abuse.ch/browse.php?search=md5%3A${md5}` },
            { key: 'mwdb', label: 'MWDB', title: 'MWDB', url: `${mwdbUrl}/file/${h}` },
            { key: 'kunai', label: 'Kunai', title: 'Kunai Sandbox', url: `${kunaiUrl}/analysis/list?search=${h}` },
            { key: 'vt', label: 'VT', title: 'VirusTotal', url: `https://www.virustotal.com/gui/file/${h}` },
        ];
    }

    // no-referrer: the BsimVis URL (collection, md5) must not reach the site.
    const A = (l, cls, inner) =>
        `<a class="${cls}" data-ext-out="${escapeAttr(l.title)}" data-coll="${escapeAttr(curColl)}" href="${escapeAttr(l.url)}" target="_blank" rel="noopener noreferrer" referrerpolicy="no-referrer"
            title="Open on ${escapeAttr(l.title)} (your browser sends the hash to it)">${inner}</a>`;

    // Split button: VirusTotal, the other sites under the chevron.
    function linksHtml(file, collection) {
        const all = links(file, collection), vt = all.find(l => l.key === 'vt');
        const rest = all.filter(l => l.key !== 'vt').map(l =>
            A(l, '', `<i class="fa-solid fa-arrow-up-right-from-square"></i> ${escapeHtml(l.title)}`)).join('');
        // MISP instances come from the server: filled in once the caller has put this in the page.
        queueMicrotask(() => fillMisp(file, collection));
        return `<span class="ui-splitbtn">${A(vt, 'ui-button', '<i class="fa-solid fa-arrow-up-right-from-square"></i> Open on VirusTotal')}
            <details class="more-menu"><summary class="ui-button" title="Other sites"><i class="fa-solid fa-chevron-down"></i></summary>
                <div class="more-menu-list" onclick="this.closest('details').removeAttribute('open')"><div class="menu-label">Open on</div>${rest}<span data-ext-misp-links="${escapeAttr(file.file_md5)}"></span></div></details></span>`;
    }
    // One "Open on MISP <name>" per instance: the newest event a cached lookup found,
    // else that instance's search for the hash. Reads our cache only, sends nothing.
    async function fillMisp(file, collection) {
        const slot = [...document.querySelectorAll('[data-ext-misp-links]')].find(e => e.dataset.extMispLinks === file.file_md5);
        if (!slot) return;
        let st;
        try {
            const r = await fetch(`/api/file/${encodeURIComponent(file.file_md5)}/ext?collection=${encodeURIComponent(collection)}`);
            if (!r.ok) return;
            st = await r.json();
        } catch (e) { return; }
        misp = st.misp || {};
        const h = sha256Of(file) || file.file_md5;
        slot.innerHTML = Object.entries(misp).map(([s, i]) => {
            const card = st.cards?.[s];
            // ponytail: searchall is MISP's free-text event search; a found card skips it
            const url = card?.found && card.url ? card.url : `${i.url}/events/index/searchall:${encodeURIComponent(h)}`;
            const title = `MISP ${i.name}`;
            return A({ title, url }, '', `<i class="fa-solid fa-arrow-up-right-from-square"></i> ${escapeHtml(title)}${card?.found ? ' <span class="ui-muted">event</span>' : ''}`);
        }).join('');
        lockLinks(slot, collection);
    }
    // TLP:AMBER / RED: a click on an outbound site link asks first (the browser sends the hash out).
    const WARN = {
        amber: 'TLP:AMBER: sharing is limited to your organisation. Continuing discloses this sample\'s hash to a third party.',
    };
    const tlpCache = {};
    const tlpOf = async (coll) => {
        if (tlpCache[coll]) return tlpCache[coll];
        try {
            const r = await fetch(`/api/collection/search?q=${encodeURIComponent(coll)}`);
            return (tlpCache[coll] = ((await r.json()).collections || []).find(c => c.name === coll)?.tlp || 'clear');
        } catch (e) { return 'red'; } // unknown: fail closed
    };
    // TLP:RED never leaves: say so, the caller stops.
    function blocked(site) {
        const d = document.createElement('dialog');
        d.className = 'ui-dialog';
        d.innerHTML = `<form method="dialog">
            <div class="ui-dialog-head">${tlpChip('red', true)}<b>Blocked</b></div>
            <div class="ui-notice error"><i class="fa-solid fa-ban"></i><div>TLP:RED: nothing about this sample goes to ${escapeHtml(site)}: no lookup, upload or link with its hash.</div></div>
            <div class="ui-row" style="justify-content:flex-end;"><button type="submit" class="ui-button" autofocus>OK</button></div></form>`;
        d.onclose = () => d.remove();
        document.body.appendChild(d);
        d.showModal();
    }
    function confirmOut(tlp, site, verb, upload) {
        const text = upload
            ? `This uploads the file itself to ${site}. ${site === 'VirusTotal' ? 'VirusTotal shares uploaded files with its community.' : 'The public Kunai sandbox lists every submission, with its hashes, to anyone.'} It cannot be taken back.`
            : WARN[tlp];
        return ask(tlp, `Send ${upload ? 'file' : 'hash'} to ${site}?`, text, `${verb} ${site}`);
    }
    // One yes/no dialog for every TLP question; resolves true on yes.
    function ask(tlp, head, text, yes) {
        return new Promise(resolve => {
            const d = document.createElement('dialog');
            d.className = 'ui-dialog';
            d.innerHTML = `<form method="dialog">
                <div class="ui-dialog-head">${tlpChip(tlp === 'amber-strict' ? 'amber' : tlp, true)}<b>${escapeHtml(head)}</b></div>
                <div class="ui-notice ${tlp === 'red' ? 'error' : 'warn'}"><i class="fa-solid fa-triangle-exclamation"></i><div>${escapeHtml(text)}</div></div>
                <div class="ui-row" style="justify-content:flex-end; gap:8px;">
                    <button type="submit" value="no" class="ui-button" autofocus>Cancel</button>
                    <button type="submit" value="yes" class="ui-button ${tlp === 'red' ? 'danger' : ''}">${escapeHtml(yes)}</button>
                </div></form>`;
            d.onclose = () => { resolve(d.returnValue === 'yes'); d.remove(); };
            document.body.appendChild(d);
            d.showModal();
        });
    }
    // true = go on (clear / green, or the user confirmed). A trusted MISP
    // instance skips the AMBER question; RED is blocked for every site.
    const guard = async (coll, site, verb = 'Open', upload = false, trusted = false) => {
        const tlp = coll ? await tlpOf(coll) : 'clear';
        if (tlp === 'red') { blocked(site); return false; }
        if (trusted && !upload) return true;
        return !(WARN[tlp] || upload) || confirmOut(tlp, site, verb, upload);
    };
    // A RED collection's outbound links lose their href (no middle click, no copy).
    const lockLinks = async (root, coll) => {
        if (await tlpOf(coll) !== 'red') return;
        root.querySelectorAll('a[data-ext-out]').forEach(a => {
            a.removeAttribute('href'); a.setAttribute('aria-disabled', 'true'); a.style.opacity = '.45';
        });
    };
    document.addEventListener('auxclick', (e) => {
        if (e.target.closest?.('a[data-ext-out]')) e.preventDefault();
    }, true);
    document.addEventListener('click', async (e) => {
        const a = e.target.closest?.('a[data-ext-out]');
        if (!a || a.dataset.extOk) return;
        e.preventDefault();
        if (!a.getAttribute('href')) { blocked(a.dataset.extOut); return; }
        if (await guard(a.dataset.coll, a.dataset.extOut)) {
            a.dataset.extOk = '1'; a.click(); delete a.dataset.extOk;
        }
    }, true);

    async function copy(text) {
        try { await navigator.clipboard.writeText(text); window.showToast?.('Copied', 'success'); } catch (e) { /* no clipboard */ }
    }

    // short: the MD5 alone, 8 characters (a page head); the full value is copied either way.
    function hashesHtml(file, { short = false } = {}) {
        const sha = short ? '' : sha256Of(file);
        const one = (label, v) => v
            ? `<span class="ext-hash" title="${label} ${escapeAttr(v)} (click to copy)" data-copy="${escapeAttr(v)}"
                 style="cursor:copy;">${short ? '' : `${label} `}${escapeHtml(short ? UI.shortId(v) : v.slice(0, 12) + '…')}</span>` : '';
        return [one('MD5', file.file_md5), one('SHA256', sha)].filter(Boolean).join(' &middot; ');
    }

    function bindCopy(root) {
        root.querySelectorAll('[data-copy]').forEach(el => { el.onclick = () => copy(el.dataset.copy); });
    }

    // Card dates are "YYYY-MM-DD[ HH:MM:SS]" UTC; ours are epoch ms.
    function toMs(v) {
        if (!v) return 0;
        if (typeof v === 'number' || /^\d+$/.test(v)) return +v < 1e12 ? +v * 1000 : +v;
        let t = String(v).trim().replace(' ', 'T');
        if (/^\d{4}-\d\d-\d\d$/.test(t)) t += 'T00:00:00';
        if (!/(Z|[+-]\d\d:?\d\d)$/.test(t)) t += 'Z';
        const ms = Date.parse(t);
        return isNaN(ms) ? 0 : ms;
    }
    const day = (ms) => ms ? new Date(ms).toISOString().slice(0, 16).replace('T', ' ') : '';
    const span = (d) => {
        d = Math.abs(d) / 1000;
        return d < 3600 ? `${Math.round(d / 60)} min` : d < 86400 ? `${Math.round(d / 3600)} h`
            : d < 86400 * 60 ? `${Math.round(d / 86400)} d` : `${Math.round(d / 86400 / 30.4)} mo`;
    };
    const ago = (ms) => ms ? `${span(Date.now() - ms)} ago` : '';

    const note = (txt) => `<div class="dim" style="font-size:0.8rem; padding:6px 0;">${txt}</div>`;

    // One chip per card tag, in the tag's own colour: imported ones are solid with
    // a check, the rest toggle in or out of the next import.
    function chipHtml(source, t, imported, picked, raw) {
        const tag = tagIdOf(source, t);
        const from = raw ? ` (MISP: ${raw})` : '';
        const color = window.tagInk ? window.tagInk(window.getTagMetadata(tag).color) : 'var(--accent)';
        const a = (p) => window.tagAlpha ? window.tagAlpha(color, p) : 'transparent';
        if (imported) {
            return `<span class="sim-tag-card" title="Already on this file${escapeAttr(from)}"
                style="color:${color}; border-color:${a(40)}; background:${a(12)}; padding:2px 8px;">
                <i class="fa-solid fa-check" style="font-size:0.65rem;"></i>${escapeHtml(tag)}</span>`;
        }
        return `<button type="button" class="sim-tag-card" data-ext-pick="${escapeAttr(source)}" data-tag="${escapeAttr(t)}"
            aria-pressed="${picked}" title="${picked ? 'Picked for import (click to drop)' : 'Click to pick for import'}${escapeAttr(from)}"
            style="cursor:pointer; font:inherit; font-size:0.7rem; padding:2px 8px; color:${color};
                   border:1px ${picked ? 'solid' : 'dashed'} ${a(picked ? 55 : 35)}; background:${picked ? a(14) : 'transparent'};
                   opacity:${picked ? 1 : 0.65};">
            <i class="fa-${picked ? 'solid fa-square-check' : 'regular fa-square'}" style="font-size:0.7rem;"></i>${escapeHtml(tag)}</button>`;
    }

    function cardHtml(source, card, configured, have, picks, canSubmit) {
        const name = nameOf(source);
        const trusted = misp[source]?.trusted;
        const pending = card && card.pending;
        const btn = (configured
            ? `<button type="button" class="ui-button sm" data-ext-lookup="${source}"
                 title="Sends this file's hash to ${name}.">
                 <i class="fa-solid fa-satellite-dish"></i> ${card ? 'Look up again' : source === 'kunai' ? 'Find' : 'Look up'}</button>`
            : '') + (configured && canSubmit && SANDBOX.includes(source) && !pending
            ? ` <button type="button" class="ui-button sm" data-ext-submit="${source}"
                 title="Uploads the file itself to ${name}.">
                 <i class="fa-solid fa-cloud-arrow-up"></i> Submit</button>` : '')
            + (pending ? ` <button type="button" class="ui-button sm" data-ext-refresh="${source}" title="Check the analysis"><i class="fa-solid fa-rotate"></i> Refresh</button>` : '');
        let body;
        if (!configured && !card) {
            body = note(`<i class="fa-solid fa-plug-circle-xmark"></i> Not configured: set <code>${escapeHtml(KEYS[source] || misp[source]?.key_env || '')}</code> in the server's .env.`);
        } else if (!card) {
            body = note(`Not looked up yet. Nothing has been sent to ${name}.`);
        } else if (pending) {
            body = note(`<i class="fa-solid fa-spinner fa-spin"></i> ${escapeHtml(card.status || 'queued')} on ${name}. ${card.url ? `<a data-ext-out="${name}" data-coll="${escapeAttr(curColl)}" href="${escapeAttr(card.url)}" target="_blank" rel="noopener noreferrer" referrerpolicy="no-referrer">Open</a>` : ''}`);
        } else if (card.error) {
            body = `<div class="ui-notice error"><i class="fa-solid fa-circle-exclamation"></i><div>${escapeHtml(card.error)}</div></div>`;
        } else if (!card.found) {
            body = note(`<i class="fa-solid fa-circle-question"></i> Not found on ${name}.`);
        } else {
            const tags = card.tags || [];
            const todo = tags.filter(t => !have.has(tagIdOf(source, t)));
            const raw = card.raw_tags || {};
            const link = (url, txt) => `<a data-ext-out="${escapeAttr(name)}" data-coll="${escapeAttr(curColl)}" href="${escapeAttr(url)}" target="_blank" rel="noopener noreferrer" referrerpolicy="no-referrer">${escapeHtml(txt)}</a>`;
            const events = (card.events || []).slice(-5).reverse().map(e =>
                `<tr><td style="white-space:nowrap;">${escapeHtml(e.date || '')}</td><td>${link(e.url, e.info || `Event ${e.id}`)}</td><td class="dim">${escapeHtml(e.org || '')}</td></tr>`).join('');
            const tlpNote = card.tlp && stricter(card.tlp)
                ? `<div class="ui-notice warn"><i class="fa-solid fa-triangle-exclamation"></i><div>MISP marks this sample TLP:${escapeHtml(card.tlp.toUpperCase())}, stricter than this collection (TLP:${escapeHtml(curTlp.toUpperCase())}). Imported tags stay readable by everyone who reads the collection.</div></div>` : '';
            const nPick = todo.filter(t => picks.has(t)).length;
            const rows = [
                ['Names', (card.names || []).join(', ')], ['Type', card.file_type],
                ['Detections', card.detections], ['Analysis', card.status],
            ].filter(([, v]) => v).map(([k, v]) =>
                `<tr><td class="bin-sim-mc-label">${k}</td><td>${escapeHtml(String(v))}</td></tr>`).join('');
            body = `
                ${card.family ? `<div><span class="ui-chip sq" title="Family"><i class="fa-solid fa-dna"></i> ${escapeHtml(card.family)}</span></div>` : ''}
                ${rows ? `<table class="ui-table compact"><tbody>${rows}</tbody></table>` : ''}
                ${tlpNote}
                ${events ? `<table class="ui-table compact" title="${escapeAttr(`${(card.events || []).length} event(s); newest first`)}"><tbody>${events}</tbody></table>` : ''}
                <div style="display:flex; align-items:center; gap:8px;">
                    <span class="ui-section-head" style="margin:0;">Tags</span>
                    ${todo.length > 1 ? `<a href="#" data-ext-all="${source}" style="font-size:0.72rem;">${nPick === todo.length ? 'None' : 'All'}</a>` : ''}
                    <span class="dim" style="font-size:0.72rem; margin-left:auto;">${tags.length - todo.length}/${tags.length} on this file</span>
                </div>
                <div style="display:flex; gap:4px; flex-wrap:wrap;">
                    ${tags.map(t => chipHtml(source, t, have.has(tagIdOf(source, t)), picks.has(t), raw[t])).join('') || '<span class="dim" style="font-size:0.8rem;">No tags.</span>'}
                </div>
                <div style="display:flex; gap:8px; align-items:center;">
                    ${todo.length ? `<button type="button" class="ui-button sm" data-ext-import="${source}" ${nPick ? '' : 'disabled'}
                        title="Writes the picked tags on the file${isMisp(source) ? '' : ` as ${source}:&lt;tag&gt;`}. No network call.">
                        <i class="fa-solid fa-tags"></i> Import ${nPick} tag${nPick === 1 ? '' : 's'}</button>` : ''}
                    ${card.url ? `<a data-ext-out="${name}" data-coll="${escapeAttr(curColl)}" href="${escapeAttr(card.url)}" target="_blank" rel="noopener noreferrer" referrerpolicy="no-referrer" style="font-size:0.8rem; margin-left:auto;">Open on ${name} <i class="fa-solid fa-arrow-up-right-from-square"></i></a>` : ''}
                </div>`;
        }
        return `<div class="ui-panel" style="flex:1; min-width:280px;">
            <div class="ui-panel-head">
                <b>${escapeHtml(name)}</b>
                ${trusted ? '<span class="ui-chip sq" title="Trusted instance: no TLP:AMBER question. TLP:RED is still blocked">trusted</span>' : ''}
                ${card ? `<span class="ui-muted" title="${escapeAttr(new Date(card.fetched_at).toLocaleString())}">fetched ${escapeHtml(ago(card.fetched_at))}</span>` : ''}
                <span class="end">${btn}</span>
            </div>${body}</div>`;
    }

    const DATES = [['first_seen', 'First seen', Math.min], ['last_seen', 'Last seen', Math.max]];

    // Ours vs each source: the best value (oldest first seen, latest last seen) is
    // starred; any value can be written on the file, or both best ones at once.
    function datesHtml(file, cards) {
        const srcs = ['mb', 'mwdb', 'vt', ...Object.keys(misp)].filter(s => cards[s]?.found);
        if (!srcs.some(s => cards[s].first_seen || cards[s].last_seen)) return '';
        const best = {};
        const rows = DATES.map(([f, label, pick]) => {
            const ours = toMs(file[f]);
            const vals = srcs.map(s => toMs(cards[s][f]));
            const all = [ours, ...vals].filter(Boolean);
            best[f] = all.length ? pick(...all) : 0;
            const cell = (v, own) => {
                if (!v) return `<td class="dim">-</td>`;
                const top = v === best[f] && all.length > 1;
                const diff = !own && ours && v !== ours
                    ? `<span class="dim" style="font-size:0.72rem;"> ${span(v - ours)} ${v < ours ? 'earlier' : 'later'}</span>` : '';
                const use = !own && v !== ours
                    ? ` <button type="button" class="ui-button sm" data-ext-date="${f}" data-ms="${v}" title="Write this ${label.toLowerCase()} on the file">Use</button>` : '';
                return `<td style="white-space:nowrap;${top ? ' color:var(--success); font-weight:600;' : ''}"
                    title="${top ? (f === 'first_seen' ? 'Oldest' : 'Most recent') : ''}">${top ? '<i class="fa-solid fa-star" style="font-size:0.6rem;"></i> ' : ''}${escapeHtml(day(v))}${diff}${use}</td>`;
            };
            return `<tr><td class="bin-sim-mc-label">${label}</td>${cell(ours, true)}${vals.map(v => cell(v, false)).join('')}</tr>`;
        }).join('');
        const todo = DATES.filter(([f]) => best[f] && best[f] !== toMs(file[f]));
        return `<div class="ui-panel" style="margin-bottom:14px;">
            <div class="ui-panel-head">
                <b>Dates</b>
                <span class="ui-muted" title="Star = oldest first seen / latest last seen">UTC</span>
                ${todo.length ? `<button type="button" class="ui-button sm" data-ext-best style="margin-left:auto;"
                    data-ms="${escapeAttr(JSON.stringify(Object.fromEntries(todo.map(([f]) => [f, best[f]]))))}"
                    title="Overwrite ours with the starred ${escapeAttr(todo.map(([, l]) => l.toLowerCase()).join(' and '))}">
                    <i class="fa-solid fa-wand-magic-sparkles"></i> Use best dates</button>` : ''}
            </div>
            <table class="ui-table compact"><thead><tr><th></th><th>Ours</th>${srcs.map(s => `<th>${escapeHtml(nameOf(s))}</th>`).join('')}</tr></thead>
            <tbody>${rows}</tbody></table></div>`;
    }

    async function renderPanel(el, collection, file) {
        curColl = collection;
        const md5 = file.file_md5;
        const api = `/api/file/${encodeURIComponent(md5)}/ext`;
        el.innerHTML = `<div class="dim" style="padding:12px;"><i class="fa-solid fa-spinner fa-spin"></i></div>`;
        let st;
        try {
            const res = await fetch(`${api}?collection=${encodeURIComponent(collection)}`);
            st = await res.json();
            if (!res.ok) throw new Error(st.error || res.status);
        } catch (e) {
            el.innerHTML = `<div class="ui-notice error"><i class="fa-solid fa-circle-xmark"></i><div>${escapeHtml(String(e.message || e))}</div></div>`;
            return;
        }
        if (st.mwdb_url) mwdbUrl = st.mwdb_url;
        if (st.kunai_url) kunaiUrl = st.kunai_url;
        misp = st.misp || {};
        const tlp = await tlpOf(collection);
        curTlp = tlp;
        const canSubmit = tlp !== 'red';
        const have = () => new Set(file.user_tags || []);
        // Every not-yet-imported tag starts picked; a click drops it.
        const picks = {};
        const resetPicks = (s) => { picks[s] = new Set((st.cards[s]?.tags || []).filter(t => !have().has(tagIdOf(s, t)))); };
        const tagged = ['mb', 'mwdb', 'vt', ...Object.keys(misp)];
        tagged.forEach(resetPicks);
        const draw = () => {
            el.innerHTML = `
                <div class="ui-section-head">External intel <details class="ui-info"><summary aria-label="About lookups">i</summary><div>A lookup sends this file's hash to the third party; Submit sends the file itself. Nothing is sent unless you click. TLP:RED sends nothing.</div></details></div>
                ${datesHtml(file, st.cards)}
                <div style="display:flex; gap:14px; flex-wrap:wrap;">
                    ${['mb', 'mwdb', 'vt', 'kunai', ...Object.keys(misp)].map(s => cardHtml(s, st.cards[s], st.configured[s], have(), picks[s] || new Set(), canSubmit)).join('')}
                </div>`;
            bindCopy(el);
            lockLinks(el, collection);
            el.querySelectorAll('[data-ext-submit]').forEach(b => b.onclick = async () => { if (await guard(collection, nameOf(b.dataset.extSubmit), 'Upload to', true)) post('submit', b); });
            el.querySelectorAll('[data-ext-refresh]').forEach(b => b.onclick = () => post('refresh', b));
            el.querySelectorAll('[data-ext-lookup]').forEach(b => b.onclick = async () => {
                const s = b.dataset.extLookup;
                if (await guard(collection, nameOf(s), 'Look up on', false, misp[s]?.trusted)) post('lookup', b);
            });
            el.querySelectorAll('[data-ext-import]').forEach(b => b.onclick = async () => {
                const c = st.cards[b.dataset.extImport];
                // Informational only: the collection's TLP still decides who reads it.
                if (c?.tlp && stricter(c.tlp) && !await ask(c.tlp, 'Import stricter TLP tags?',
                    `MISP marks this sample TLP:${c.tlp.toUpperCase()}; this collection is TLP:${curTlp.toUpperCase()}. The imported tags will be readable by everyone who reads the collection.`,
                    'Import anyway')) return;
                post('import', b);
            });
            el.querySelectorAll('[data-ext-pick]').forEach(b => b.onclick = () => {
                const p = picks[b.dataset.extPick];
                if (p.has(b.dataset.tag)) p.delete(b.dataset.tag); else p.add(b.dataset.tag);
                draw();
            });
            el.querySelectorAll('[data-ext-all]').forEach(a => a.onclick = (e) => {
                e.preventDefault();
                const s = a.dataset.extAll;
                if (a.textContent === 'None') picks[s].clear(); else resetPicks(s);
                draw();
            });
            el.querySelectorAll('[data-ext-date]').forEach(b => b.onclick = () =>
                saveDates(b, { [b.dataset.extDate]: +b.dataset.ms }));
            el.querySelectorAll('[data-ext-best]').forEach(b => b.onclick = () =>
                saveDates(b, JSON.parse(b.dataset.ms)));
        };
        const busy = (b) => { b.disabled = true; b.innerHTML = '<i class="fa-solid fa-spinner fa-spin"></i>'; };
        // Same propagation job the metadata CSV uses: file meta, indexes, functions.
        const saveDates = async (b, upd) => {
            busy(b);
            try {
                const res = await fetch('/api/file/metadata/propagate', {
                    method: 'POST', headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ collection, updates: { [md5]: upd } }),
                });
                const j = await res.json();
                if (!res.ok) throw new Error(j.error || res.status);
                Object.assign(file, upd);
                window.showToast?.('Dates saved, propagating to functions', 'success');
            } catch (e) {
                window.showToast?.(String(e.message || e), 'error');
            }
            draw();
        };
        const post = async (what, b) => {
            const source = b.dataset.extLookup || b.dataset.extImport || b.dataset.extSubmit || b.dataset.extRefresh;
            busy(b);
            try {
                const body = { collection, source };
                if (what === 'lookup' || what === 'submit') body.confirm_tlp = true; // guard() already asked
                if (what === 'import') body.tags = [...picks[source]];
                const res = await fetch(`${api}/${what}`, {
                    method: 'POST', headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(body),
                });
                const j = await res.json();
                if (!res.ok) throw new Error(j.error || res.status);
                if (what === 'lookup' || what === 'refresh') { st.cards[source] = j.card; resetPicks(source); }
                else if (what === 'submit') { st.cards[source] = j.card; window.showToast?.('Upload queued', 'success'); poll(source); }
                else {
                    file.user_tags = [...new Set([...(file.user_tags || []), ...j.added])];
                    picks[source].clear();
                    window.showToast?.(`${j.added.length} tag(s) imported`, 'success');
                }
            } catch (e) {
                window.showToast?.(String(e.message || e), 'error');
            }
            draw();
        };
        // Pending sandbox cards advance on their own while the page is open.
        const poll = (source) => {
            const tick = async () => {
                if (!el.isConnected || !st.cards[source]?.pending) return;
                try {
                    const res = await fetch(`${api}/refresh`, {
                        method: 'POST', headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({ collection, source }),
                    });
                    const j = await res.json();
                    if (res.ok && j.card) { st.cards[source] = j.card; draw(); }
                } catch (e) { /* retry */ }
                setTimeout(tick, 8000);
            };
            setTimeout(tick, 4000);
        };
        ['vt', 'kunai'].forEach(s => st.cards[s]?.pending && poll(s));
        draw();
    }

    // Bulk: an explicit lookup of the files a query matches, as one EXT_LOOKUP job.
    async function bulkLookup(collection) {
        if (!await guard(collection, 'MalwareBazaar / MWDB / MISP', 'Look up on')) return;
        const q = window.prompt('Look up the files matching this file search (e.g. tag:recent, name:x). Empty = every file.', '');
        if (q === null) return;
        const params = new URLSearchParams({ collection, q, limit: 1000, bin_clusters: 'false' });
        const res = await fetch(`/api/file/search?${params}`);
        const md5s = res.ok ? ((await res.json()).files || []).map(f => f.file_md5).filter(Boolean) : [];
        if (!md5s.length) { window.showToast?.('No file matches', 'info'); return; }
        if (!window.confirm(`Send ${md5s.length} hash(es) to MalwareBazaar, MWDB and every MISP instance (where configured)? `)) return;
        const importTags = window.confirm('Also import the tags found (mb:<tag>, mwdb:<tag>, MISP tags as routed)?');
        const r = await fetch('/api/file/ext/lookup_bulk', {
            method: 'POST', headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ collection, md5s, sources: ['mb', 'mwdb', 'misp'], import_tags: importTags, confirm_tlp: true }),
        });
        const j = await r.json();
        window.showToast?.(r.ok ? `Lookup job queued: ${md5s.length} files on ${j.sources.join(', ')}` : (j.error || 'Failed'), r.ok ? 'success' : 'error');
    }

    // Fetch dates: an explicit lookup of every file of a set ({coll: [md5]}) on the checked sites,
    // one EXT_LOOKUP job per collection. TLP:RED collections are left out. VT starts unchecked
    // (a public key does 4 lookups a minute). Resolves the job ids, or null when cancelled.
    async function fetchDates(filesByColl) {
        const colls = Object.keys(filesByColl || {});
        const tlps = {};
        for (const c of colls) tlps[c] = await tlpOf(c);
        const ok = colls.filter(c => tlps[c] !== 'red');
        if (!ok.length) { blocked('any external source'); return null; }
        let conf = {};
        try {
            const r = await fetch(`/api/file/${encodeURIComponent(filesByColl[ok[0]][0])}/ext?collection=${encodeURIComponent(ok[0])}`);
            conf = r.ok ? await r.json() : {};
        } catch (e) { /* none configured */ }
        const configured = conf.configured || {}, mispInfo = conf.misp || {};
        const n = ok.reduce((a, c) => a + filesByColl[c].length, 0);
        const sites = [['mb', 'MalwareBazaar', true], ['mwdb', 'MWDB', true],
            ...Object.entries(mispInfo).map(([s, i]) => [s, `MISP ${i.name}`, true]),
            ['vt', 'VirusTotal', false]].filter(([s]) => configured[s]);
        if (!sites.length) { window.showToast?.('No lookup source is configured on the server', 'error'); return null; }
        const rank = { clear: 0, green: 1, amber: 2, 'amber-strict': 3, red: 4 };
        const worst = ok.map(c => tlps[c]).sort((a, b) => (rank[b] || 0) - (rank[a] || 0))[0];
        const amber = (rank[worst] || 0) >= 2;
        const d = document.createElement('dialog');
        d.className = 'ui-dialog';
        d.innerHTML = `<form method="dialog">
            <div class="ui-dialog-head">${tlpChip(worst === 'amber-strict' ? 'amber' : worst, true)}<b>Fetch dates</b></div>
            <div class="ui-notice warn"><i class="fa-solid fa-triangle-exclamation"></i><div>Sends ${n} file hash(es) to the sites checked below. ${amber ? escapeHtml(WARN.amber) : ''}</div></div>
            <div class="ui-field"><label>Collections</label><div class="ui-row" style="flex-wrap:wrap; gap:6px;">${colls.map(c => `<span class="ui-chip" title="${escapeAttr(tlps[c] === 'red' ? 'TLP:RED: skipped' : `${filesByColl[c].length} files`)}">${tlpChip(tlps[c] === 'amber-strict' ? 'amber' : tlps[c])} ${escapeHtml(c)} ${tlps[c] === 'red' ? 'skipped' : filesByColl[c].length}</span>`).join('')}</div></div>
            <div class="ui-field"><label>Sites</label>${sites.map(([s, t, on]) => `<label class="ui-check" ${s === 'vt' ? `title="${escapeAttr(`About ${Math.ceil(n / 4)} min on a public key (4 lookups a minute, 500 a day)`)}"` : ''}><input type="checkbox" name="src" value="${escapeAttr(s)}" ${on ? 'checked' : ''}> ${escapeHtml(t)}${s === 'vt' ? ` <span class="ui-muted">~${Math.ceil(n / 4)} min</span>` : ''}</label>`).join('')}</div>
            <label class="ui-check"><input type="checkbox" name="tags"> Import tags</label>
            <div class="ui-row" style="justify-content:flex-end; gap:8px;">
                <button type="submit" value="no" class="ui-button" autofocus>Cancel</button>
                <button type="submit" value="yes" class="ui-button primary">Send ${n}</button>
            </div></form>`;
        document.body.appendChild(d);
        const pick = await new Promise(resolve => {
            d.onclose = () => {
                const srcs = [...d.querySelectorAll('input[name=src]:checked')].map(i => i.value);
                resolve(d.returnValue === 'yes' && srcs.length ? { srcs, tags: d.querySelector('input[name=tags]').checked } : null);
                d.remove();
            };
            d.showModal();
        });
        if (!pick) return null;
        const jobs = [];
        for (const c of ok) {
            const r = await fetch('/api/file/ext/lookup_bulk', {
                method: 'POST', headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ collection: c, md5s: filesByColl[c], sources: pick.srcs, import_tags: pick.tags, confirm_tlp: true }),
            });
            const j = await r.json().catch(() => ({}));
            if (r.ok) jobs.push(j.job_id); else window.showToast?.(`${c}: ${j.error || j.message || 'lookup refused'}`, 'error');
        }
        return jobs;
    }

    return { links, linksHtml, hashesHtml, bindCopy, renderPanel, bulkLookup, fetchDates, sha256Of };
})();
