/**
 * Users view (/users): local accounts for [auth] mode = "local". Admin only.
 * Create answers each generated password once; it is never re-fetchable, so
 * the result offers Copy all and Print cards. Built only from components.css.
 */
window.UsersView = {
    _created: [],
    _confirm: null, // user whose Delete is waiting for a second click

    async init(params, containerId) {
        const c = document.getElementById(containerId);
        if (!c) return;
        this._created = [];
        const colls = await fetch('/api/collection/search?limit=1000').then(r => r.ok ? r.json() : {}).catch(() => ({}));
        const names = (colls.collections || []).map(x => x.name).filter(Boolean);
        c.innerHTML = `
            <div style="padding:15px; display:flex; flex-direction:column; gap:16px; max-width:1000px;">
                <div class="ui-page-head"><h2>Users</h2><span class="ui-muted" id="users-count"></span>
                    <span class="end"><button class="ui-button primary" onclick="UsersView.toggleCreate()"><i class="fa-solid fa-plus"></i> Create accounts</button></span></div>
                <form class="ui-panel" id="users-create" hidden onsubmit="UsersView.create(event)">
                    <div class="ui-panel-head"><span class="ui-ico"><i class="fa-solid fa-user-plus"></i></span><b>Create accounts</b></div>
                    <label class="ui-field"><span class="lbl">Names
                        <details class="ui-info"><summary aria-label="About names">i</summary><div>One per line, or comma separated. Letters, digits, <code>. _ -</code>, up to 32. Each account gets a 12-character password.</div></details></span>
                        <textarea name="names" rows="4" required></textarea></label>
                    <div class="ui-row">
                        <label class="ui-field">Give access to<select name="collection"><option value="">No collection</option>${names.map(n => `<option>${escapeHtml(n)}</option>`).join('')}</select></label>
                        <label class="ui-field">as<select name="role"><option>read</option><option selected>annotate</option><option>write</option></select></label>
                        <label class="ui-check" title="Each user owns ws-{name}"><input type="checkbox" class="ui-switch" name="personal"> Personal collection</label>
                        <label class="ui-check"><input type="checkbox" class="ui-switch" name="admin"> Admin</label>
                        <button class="ui-button primary end">Create</button>
                    </div>
                    <div id="users-created"></div>
                </form>
                <div id="users-list"></div>
                <div class="ui-section-head">API keys</div>
                <div id="users-keys"></div>
            </div>`;
        await this.load();
    },

    toggleCreate() {
        const f = document.getElementById('users-create');
        if (f) f.hidden = !f.hidden;
    },

    async _json(r) {
        const body = await r.json().catch(() => ({}));
        if (!r.ok) throw new Error(body.error || `HTTP ${r.status}`);
        return body;
    },

    _send(url, body, method = 'POST') {
        return fetch(url, { method, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body || {}) }).then(r => this._json(r));
    },

    async load() {
        SettingsMenu.drawKeys(document.getElementById('users-keys'), true); // follows deletes
        const box = document.getElementById('users-list');
        if (!box) return;
        let data;
        try {
            data = await fetch('/api/auth/users').then(r => this._json(r));
        } catch (e) {
            box.innerHTML = `<div class="ui-notice error"><i class="fa-solid fa-circle-xmark"></i><div>${escapeHtml(e.message)}</div></div>`;
            return;
        }
        const n = data.users.length;
        document.getElementById('users-count').textContent = `${n} account${n === 1 ? '' : 's'}`;
        if (!n) {
            box.innerHTML = '<div class="ui-empty"><i class="fa-solid fa-users"></i>No local accounts yet</div>';
            return;
        }
        const when = t => t ? escapeHtml(new Date(t * 1000).toLocaleString()) : '<span class="ui-muted">never</span>';
        const rows = data.users.map(u => {
            const name = escapeHtml(u.name), attr = escapeAttr(u.name);
            const chips = (u.admin ? '<span class="ui-chip role">admin</span> ' : '') + (u.disabled ? '<span class="ui-chip">disabled</span>' : '');
            const del = this._confirm === u.name
                ? `<button type="button" class="danger" data-u="${attr}" onclick="UsersView.act(this.dataset.u, 'delete')"><i class="fa-solid fa-trash"></i> Really delete ${name}</button>`
                : `<button type="button" class="danger" data-u="${attr}" onclick="UsersView.askDelete(this.dataset.u, event)"><i class="fa-solid fa-trash"></i> Delete</button>`;
            return `<tr class="${u.disabled ? 'off' : ''}">
                <td><span class="who"><span class="ui-avatar">${escapeHtml(u.name.slice(0, 1).toUpperCase())}</span>${name}</span></td>
                <td>${chips}</td><td>${when(u.last_login)}</td><td>${escapeHtml(u.created_by || '')}</td>
                <td class="act"><details class="more-menu"${this._confirm === u.name ? ' open' : ''}><summary class="ui-button sm icon ghost" title="Actions" aria-label="Actions for ${attr}"><i class="fa-solid fa-ellipsis"></i></summary>
                    <div class="more-menu-list" style="top:28px; min-width:180px;">
                        <button type="button" data-u="${attr}" onclick="UsersView.act(this.dataset.u, 'reset')"><i class="fa-solid fa-key"></i> Reset password</button>
                        <button type="button" data-u="${attr}" onclick="UsersView.act(this.dataset.u, '${u.admin ? 'demote' : 'promote'}')"><i class="fa-solid fa-user-shield"></i> ${u.admin ? 'Remove admin' : 'Make admin'}</button>
                        <button type="button" data-u="${attr}" onclick="UsersView.act(this.dataset.u, '${u.disabled ? 'enable' : 'disable'}')"><i class="fa-solid fa-ban"></i> ${u.disabled ? 'Enable' : 'Disable'}</button>
                        <hr>${del}</div></details></td></tr>`;
        }).join('');
        box.innerHTML = `<div><table class="ui-table"><thead><tr><th>User</th><th></th><th>Last login</th><th>Created by</th><th class="act"></th></tr></thead><tbody>${rows}</tbody></table></div>`;
    },

    askDelete(name, e) {
        e.stopPropagation();
        this._confirm = name;
        this.load();
    },

    async act(name, what) {
        const url = `/api/auth/users/${encodeURIComponent(name)}`;
        this._confirm = null;
        try {
            if (what === 'delete') {
                await fetch(url, { method: 'DELETE' }).then(r => this._json(r));
                showToast(`Deleted ${name}`, 'success');
            } else {
                const body = { reset: { reset_password: true }, disable: { disabled: true }, enable: { disabled: false },
                    promote: { admin: true }, demote: { admin: false } }[what];
                const out = await this._send(url, body);
                if (out.password) {
                    document.getElementById('users-create').hidden = false;
                    this._show([{ name: out.name, password: out.password }]);
                }
            }
        } catch (e) {
            showToast(e.message, 'error');
        }
        this.load();
    },

    async create(e) {
        e.preventDefault();
        const f = e.target;
        const body = { names: f.names.value, admin: f.admin.checked, personal: f.personal.checked };
        if (f.collection.value) { body.collection = f.collection.value; body.role = f.role.value; }
        try {
            const out = await this._send('/api/auth/users/bulk', body);
            f.names.value = '';
            this._show(out.users);
        } catch (err) {
            showToast(err.message, 'error');
        }
        this.load();
    },

    _show(list) {
        this._created = list.filter(x => x.password);
        const rows = list.map(x => `<tr><td>${escapeHtml(x.name)}</td><td>${x.password
            ? `<code>${escapeHtml(x.password)}</code>` : `<span class="ui-chip fail">${escapeHtml(x.error || 'failed')}</span>`}</td></tr>`).join('');
        document.getElementById('users-created').innerHTML = `
            <div class="ui-notice warn"><i class="fa-solid fa-triangle-exclamation"></i><div>Passwords are shown once.
                <div class="ui-row" style="margin-top:6px;"><button type="button" class="ui-button sm" onclick="UsersView.copy()"><i class="fa-solid fa-copy"></i> Copy all</button>
                <button type="button" class="ui-button sm" onclick="UsersView.print()"><i class="fa-solid fa-print"></i> Print cards</button></div></div></div>
            <div class="ui-scroll" style="margin-top:8px;"><table class="ui-table compact"><tbody>${rows}</tbody></table></div>`;
    },

    copy() {
        const text = this._created.map(x => `${x.name}\t${x.password}`).join('\n');
        navigator.clipboard.writeText(text).then(() => showToast('Copied', 'success'), () => showToast('Copy failed', 'error'));
    },

    print() {
        const url = location.origin;
        const cards = this._created.map(x => `<div class="c"><div>${escapeHtml(url)}</div>
            <div>User: <b>${escapeHtml(x.name)}</b></div><div>Password: <code>${escapeHtml(x.password)}</code></div></div>`).join('');
        const w = window.open('', '_blank');
        if (!w) { showToast('Allow pop-ups to print', 'error'); return; }
        w.document.write(`<!DOCTYPE html><html><head><title>BSimVis accounts</title><style>
            body { font-family: sans-serif; display: flex; flex-wrap: wrap; gap: 10px; }
            .c { border: 1px dashed #888; padding: 14px; width: 45%; box-sizing: border-box; break-inside: avoid; line-height: 1.7; }
            code { font-size: 1.1em; }
        </style></head><body>${cards}</body></html>`);
        w.document.close();
        w.print();
    },
};
