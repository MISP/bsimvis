/**
 * Users view (/users): local accounts for [auth] mode = "local". Admin only.
 * Bulk create answers each generated password once; it is never re-fetchable,
 * so the result box offers Copy all and Print (one card per user).
 */
window.UsersView = {
    _created: [],

    async init(params, containerId) {
        const c = document.getElementById(containerId);
        if (!c) return;
        this._c = c;
        c.innerHTML = `
            <div style="padding:15px; display:flex; flex-direction:column; gap:18px; max-width:1000px;">
                <section class="home-card" style="padding:15px;">
                    <h3 style="margin:0 0 10px; color:var(--accent);"><i class="fa-solid fa-user-plus"></i> Bulk create</h3>
                    <textarea id="users-names" rows="6" style="width:100%; box-sizing:border-box;" placeholder="One name per line (a-z 0-9 . _ -)"></textarea>
                    <div style="display:flex; gap:14px; flex-wrap:wrap; align-items:center; margin-top:8px; font-size:0.85rem;">
                        <label><input type="checkbox" id="users-admin"> Admin</label>
                        <label>Collection <input id="users-coll" placeholder="optional" style="width:160px;"></label>
                        <label>Role <select id="users-role"><option>read</option><option selected>annotate</option><option>write</option></select></label>
                        <label title="Each user owns ws-{name}"><input type="checkbox" id="users-personal"> Personal collection</label>
                        <button class="top-action-btn" onclick="UsersView.bulk()"><i class="fa-solid fa-plus"></i> Create</button>
                    </div>
                    <div id="users-created" style="margin-top:12px;"></div>
                </section>
                <section class="home-card" style="padding:15px;">
                    <h3 style="margin:0 0 10px; color:var(--accent);"><i class="fa-solid fa-users"></i> Accounts</h3>
                    <div id="users-list">Loading...</div>
                </section>
            </div>`;
        await this.load();
    },

    async _json(r) {
        const body = await r.json().catch(() => ({}));
        if (!r.ok) throw new Error(body.error || `HTTP ${r.status}`);
        return body;
    },

    _post(url, body, method = 'POST') {
        return fetch(url, { method, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body || {}) }).then(r => this._json(r));
    },

    async load() {
        const box = document.getElementById('users-list');
        if (!box) return;
        let data;
        try {
            data = await fetch('/api/auth/users').then(r => this._json(r));
        } catch (e) {
            box.innerHTML = `<span style="color:#f92672;">${escapeHtml(e.message)}</span>`;
            return;
        }
        const when = t => t ? new Date(t * 1000).toLocaleString() : '<span style="color:var(--dim);">never</span>';
        const rows = data.users.map(u => {
            const n = escapeAttr(u.name);
            return `<tr style="${u.disabled ? 'opacity:0.5;' : ''}">
                <td><b>${escapeHtml(u.name)}</b></td>
                <td>${u.admin ? 'admin' : ''}</td>
                <td>${u.disabled ? 'disabled' : 'active'}</td>
                <td>${when(u.last_login)}</td>
                <td>${escapeHtml(u.created_by || '')}</td>
                <td style="white-space:nowrap;">
                    <button class="top-action-btn" data-u="${n}" onclick="UsersView.act(this.dataset.u, 'reset')" title="Generate a new password"><i class="fa-solid fa-key"></i></button>
                    <button class="top-action-btn" data-u="${n}" onclick="UsersView.act(this.dataset.u, '${u.disabled ? 'enable' : 'disable'}')">${u.disabled ? 'Enable' : 'Disable'}</button>
                    <button class="top-action-btn" data-u="${n}" onclick="UsersView.act(this.dataset.u, '${u.admin ? 'demote' : 'promote'}')">${u.admin ? 'Remove admin' : 'Make admin'}</button>
                    <button class="top-action-btn" data-u="${n}" onclick="UsersView.act(this.dataset.u, 'delete')" title="Delete"><i class="fa-solid fa-trash" style="color:#f92672;"></i></button>
                </td></tr>`;
        }).join('');
        box.innerHTML = data.users.length
            ? `<table class="home-table" style="width:100%;"><thead><tr><th>Name</th><th>Admin</th><th>State</th><th>Last login</th><th>Created by</th><th></th></tr></thead><tbody>${rows}</tbody></table>`
            : '<span style="color:var(--dim);">No local accounts yet.</span>';
    },

    async act(name, what) {
        const url = `/api/auth/users/${encodeURIComponent(name)}`;
        try {
            if (what === 'delete') {
                await fetch(url, { method: 'DELETE' }).then(r => this._json(r));
            } else {
                const body = { reset: { reset_password: true }, disable: { disabled: true }, enable: { disabled: false },
                    promote: { admin: true }, demote: { admin: false } }[what];
                const out = await this._post(url, body);
                if (out.password) this._show([{ name: out.name, password: out.password }]);
            }
        } catch (e) {
            showToast(e.message, 'error');
        }
        this.load();
    },

    async bulk() {
        const v = id => document.getElementById(id);
        const body = {
            names: v('users-names').value,
            admin: v('users-admin').checked,
            personal: v('users-personal').checked,
        };
        if (v('users-coll').value.trim()) {
            body.collection = v('users-coll').value.trim();
            body.role = v('users-role').value;
        }
        try {
            const out = await this._post('/api/auth/users/bulk', body);
            v('users-names').value = '';
            this._show(out.users);
        } catch (e) {
            showToast(e.message, 'error');
        }
        this.load();
    },

    _show(list) {
        this._created = list.filter(x => x.password);
        const rows = list.map(x => `<tr><td><b>${escapeHtml(x.name)}</b></td><td>${x.password
            ? `<code>${escapeHtml(x.password)}</code>` : `<span style="color:#f92672;">${escapeHtml(x.error || '')}</span>`}</td></tr>`).join('');
        document.getElementById('users-created').innerHTML = `
            <div style="color:var(--dim); font-size:0.8rem; margin-bottom:6px;">Passwords are shown once. Copy or print them now.</div>
            <div style="display:flex; gap:8px; margin-bottom:6px;">
                <button class="top-action-btn" onclick="UsersView.copy()"><i class="fa-solid fa-copy"></i> Copy all</button>
                <button class="top-action-btn" onclick="UsersView.print()"><i class="fa-solid fa-print"></i> Print</button>
            </div>
            <table class="home-table"><thead><tr><th>Name</th><th>Password</th></tr></thead><tbody>${rows}</tbody></table>`;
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
