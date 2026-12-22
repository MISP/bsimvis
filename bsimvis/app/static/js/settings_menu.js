/**
 * The gear menu: account first (when sign-in is on), then display settings,
 * then tools. Adding a setting = one entry in UI_SETTINGS; the menu reads and
 * writes it through window.UIParams / setUIParam (dashboard.js).
 */
window.UI_SETTINGS = [
    { id: 'lightTheme', label: 'Light theme', type: 'switch' },
    { id: 'colorByTag', label: 'Colour by tags', type: 'switch', tip: 'Tint rows with their top tag colour' },
    { id: 'useFloatingWindows', label: 'Floating windows', type: 'switch', tip: 'Open previews in movable windows' },
    { id: 'includeHeaders', label: 'Copy with headers', type: 'switch', tip: 'Table copies include the column names' },
    { id: 'pagingMode', label: 'Long lists', type: 'seg', options: [['page', 'Pages'], ['scroll', 'Scroll']] },
    { id: 'clusterNames', label: 'Cluster names', type: 'seg', options: [['name', 'Name'], ['path', 'Path']], tip: 'File clusters by stored name or by the archive folders of their files' },
];

window.SettingsMenu = {
    async render(list) {
        const me = window.authMe ? await window.authMe() : null;
        const P = window.UIParams || {};
        const account = me && me.auth ? this._account(me) : '';
        const rows = UI_SETTINGS.map(s => {
            const tip = s.tip ? ` title="${escapeAttr(s.tip)}"` : '';
            if (s.type === 'seg') {
                return `<div class="menu-row"${tip}><span>${escapeHtml(s.label)}</span><span class="ui-seg sm end">${s.options.map(([v, l]) =>
                    `<button type="button" aria-pressed="${P[s.id] === v}" onclick="SettingsMenu.set('${s.id}', '${v}')">${escapeHtml(l)}</button>`).join('')}</span></div>`;
            }
            return `<label class="menu-row"${tip}><span>${escapeHtml(s.label)}</span><input type="checkbox" class="ui-switch end" ${P[s.id] ? 'checked' : ''} onchange="SettingsMenu.set('${s.id}', this.checked)"></label>`;
        }).join('');
        list.innerHTML = `${account}
            <div class="menu-label">Display</div>${rows}<hr>
            <button type="button" onclick="resetColumnWidths()"><i class="fa-solid fa-arrows-left-right"></i> Reset column widths</button>`;
    },

    _account(me) {
        const local = me.mode === 'local';
        const name = me.user || '';
        if (me.anonymous) {
            return `<div class="menu-who"><span class="ui-avatar">?</span><div><b>Not signed in</b><div class="ui-muted">Read only</div></div></div>
            ${local ? '<a href="/login"><i class="fa-solid fa-right-to-bracket"></i> Sign in</a>' : ''}<hr>`;
        }
        return `<div class="menu-who"><span class="ui-avatar">${escapeHtml(name.slice(0, 1).toUpperCase())}</span>
                <div><b>${escapeHtml(name)}</b><div class="ui-muted">${local ? 'Local account' : 'Signed in by proxy'}</div></div>
                ${me.admin ? '<span class="ui-chip role end" style="margin-left:auto">admin</span>' : ''}</div>
            ${local && me.admin ? '<a href="/users" onclick="Nav.openPath(this.href, event)"><i class="fa-solid fa-users"></i> Users</a>' : ''}
            ${local ? `<button type="button" onclick="SettingsMenu.openKeys()"><i class="fa-solid fa-terminal"></i> API keys</button>
            <button type="button" onclick="SettingsMenu.openPw()"><i class="fa-solid fa-key"></i> Change password</button>
            <button type="button" class="danger" onclick="authLogout()"><i class="fa-solid fa-right-from-bracket"></i> Sign out</button>` : ''}
            <hr>`;
    },

    set(id, value) {
        if (window.setUIParam) window.setUIParam(id, value);
        else if (id === 'lightTheme') {
            document.documentElement.classList.toggle('light-theme', !!value);
            try { localStorage.setItem('lightTheme', value); } catch (e) { }
        }
        document.querySelectorAll('.settings-menu[open] .more-menu-list').forEach(l => this.render(l));
    },

    // Change password is its own dialog, never a form inside the menu.
    openPw() {
        const menu = document.querySelector('.settings-menu[open]');
        if (menu) menu.open = false;
        let d = document.getElementById('settings-pw-dialog');
        if (!d) {
            d = document.createElement('dialog');
            d.id = 'settings-pw-dialog';
            d.className = 'ui-dialog';
            d.innerHTML = `<form method="dialog" onsubmit="SettingsMenu.savePw(event)">
                <div class="ui-dialog-head"><b>Change password</b><button type="button" class="ui-button sm icon ghost end" title="Close" onclick="this.closest('dialog').close()"><i class="fa-solid fa-xmark"></i></button></div>
                <label class="ui-field">Current password<input name="old" type="password" autocomplete="current-password" required></label>
                <label class="ui-field"><span class="lbl">New password <details class="ui-info"><summary aria-label="About passwords">i</summary><div>At least 8 characters. Your other sessions are signed out.</div></details></span>
                    <input name="new1" type="password" autocomplete="new-password" minlength="8" required></label>
                <label class="ui-field">Repeat<input name="new2" type="password" autocomplete="new-password" minlength="8" required></label>
                <div class="ui-notice error" id="settings-pw-err" hidden><i class="fa-solid fa-circle-xmark"></i><div></div></div>
                <div class="ui-row"><span class="end" style="display:flex; gap:8px;"><button type="button" class="ui-button ghost" onclick="this.closest('dialog').close()">Cancel</button><button class="ui-button primary">Change</button></span></div>
            </form>`;
            document.body.appendChild(d);
        }
        d.querySelector('form').reset();
        d.querySelector('#settings-pw-err').hidden = true;
        d.showModal();
    },

    async savePw(e) {
        e.preventDefault();
        const f = e.target, box = document.getElementById('settings-pw-err');
        const fail = m => { box.querySelector('div').textContent = m; box.hidden = false; };
        if (f.new1.value !== f.new2.value) return fail('Passwords differ');
        const err = await window.authChangePassword(f.old.value, f.new1.value);
        if (err) return fail(err);
        f.closest('dialog').close();
        showToast('Password changed', 'success');
    },

    // Own API keys: list, create (secret shown once), revoke.
    openKeys() {
        const menu = document.querySelector('.settings-menu[open]');
        if (menu) menu.open = false;
        let d = document.getElementById('settings-keys-dialog');
        if (!d) {
            d = document.createElement('dialog');
            d.id = 'settings-keys-dialog';
            d.className = 'ui-dialog';
            d.style.width = 'min(620px, calc(100vw - 32px))';
            d.innerHTML = `<form onsubmit="SettingsMenu.createKey(event)"><div class="ui-dialog-head"><b>API keys</b>
                    <details class="ui-info"><summary aria-label="About API keys">i</summary><div>For scripts and the CLI. A key has your rights. In <code>~/.netrc</code>: <code>machine HOST login NAME password KEY</code>.</div></details>
                    <button type="button" class="ui-button sm icon ghost end" title="Close" onclick="this.closest('dialog').close()"><i class="fa-solid fa-xmark"></i></button></div>
                <div class="ui-row" style="flex-wrap:nowrap">
                    <input name="name" placeholder="Key name" maxlength="64" required style="flex:1; width:auto; margin:0">
                    <button class="ui-button primary">Create</button></div>
                <div id="settings-key-new"></div>
                <div id="settings-key-list"></div></form>`;
            // The secret must not stay in the DOM after closing.
            d.addEventListener('close', () => { d.querySelector('#settings-key-new').innerHTML = ''; });
            document.body.appendChild(d);
        }
        d.querySelector('form').reset();
        d.showModal();
        this.drawKeys(d.querySelector('#settings-key-list'), false);
    },

    async createKey(e) {
        e.preventDefault();
        const f = e.target;
        const r = await fetch('/api/auth/tokens', {
            method: 'POST', headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ name: f.elements.name.value })
        });
        const body = await r.json().catch(() => ({}));
        if (!r.ok) return showToast(body.error || 'Failed', 'error');
        f.reset();
        const box = document.getElementById('settings-key-new');
        box.innerHTML = `<div class="ui-notice warn"><i class="fa-solid fa-triangle-exclamation"></i><div>Shown once.
            <div class="ui-row" style="margin-top:6px;"><code style="word-break:break-all">${escapeHtml(body.token)}</code>
            <button type="button" class="ui-button sm"><i class="fa-solid fa-copy"></i> Copy</button></div></div></div>`;
        box.querySelector('button').onclick = () => navigator.clipboard.writeText(body.token)
            .then(() => showToast('Copied', 'success'), () => showToast('Copy failed', 'error'));
        this.drawKeys(document.getElementById('settings-key-list'), false);
    },

    // The key table, own (menu dialog) or everyone's (/users). Revoke takes two clicks.
    async drawKeys(box, all) {
        if (!box) return;
        const r = await fetch('/api/auth/tokens' + (all ? '?all=1' : ''));
        const body = await r.json().catch(() => ({}));
        if (!r.ok) {
            box.innerHTML = `<div class="ui-notice error"><i class="fa-solid fa-circle-xmark"></i><div>${escapeHtml(body.error || 'Failed')}</div></div>`;
            return;
        }
        if (!body.tokens.length) {
            box.innerHTML = '<div class="ui-empty"><i class="fa-solid fa-terminal"></i>No API keys</div>';
            return;
        }
        const when = t => t ? escapeHtml(new Date(t * 1000).toLocaleString()) : '<span class="ui-muted">never</span>';
        box.innerHTML = `<div class="ui-tablebox"><table class="ui-table compact"><thead><tr>
            <th>Key</th>${all ? '<th>User</th>' : ''}<th>Created</th><th>Last used</th><th class="act"></th></tr></thead><tbody>${body.tokens.map(t => `
            <tr><td>${escapeHtml(t.name)}</td>${all ? `<td>${escapeHtml(t.user)}</td>` : ''}<td>${when(t.created_at)}</td><td>${when(t.last_used)}</td>
            <td class="act"><button type="button" class="ui-button sm danger" data-id="${escapeAttr(t.id)}">Revoke</button></td></tr>`).join('')}</tbody></table></div>`;
        box.querySelectorAll('button[data-id]').forEach(b => b.onclick = async () => {
            if (!b.dataset.sure) { b.dataset.sure = '1'; b.textContent = 'Really revoke'; return; }
            const res = await fetch('/api/auth/tokens/' + encodeURIComponent(b.dataset.id), { method: 'DELETE' });
            if (!res.ok) showToast('Revoke failed', 'error');
            this.drawKeys(box, all);
        });
    },

    async init() {
        let menu = document.getElementById('header-settings-btn');
        if (!menu) {
            // Pages without the top bar get the same menu, floating bottom-left.
            menu = document.createElement('details');
            menu.className = 'more-menu settings-menu floating';
            menu.innerHTML = '<summary class="ui-button" title="Settings"><span id="settings-avatar"></span><i class="fa-solid fa-gear"></i></summary><div class="more-menu-list"></div>';
            document.body.appendChild(menu);
        }
        const list = menu.querySelector('.more-menu-list');
        menu.addEventListener('toggle', () => { if (menu.open) this.render(list); });
        list.addEventListener('click', e => { if (e.target.closest('a, button[onclick^="resetColumnWidths"]')) menu.open = false; });
        document.addEventListener('click', e => { if (menu.open && !menu.contains(e.target)) menu.open = false; });
        const me = window.authMe ? await window.authMe() : null;
        const av = menu.querySelector('#settings-avatar');
        if (av && me && me.auth && me.user) {
            av.className = 'ui-avatar';
            av.textContent = me.user.slice(0, 1).toUpperCase();
            menu.querySelector('summary').title = `Settings and account (${me.user})`;
        }
    },
};

if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', () => SettingsMenu.init());
else SettingsMenu.init();
