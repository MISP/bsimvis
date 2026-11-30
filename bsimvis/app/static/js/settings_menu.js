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
    { id: 'fnLayout', label: 'Function page', type: 'seg', options: [['rail', 'Rail'], ['overview', 'Overview']], tip: 'Code with a facts rail, or an overview with a code peek' },
    { id: 'diffLayout', label: 'Diff page', type: 'seg', options: [['rail', 'Compare'], ['strip', 'Paired']], tip: 'Compare rail beside the code, or paired stats above it' },
    { id: 'pagingMode', label: 'Long lists', type: 'seg', options: [['page', 'Pages'], ['scroll', 'Scroll']] },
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
            ${local ? `<button type="button" onclick="SettingsMenu.openPw()"><i class="fa-solid fa-key"></i> Change password</button>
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
