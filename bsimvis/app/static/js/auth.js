// Local sign-in ([auth] mode = "local"): send a lapsed session to /login, and
// put the signed-in user, Logout and Change password in the top bar.
(function () {
    const goLogin = () => {
        if (location.pathname === '/login') return;
        location = '/login?next=' + encodeURIComponent(location.pathname + location.search);
    };
    const origFetch = window.fetch.bind(window);
    window.fetch = async (...args) => {
        const r = await origFetch(...args);
        if (r.status === 401 && r.headers.get('X-Login')) goLogin();
        return r;
    };

    const post = (url, body) => origFetch(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body || {})
    });

    window.authLogout = async () => {
        await post('/api/auth/logout');
        goLogin();
    };

    window.authTogglePassword = () => {
        const p = document.getElementById('auth-pw-panel');
        if (p) p.style.display = p.style.display === 'none' ? 'flex' : 'none';
    };

    window.authChangePassword = async (e) => {
        e.preventDefault();
        const f = e.target, msg = f.querySelector('.auth-pw-msg');
        if (f.new1.value !== f.new2.value) { msg.textContent = 'The new passwords differ'; return; }
        const r = await post('/api/auth/password', { old: f.old.value, new: f.new1.value });
        const body = await r.json().catch(() => ({}));
        msg.textContent = r.ok ? 'Password changed' : (body.error || 'Failed');
        if (r.ok) f.reset();
    };

    async function renderBox() {
        const host = document.getElementById('header-top-actions');
        if (!host) return;
        const r = await origFetch('/api/auth/me').catch(() => null);
        const me = r && r.ok ? await r.json() : null;
        if (!me || !me.auth) return;
        const local = me.mode === 'local';
        const box = document.createElement('div');
        box.id = 'auth-user-box';
        box.style.cssText = 'display:flex; gap:8px; align-items:center; position:relative;';
        box.innerHTML = `
            <span title="Signed in" style="font-size:0.8rem; color:var(--dim);"><i class="fa-solid fa-user"></i> ${escapeHtml(me.user || '')}${me.admin ? ' (admin)' : ''}</span>
            ${local && me.admin ? '<a href="/users" class="top-action-btn" onclick="Nav.openPath(this.href, event)" title="Manage accounts"><i class="fa-solid fa-users"></i> Users</a>' : ''}
            ${local ? `<button class="top-action-btn" onclick="authTogglePassword()" title="Change password"><i class="fa-solid fa-key"></i></button>
            <button class="top-action-btn" onclick="authLogout()" title="Sign out"><i class="fa-solid fa-right-from-bracket"></i></button>
            <form id="auth-pw-panel" onsubmit="authChangePassword(event)" style="display:none; flex-direction:column; gap:6px; position:absolute; right:0; top:110%; z-index:10001; background:var(--card-bg); border:1px solid var(--border); border-radius:6px; padding:12px; width:220px;">
                <input name="old" type="password" placeholder="Current password" autocomplete="current-password" required>
                <input name="new1" type="password" placeholder="New password (8+)" autocomplete="new-password" minlength="8" required>
                <input name="new2" type="password" placeholder="New password again" autocomplete="new-password" minlength="8" required>
                <button type="submit" class="top-action-btn">Change password</button>
                <span class="auth-pw-msg" style="font-size:0.75rem; color:var(--dim);"></span>
            </form>` : ''}`;
        host.prepend(box);
    }

    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', renderBox);
    else renderBox();
})();
