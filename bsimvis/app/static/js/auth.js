// Sign-in plumbing: a lapsed local session goes to /login; the account actions
// themselves are drawn by settings_menu.js.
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

    // `/api/auth/me` once per page: {user, auth, admin, mode, default_role} or null.
    let me = null;
    window.authMe = () => me || (me = origFetch('/api/auth/me')
        .then(r => r.ok ? r.json() : null).catch(() => null));

    window.authLogout = async () => {
        await post('/api/auth/logout');
        goLogin();
    };

    // Returns '' on success, else the error to show.
    window.authChangePassword = async (old, next) => {
        const r = await post('/api/auth/password', { old, new: next });
        const body = await r.json().catch(() => ({}));
        return r.ok ? '' : (body.error || 'Failed');
    };
})();
