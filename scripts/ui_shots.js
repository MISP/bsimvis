// Headless screenshots of a running stack over CDP (Node >= 22, google-chrome).
// Logs in as UI_USER / UI_PW when the stack runs [auth] mode = "local".
//   UI_PW=... OUT=/tmp/shots STEPS='[["files","/collections/x/files",null],["menu",null,"document.querySelector(\"#header-settings-btn\").open=true"]]' node scripts/ui_shots.js
// STEPS: [name, path-or-file://-url-or-null, js-to-run-or-null]; one PNG per step in OUT.
// Run it in a memory-capped scope (systemd-run --user --scope -p MemoryMax=2500M -p MemorySwapMax=0).
const { spawn } = require('child_process');
const fs = require('fs');
const OUT = process.env.OUT;
const BASE = process.env.API_URL || `http://localhost:${process.env.APP_PORT || 5000}`;
const sleep = ms => new Promise(r => setTimeout(r, ms));

(async () => {
    fs.mkdirSync(OUT, { recursive: true });
    let cookie;
    if (process.env.UI_PW) {
        const login = await fetch(BASE + '/api/auth/login', {
            method: 'POST', headers: { 'Content-Type': 'application/json', Origin: BASE },
            body: JSON.stringify({ user: process.env.UI_USER || 'admin', password: process.env.UI_PW }),
        });
        if (login.status !== 200) throw new Error('login ' + login.status);
        cookie = (login.headers.get('set-cookie') || '').split(';')[0].split('=');
    }
    const chrome = spawn('google-chrome', ['--headless=new', '--remote-debugging-port=9333', `--user-data-dir=${OUT}/prof`,
        '--no-first-run', '--disable-gpu', '--window-size=1400,900', 'about:blank'], { stdio: 'ignore' });
    let target;
    for (let i = 0; i < 50 && !target; i++) {
        await sleep(200);
        try { target = (await (await fetch('http://127.0.0.1:9333/json/list')).json()).find(t => t.type === 'page'); } catch (e) { }
    }
    const ws = new WebSocket(target.webSocketDebuggerUrl);
    await new Promise(r => ws.onopen = r);
    let id = 0; const wait = {};
    ws.onmessage = m => { const d = JSON.parse(m.data); if (d.id && wait[d.id]) { wait[d.id](d); delete wait[d.id]; } };
    const cdp = (method, params = {}) => new Promise(r => { const i = ++id; wait[i] = r; ws.send(JSON.stringify({ id: i, method, params })); });
    const js = async expr => (await cdp('Runtime.evaluate', { expression: expr, awaitPromise: true })).result;

    await cdp('Page.enable'); await cdp('Network.enable');
    if (cookie) await cdp('Network.setCookie', { name: cookie[0], value: cookie.slice(1).join('='), url: BASE });
    await cdp('Emulation.setDeviceMetricsOverride', { width: +(process.env.WIDTH || 1400), height: 900, deviceScaleFactor: 1, mobile: false });
    for (const [name, url, expr] of JSON.parse(process.env.STEPS)) {
        if (url) { await cdp('Page.navigate', { url: url.startsWith('file:') ? url : BASE + url }); await sleep(2500); }
        if (expr) { await js(expr); await sleep(600); }
        const r = await cdp('Page.captureScreenshot', { format: 'png' });
        fs.writeFileSync(`${OUT}/${name}.png`, Buffer.from(r.result.data, 'base64'));
        console.log('shot', name);
    }
    ws.close(); chrome.kill();
    process.exit(0);
})().catch(e => { console.error(e); process.exit(1); });
