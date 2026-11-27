"""Dev-only sign-in proxy: try `[auth] enabled = true` without a real SSO.

    uv run python scripts/auth_dev_proxy.py --listen 5121 --app 5120

Open http://localhost:5121/__as?u=alice to become alice (a cookie), then use
the app as usual. The proxy drops any X-Forwarded-User the browser sends and
sets its own from the cookie. Anyone can pick any name: never expose it.
For a real instance put oauth2-proxy / Caddy basic auth in front instead.
"""

import argparse
import http.client
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

HOP = {"connection", "keep-alive", "transfer-encoding", "te", "upgrade", "trailer"}


def handler(app_port, header):
    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _proxy(self):
            url = urlparse(self.path)
            if url.path == "/__as":
                user = (parse_qs(url.query).get("u") or [""])[0]
                self.send_response(302)
                self.send_header("Set-Cookie", f"bsimvis_dev_user={user}; Path=/")
                self.send_header("Location", "/")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            cookie = SimpleCookie(self.headers.get("Cookie", ""))
            user = cookie["bsimvis_dev_user"].value if "bsimvis_dev_user" in cookie else ""
            n = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(n) if n else None
            headers = {
                k: v
                for k, v in self.headers.items()
                if k.lower() not in HOP and k.lower() != header.lower()
            }
            if user:
                headers[header] = user
            conn = http.client.HTTPConnection("127.0.0.1", app_port, timeout=600)
            conn.request(self.command, self.path, body=body, headers=headers)
            resp = conn.getresponse()
            data = resp.read()
            self.send_response(resp.status)
            for k, v in resp.getheaders():
                if k.lower() not in HOP and k.lower() != "content-length":
                    self.send_header(k, v)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            conn.close()

        do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = _proxy

        def log_message(self, *a):
            pass

    return H


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--listen", type=int, default=5001)
    ap.add_argument("--app", type=int, default=5000)
    ap.add_argument("--header", default="X-Forwarded-User")
    a = ap.parse_args()
    print(f"dev sign-in proxy on http://localhost:{a.listen}/__as?u=<name>")
    ThreadingHTTPServer(("127.0.0.1", a.listen), handler(a.app, a.header)).serve_forever()
