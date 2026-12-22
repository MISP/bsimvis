"""Access and audit logs: JSON lines, one file each, rotated.

`access.log`: every HTTP request (path only, never the query string).
`audit.log`: security events -- sign-ins, refusals, sample downloads, hashes or
files leaving the instance, access and account changes. Written only while
`[auth] enabled` (with it off every caller is `local`: nothing to attribute).
Config: `[logging]` in `bsimvis_config.toml`. Self-check:
`uv run python -I bsimvis/app/services/log_service.py`.
"""

import json
import logging
import os
import re
import time
import uuid
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler

from flask import g, has_request_context, request

from bsimvis.app.services.config_service import config_service

_loggers = {}
_SKIP = ("/static/", "/vendor/", "/favicon")
_MD5 = r"[0-9a-fA-F]{32,64}"

# Routes audited when they succeed: (method, path regex, event).
AUDIT_ROUTES = [
    ("GET", rf"/api/file/{_MD5}/download", "download"),
    ("POST", rf"/api/file/{_MD5}/ext/(lookup|submit)", "ext_send"),
    ("POST", r"/api/file/ext/lookup_bulk", "ext_send"),
    ("POST", r"/api/collection/create", "collection_create"),
    ("POST", r"/api/collection/delete", "collection_delete"),
    ("POST", r"/api/collection/access", "acl_change"),
    ("POST", r"/api/(similarity|cluster|bin_cluster|features|bin_sim)/clear", "clear"),
    ("POST", r"/api/scan/[^/]+/commit", "scan_commit"),
]
_ROUTES = [(m, re.compile(p + "$"), e) for m, p, e in AUDIT_ROUTES]


def _logger(name):
    """A rotating JSON-line logger writing `<dir>/<name>.log` (0600), or `None`."""
    if name in _loggers:
        return _loggers[name]
    log = None
    try:
        d = config_service.get("logging.dir", "data/logs")
        os.makedirs(d, exist_ok=True)
        path = os.path.join(d, f"{name}.log")
        os.close(os.open(path, os.O_CREAT | os.O_WRONLY, 0o600))
        keep = int(config_service.get("logging.backups", 10)) * (
            1 if name == "access" else 5
        )
        h = RotatingFileHandler(
            path,
            maxBytes=int(config_service.get("logging.max_mb", 50)) << 20,
            backupCount=keep,
        )
        h.setFormatter(logging.Formatter("%(message)s"))
        log = logging.getLogger(f"bsimvis.{name}")
        log.handlers[:] = [h]
        log.propagate = False  # keep these out of the console log
        log.setLevel(logging.INFO)
    except OSError as e:
        logging.warning(f"{name} log disabled, {e}")
    _loggers[name] = log
    return log


def _write(name, rec):
    log = _logger(name)
    if log:
        log.info(json.dumps(rec, default=str, separators=(",", ":")))


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _ip():
    from bsimvis.app.services import access_service as acc

    # A fronting proxy is already trusted for the user header; only then its XFF.
    if acc.enabled() and acc.mode() != "local":
        fwd = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
        if fwd:
            return fwd
    return request.remote_addr


def audit(event, target=None, outcome="ok", user=None, **extra):
    """One audit line. No-op outside a request or with auth off; never raises."""
    try:
        from bsimvis.app.services import access_service as acc

        if not has_request_context() or not acc.enabled():
            return
        _write(
            "audit",
            {
                "ts": _now(),
                "rid": g.get("rid"),
                "event": event,
                "user": user if user is not None else acc.current_user(),
                "ip": _ip(),
                "target": target,
                "outcome": outcome,
                **({"key": g.token_id} if g.get("token_id") else {}),
                **extra,
            },
        )
    except Exception as e:  # logging must never break a request
        logging.warning(f"audit failed: {e}")


def _route_audit(response):
    if response.status_code >= 400:  # refusals are audited as `denied`
        return
    for method, rx, event in _ROUTES:
        if request.method == method and rx.match(request.path):
            body = request.get_json(silent=True) if request.is_json else None
            body = body if isinstance(body, dict) else {}
            va = request.view_args or {}
            coll = (
                request.args.get("collection")
                or body.get("collection")
                or body.get("name")
            )
            extra = {k: va[k] for k in ("file_md5", "scan_id") if k in va}
            if event == "acl_change":
                extra.update({k: body[k] for k in ("tlp", "acl") if k in body})
            elif event == "ext_send":
                extra["sources"] = body.get("sources") or body.get("source")
                extra["n"] = len(body.get("md5s") or []) or None
            audit(event, coll, path=request.path, **extra)
            return


def _start():
    g.rid = uuid.uuid4().hex[:16]
    g.t0 = time.perf_counter()


def _finish(response):
    rid = g.get("rid")
    if rid is None:
        return response
    response.headers["X-Request-Id"] = rid
    try:
        if config_service.get("logging.access", True) and not request.path.startswith(
            _SKIP
        ):
            from bsimvis.app.services import access_service as acc

            _write(
                "access",
                {
                    "ts": _now(),
                    "rid": rid,
                    "user": acc.current_user() or None,
                    "ip": _ip(),
                    "method": request.method,
                    "path": request.path,
                    "status": response.status_code,
                    "ms": round((time.perf_counter() - g.t0) * 1000, 1),
                    # header only: calculate_content_length() buffers a whole stream
                    "bytes": response.content_length,
                },
            )
        _route_audit(response)
    except Exception as e:
        logging.warning(f"access log failed: {e}")
    return response


def init_app(app):
    app.before_request(_start)
    app.after_request(_finish)


def demo():
    import tempfile

    from flask import Flask

    cfg = config_service._config
    cfg["logging"] = {"dir": tempfile.mkdtemp()}
    cfg["auth"] = {"enabled": True, "mode": "local"}
    app = Flask(__name__)
    init_app(app)

    @app.route("/api/file/<md5>/download")
    def dl(md5):
        return "x"

    @app.route("/api/denied")
    def denied():
        audit("denied", "main", outcome="403", need="write")
        return "no", 403

    pulled = []

    @app.route("/api/stream")
    def stream():
        return app.response_class(pulled.append(i) or "x" for i in range(3))

    c = app.test_client()
    c.get("/api/stream", buffered=False).close()
    assert len(pulled) < 3, "logging consumed the stream"
    assert c.get("/api/file/" + "a" * 32 + "/download?q=secret").headers["X-Request-Id"]
    c.get("/api/denied")
    c.get("/static/x.js")
    for h in list(_loggers.values()):
        for hd in h.handlers:
            hd.flush()
    d = cfg["logging"]["dir"]
    acc = [json.loads(x) for x in open(os.path.join(d, "access.log"))]
    aud = [json.loads(x) for x in open(os.path.join(d, "audit.log"))]
    assert [a["status"] for a in acc] == [200, 200, 403], acc  # static skipped
    assert "secret" not in json.dumps(acc)  # no query string
    assert [a["event"] for a in aud] == ["download", "denied"], aud
    assert (
        aud[0]["rid"] == acc[1]["rid"]
        and oct(os.stat(d + "/audit.log").st_mode)[-3:] == "600"
    )
    print("log_service: ok")


if __name__ == "__main__":
    demo()
