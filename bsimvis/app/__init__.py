from flask import Flask, Response, send_from_directory, request, g
from flask_cors import CORS
from flask_compress import Compress
import colorsys
import hashlib
import html
import os
import re
import secrets
import subprocess
import time
import logging

_APP_DIR = os.path.dirname(os.path.abspath(__file__))


def git_branch():
    """Branch of the checkout this app runs from, or None (no git / BRANCH_BADGE=0)."""
    if os.getenv("BRANCH_BADGE", "1").lower() in ("0", "false", "no", "off"):
        return None
    # ponytail: one git call per page/icon load; cheap, and a checkout switch needs no restart
    try:
        out = subprocess.run(
            ["git", "-C", _APP_DIR, "rev-parse", "--abbrev-ref", "HEAD"],
            capture_output=True,
            text=True,
            timeout=2,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    branch = out.stdout.strip()
    return branch if out.returncode == 0 and branch else None


def branch_hue(branch):
    # md5, not hash(): str hashes are salted per process
    return int(hashlib.md5(branch.encode()).hexdigest()[:8], 16) % 360


def tint_svg(svg, hue):
    """Move every #RRGGBB to `hue`, keeping its lightness and saturation."""

    def sub(m):
        rgb = (int(m.group(1)[i : i + 2], 16) / 255 for i in (0, 2, 4))
        _, light, sat = colorsys.rgb_to_hls(*rgb)
        r, g, b = colorsys.hls_to_rgb(hue / 360, light, sat)
        return "#%02X%02X%02X" % (round(r * 255), round(g * 255), round(b * 255))

    return re.sub(r"#([0-9A-Fa-f]{6})\b", sub, svg)


def create_app():

    # Tell Flask the static folder is one level up
    app = Flask(__name__, static_folder="static")
    CORS(app)
    Compress(app)

    # Disable default Flask static file caching
    app.config["SEND_FILE_MAX_AGE_DEFAULT"] = 0

    # Upload caps. Both of these carried one `* 1024` more than their own
    # comments claimed -- "1GB" was a terabyte and "100 MB" was 100 GB, so in
    # practice a single upload was unbounded and the request body was read into
    # memory before any handler could refuse it. Flask enforces these itself and
    # answers 413, which is why this is the whole fix.
    #
    # Anything genuinely larger belongs on the chunked endpoint
    # (/upload_chunk), which is what it exists for.
    app.config["MAX_CONTENT_LENGTH"] = int(
        os.getenv("MAX_UPLOAD_BYTES", 1024 * 1024 * 1024)
    )
    app.config["MAX_FORM_MEMORY_SIZE"] = int(
        os.getenv("MAX_FORM_MEMORY_BYTES", 100 * 1024 * 1024)
    )
    app.config["RESTX_MASK_SWAGGER"] = False

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s"
    )

    # 1. Initialize Lua Scripts
    from .services.lua_manager import lua_manager

    lua_manager.init_app(app)

    # 2. Performance Hooks
    from .services.timer_service import (
        Timer,
        get_active_timer,
        set_active_timer,
        clear_active_timer,
    )

    # Off by default: recording appends a dict per redis command, and a bin_sim
    # diff issues tens of thousands of them. Set BSIMVIS_TIMING=1 to get a
    # Server-Timing header splitting db from python time on every response.
    timing_on = os.environ.get("BSIMVIS_TIMING") == "1"

    if os.environ.get("BSIMVIS_READONLY") == "1":
        # These POSTs write only to the local queue/cache or compute a response.
        read_posts = {
            "/api/scan",
            "/api/yara/test",
            "/api/bin_sim/nway/column_axes",
            "/api/bin_sim/nway/columns",
            "/api/nway/function/set",
        }

        @app.before_request
        def reject_writes():
            if request.path.startswith("/api/") and request.method not in (
                "GET",
                "HEAD",
                "OPTIONS",
            ):
                if request.method != "POST" or request.path not in read_posts:
                    return {"detail": "This attached instance is read-only."}, 403

    @app.before_request
    def start_timer():
        g.start_time = time.time()
        if timing_on:
            set_active_timer(Timer())

    @app.teardown_request
    def stop_timer(exc=None):
        clear_active_timer()

    @app.before_request
    def normalize_pool_params():
        if "pool" in request.args:
            pool_id = request.args.get("pool")
            coll_id = request.args.get("collection")
            from werkzeug.datastructures import MultiDict

            new_args = MultiDict(request.args)
            if coll_id:
                if not coll_id.startswith("pool:") and not coll_id.startswith(
                    "global:pool:"
                ):
                    new_args["collection"] = f"global:pool:{pool_id}:col:{coll_id}"
            else:
                new_args["collection"] = f"global:pool:{pool_id}"
            request.args = new_args

        if request.is_json:
            try:
                data = request.get_json(silent=True)
                if data and "pool" in data:
                    pool_id = data.get("pool")
                    coll_id = data.get("collection")
                    if coll_id:
                        if not coll_id.startswith("pool:") and not coll_id.startswith(
                            "global:pool:"
                        ):
                            data["collection"] = f"global:pool:{pool_id}:col:{coll_id}"
                    else:
                        data["collection"] = f"global:pool:{pool_id}"
            except Exception:
                pass

    # Local login keeps the user in Flask's signed session cookie. Every worker
    # and restart must sign with one key: env first, else one stored in Kvrocks.
    from .services import access_service

    if access_service.enabled() and access_service.mode() == "local":
        from .services.config_service import config_service
        from .services.redis_client import get_redis

        key = os.getenv("BSIMVIS_SECRET_KEY")
        if not key:
            r = get_redis()
            r.setnx("global:auth:secret", secrets.token_hex(32))
            key = r.get("global:auth:secret")
        app.secret_key = key
        app.config.update(
            SESSION_COOKIE_HTTPONLY=True,
            SESSION_COOKIE_SAMESITE="Lax",
            SESSION_COOKIE_SECURE=bool(config_service.get("auth.secure_cookie", False)),
        )

    # Runs after normalize_pool_params: sets g.user, refuses what the role forbids.
    from .services import log_service
    from .services.access_service import check_request

    log_service.init_app(app)  # before check_request: it needs g.rid
    app.before_request(check_request)

    @app.after_request
    def log_response(response):
        # Prevent proxy and browser caching of all assets/responses to ensure fresh reload
        response.headers["Cache-Control"] = (
            "no-store, no-cache, must-revalidate, post-check=0, pre-check=0, max-age=0"
        )
        response.headers["Pragma"] = "no-cache"
        response.headers["Expires"] = "0"

        timer = get_active_timer()
        if timer is not None:
            t = timer.finalize()  # seconds; Server-Timing wants milliseconds
            db_ms = (t["db_time"] + t["lua_time"]) * 1000
            response.headers["Server-Timing"] = (
                f"total;dur={t['total_time'] * 1000:.1f}, "
                f"db;dur={db_ms:.1f}, "
                f"py;dur={t['python_time'] * 1000:.1f}"
            )

        if hasattr(g, "start_time"):
            elapsed = (time.time() - g.start_time) * 1000
            # Only log API calls to keep the terminal clean from static file spam
            if request.path.startswith("/api"):
                logging.info(
                    f"{request.method} {request.path} "
                    f"| Status: {response.status_code} "
                    f"| Time: {elapsed:.2f}ms"
                )
        return response

    from .swagger import api_bp

    app.register_blueprint(api_bp)

    # Warm the homepage insights once so the first page load after a restart
    # doesn't pay for the cold rebuild. ponytail: single-user key only (auth off).
    def _warm_home():
        from .routes.home import get_home_insights

        with app.test_request_context("/api/index/home/insights"):
            try:
                get_home_insights()
            except Exception as e:
                logging.warning(f"home warm-up failed: {e}")

    from .services import access_service as _acc

    if not _acc.enabled():
        import threading

        threading.Thread(target=_warm_home, daemon=True).start()

    # -------------------------------------------------------------------------
    # RESTful Frontend Routes
    # -------------------------------------------------------------------------

    @app.route("/collection/<collection>/<path:rest>")
    @app.route("/collections/<collection>/<path:rest>")
    @app.route("/collection/<collection>")
    @app.route("/collections/<collection>")
    @app.route("/collections")
    @app.route("/pools/<pool_id>/collections/<collection>/<path:rest>")
    @app.route("/pools/<pool_id>/collections/<collection>")
    @app.route("/pools/<collection>/<path:rest>")
    @app.route("/pools/<collection>")
    @app.route("/pools")
    @app.route("/pool/<pool_id>/collections/<collection>/<path:rest>")
    @app.route("/pool/<pool_id>/collections/<collection>")
    @app.route("/pool/<collection>/<path:rest>")
    @app.route("/pool/<collection>")
    @app.route("/pool")
    @app.route("/jobs")
    @app.route("/upload")
    @app.route("/users")
    def dashboard_ui(collection=None, rest=None, pool_id=None):
        return index()

    # Serve the Bare JS frontend, stamped with the branch so a worktree tab is
    # told apart by its title and icon colour.
    @app.route("/")
    def index():
        branch = git_branch()
        if not branch:
            return send_from_directory(app.static_folder, "index.html")
        with open(os.path.join(app.static_folder, "index.html"), encoding="utf-8") as f:
            page = f.read()
        name = html.escape(branch.removeprefix("worktree-"), quote=True)
        hue = branch_hue(branch)
        page = page.replace(
            "<title>BSimVis Dashboard</title>", f"<title>[{name}] BSimVis</title>", 1
        )
        page = page.replace(
            '<html lang="en">',
            f'<html lang="en" data-branch="{name}" data-branch-hue="{hue}">',
            1,
        )
        page = page.replace('href="/favicon.svg"', f'href="/favicon.svg?h={hue}"', 1)
        return Response(page, mimetype="text/html")

    @app.route("/login")
    def login_page():
        return send_from_directory(app.static_folder, "login.html")

    @app.route("/favicon.svg")
    @app.route("/logo.svg")
    def branch_icon():
        name = request.path.lstrip("/")
        branch = git_branch()
        if not branch:
            return send_from_directory(app.static_folder, name)
        with open(os.path.join(app.static_folder, name), encoding="utf-8") as f:
            svg = tint_svg(f.read(), branch_hue(branch))
        return Response(svg, mimetype="image/svg+xml")

    @app.route("/<path:path>")
    def serve_static(path):
        from werkzeug.exceptions import NotFound

        try:
            return send_from_directory(app.static_folder, path)
        except NotFound:
            # SPA fallback: unknown paths are handled by the frontend router
            return index()

    return app
