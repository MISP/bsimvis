"""Who the caller is and what they may do on a collection.

Off unless `[auth] enabled`: every caller is the admin `local` and nothing
changes for a single-user instance. On, `[auth] mode` says who the caller is:
`header` (default) trusts the `[auth] user_header` a fronting proxy
(oauth2-proxy, Caddy basic auth, ...) sets, so the app port must only be
reachable through the proxy; `local` reads a signed session cookie set by
`POST /api/auth/login` against the accounts in `user_service`.

A collection carries `tlp` and `acl` (JSON `{user: role, "*": role}`) in its
`global:collection:{coll}:meta` hash. A user's role is their own acl entry,
else `*`, else `[auth] default_role`. TLP:RED skips the last two: only users
named in the acl see it. A pool gives the lowest role over its members.

`[auth] anonymous = true` lets a caller with no session / header in as the
read-only `anonymous` user. Its role is the acl's `anonymous` entry, else
`[auth] anonymous_role` on a clear / green collection (none elsewhere); never `*`
or `default_role`, never above read, never an LLM / YARA / scan route.

Roles, lowest first: none < read < annotate (notes, tags, renames, LLM) <
write (uploads, builds, clears) < owner (edits the acl). Admins own everything.
"""

import json
import re
from urllib.parse import urlparse

from flask import g, redirect, request, session

from bsimvis.app.services.config_service import config_service
from bsimvis.app.services.log_service import audit
from bsimvis.app.services.redis_client import get_redis

ROLES = ("none", "read", "annotate", "write", "owner")
TLPS = ("clear", "green", "amber", "red")
# A hash may leave the instance (MalwareBazaar / MWDB) only at these levels.
EXT_TLPS = ("clear", "green")
# ... and never at these: no lookup, upload or outbound link, admins included.
BLOCK_TLPS = ("red",)
LOCAL_USER = "local"
ANON = "anonymous"  # reserved in user_service; the key in an acl too
ANON_ROLES = ("none", "read")
# No anonymous caller reaches these, whatever the method.
ANON_DENY = (
    "/api/llm/",
    "/api/yara/",
    "/api/scan",
    "/api/file/<md5>/download",
    "/api/notes/rename/suggest",
)

_META = "global:collection:{coll}:meta"


def rank(role):
    return ROLES.index(role) if role in ROLES else 0


def enabled():
    return bool(config_service.get("auth.enabled", False))


def mode():
    return "local" if config_service.get("auth.mode", "header") == "local" else "header"


def anon_on():
    return enabled() and bool(config_service.get("auth.anonymous", False))


def is_admin(user):
    """`None` is in-process code with no caller (worker, MCP, cache refresh thread)."""
    if user == ANON:
        return False
    if (
        user is None
        or not enabled()
        or user in (config_service.get("auth.admins", []) or [])
    ):
        return True
    if not user or mode() != "local":
        return False
    try:
        if g.get("user") == user and "user_admin" in g:
            return g.user_admin  # read once per request by check_request
    except RuntimeError:
        pass
    from bsimvis.app.services import user_service

    return user_service.is_admin_flag(user)


def current_user():
    """The caller `check_request` set, or `None` outside any request (trusted)."""
    try:
        return g.get("user")
    except RuntimeError:
        return None


def _txt(v):
    return v.decode() if isinstance(v, bytes) else v


def get_access(coll, r=None):
    """`{tlp, acl}` of one collection (not a pool)."""
    r = r or get_redis()
    tlp, acl = r.hmget(_META.format(coll=coll), ["tlp", "acl"])
    try:
        acl = json.loads(_txt(acl)) if acl else {}
    except ValueError:
        acl = {}
    tlp = _txt(tlp) or config_service.get("auth.default_tlp", "clear")
    return {"tlp": tlp if tlp in TLPS else "clear", "acl": acl}


def set_access(coll, tlp=None, acl=None, r=None):
    r = r or get_redis()
    fields = {}
    if tlp is not None:
        if tlp not in TLPS:
            raise ValueError(f"tlp must be one of {TLPS}")
        fields["tlp"] = tlp
    if acl is not None:
        bad = [u for u, role in acl.items() if role not in ROLES or not u]
        bad += [u for u in [ANON] if acl.get(u, "none") not in ANON_ROLES]
        if bad:
            raise ValueError(f"bad acl entries: {bad}")
        fields["acl"] = json.dumps(acl, sort_keys=True)
    if fields:
        r.hset(_META.format(coll=coll), mapping=fields)
    return get_access(coll, r)


def claim(coll, user, r=None):
    """Make `user` the owner of a collection that has no acl yet (first upload)."""
    r = r or get_redis()
    if r.hsetnx(_META.format(coll=coll), "acl", json.dumps({user: "owner"})):
        audit("claim", coll)


def _pool_members(pool_id, r):
    return [_txt(c) for c in r.smembers(f"global:pool:{pool_id}:collections_list")]


def split_scope(coll):
    """`(collections, pool_id)` a collection or pool namespace covers."""
    if coll.startswith("pool:"):
        coll = f"global:{coll}"
    if coll.startswith("global:pool:"):
        rest = coll[len("global:pool:") :]
        pool_id, _, member = rest.partition(":col:")
        if member:
            return [member], pool_id
        return None, pool_id
    return [coll], None


def role(user, coll, r=None):
    """The user's role on a collection or pool namespace."""
    if is_admin(user):
        return "owner"
    if user == ANON and not anon_on():
        return "none"
    r = r or get_redis()
    colls, pool_id = split_scope(coll)
    if colls is None:
        colls = _pool_members(pool_id, r)
        if not colls:
            return "none" if user == ANON else "read"
        return min((role(user, c, r) for c in colls), key=rank)
    acc = get_access(colls[0], r)
    acl = acc["acl"]
    if user == ANON:
        got = acl.get(ANON)
        if got is None and acc["tlp"] in EXT_TLPS:
            got = config_service.get("auth.anonymous_role", "none")
        return got if got in ANON_ROLES else "none"
    if user in acl:
        return acl[user]
    if acc["tlp"] == "red":
        return "none"
    if "*" in acl:
        return acl["*"]
    return config_service.get("auth.default_role", "read")


def can(user, coll, need, r=None):
    return rank(role(user, coll, r)) >= rank(need)


def readable(user, colls, r=None):
    """Filter a list of collection names to the ones `user` may read."""
    if is_admin(user):
        return list(colls)
    r = r or get_redis()
    return [c for c in colls if can(user, c, "read", r)]


def readable_jobs(user, jobs, r=None):
    """Jobs whose collection `user` may read; a job with no collection is admin-only."""
    if is_admin(user):
        return jobs
    r = r or get_redis()
    return [
        j for j in jobs if j.get("collection") and can(user, j["collection"], "read", r)
    ]


# --- What a request needs ---------------------------------------------------

# Non-GET endpoints that only read (search bodies, previews, LLM chat).
READ_POSTS = (
    "/api/bin_sim/nway/columns",
    "/api/bin_sim/nway/column_axes",
    "/api/bin_sim/nway/cancel",
    "/api/bin_sim/nway/build",
    "/api/llm/chat",
    "/api/llm/summarize",
    "/api/llm/pair_analysis",
    "/api/notes/rename/suggest",
    "/api/tags/match_provenance",
    "/api/yara/test",
    "/api/yara/lint",
    "/api/yara/validate",
    "/api/yara/hitmap",
    "/api/yara/draft",
    "/api/yara/suggest",
    "/api/yara/seed",
    "/api/yara/scope",
    "/api/yara/sweep",
    "/api/yara/external-checks",
    "/api/nway/function/set",
)
# Analyst output that sits beside the data: notes, tags, names, LLM jobs.
ANNOTATE_POSTS = (
    "/api/notes/",
    "/api/tags/add",
    "/api/tags/bulk_add",
    "/api/tags/remove",
    "/api/tags/bulk_remove",
    "/api/similarity/tag",
    "/api/similarity/untag",
    "/api/bin_cluster/history/carry",
    "/api/bin_sim/nway/lane_names",
    "/api/bin_sim/nway/role",
    "/api/llm/",
    "/api/searches",
    "/api/file/<md5>/ext/import",
)
# Routes that fall back to the `main` collection when none is named.
MAIN_DEFAULT = (
    "/api/file/",
    "/api/function/",
    "/api/bin_cluster/",
    "/api/cluster/",
    "/api/bin_sim/",
    "/api/similarity/",
    "/api/tags",
    "/api/notes/",
    "/api/strings/",
    "/api/feature/",
    "/api/features/",
    "/api/diff",
    "/api/index/status",
    "/api/index/collection/",
)
# Mutations that name no collection but any signed-in user may make.
USER_GLOBAL = (
    "/api/scan",
    "/api/collection/create",
    "/api/llm/",
    "/api/searches",
    "/api/yara/",
    "/api/notes/rename/suggest",
    "/api/auth/",
)

_MD5 = re.compile(r"/api/file/[0-9a-fA-F]{32,64}/")


def _match(path, prefixes):
    """`/api/x/` matches anything under it; `/api/x` matches itself and below."""
    path = _MD5.sub("/api/file/<md5>/", path)
    return any(path == p or path.startswith(p.rstrip("/") + "/") for p in prefixes)


def need_for(method, path):
    """`read`, `annotate` or `write` for a request."""
    if method in ("GET", "HEAD", "OPTIONS") or _match(path, READ_POSTS):
        return "read"
    if _match(path, ANNOTATE_POSTS):
        return "annotate"
    return "write"


# Request keys that hold a collection / pool name, and keys never scanned for ids.
_COLL_KEYS = ("collection", "collections", "coll", "target", "targets")
_POOL_KEYS = ("pool", "pool_id")
_SKIP_KEYS = {"text", "name", "q", "rule", "source", "prompt", "message", "messages"}
_ID = re.compile(
    r"^(.+?):(?:func|function|file|bin_sim|bin_cluster|cluster|sim|string):"
)


def _values(src, key=None, depth=0):
    """(key, str) pairs anywhere in a request mapping / MultiDict / JSON body."""
    if depth > 6:
        return
    if hasattr(src, "lists"):  # MultiDict: every repeated value, not the first
        for k, vs in src.lists():
            if k not in _SKIP_KEYS:
                for v in vs:
                    yield from _values(v, k, depth + 1)
    elif isinstance(src, dict):
        for k, v in src.items():
            if k not in _SKIP_KEYS:
                yield from _values(v, k, depth + 1)
    elif isinstance(src, list):
        for v in src:
            yield from _values(v, key, depth + 1)
    elif isinstance(src, str) and key is not None:
        yield key, src


def request_scopes(args, body, view_args, known, form=None):
    """Collection / pool namespaces a request touches.

    Named ones (`collection`, `pool`, ...) always count; an id prefix
    (`{coll}:func:...`) counts only when it is a known collection or a pool, so
    free text that happens to hold a colon is never read as a scope.
    """
    out = set()
    pools = set()
    for src in (args, body or {}, view_args or {}, form or {}):
        for k, v in _values(src):
            if k in _POOL_KEYS:
                pools.add(v)
            elif k in _COLL_KEYS:
                out.update(c.strip() for c in v.split(",") if c.strip())
            else:
                m = _ID.match(v)
                if m:
                    p = m.group(1)
                    if p.startswith("idx:"):
                        p = p.split(":")[1]
                    if p.startswith("global:pool:") or p in known:
                        out.add(p)
    for p in pools:
        named = {c for c in out if not c.startswith(("pool:", "global:pool:"))}
        out -= named
        out |= {f"global:pool:{p}:col:{c}" for c in named} or {f"global:pool:{p}"}
    return {f"global:{c}" if c.startswith("pool:") else c for c in out if c}


def check(user, method, path, scopes, known, r=None):
    """`None` if allowed, else `(status, message)`."""
    if is_admin(user):
        return None
    need = need_for(method, path)
    if user == ANON and (need != "read" or _match(path, ANON_DENY)):
        return 401, "sign in"
    if not scopes and _match(path, MAIN_DEFAULT):
        scopes = {"main"}
    if not scopes:
        if need == "read" or _match(path, USER_GLOBAL):
            return None
        return 403, "admin only"
    r = r or get_redis()
    for s in scopes:
        colls, pool_id = split_scope(s)
        # A first write to a collection nobody owns makes the caller its owner.
        if (
            need == "write"
            and colls
            and pool_id is None
            and colls[0] not in known
            and config_service.get("auth.create_collections", True)
            and (path.startswith("/api/file/upload") or path.endswith("/commit"))
        ):
            claim(colls[0], user, r)
        got = role(user, s, r)
        if rank(got) < rank(need):
            if got == "none":
                return 404, "not found"
            return 403, f"{need} access needed on {s} (you have {got})"
    return None


# Reachable without a session in local mode.
PUBLIC_API = ("/api/auth/login",)


def session_user():
    """The signed-in local user, or `None` (no cookie, deleted, disabled, old password)."""
    from bsimvis.app.services import user_service

    name = session.get("user")
    if not name:
        return None
    u = user_service.get(name)
    if not u or u.get("disabled") == "1" or u.get("pw_ver") != session.get("pw_ver"):
        return None
    g.user_admin = u.get("admin") == "1" or name in (
        config_service.get("auth.admins", []) or []
    )
    return name


def request_token():
    """The API key in `Authorization`, as Bearer or as a Basic password, else "".

    Only our own prefix counts, so a fronting proxy's Basic auth is left alone.
    """
    from bsimvis.app.services.user_service import TOKEN_PREFIX

    auth = request.authorization
    token = (auth and (auth.token or auth.password)) or ""
    return token if token.startswith(TOKEN_PREFIX) else ""


def same_origin():
    """CSRF belt for cookie auth: refuse a browser request that is not same-origin.

    A browser always sends Sec-Fetch-Site or Origin on a cross-site POST, so a
    request with neither (curl, a script holding a session cookie) is not CSRF.
    """
    site = request.headers.get("Sec-Fetch-Site")
    if site:
        return site in ("same-origin", "none")
    src = request.headers.get("Origin") or request.headers.get("Referer")
    return not src or urlparse(src).netloc == request.host


def _local_user():
    """`(user, refusal)` for local mode; `user` is "" when nobody is signed in."""
    path = request.path
    api = path.startswith("/api")
    if api and request.method not in ("GET", "HEAD", "OPTIONS") and not same_origin():
        audit("denied", None, "403", user="", path=path, why="cross-origin")
        return "", ({"error": "cross-origin request refused"}, 403)
    token = request_token()
    if token:
        # A bad key is an error, never a fall back to the cookie or anonymous.
        from bsimvis.app.services import user_service

        key = user_service.verify_token(token)
        if not key:
            audit("denied", None, "401", user="", path=path, why="bad API key")
            return "", ({"error": "invalid API key"}, 401)
        g.token_id = key["id"]
        return key["user"], None
    user = session_user()
    if user or path in PUBLIC_API:
        return user or "", None
    if anon_on():
        return ANON, None
    if api:
        return "", ({"error": "not signed in"}, 401, {"X-Login": "/login"})
    # A page (no file extension) goes to the login form; assets stay public.
    if path != "/login" and "." not in path.rsplit("/", 1)[-1]:
        return "", redirect("/login?next=" + request.full_path.rstrip("?"))
    return "", None


def check_request():
    """The `before_request` hook: sets `g.user` and refuses what the role forbids."""
    if not enabled():
        g.user = LOCAL_USER
        return None
    if mode() == "local":
        # "" (not None, which is trusted) until a session says who it is.
        user, refused = _local_user()
        g.user = user
        if refused is not None or not user:
            return refused
    else:
        header = config_service.get("auth.user_header", "X-Forwarded-User")
        user = (request.headers.get(header) or "").strip()
        if not user and anon_on():
            user = ANON
        if not user:
            if request.path.startswith("/api"):
                return {"error": "not signed in"}, 401
            return None
        g.user = user
    if not request.path.startswith("/api") or is_admin(user):
        return None
    r = get_redis()
    known = {_txt(c) for c in r.smembers("global:collections")}
    body = request.get_json(silent=True) if request.is_json else None
    if not isinstance(body, dict):
        body = {}
    scopes = request_scopes(request.args, body, request.view_args, known, request.form)
    scan_id = (request.view_args or {}).get("scan_id")
    if scan_id:
        from bsimvis.app.services.redis_client import get_queue_redis

        doc = get_queue_redis().get(f"scan:{scan_id}:doc")
        try:
            owner = json.loads(doc).get("user") if doc else None
        except ValueError:
            owner = None
        if doc and owner != user:
            return {"error": "Scan not found or expired"}, 404
    job_id = (request.view_args or {}).get("job_id")
    if job_id:
        from bsimvis.app.services.redis_client import get_queue_redis

        jc = _txt(get_queue_redis().hget(f"job:{job_id}", "collection"))
        if jc:
            scopes.add(f"global:{jc}" if jc.startswith("pool:") else jc)
    denied = check(user, request.method, request.path, scopes, known, r)
    if denied:
        status, msg = denied
        audit(
            "denied",
            ",".join(sorted(scopes)),
            str(status),
            user=user,
            method=request.method,
            path=request.path,
            why=msg,
        )
        if status == 401 and mode() == "local":  # the UI offers a sign-in dialog
            return {"error": msg}, 401, {"X-Login-Prompt": "1"}
        return {"error": msg}, status
    return None


def demo():
    """Self-check over an in-memory redis stand-in."""

    class R:
        def __init__(self):
            self.h, self.s = {}, {}

        def hmget(self, k, fields):
            return [self.h.get(k, {}).get(f) for f in fields]

        def hset(self, k, mapping):
            self.h.setdefault(k, {}).update(mapping)

        def hsetnx(self, k, f, v):
            self.h.setdefault(k, {}).setdefault(f, v)

        def smembers(self, k):
            return self.s.get(k, set())

    cfg = config_service._config
    cfg["auth"] = {"enabled": True, "admins": ["root"], "default_role": "read"}
    r = R()
    r.s["global:pool:p1:collections_list"] = {"shared", "secret"}
    set_access("shared", tlp="green", acl={"*": "annotate", "bob": "write"}, r=r)
    set_access("secret", tlp="red", acl={"bob": "read"}, r=r)
    assert role("root", "secret", r) == "owner"
    assert role("alice", "shared", r) == "annotate"
    assert role("bob", "shared", r) == "write"
    assert role("alice", "secret", r) == "none"
    assert role("alice", "other", r) == "read"
    assert role("bob", "global:pool:p1", r) == "read"  # min(write, read)
    assert role("alice", "global:pool:p1", r) == "none"
    assert role("alice", "global:pool:p1:col:shared", r) == "annotate"

    known = {"shared", "secret", "other"}
    sc = request_scopes(
        {}, {"func_id": "shared:func:ab:1000", "text": "x:func:y"}, {}, known
    )
    assert sc == {"shared"}, sc
    assert request_scopes({"collection": "pool:p1"}, {}, {}, known) == {
        "global:pool:p1"
    }
    assert request_scopes({"pool": "p1", "collection": "shared"}, {}, {}, known) == {
        "global:pool:p1:col:shared"
    }
    assert request_scopes(
        {}, {"renames": [{"func_ids": ["secret:func:a:1"]}]}, {}, known
    ) == {"secret"}

    assert need_for("GET", "/api/function/search") == "read"
    assert need_for("POST", "/api/notes/add") == "annotate"
    assert need_for("POST", "/api/file/" + "a" * 32 + "/ext/import") == "annotate"
    assert need_for("POST", "/api/file/" + "a" * 32 + "/ext/lookup") == "write"
    assert need_for("POST", "/api/similarity/build") == "write"
    assert need_for("POST", "/api/bin_sim/nway/columns") == "read"

    assert check("alice", "POST", "/api/notes/add", {"shared"}, known, r) is None
    assert (
        check("alice", "POST", "/api/similarity/build", {"shared"}, known, r)[0] == 403
    )
    assert check("alice", "GET", "/api/function/search", {"secret"}, known, r)[0] == 404
    assert check("alice", "POST", "/api/maintenance", set(), known, r)[0] == 403
    assert check("alice", "POST", "/api/scan", set(), known, r) is None
    # First upload into a new collection makes the uploader its owner.
    assert check("alice", "POST", "/api/file/upload", {"ws-alice"}, known, r) is None
    assert role("alice", "ws-alice", r) == "owner"
    assert (
        check("bob", "POST", "/api/file/upload", {"ws-alice"}, known | {"ws-alice"}, r)[
            0
        ]
        == 403
    )
    assert readable("alice", ["shared", "secret", "other"], r) == ["shared", "other"]
    # Anonymous: opt-in, read only, clear / green by default, never via `*`.
    cfg["auth"].update(anonymous=True, anonymous_role="read")
    set_access("pub", tlp="clear", acl={"*": "write"}, r=r)
    set_access("amb", tlp="amber", acl={"*": "write"}, r=r)
    set_access("opn", tlp="amber", acl={ANON: "read"}, r=r)
    assert role(ANON, "pub", r) == "read"
    assert role(ANON, "amb", r) == "none" and role(ANON, "opn", r) == "read"
    assert role(ANON, "global:pool:p1", r) == "none"
    assert readable(ANON, ["pub", "amb", "opn"], r) == ["pub", "opn"]
    assert check(ANON, "GET", "/api/function/search", {"pub"}, known, r) is None
    assert check(ANON, "POST", "/api/notes/add", {"pub"}, known, r)[0] == 401
    assert check(ANON, "POST", "/api/llm/chat", set(), known, r)[0] == 401
    dl = "/api/file/" + "a" * 32 + "/download"
    assert check(ANON, "GET", dl, {"pub"}, known, r)[0] == 401
    assert check(ANON, "GET", "/api/function/search", {"amb"}, known, r)[0] == 404
    try:
        set_access("pub", acl={ANON: "write"}, r=r)
        raise SystemExit("anonymous write accepted")
    except ValueError:
        pass
    cfg["auth"]["anonymous"] = False
    assert role(ANON, "pub", r) == "none"
    print("access_service: ok")


if __name__ == "__main__":
    demo()
