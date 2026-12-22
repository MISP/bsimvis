from flask import request

from bsimvis.app.services import access_service as acc
from bsimvis.app.services.log_service import audit


def get_me():
    """The caller and whether auth is on (the UI hides owner-only controls)."""
    user = acc.current_user()
    return {
        "user": user,
        "auth": acc.enabled(),
        "admin": acc.is_admin(user),
        "mode": acc.mode(),
        "default_role": acc.config_service.get("auth.default_role", "read"),
        "anonymous": user == acc.ANON,
        "anonymous_on": acc.anon_on(),
        "anonymous_role": acc.config_service.get("auth.anonymous_role", "none"),
    }


def get_collection_access():
    coll = request.args.get("collection")
    if not coll:
        return {"error": "Missing collection"}, 400
    user = acc.current_user()
    out = {"collection": coll, "role": acc.role(user, coll)}
    colls, pool = acc.split_scope(coll)
    if pool is None:
        out.update(acc.get_access(coll))
        if acc.rank(out["role"]) < acc.rank("owner"):
            out.pop("acl")  # who else has access is the owner's business
    return out


def set_collection_access():
    data = request.json or {}
    coll = data.get("collection")
    if not coll or coll.startswith(("pool:", "global:pool:")):
        return {"error": "A collection (not a pool) is required"}, 400
    if not acc.can(acc.current_user(), coll, "owner"):
        return {"error": "owner access needed"}, 403
    acl = data.get("acl")
    if acl is not None and not isinstance(acl, dict):
        return {"error": "acl must be an object {user: role}"}, 400
    try:
        return {"collection": coll, **acc.set_access(coll, data.get("tlp"), acl)}
    except ValueError as e:
        return {"error": str(e)}, 400


# --- Local login (`[auth] mode = "local"`) ----------------------------------


def _local_on():
    return acc.enabled() and acc.mode() == "local"


def login():
    from flask import session
    from bsimvis.app.services import user_service as us
    from bsimvis.app.services.redis_client import get_queue_redis

    if not _local_on():
        return {"error": "local login is off ([auth] mode)"}, 400
    data = request.json or {}
    name = us.norm(data.get("user"))
    q = get_queue_redis()
    keys = [f"auth:fail:{request.remote_addr}", f"auth:fail:u:{name}"]
    limit = int(acc.config_service.get("auth.login_max_fails", 10))
    if any(int(q.get(k) or 0) >= limit for k in keys):
        audit("lockout", None, "429", user=name)
        return {"error": "too many failed logins, retry in 15 minutes"}, 429
    u = us.verify(name, data.get("password"))
    if not u:
        for k in keys:
            q.incr(k)
            q.expire(k, 900)
        audit("login", None, "fail", user=name)
        return {"error": "wrong user name or password"}, 401
    session.clear()
    session["user"], session["pw_ver"] = name, u.get("pw_ver")
    us.touch_login(name)
    audit("login", None, "ok", user=name)
    return {"user": name, "admin": acc.is_admin(name)}


def logout():
    from flask import session

    audit("logout")
    session.clear()
    return {"status": "signed out"}


def change_password():
    from flask import session
    from bsimvis.app.services import user_service as us

    if not _local_on():
        return {"error": "local login is off ([auth] mode)"}, 400
    data = request.json or {}
    user = acc.current_user()
    if not us.verify(user, data.get("old")):
        audit("password_change", user, "fail")
        return {"error": "current password is wrong"}, 403
    try:
        us.set_password(user, data.get("new") or "")
    except ValueError as e:
        return {"error": str(e)}, 400
    audit("password_change", user)
    session["pw_ver"] = us.get(user).get("pw_ver")  # this session survives, others die
    return {"status": "password changed"}


def _admin_only():
    if not acc.is_admin(acc.current_user()):
        return {"error": "admin only"}, 403
    return None


def list_users():
    from bsimvis.app.services import user_service as us

    return _admin_only() or {"users": us.list_users(), "mode": acc.mode()}


def bulk_create_users():
    """Accounts + one-time passwords; optionally into a collection's acl and a ws-{name}."""
    from bsimvis.app.services import user_service as us

    denied = _admin_only()
    if denied:
        return denied
    data = request.json or {}
    coll = (data.get("collection") or "").strip()
    role = data.get("role") or "annotate"
    if coll and (coll.startswith(("pool:", "global:pool:")) or role not in acc.ROLES):
        return {"error": "collection must be a collection and role a known role"}, 400
    out = us.bulk_create(
        data.get("names") or [], by=acc.current_user(), admin=bool(data.get("admin"))
    )
    made = [x["name"] for x in out if "password" in x]
    audit(
        "user_create",
        ",".join(made),
        n=len(made),
        admin=bool(data.get("admin")),
        collection=coll or None,
        role=role if coll else None,
    )
    if coll and made:
        acl = acc.get_access(coll)["acl"]
        acl.update({n: role for n in made})
        acc.set_access(coll, acl=acl)
    if data.get("personal"):
        for n in made:
            acc.claim(f"ws-{n}", n)
    return {"users": out, "collection": coll or None, "role": role if coll else None}


def update_user(name):
    from bsimvis.app.services import user_service as us

    denied = _admin_only()
    if denied:
        return denied
    data = request.json or {}
    name = us.norm(name)
    if not us.get(name):
        return {"error": "no such user"}, 404
    if name == acc.current_user() and (
        data.get("disabled") or data.get("admin") is False
    ):
        return {"error": "you cannot disable or demote yourself"}, 400
    out = {"name": name}
    if "disabled" in data:
        us.set_disabled(name, bool(data["disabled"]))
    if "admin" in data:
        us.set_admin(name, bool(data["admin"]))
    if data.get("reset_password"):
        out["password"] = us.set_password(name)
    audit(
        "user_update",
        name,
        **{k: data[k] for k in ("disabled", "admin", "reset_password") if k in data},
    )
    return out


def delete_user(name):
    from bsimvis.app.services import user_service as us

    denied = _admin_only()
    if denied:
        return denied
    name = us.norm(name)
    if name == acc.current_user():
        return {"error": "you cannot delete yourself"}, 400
    us.delete(name)
    audit("user_delete", name)
    return {"deleted": name}


# --- API keys (local mode) ---------------------------------------------------


def _key_caller():
    """`(user, refusal)`: a signed-in local account."""
    user = acc.current_user()
    if not _local_on():
        return None, ({"error": "API keys need [auth] mode = local"}, 400)
    if not user or user == acc.ANON:
        return None, ({"error": "not signed in"}, 401)
    return user, None


def list_tokens():
    """Own keys; `?all=1` is every user's, for admins."""
    from bsimvis.app.services import user_service as us

    user, refused = _key_caller()
    if refused:
        return refused
    if request.args.get("all"):
        return _admin_only() or {"tokens": us.list_tokens()}
    return {"tokens": us.list_tokens(user)}


def create_token():
    from flask import g
    from bsimvis.app.services import user_service as us

    user, refused = _key_caller()
    if refused:
        return refused
    # Else a leaked key mints others that outlive its revocation.
    if g.get("token_id"):
        return {"error": "sign in to create a key, a key cannot"}, 403
    try:
        token, rec = us.create_token(user, (request.json or {}).get("name"))
    except ValueError as e:
        return {"error": str(e)}, 400
    audit("token_create", rec["id"], name=rec["name"])
    return {**rec, "token": token}


def revoke_token(token_id):
    """Own key, or any key for an admin."""
    from bsimvis.app.services import user_service as us

    user, refused = _key_caller()
    if refused:
        return refused
    rec = us.revoke_token(token_id, user=None if acc.is_admin(user) else user)
    if not rec:
        return {"error": "no such key"}, 404
    audit("token_revoke", token_id, owner=rec["user"])
    return {"revoked": token_id}
