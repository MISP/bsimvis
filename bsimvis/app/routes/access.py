from flask import request

from bsimvis.app.services import access_service as acc


def get_me():
    """The caller and whether auth is on (the UI hides owner-only controls)."""
    user = acc.current_user()
    return {
        "user": user,
        "auth": acc.enabled(),
        "admin": acc.is_admin(user),
        "default_role": acc.config_service.get("auth.default_role", "read"),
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
