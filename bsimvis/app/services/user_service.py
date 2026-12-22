"""Local accounts for `[auth] mode = "local"`: the app checks passwords itself.

`global:user:{name}` hash (`pw` werkzeug hash, `admin`, `disabled`, `pw_ver`,
`created_at`, `created_by`, `last_login`) and the `global:users` SET as the
listing index. A session cookie carries the user and its `pw_ver`: a password
reset or a disable bumps it, so older cookies stop working.

API keys (scripts, CLI): `global:auth:tokens` hash, sha256(token) -> JSON
`{id, user, name, created_at, last_used}`. The token itself is never stored.
A key has its user's rights. A password change keeps it; disabling the user
refuses it, deleting the user removes it.
"""

import hashlib
import json
import re
import secrets
import time

from werkzeug.security import check_password_hash, generate_password_hash

from bsimvis.app.services.redis_client import get_redis

NAME = re.compile(r"^[a-z0-9][a-z0-9._-]{0,31}$")
RESERVED = {"local", "anonymous"}
MIN_PASSWORD = 8
_KEY = "global:user:{name}"
_INDEX = "global:users"
TOKEN_PREFIX = "bsv_"
_TOKENS = "global:auth:tokens"


def norm(name):
    return (name or "").strip().lower()


def check_name(name):
    name = norm(name)
    if not NAME.match(name) or name in RESERVED:
        raise ValueError(f"bad user name: {name!r} (a-z 0-9 . _ -, up to 32)")
    return name


def get(name, r=None):
    """The user's hash, or `None`."""
    r = r or get_redis()
    return r.hgetall(_KEY.format(name=norm(name))) or None


def is_admin_flag(name, r=None):
    r = r or get_redis()
    return r.hget(_KEY.format(name=norm(name)), "admin") == "1"


def create(name, password=None, admin=False, by=None, r=None):
    """Make an account; returns its password (generated when not given)."""
    r = r or get_redis()
    name = check_name(name)
    password = password or secrets.token_urlsafe(9)
    if len(password) < MIN_PASSWORD:
        raise ValueError(f"password must be at least {MIN_PASSWORD} characters")
    fields = {
        "pw": generate_password_hash(password),
        "admin": "1" if admin else "0",
        "disabled": "0",
        "pw_ver": "1",
        "created_at": str(int(time.time())),
        "created_by": by or "",
        "last_login": "",
    }
    # hsetnx on `pw` is the existence latch, so two creates of one name never both win.
    if not r.hsetnx(_KEY.format(name=name), "pw", fields.pop("pw")):
        raise ValueError(f"user {name} already exists")
    r.hset(_KEY.format(name=name), mapping=fields)
    r.sadd(_INDEX, name)
    return password


def split_names(names):
    """A list, or free text with one name per line / comma / space."""
    if isinstance(names, str):
        names = re.split(r"[\s,;]+", names)
    out = []
    for n in names or []:
        n = norm(n)
        if n and n not in out:
            out.append(n)
    return out


def bulk_create(names, by=None, admin=False, r=None):
    """`[{name, password} | {name, error}]`, one per distinct name."""
    r = r or get_redis()
    out = []
    for n in split_names(names):
        try:
            out.append({"name": n, "password": create(n, admin=admin, by=by, r=r)})
        except ValueError as e:
            out.append({"name": n, "error": str(e)})
    return out


def verify(name, password, r=None):
    """The user's hash when the password matches and the account is enabled."""
    u = get(name, r)
    if not u or u.get("disabled") == "1" or not u.get("pw"):
        return None
    return u if check_password_hash(u["pw"], password or "") else None


def _bump(name, r, **fields):
    k = _KEY.format(name=name)
    if not r.exists(k):
        raise KeyError(name)
    if fields:
        r.hset(k, mapping=fields)
    r.hincrby(k, "pw_ver", 1)


def set_password(name, password=None, r=None):
    """Sets (or generates) a password and kills the user's sessions; returns it."""
    r = r or get_redis()
    name = norm(name)
    password = password or secrets.token_urlsafe(9)
    if len(password) < MIN_PASSWORD:
        raise ValueError(f"password must be at least {MIN_PASSWORD} characters")
    _bump(name, r, pw=generate_password_hash(password))
    return password


def set_disabled(name, disabled, r=None):
    r = r or get_redis()
    _bump(norm(name), r, disabled="1" if disabled else "0")


def set_admin(name, admin, r=None):
    r = r or get_redis()
    k = _KEY.format(name=norm(name))
    if not r.exists(k):
        raise KeyError(name)
    r.hset(k, "admin", "1" if admin else "0")


def touch_login(name, r=None):
    r = r or get_redis()
    r.hset(_KEY.format(name=norm(name)), "last_login", str(int(time.time())))


def list_users(r=None):
    r = r or get_redis()
    out = []
    for n in sorted(r.smembers(_INDEX)):
        u = r.hgetall(_KEY.format(name=n))
        if not u:
            continue
        out.append(
            {
                "name": n,
                "admin": u.get("admin") == "1",
                "disabled": u.get("disabled") == "1",
                "created_at": int(u.get("created_at") or 0) or None,
                "created_by": u.get("created_by") or None,
                "last_login": int(u.get("last_login") or 0) or None,
            }
        )
    return out


def delete(name, r=None):
    """Removes the account. Its acl entries stay: a re-created name gets them back."""
    r = r or get_redis()
    name = norm(name)
    r.delete(_KEY.format(name=name))
    r.srem(_INDEX, name)
    # A re-created name must not get the old keys back.
    for t in list_tokens(name, r):
        revoke_token(t["id"], r=r)


def _digest(token):
    # High-entropy random secret: a plain hash is enough, and cheap per request.
    return hashlib.sha256(token.encode()).hexdigest()


def create_token(user, label, r=None):
    """`(token, record)`. The token is answered here only."""
    r = r or get_redis()
    user = norm(user)
    if not get(user, r):
        raise ValueError(f"no such user: {user}")
    label = (label or "").strip()[:64]
    if not label:
        raise ValueError("a key needs a name")
    token = TOKEN_PREFIX + secrets.token_urlsafe(32)
    rec = {
        "id": secrets.token_hex(6),
        "user": user,
        "name": label,
        "created_at": int(time.time()),
        "last_used": None,
    }
    r.hset(_TOKENS, _digest(token), json.dumps(rec))
    return token, rec


def list_tokens(user=None, r=None):
    """Key records (no secrets) of one user, or of everyone when `user` is None."""
    r = r or get_redis()
    out = [json.loads(v) for v in r.hgetall(_TOKENS).values()]
    out = [t for t in out if user is None or t["user"] == norm(user)]
    return sorted(out, key=lambda t: (t["user"], t["created_at"], t["id"]))


def revoke_token(token_id, user=None, r=None):
    """Removes one key (only `user`'s when given); returns its record or None."""
    r = r or get_redis()
    for digest, v in r.hgetall(_TOKENS).items():
        rec = json.loads(v)
        if rec["id"] == token_id and (user is None or rec["user"] == norm(user)):
            r.hdel(_TOKENS, digest)
            return rec
    return None


def verify_token(token, r=None):
    """The key's record when it exists and its account is enabled."""
    r = r or get_redis()
    digest = _digest(token or "")
    raw = r.hget(_TOKENS, digest)
    if not raw:
        return None
    rec = json.loads(raw)
    u = get(rec["user"], r)
    if not u or u.get("disabled") == "1":
        return None
    now = int(time.time())
    if now - (rec["last_used"] or 0) >= 60:  # not a write per polled request
        rec["last_used"] = now
        r.hset(_TOKENS, digest, json.dumps(rec))
    return rec


def demo():
    """Self-check over an in-memory redis stand-in."""

    class R:
        def __init__(self):
            self.h, self.s = {}, {}

        def hgetall(self, k):
            return dict(self.h.get(k, {}))

        def hget(self, k, f):
            return self.h.get(k, {}).get(f)

        def hset(self, k, f=None, v=None, mapping=None):
            self.h.setdefault(k, {}).update(mapping or {f: v})

        def hsetnx(self, k, f, v):
            if f in self.h.get(k, {}):
                return 0
            self.h.setdefault(k, {})[f] = v
            return 1

        def hincrby(self, k, f, n):
            self.h[k][f] = str(int(self.h[k].get(f, 0)) + n)

        def exists(self, k):
            return int(k in self.h)

        def hdel(self, k, f):
            self.h.get(k, {}).pop(f, None)

        def delete(self, k):
            self.h.pop(k, None)

        def sadd(self, k, v):
            self.s.setdefault(k, set()).add(v)

        def srem(self, k, v):
            self.s.get(k, set()).discard(v)

        def smembers(self, k):
            return set(self.s.get(k, set()))

    r = R()
    pw = create("Alice", by="root", r=r)
    assert len(pw) == 12 and verify("alice", pw, r) and not verify("alice", "x", r)
    assert get("alice", r)["created_by"] == "root"
    for bad in ("*", "local", "a b", "", "-x", "x" * 33):
        try:
            create(bad, r=r)
            raise AssertionError(bad)
        except ValueError:
            pass
    try:
        create("alice", r=r)
        raise AssertionError("duplicate")
    except ValueError:
        pass
    res = bulk_create("bob\ncarol, bob alice\n\n", by="root", r=r)
    assert [x["name"] for x in res] == ["bob", "carol", "alice"], res
    assert "error" in res[2] and verify("carol", res[1]["password"], r)
    assert [u["name"] for u in list_users(r)] == ["alice", "bob", "carol"]

    ver = get("alice", r)["pw_ver"]
    new = set_password("alice", r=r)
    assert verify("alice", new, r) and not verify("alice", pw, r)
    assert get("alice", r)["pw_ver"] != ver
    set_disabled("alice", True, r=r)
    assert not verify("alice", new, r)
    set_admin("bob", True, r=r)
    assert is_admin_flag("bob", r) and not is_admin_flag("carol", r)
    key, rec = create_token("Bob", "laptop", r=r)
    assert key.startswith("bsv_") and key not in str(r.h)
    assert verify_token(key, r)["user"] == "bob" and not verify_token(key + "x", r)
    assert verify_token(key, r)["last_used"]
    set_password("bob", r=r)
    assert verify_token(key, r)  # a password reset keeps keys
    set_disabled("bob", True, r=r)
    assert not verify_token(key, r)
    set_disabled("bob", False, r=r)
    assert not revoke_token(rec["id"], user="alice", r=r) and verify_token(key, r)
    assert revoke_token(rec["id"], user="bob", r=r) and not verify_token(key, r)
    ckey, _ = create_token("carol", "ci", r=r)
    delete("carol", r=r)
    create("carol", r=r)
    assert not verify_token(ckey, r) and not list_tokens("carol", r)
    delete("carol", r=r)
    assert get("carol", r) is None and "carol" not in r.smembers(_INDEX)
    print("user_service: ok")


if __name__ == "__main__":
    demo()
