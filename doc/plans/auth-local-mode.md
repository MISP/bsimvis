# Handoff: local login mode with admin bulk-create

Status 2026-11-27: built on branch `worktree-multi-user-acl` (see AGENTS.md
"Users and access"), on top of
(worktree `.claude/worktrees/multi-user-acl`, branched off `dev`), commit
`4db98879` "feat(auth): per-collection TLP and access lists, authored notes,
tags and names". Read the "Users and access" section of `AGENTS.md` first.

## Goal

A workshop instance where people log in on a real page, with no proxy. The
admin pastes a list of names, the app creates the accounts and shows one
generated password per name (to print as handouts). Header mode stays as is.

## What already exists (do not redo)

- `bsimvis/app/services/access_service.py`: roles, TLP, acl in
  `global:collection:{coll}:meta`, `check_request()` (the `before_request` hook,
  wired in `bsimvis/app/__init__.py` after `normalize_pool_params`),
  `current_user()` (reads `g.user`; `None` outside a request = trusted),
  `is_admin()` (reads `[auth] admins`), `demo()` self-check.
- `bsimvis/app/routes/access.py`: `GET /api/auth/me`, `GET/POST /api/collection/access`.
  Swagger wiring: `ns_auth` and `CollectionAccess` in `bsimvis/app/swagger.py`.
- UI: Access card in `static/js/views/collection_detail_view.js` (`_loadAccess`,
  `window.collectionDetailSaveAccess`); note authors in `static/js/notes.js`.
- `[auth]` block at the end of `bsimvis_config.toml.example`.
- `scripts/auth_dev_proxy.py`: dev-only header-injecting proxy.

Everything downstream reads `g.user` only, so local mode = a second way to set it.

## Design (decided)

`[auth] mode = "header" | "local"` (default `"header"`; `enabled` stays the
master switch).

1. **User store** (Kvrocks, `get_redis()`):
   - `global:user:{name}` hash: `pw` (werkzeug `generate_password_hash`, default
     scrypt/pbkdf2, no new dependency), `admin` ("1"/"0"), `disabled`
     ("1"/"0"), `created_at`, `created_by`, `last_login`.
   - `global:users` SET of names (the listing index; never `KEYS`).
   - Names: `^[a-z0-9][a-z0-9._-]{0,31}$`, lowercased. Reject `*`, `local`.
   - Admin = config `[auth] admins` OR hash `admin=1` (extend `is_admin`; it is
     called per request, so cache nothing fancy: one HGET is fine).
   - New file `bsimvis/app/services/user_service.py`: `create(name, password=None,
     admin=False, by=None) -> password`, `bulk_create(names, by) ->
     [{name, password} | {name, error}]`, `verify(name, pw) -> bool`,
     `set_password`, `set_disabled`, `set_admin`, `list_users()`, `delete`.
     Generated passwords: `secrets.token_urlsafe(9)` (12 chars). Its own
     `demo()` self-check with an in-memory fake like `access_service.demo()`.
2. **Session**: Flask signed cookie. `app.secret_key` from env
   `BSIMVIS_SECRET_KEY`; if missing in local mode, generate once and store in
   Kvrocks `global:auth:secret` (so restarts and every worker share it). Set
   `SESSION_COOKIE_HTTPONLY=True`, `SESSION_COOKIE_SAMESITE="Lax"`,
   `SESSION_COOKIE_SECURE` from `[auth] secure_cookie` (true behind HTTPS).
   Session holds `user` + `pw_ver` (bump `pw_ver` in the hash on password reset /
   disable so old cookies die: compare on each request).
3. **Hook** (`check_request`): in local mode read `session["user"]`, check the
   user exists, not disabled, `pw_ver` matches; else 401 for `/api/*` (except
   `/api/auth/login`), and for page routes redirect to `/login`. Static assets
   (`/static/*`, `/login`, `/favicon*`) must stay reachable unauthenticated.
   Header mode unchanged.
4. **CSRF**: cookie auth makes the app forgeable. In local mode, for non-GET
   `/api/*`, require `Origin` (or `Referer`) host == `request.host`; else 403.
   SameSite=Lax already covers most of it; the Origin check is the belt.
5. **Login rate limit**: queue Redis (`get_queue_redis()`), key
   `auth:fail:{ip}` INCR + EXPIRE 900; refuse after 10 (429). Also per-name
   `auth:fail:u:{name}`. Add both to the Redis key table in `AGENTS.md`.
6. **Endpoints** (`routes/access.py` + `ns_auth` in swagger):
   - `POST /api/auth/login` `{user, password}` -> sets session, `{user, admin}`.
   - `POST /api/auth/logout`.
   - `POST /api/auth/password` `{old, new}` (self-service change).
   - Admin only (check `is_admin(current_user())` in the route; also add
     `/api/auth/` handling: login/logout/password are USER_GLOBAL already via the
     `"/api/auth/"` prefix, so admin routes must check themselves):
     `GET /api/auth/users`, `POST /api/auth/users/bulk` `{names: [..] | text,
     admin: false, collection?: str, role?: "annotate"}` -> created list with
     passwords (shown once, never stored in clear), `POST /api/auth/users/{name}`
     `{disabled?, admin?, reset_password?}`, `DELETE /api/auth/users/{name}`.
   - Bulk option `collection` + `role`: also writes each new user into that
     collection's acl (via `access_service.set_access`) and, with
     `personal=true`, pre-claims `ws-{name}` as owner (`access_service.claim`).
     This is the one-click workshop setup.
   - `get_me` adds `mode`.
7. **UI**:
   - `static/login.html` (standalone page, same CSS vars as `index.html`, no
     SPA): user + password form, POST `/api/auth/login`, then `location =
     next || "/"`. Route `/login` in `bsimvis/app/__init__.py` next to
     `index()` (~line 208).
   - Header: signed-in name + Logout + "Change password" in the top bar of
     `index.html` (fetch `/api/auth/me` once; hide when `auth` false).
   - Global fetch 401 handler -> redirect to `/login?next=...` (find the shared
     fetch wrapper first; if views call `fetch` directly, patch `window.fetch`
     once in a small `static/js/auth.js` loaded by `index.html`).
   - Admin page: new view `static/js/views/users_view.js`, route `/users`
     (register like the other views; look at how `scan_view.js` / `yara_view.js`
     are wired in `index.html` and the router, and add the Flask route in
     `__init__.py`'s RESTful frontend list ~line 185). Content: users table
     (name, admin, disabled, last login, actions: reset password, disable,
     delete), and a "Bulk create" box: textarea of names, admin checkbox,
     optional collection + role select, "personal collection" checkbox. Result:
     table of name/password with **Copy all** and **Print** (print stylesheet:
     one card per user with URL, name, password). Passwords never re-fetchable.
   - Every value from users goes through `escapeHtml` / `escapeAttr`
     (`node scripts/test_xss_escaping.js` must pass).
8. **CLI** (`bsimvis/cli/main.py`, subparsers at ~line 51): `bsimvis user add
   NAME [--admin] [--password P]`, `bsimvis user bulk FILE [--collection C
   --role R --personal]` (prints name/password), `bsimvis user reset NAME`,
   `bsimvis user list`. Needed to make the first admin; config `admins` also works.
9. **MCP / scripts**: unchanged (no request = trusted). API tokens are out of
   scope; note it as a follow-up.

## Tests

- `uv run python -I bsimvis/app/services/user_service.py` (demo) and
  `uv run python -I bsimvis/app/services/access_service.py`.
- In-process end-to-end check with Flask `test_client` (pattern: the previous
  session's `e2e_acl.py`, not committed): login ok / wrong password 401 /
  rate limit 429 after 10 / cookie lets `/api/auth/me` through / logout kills it
  / disabled user's old cookie 401 / password reset kills old cookie / non-GET
  with foreign `Origin` 403 / bulk create returns passwords and they log in /
  bulk with collection+role writes the acl / non-admin bulk 403.
- If an API check belongs in the suite, extend `scripts/test_api_endpoints.py`
  (no new standalone test files). The suite runs with auth OFF, so it only
  proves no regression.
- `./scripts/wt-test.sh --only <step>` for touched areas (notes, tags, scan,
  collection, job, pool, search). Require `Failed : 0`, not only `RESULT: PASS`.
- `node --check` every touched JS file + `node scripts/test_xss_escaping.js`.
- `uv run black` on touched Python files only.

## Gotchas from the last session

- **The worktree has an untracked `bsimvis_config.toml` with `enabled = true`**
  (demo config, gitignored). `wt-test.sh` launches its stack from the same
  worktree and reads it: every API call then 401s. Move it aside
  (`mv bsimvis_config.toml bsimvis_config.toml.demo`) before `wt-test.sh`, put
  it back after.
- `./scripts/wt-test.sh --help` is not help: it launches a full run. If piped to
  `head`, it dies and orphans the `-wttest` stack (redis on 7360 stays up; the
  next run aborts "Port 7360 already in use"). Kill only that PID.
- `--only` takes one substring of a step name; `--only jobs` matches nothing
  (FAIL with a step list), `--only job` works.
- The test summary has ANSI colours: strip with `sed 's/\x1b\[[0-9;]*m//g'`
  before grepping `Failed :`.
- The sandbox refuses "complex" compound shell commands in the worktree (loops
  with `;`/`&&` plus heredocs). Write Python patch scripts to
  `$CLAUDE_JOB_DIR/tmp` and run them, or use plain separate commands.
- `git -C <main repo>` is refused from the worktree session.
- Never push, never open a PR (user rule). Commit locally, report branch + sha.

## Live demo state (may be gone)

Session `bsimvis-multi-user-acl` (tmux): app :5120 (auth on, header mode),
dev proxy :5121 (`auth-proxy` window), redis 6920, kvrocks 7420. Collections
`workshop-shared` (green, `*`=annotate) and `secret-red` (red, bob=read).
Tear down with `./scripts/wt-teardown.sh` (kills the proxy window too). To
restart the app after a config change: `tmux respawn-window -k -t
bsimvis-multi-user-acl:app`.

## Out of scope / follow-ups

API tokens per user; LLM chat sessions bound to their user; "only my notes"
filter; personal function names shown outside the function view; job cancel for
annotate users on their own LLM jobs; OIDC.
