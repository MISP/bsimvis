"""`bsimvis user`: local accounts for `[auth] mode = "local"`, written straight to Kvrocks.

This is how the first admin is made; the `/users` page does the rest.
"""

import sys


def add_parser(subparsers):
    p = subparsers.add_parser("user", help="Local login accounts ([auth] mode=local)")
    a = p.add_subparsers(dest="action", required=True)
    add = a.add_parser("add", help="Create one account")
    add.add_argument("name")
    add.add_argument("--admin", action="store_true")
    add.add_argument("--password", help="Default: generated and printed")
    bulk = a.add_parser("bulk", help="Create accounts from a file of names")
    bulk.add_argument("file", help="One name per line ('-' = stdin)")
    bulk.add_argument("--collection", help="Also give each user --role on it")
    bulk.add_argument("--role", default="annotate")
    bulk.add_argument(
        "--personal", action="store_true", help="Make each user owner of ws-{name}"
    )
    reset = a.add_parser("reset", help="Generate a new password")
    reset.add_argument("name")
    a.add_parser("list", help="List accounts")
    token = a.add_parser("token", help="Create an API key; printed once")
    token.add_argument("name", help="User the key acts as")
    token.add_argument("--label", default="cli", help="What the key is for")
    tokens = a.add_parser("tokens", help="List API keys")
    tokens.add_argument("name", nargs="?")
    revoke = a.add_parser("revoke", help="Revoke an API key")
    revoke.add_argument("id")


def run_user(args):
    from bsimvis.app.services import access_service as acc
    from bsimvis.app.services import user_service as us

    try:
        if args.action == "add":
            pw = us.create(args.name, args.password, admin=args.admin, by="cli")
            print(f"{us.norm(args.name)}\t{pw}")
        elif args.action == "bulk":
            if args.collection and args.role not in acc.ROLES:
                print(f"--role must be one of {acc.ROLES}", file=sys.stderr)
                return 2
            f = sys.stdin if args.file == "-" else open(args.file, encoding="utf-8")
            out = us.bulk_create(f.read(), by="cli")
            made = [x["name"] for x in out if "password" in x]
            if args.collection and made:
                acl = acc.get_access(args.collection)["acl"]
                acl.update({n: args.role for n in made})
                acc.set_access(args.collection, acl=acl)
            for x in out:
                if "password" in x:
                    if args.personal:
                        acc.claim(f"ws-{x['name']}", x["name"])
                    print(f"{x['name']}\t{x['password']}")
                else:
                    print(f"{x['name']}\tERROR: {x['error']}", file=sys.stderr)
        elif args.action == "reset":
            print(f"{us.norm(args.name)}\t{us.set_password(args.name)}")
        elif args.action == "list":
            for u in us.list_users():
                flags = ",".join(k for k in ("admin", "disabled") if u[k]) or "-"
                print(f"{u['name']}\t{flags}\tlast_login={u['last_login'] or 'never'}")
        elif args.action == "token":
            print(us.create_token(args.name, args.label)[0])
        elif args.action == "tokens":
            for t in us.list_tokens(args.name):
                used = t["last_used"] or "never"
                print(f"{t['id']}\t{t['user']}\t{t['name']}\tlast_used={used}")
        elif args.action == "revoke":
            if not us.revoke_token(args.id):
                print(f"error: no key {args.id}", file=sys.stderr)
                return 1
    except (ValueError, KeyError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 0
