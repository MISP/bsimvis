"""Per-collection Kvrocks footprint by key family (read-only).

    uv run python -I scripts/storage_profile.py COLLECTION [--sample 0.02]

Prefix SCAN only (no KEYS). Sizes are logical bytes estimated from a random
sample (cardinality x ~30-40 B for sets/zsets, value length for strings/hashes),
before RocksDB compression. Key names are normalised (md5, addr, uuid, numbers,
feature hashes, index values) so nothing identifying is printed.
"""

import argparse
import collections
import os
import random
import re

import redis

_SUBS = [
    (re.compile(rb"[0-9a-f]{32}"), b"{md5}"),
    (re.compile(rb":0x[0-9a-fA-F]+|:[0-9a-f]{6,16}(?=:|$)"), b":{addr}"),
    (re.compile(rb"[0-9a-f]{8}-[0-9a-f-]{27}"), b"{uuid}"),
    (re.compile(rb":-?\d+(?=:|$)"), b":{n}"),
]


def family(key: bytes, coll: bytes) -> bytes:
    k = key[len(coll) + 1 :]
    for pat, sub in _SUBS:
        k = pat.sub(sub, k)
    k = re.sub(rb"(idx:\w+:\w+):.*", rb"\1:{v}", k)
    k = re.sub(rb"(feature:)[^:]+", rb"\1{h}", k)
    k = re.sub(rb"(funcid:).*", rb"\1{h}", k)
    return k[:90]


def size_of(r, key):
    t = r.type(key)
    if t == b"zset":
        return r.zcard(key) * 30
    if t == b"set":
        return r.scard(key) * 40
    if t == b"hash":
        return sum(len(a) + len(b) for a, b in r.hgetall(key).items())
    if t == b"string":
        return r.strlen(key)
    if t in (b"ReJSON-RL", b"json"):
        return len(r.execute_command("JSON.GET", key) or b"")
    return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("collection")
    ap.add_argument("--port", type=int, default=int(os.getenv("KVROCKS_PORT", 6666)))
    ap.add_argument("--host", default=os.getenv("KVROCKS_HOST", "localhost"))
    ap.add_argument("--sample", type=float, default=0.02)
    a = ap.parse_args()
    r = redis.Redis(host=a.host, port=a.port)
    coll = a.collection.encode()
    cnt, size, seen = collections.Counter(), collections.Counter(), collections.Counter()
    cur = 0
    while True:
        cur, keys = r.scan(cur, match=coll + b":*", count=5000)
        for k in keys:
            f = family(k, coll)
            cnt[f] += 1
            if random.random() < a.sample:
                size[f] += size_of(r, k)
                seen[f] += 1
        if cur == 0:
            break
    est = {f: cnt[f] * size[f] / seen[f] for f in seen}
    tot = sum(est.values()) or 1
    print(f"keys {sum(cnt.values())}  logical ~{tot / 1e6:.0f} MB")
    for f, c in cnt.most_common(40):
        e = est.get(f, 0)
        print(f"{c:>10} {e / 1e6:9.1f} MB {100 * e / tot:5.1f}%  {f.decode(errors='replace')}")


if __name__ == "__main__":
    c = b"x"
    assert family(b"x:func:" + b"a" * 32 + b":0x401000:source", c) == b"func:{md5}:{addr}:source"
    assert family(b"x:idx:func:function_name:main", c) == b"idx:func:function_name:{v}"
    assert family(b"x:feature:9f2c:meta", c) == b"feature:{h}:meta"
    main()
