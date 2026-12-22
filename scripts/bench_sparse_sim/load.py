"""Every {fid}:vec:tf of a collection -> one npz (rows, hashes, tf)."""

import sys, time
import numpy as np, redis

host, port, coll, out = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
r = redis.Redis(host=host, port=port, socket_timeout=60)
t = time.time()
fids = []
for m, _ in r.zscan_iter(f"{coll}:idx:func:bsim_features_count", count=5000):
    fids.append(m)
fids.sort()
ptr, hs, tfs = [0], [], []
for i in range(0, len(fids), 1000):
    p = r.pipeline(transaction=False)
    for f in fids[i : i + 1000]:
        p.zrange(f + b":vec:tf", 0, -1, withscores=True)
    for v in p.execute():
        hs.append(np.fromiter((int(h, 16) for h, _ in v), np.uint32, len(v)))
        tfs.append(np.fromiter((x for _, x in v), np.float64, len(v)))
        ptr.append(ptr[-1] + len(v))
np.savez(
    out,
    fids=np.array(fids),
    ptr=np.array(ptr),
    h=np.concatenate(hs),
    tf=np.concatenate(tfs),
)
print(f"{len(fids)} functions, {ptr[-1]} features, {time.time()-t:.1f}s")
