import pickle, json, sys

a, b = (pickle.load(open(p, "rb")) for p in sys.argv[1:3])
assert a.keys() == b.keys()
same = 0
mx = {
    k: 0 for k in ("score", "score_code", "score_library", "coverage_a", "coverage_b")
}
rows = ch = 0
sim = 0
worst = []
for k in a:
    x, y = json.loads(a[k]), json.loads(b[k])
    x.pop("computed_at")
    y.pop("computed_at")
    mx_ = 0
    for f in mx:
        d = abs((x[f] or 0) - (y[f] or 0))
        mx[f] = max(mx[f], d)
        mx_ = max(mx_, d)
    m = lambda d: {
        (i["func_a"], i["func_b"]): i["similarity"] for i in d["diff"]["matched"]
    }
    p, q = m(x), m(y)
    rows += len(p)
    ch += len(p.keys() - q.keys())
    sim += sum(q.values()) - sum(p.values())
    worst.append((mx_, len(p), len(q), k[-66:]))
    same += (
        p.keys() == q.keys()
        and mx_ < 1e-9
        and all(json.dumps(x[f])[:0] == json.dumps(y[f])[:0] for f in x)
    )
print(
    len(a),
    "pairs, identical matches+scores:",
    same,
    "| max abs difference",
    {k: float(f"{v:.2g}") for k, v in mx.items()},
    "| matched rows",
    rows,
    "other partner",
    ch,
    "| total similarity change",
    round(sim, 3),
)
print(sorted(worst)[-4:])
