"""Tables from compat/run-h2h.sh's results: the best of the rounds for each test and server."""
import json
import sys

rows = [json.loads(line) for line in open(sys.argv[1]) if line.startswith("{")]
best = {}
order = []
for r in rows:
    key = (r["test"], r.get("conc"))
    if key not in order:
        order.append(key)
    k = (key, r["target"])
    better = (lambda a, b: a > b) if r["unit"] in ("req/s", "docs/s") else (lambda a, b: a < b)
    if r["unit"] == "bytes":
        best[k] = r
    elif k not in best or better(r["value"], best[k]["value"]):
        best[k] = r


def fmt(r):
    if r is None:
        return "–"
    if r["unit"] == "bytes":
        if not r.get("file"):
            return "?"
        return f'{r["file"] / 2**20:.1f} MiB (live {r["active"] / 2**20:.1f})'
    v = r["value"]
    s = f"{v:,.0f}" if v >= 100 else f"{v:.1f}" if v >= 10 else f"{v:.2f}"
    if r["unit"] == "req/s" and "p50_ms" in r:
        s += f' (p50 {r["p50_ms"]:.2f} ms)'
    return s + ("" if r["unit"] == "req/s" else " " + r["unit"])


compactions = [r for r in rows if r["unit"] == "compact"]
rows = [r for r in rows if r["unit"] != "compact"]
order = [k for k in order if not k[0].startswith("compact ")]

print("| test | conc | CouchDB | LoungeDB | LoungeDB vs CouchDB |")
print("|---|---|---|---|---|")
for key in order:
    c, l = best.get((key, "couchdb")), best.get((key, "loungedb"))
    ratio = ""
    if c and l:
        if c["unit"] == "bytes":
            if c.get("file") and l.get("file"):
                ratio = f'{l["file"] / c["file"]:.2f}× the size'
        elif c["unit"] in ("req/s", "docs/s"):
            ratio = f'{l["value"] / c["value"]:.2f}×'
        else:
            ratio = f'{c["value"] / l["value"]:.2f}×'
    print(f"| {key[0]} | {key[1] or ''} | {fmt(c)} | {fmt(l)} | {ratio} |")

if compactions:
    mib = lambda v: f"{v / 2**20:.1f}" if isinstance(v, (int, float)) else "?"
    print()
    print("| compaction | server | file before | file after | live after | file after / live | seconds |")
    print("|---|---|---|---|---|---|---|")
    for r in compactions:
        b, a = r["before"], r["after"]
        ratio = f'{a["file"] / a["active"]:.2f}' if a.get("active") else ""
        print(f'| {r["test"][len("compact "):]} | {r["target"]} | {mib(b["file"])} MiB | {mib(a["file"])} MiB '
              f'| {mib(a["active"])} MiB | {ratio} | {r["value"] / 1e3:.2f} |')
