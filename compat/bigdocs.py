#!/usr/bin/env python3
"""Large documents on CouchDB and LoungeDB: the OpenNeuro digests loaded into each, then
reads, updates, partial reads, a view and a scan, and small reads beside big ones.

usage: bigdocs.py NAME BASEURL JSONDIR OUT.jsonl
"""
import base64, http.client, json, os, statistics, sys, threading, time, urllib.parse

name, base, jdir, out = sys.argv[1:5]
u = urllib.parse.urlparse(base)
AUTH = "Basic " + base64.b64encode(b"adm:pass").decode()
DB = "openneuro"


def conn():
    return http.client.HTTPConnection(u.hostname, u.port, timeout=600)


def req(c, method, path, body=None, ctype="application/json"):
    h = {"Authorization": AUTH}
    if body is not None:
        h["Content-Type"] = ctype
    c.request(method, path, body=body, headers=h)
    r = c.getresponse()
    data = r.read()
    return r.status, data


def emit(**kv):
    kv["server"] = name
    with open(out, "a") as f:
        f.write(json.dumps(kv) + "\n")
    print(json.dumps(kv), flush=True)


files = sorted(f for f in os.listdir(jdir) if f.endswith(".json"))
sizes = {f[:-5]: os.path.getsize(os.path.join(jdir, f)) for f in files}

c = conn()
req(c, "DELETE", f"/{DB}")
st, _ = req(c, "PUT", f"/{DB}")
assert st in (201, 202), st

# ---- load everything, 4 clients ------------------------------------------------------------
todo = list(files)
lock = threading.Lock()
put_times = []  # (bytes, seconds, status)


def loader():
    c = conn()
    while True:
        with lock:
            if not todo:
                return
            f = todo.pop()
        body = open(os.path.join(jdir, f), "rb").read()
        t = time.time()
        st, data = req(c, "PUT", f"/{DB}/{f[:-5]}", body)
        el = time.time() - t
        with lock:
            put_times.append((len(body), el, st))


t0 = time.time()
ths = [threading.Thread(target=loader) for _ in range(4)]
[t.start() for t in ths]
[t.join() for t in ths]
total = time.time() - t0
ok = [p for p in put_times if p[2] in (201, 202)]
emit(test="load", docs=len(ok), failed=len(put_times) - len(ok),
     failed_statuses=sorted({p[2] for p in put_times if p[2] not in (201, 202)}),
     bytes=sum(p[0] for p in ok), seconds=round(total, 1),
     mb_per_s=round(sum(p[0] for p in ok) / total / 1e6, 1))

# ---- representative documents -----------------------------------------------------------
loaded = {f[:-5] for f in files}
by_size = sorted((s, d) for d, s in sizes.items() if d in loaded)
picks = {}
for label, target in [("10KB", 10e3), ("100KB", 100e3), ("700KB", 700e3), ("3MB", 3e6),
                      ("8MB", 8e6), ("17MB", 17e6), ("35MB", 35e6)]:
    s, d = min(by_size, key=lambda x: abs(x[0] - target))
    picks[label] = (d, s)


def timed(n, fn):
    ts = []
    for _ in range(n):
        t = time.time()
        fn()
        ts.append(time.time() - t)
    return statistics.median(ts) * 1000


c = conn()
for label, (d, s) in picks.items():
    def get():
        st, data = req(c, "GET", f"/{DB}/{d}")
        assert st == 200, st
    get_ms = timed(5, get)

    def one_field():
        if name == "loungedb":
            st, data = req(c, "GET", f"/{DB}/{d}/_jpath/" + urllib.parse.quote("$['dataset_description.json']"))
        else:
            st, data = req(c, "POST", f"/{DB}/_find",
                           json.dumps({"selector": {"_id": d}, "fields": ["dataset_description\\.json"]}).encode())
        assert st == 200, (st, data[:200])
    part_ms = timed(5, one_field)

    def update():
        st, data = req(c, "GET", f"/{DB}/{d}")
        doc = json.loads(data)
        doc["touched"] = time.time()
        st, _ = req(c, "PUT", f"/{DB}/{d}", json.dumps(doc).encode())
        assert st in (201, 202), st
    upd_ms = timed(3, update)
    emit(test="doc", size=label, id=d, bytes=s, get_ms=round(get_ms, 2),
         one_field_ms=round(part_ms, 2), get_put_ms=round(upd_ms, 1))

# ---- a view over every document ----------------------------------------------------------
ddoc = {"views": {"names": {"map": "function(doc){ var d = doc['dataset_description.json']; "
                                   "if (d && d.Name) emit(d.Name, null); }"}}}
st, _ = req(c, "PUT", f"/{DB}/_design/q", json.dumps(ddoc).encode())
t = time.time()
st, data = req(c, "GET", f"/{DB}/_design/q/_view/names?limit=1")
emit(test="view_build", seconds=round(time.time() - t, 1), status=st)
t = time.time()
st, data = req(c, "GET", f"/{DB}/_design/q/_view/names?limit=10")
emit(test="view_query", ms=round((time.time() - t) * 1000, 2))

# ---- a selector over every document, no index ----------------------------------------------
sel = {"selector": {"dataset_description\\.json.License": "CC0"}, "fields": ["_id"], "limit": 2000}
t = time.time()
st, data = req(c, "POST", f"/{DB}/_find", json.dumps(sel).encode())
emit(test="find_scan", seconds=round(time.time() - t, 2), status=st,
     found=len(json.loads(data).get("docs", [])) if st == 200 else None)

# ---- small reads, alone and beside big ones -------------------------------------------------
small = picks["10KB"][0]
big = picks["35MB"][0]


def small_reads(secs, lat):
    c = conn()
    until = time.time() + secs
    while time.time() < until:
        t = time.time()
        st, _ = req(c, "GET", f"/{DB}/{small}")
        lat.append(time.time() - t)


def big_reads(secs, n):
    c = conn()
    until = time.time() + secs
    while time.time() < until:
        req(c, "GET", f"/{DB}/{big}")
        n.append(1)


for with_big in (False, True):
    lat, nbig = [], []
    ths = [threading.Thread(target=small_reads, args=(6, lat)) for _ in range(8)]
    if with_big:
        ths += [threading.Thread(target=big_reads, args=(6, nbig)) for _ in range(4)]
    [t.start() for t in ths]
    [t.join() for t in ths]
    lat.sort()
    emit(test="small_reads", beside_big=with_big, small_per_s=round(len(lat) / 6),
         p50_ms=round(lat[len(lat) // 2] * 1000, 2), p99_ms=round(lat[len(lat) * 99 // 100] * 1000, 2),
         big_per_s=round(len(nbig) / 6, 1))
