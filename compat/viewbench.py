import base64, http.client, json, os, sys, time, threading, urllib.parse
base, jdir, label = sys.argv[1:4]
u = urllib.parse.urlparse(base); AUTH = "Basic " + base64.b64encode(b"adm:pass").decode()
def req(c, m, p, b=None):
    c.request(m, p, body=b, headers={"Authorization": AUTH, "Content-Type": "application/json"}); r = c.getresponse(); return r.status, r.read()
c = http.client.HTTPConnection(u.hostname, u.port, timeout=3600)
req(c, "PUT", "/d")
files = sorted(f for f in os.listdir(jdir) if f.endswith(".json")); todo = list(files); lock = threading.Lock()
def load():
    c = http.client.HTTPConnection(u.hostname, u.port, timeout=600)
    while True:
        with lock:
            if not todo: return
            f = todo.pop()
        req(c, "PUT", "/d/" + f[:-5], open(os.path.join(jdir, f), "rb").read())
ts = [threading.Thread(target=load) for _ in range(4)]; [t.start() for t in ts]; [t.join() for t in ts]
views = {
 "one field": "function(doc){ var d = doc['dataset_description.json']; if (d && d.Name) emit(d.Name, null); }",
 "whole doc (all _DataLink_)": "function(doc){ var n = 0; (function walk(v){ if (v && typeof v === 'object') { if (typeof v._DataLink_ === 'string') n++; for (var k in v) walk(v[k]); } })(doc); emit(doc._id, n); }",
 # NeuroJSON's link index (pyjdata qq/view_links.js); the comment keeps it from being
 # recognized, so it runs as JavaScript
 "links, JavaScript": "// js\n" + open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "../crates/views/src/view_links.js")).read(),
 "links, _datalinks": "_datalinks",
}
for i, (name, m) in enumerate(views.items()):
    req(c, "PUT", f"/d/_design/v{i}", json.dumps({"views": {"v": {"map": m}}}).encode())
    t = time.time(); st, b = req(c, "GET", f"/d/_design/v{i}/_view/v?limit=1"); el = time.time() - t
    rows = json.loads(b).get("total_rows") if st == 200 else b[:200]
    print(json.dumps({"threads": label, "view": name, "seconds": round(el, 1), "status": st, "rows": rows}), flush=True)
