#!/usr/bin/env python3
"""Replication between a real CouchDB and loungedb, run by CouchDB's own replicator.

    compat/interop.py COUCH_URL LOUNGE_URL [LOUNGE_URL_AS_SEEN_BY_COUCH [COUCH_URL_AS_SEEN_BY_LOUNGE]]

URLs carry credentials, e.g. http://adm:pass@127.0.0.1:15984. The third URL is how the CouchDB
server reaches loungedb (from inside a container, say); it defaults to LOUNGE_URL.

1. Fills a CouchDB database with plain, updated, deleted and conflicted documents, a design
   document, and ids that need escaping.
2. CouchDB pushes it to loungedb (POST /_replicate on CouchDB, create_target).
3. Both sides must hold the same documents, revisions, conflicts and deletions.
4. Documents are then edited, added, deleted and put in conflict on loungedb, and CouchDB pulls
   them back. The two sides must agree again.
5. A second replication in each direction must find nothing to do.
6. loungedb's own replicator then pulls the CouchDB database and pushes its own back to new
   CouchDB databases; again both sides must agree, and a second run must find nothing to do.
"""

import base64
import os
import json
import sys
import urllib.error
import urllib.parse
import urllib.request


def split_creds(url):
    p = urllib.parse.urlsplit(url)
    base = urllib.parse.urlunsplit((p.scheme, p.hostname + (f":{p.port}" if p.port else ""), "", "", ""))
    auth = None
    if p.username:
        auth = base64.b64encode(f"{p.username}:{p.password}".encode()).decode()
    return base, auth


class Server:
    def __init__(self, url):
        self.base, self.auth = split_creds(url)

    def req(self, method, path, body=None, ok=(200, 201, 202)):
        data = None if body is None else json.dumps(body).encode()
        r = urllib.request.Request(self.base + path, data=data, method=method)
        r.add_header("Content-Type", "application/json")
        r.add_header("Accept", "application/json")
        if self.auth:
            r.add_header("Authorization", "Basic " + self.auth)
        try:
            with urllib.request.urlopen(r, timeout=120) as resp:
                status, text = resp.status, resp.read()
        except urllib.error.HTTPError as e:
            status, text = e.code, e.read()
        v = json.loads(text) if text else None
        if status not in ok:
            raise RuntimeError(f"{method} {self.base}{path} -> {status} {v}")
        return v

    def get(self, path):
        return self.req("GET", path)

    def put(self, path, body):
        return self.req("PUT", path, body)

    def post(self, path, body):
        return self.req("POST", path, body)


def q(id_):
    return urllib.parse.quote(id_, safe="")


def snapshot(s, db):
    """Every document id with its leaves (rev -> body or deleted), via open_revs=all."""
    out = {}
    for row in s.get(f"/{db}/_all_docs")["rows"]:
        out[row["id"]] = None
    # deleted documents do not show in _all_docs; the changes feed has them all
    for row in s.get(f"/{db}/_changes?style=all_docs")["results"]:
        out[row["id"]] = None
    for id_ in sorted(out):
        leaves = {}
        for r in s.get(f"/{db}/{q(id_)}?open_revs=all&revs=true&attachments=true"):
            d = r["ok"]
            body = {k: v for k, v in d.items() if k not in ("_rev", "_revisions")}
            normalize_digests(body)
            leaves[d["_rev"]] = (body, d["_revisions"]["ids"][:5])
        win = s.req("GET", f"/{db}/{q(id_)}?conflicts=true&deleted_conflicts=true", ok=(200, 404))
        normalize_digests(win)
        out[id_] = (leaves, win)
    return out


COMPRESSIBLE = ("text/", "application/javascript", "application/json", "application/xml")


def normalize_digests(doc):
    """CouchDB stores compressible attachments gzipped and digests the gzipped bytes, so an
    attachment it receives as plain data gets its own digest. Data is compared exactly; the
    digests of compressible types are left out."""
    for att in (doc or {}).get("_attachments", {}).values():
        if att.get("content_type", "").startswith(COMPRESSIBLE):
            att.pop("digest", None)


def compare(a, b, what):
    if a == b:
        print(f"  ok: {what}: {len(a)} documents agree")
        return True
    print(f"  MISMATCH: {what}")
    for k in sorted(set(a) | set(b)):
        if a.get(k) != b.get(k):
            print(f"    {k}:\n      couch:  {a.get(k)}\n      lounge: {b.get(k)}")
    return False


def replicate(couch, source, target, **extra):
    body = {"source": source, "target": target, **extra}
    r = couch.post("/_replicate", body)
    if not r.get("ok"):
        raise RuntimeError(f"replication failed: {r}")
    if r.get("no_changes"):
        return 0, 0, True
    # the history's first entry is this session's (with no_changes it would be an older one)
    hist = (r.get("history") or [{}])[0]
    if hist.get("session_id") != r.get("session_id"):
        raise RuntimeError(f"unexpected replication history: {r}")
    return hist.get("docs_written", 0), hist.get("doc_write_failures", 0), False


def main():
    if len(sys.argv) < 3:
        print(__doc__)
        return 2
    couch_url, lounge_url = sys.argv[1], sys.argv[2]
    lounge_from_couch = sys.argv[3] if len(sys.argv) > 3 else lounge_url
    couch_from_lounge = sys.argv[4] if len(sys.argv) > 4 else couch_url
    couch, lounge = Server(couch_url), Server(lounge_url)
    # how the CouchDB server reaches itself, with the same credentials
    cp = urllib.parse.urlsplit(couch_url)
    local = f"http://{cp.username}:{cp.password}@127.0.0.1:5984" if cp.username else "http://127.0.0.1:5984"
    print("couch: ", couch.get("/")["version"], " lounge:", lounge.get("/")["vendor"])
    for s, db in ((couch, "interop_src"), (lounge, "interop_dst"), (lounge, "interop_lpull"), (couch, "interop_lpush")):
        s.req("DELETE", f"/{db}", ok=(200, 404))
    couch.put("/interop_src", None)

    # 1. a varied source
    docs = [{"_id": f"plain{i}", "n": i, "f": i / 3, "s": "é" * i, "nested": {"a": [i, None, True]}} for i in range(20)]
    docs += [{"_id": "with/slash", "v": 1}, {"_id": "ünïcode ✓", "v": 2}, {"_id": "_design/app", "views": {}}]
    couch.post("/interop_src/_bulk_docs", {"docs": docs})
    rev = couch.put("/interop_src/edited", {"v": 0})["rev"]
    for v in range(1, 5):
        rev = couch.put(f"/interop_src/edited?rev={rev}", {"v": v})["rev"]
    rev = couch.put("/interop_src/gone", {"v": 0})["rev"]
    couch.req("DELETE", f"/interop_src/gone?rev={rev}")
    # attachments: text (CouchDB stores it gzipped), binary, large, and kept across edits
    big = bytes(range(256)) * 5000  # 1.25 MB, several chunks
    r = couch.put("/interop_src/withatts", {"kind": "atts", "_attachments": {
        "notes.txt": {"content_type": "text/plain", "data": base64.b64encode(("line of text\n" * 500).encode()).decode()},
        "blob.bin": {"content_type": "application/octet-stream", "data": base64.b64encode(bytes(range(256))).decode()},
    }})["rev"]
    r = couch.put(f"/interop_src/withatts?rev={r}", {"kind": "atts2", "_attachments": {
        "notes.txt": {"stub": True}, "blob.bin": {"stub": True},
        "big.dat": {"content_type": "application/x-big", "data": base64.b64encode(big).decode()},
    }})["rev"]
    # JData documents: jdaiconv's fixtures, and a 3 MB volume in 12 tiles
    import os
    fx = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "fixtures", "jdata")
    for f in sorted(os.listdir(fx)):
        if f.endswith(".json"):
            d = json.load(open(os.path.join(fx, f)))
            d["_id"] = "jdata_" + f[:-5]
            couch.put(f"/interop_src/{d['_id']}", d)
    tiles = [base64.b64encode(os.urandom(256 * 1024)).decode() for _ in range(12)]
    couch.put("/interop_src/jdata_big", {"vol": {"_ArrayType_": "uint8", "_ArraySize_": [192, 128, 128],
        "_ArrayZipType_": "zlib", "_ArrayChunks_": [64, 64, 64], "_ArrayZipData_": tiles}})
    couch.put("/interop_src/onlyone", {"_attachments": {"a.json": {"content_type": "application/json", "data": base64.b64encode(b'{"x": 1}').decode()}}})
    couch.post(
        "/interop_src/_bulk_docs",
        {
            "new_edits": False,
            "docs": [
                {"_id": "conflicted", "_revisions": {"start": 2, "ids": ["b" * 32, "a" * 32]}, "side": "b"},
                {"_id": "conflicted", "_revisions": {"start": 2, "ids": ["c" * 32, "a" * 32]}, "side": "c"},
                {"_id": "conflicted", "_revisions": {"start": 3, "ids": ["e" * 32, "d" * 32, "a" * 32]}, "_deleted": True},
            ],
        },
    )

    # 2. CouchDB pushes to loungedb
    written, failures, _ = replicate(couch, f"{local}/interop_src", f"{lounge_from_couch}/interop_dst", create_target=True)
    pushed = written
    print(f"push couch -> lounge: {written} written, {failures} failures")
    ok = failures == 0
    ok &= compare(snapshot(couch, "interop_src"), snapshot(lounge, "interop_dst"), "after push")

    # 4. edits on loungedb, then CouchDB pulls them
    d = lounge.get("/interop_dst/plain1")
    lounge.put(f"/interop_dst/plain1?rev={d['_rev']}", {"n": 100, "edited_on": "lounge"})
    d = lounge.get("/interop_dst/plain2")
    lounge.req("DELETE", f"/interop_dst/plain2?rev={d['_rev']}")
    lounge.put("/interop_dst/new_on_lounge", {"made": "here", "_attachments": {"l.txt": {"content_type": "text/plain", "data": base64.b64encode(b"from lounge").decode()}}})
    d = lounge.get("/interop_dst/withatts")
    lounge.req("DELETE", f"/interop_dst/withatts/blob.bin?rev={d['_rev']}")
    d = lounge.get("/interop_dst/jdata_big")
    d["vol"]["_ArrayZipData_"][5] = base64.b64encode(os.urandom(256 * 1024)).decode()
    lounge.put(f"/interop_dst/jdata_big?rev={d['_rev']}", d)
    d = lounge.get("/interop_dst/onlyone")
    lounge.put(f"/interop_dst/onlyone?rev={d['_rev']}", {"edited": True, "_attachments": {"a.json": {"stub": True}, "b.bin": {"data": base64.b64encode(b"\x00\x01").decode()}}})
    lounge.post("/interop_dst/_bulk_docs", {"new_edits": False, "docs": [{"_id": "plain3", "_rev": "2-" + "f" * 32, "fork": True}]})
    written, failures, _ = replicate(couch, f"{lounge_from_couch}/interop_dst", f"{local}/interop_src")
    pulled = written
    print(f"pull lounge -> couch: {written} written, {failures} failures")
    ok &= failures == 0
    ok &= compare(snapshot(couch, "interop_src"), snapshot(lounge, "interop_dst"), "after pull")

    # 5. nothing left to do either way
    # (CouchDB 3 carries docs_written over from the checkpoint: compare with the first round)
    w1, _, nc1 = replicate(couch, f"{local}/interop_src", f"{lounge_from_couch}/interop_dst")
    w2, _, nc2 = replicate(couch, f"{lounge_from_couch}/interop_dst", f"{local}/interop_src")
    new1 = 0 if nc1 else w1 - pushed
    new2 = 0 if nc2 else w2 - pulled
    print(f"second round: {new1} and {new2} more written")
    ok &= new1 == 0 and new2 == 0

    # 6. loungedb's replicator, both ways
    written, failures, _ = replicate(lounge, f"{couch_from_lounge}/interop_src", "interop_lpull", create_target=True)
    print(f"lounge pulls from couch: {written} written, {failures} failures")
    ok &= failures == 0
    ok &= compare(snapshot(couch, "interop_src"), snapshot(lounge, "interop_lpull"), "after lounge pull")
    written, failures, _ = replicate(lounge, "interop_dst", f"{couch_from_lounge}/interop_lpush", create_target=True)
    print(f"lounge pushes to couch: {written} written, {failures} failures")
    ok &= failures == 0
    ok &= compare(snapshot(couch, "interop_lpush"), snapshot(lounge, "interop_dst"), "after lounge push")
    w1, _, _ = replicate(lounge, f"{couch_from_lounge}/interop_src", "interop_lpull", create_target=True)
    w2, _, _ = replicate(lounge, "interop_dst", f"{couch_from_lounge}/interop_lpush", create_target=True)
    print(f"lounge second round: {w1} and {w2} written")
    ok &= w1 == 0 and w2 == 0
    print("INTEROP OK" if ok else "INTEROP FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
