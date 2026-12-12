# Performance notes

Measured with `cargo run --release -p lounge-http --example bench` (in-process requests, no
sockets; 20000 small documents plus 2000 single PUTs; one database file; one core of a
desktop machine). Numbers are requests (or rows) per second.

| path | first measured | now | what changed |
|---|---|---|---|
| `_bulk_docs`, 1000 per request | 73k docs/s | 70-75k | |
| PUT one document | 2.7k | 2.7k | one fsync'd commit each, as CouchDB |
| GET one document | 94k | 109k | JSON written straight from the value |
| `GET _jpath` (one member) | 112k | 186k | the member read alone from the stored BJData |
| `_all_docs` range of 100 | 2.1k | 5.0k | offsets from id count blocks; docs rendered in one snapshot |
| view build, JS, 2 views | 57k docs/s | 61k | blocks made at the end; one sealed parse per doc (JS is ~6 µs/doc) |
| json index build, 2 fields | 104k docs/s | 154k | fields read lazily; blocks made at the end |
| view query `key=&limit=20` | 1.4k | 4.5-4.9k | offsets from view count blocks |
| view reduce `group=true` | 212 | 4.8-5.1k | reduce answers cached per index state |
| view `skip=10000` | 586 | 1.5k | skipped rows not decoded |
| `_find` without an index | 12 | 84-87 | selectors read their fields lazily from stored bytes |
| `_find` with an index | 8.6k | 9.5k | |

Rechecked on 2026-12-09 after the CouchDB-compatibility work (gzip attachments, per-request
settings, conflicts for map functions): within run-to-run noise of the numbers above
(GET one document 95-102k/s, `_jpath` 140-190k/s, JS view build 61k docs/s). Short
measurements here vary by 10-15% between runs.

Rechecked again after indexes moved to files of their own (same day, a slower run of the
machine): view queries 4.0-4.1k/s and grouped reduces 4.0-4.2k/s both before and after the
move, JS view build 55-62k docs/s; the move costs nothing measurable.

### Databases of several shards (`LOUNGEDB_Q=4`, all on one node)

Measured on 2026-12-10, same benchmark and machine (one shard: within noise of the above):

| path | q=1 | q=4 | why |
|---|---|---|---|
| `_bulk_docs`, 1000 per request | 66k docs/s | 61k | split by shard, one commit each |
| PUT / GET one document | 2.8k / 95k | 2.7k / 76k | routed to its shard |
| `_all_docs` ranges of 100 | 4.9k | 3.1k | each shard gives 100, merged |
| view query `key=&limit=20` | 3.9k | 1.1k | every shard asked |
| view `skip=10000` | 1.4k | 158 | each shard gives skip+limit rows (as in a CouchDB cluster) |
| view reduce `group=true` | 3.9k | 1.1k | every shard reduces, the coordinator rereduces |
| `_find` with an index | 9.7k | 7.1k | |
| view build, `_changes` | 60k, 103k | 61k, 108k | per shard, the same work |

Sharding on one node buys nothing by itself; it is the layout the cluster (steps 2-4 of
docs/clustering.md) spreads over nodes. A query that must ask every shard costs about q
times one shard's query; `skip` costs more, as it does in CouchDB clusters.

### Second round (2026-12-10)

Same benchmark and machine; the "before" column is the q=1 table above. Over HTTP (`ab -k`,
one keep-alive connection, release server) a GET went from 50.6k to 60.5k requests/s, and
from 318k to 371k with 16 connections.

| path | before | q=1 now | q=4 now | what changed |
|---|---|---|---|---|
| `_bulk_docs`, 1000 per request | 66-75k docs/s | 92k | 79k | count blocks updated once per write; bodies parsed straight into values |
| GET one document | 95-109k | 168k | 162k | JSON written from the stored BJData (no document built) |
| `GET _jpath` | 140-190k | 251k | 247k | |
| `_all_docs ranges of 100` | 4.9k | 12.7k | 6.5k | winners read without the revision tree; JSON written from the rows |
| `_all_docs?include_docs` | | 296k rows/s | 280k | documents as stored text |
| view query `key=&limit=20` | 3.9k | 37.6k | 13.4k | parsed design documents kept; an index known current reads nothing; results written directly |
| view reduce `group=true` | 3.9k | 23.7k | 21.0k | |
| `_find` with an index | 9.7k | 21.5k | 14.3k | documents read in runs; first page sized to the limit |
| `_find` without an index | 84-87 | 202 | 130 | winners without the tree; ASCII `$eq` without ICU |
| `_changes?include_docs` | 103k rows/s | 208k | 208k | documents as stored text |
| `GET _region` 8³ | | 20.8k | 21.2k | decoded tiles kept (by content) |
| `_bulk_get`, 100 with `revs=true` | 2.0k | 3.3k | | documents as stored text, `_revisions` included |

The "stored text" path (`Database::open_doc_text`, `open_docs_text`, `open_revs_text`)
transcodes a body's BJData to JSON without building it (`lounge_bjdata::write_json_members`).
It declines what JSON shows another way (attachments, N-D arrays, array data stored apart,
high-precision numbers, repeated keys) and the members that need more than the revision path
(`revs_info`, `local_seq`, conflicts of a branched tree); those documents take the value path.
Tests hold the two paths to the same bytes. A single PUT stays at one fsync'd commit (~0.4 ms
here), as CouchDB's.

### Third round (2026-12-10)

Same benchmark (`examples/hot`, 10k documents, one shard), the round before (1797c20) and now
measured back to back, best of three; µs per request:

| path | before | now | what changed |
|---|---|---|---|
| `_bulk_docs`, 1000 per request | ~111k docs/s | ~150k | mimalloc as the server's allocator |
| GET one document | 7.6 | 5.8 | read transactions kept between commits; revisions written without `fmt` |
| `GET _jpath` | 6.6 | 5.2 | |
| `_all_docs` range of 100 | 36.9 | 22.3 | offsets from groups of blocks; rows sized ahead |
| `_all_docs?include_docs` | 155 | 95 | winners read from the encoding |
| view query `key=&limit=20` | 21.4 | 14.8 | groups of blocks |
| view reduce `group=true` | 8.4 | 6.5 | |
| `_find` with an index | 30.8 | 23.1 | |
| `_find` without an index (10k docs) | 3401 | 2542 | bodies read by range in runs of 64; keys compared as bytes |
| `_changes?include_docs`, 100 rows | 274 | 139 | no second tree decode per row; rows written directly |
| `_bulk_get`, 100 winners | 303 | 150 | one snapshot per shard for the whole request |
| `_bulk_get`, 100 named revisions | 363 | 151 | the same, and the path read from the encoding |
| `_revs_diff`, 100 ids | 130 | 85 | (allocator) |

At 300k documents the offsets no longer grow with the database: `_all_docs` 64.5 → 28.7 µs,
a view query 49.3 → 19.6 µs, `_changes?include_docs` 374 → 162 µs (O(n/B) block sums before,
O(n/(B·G)) now). Over HTTP (`ab -k`), a GET is 67-69k/s on one connection and 331-344k/s on
16, a few percent above the system allocator on the same run (the machine measured lower
than in the second round on both builds).

Databases made before the groups get them when opened; view indexes made before them are
rebuilt once (layout `+blocks3`).

## Against CouchDB 3.5.3 (2026-12-10)

The latest run, after the value log, group commit and online compaction, is in the top
README's Performance section. The tables below are the first run, kept with the changes it
led to (group commit, the value log).

`compat/run-h2h.sh` runs the same HTTP requests (`crates/http/examples/h2h.rs`) against CouchDB
3.5.3 (the `couchdb:3` image) and LoungeDB. Both servers run in that image, on the same 8
CPUs (4 cores), with the same settings (`compat/h2h.ini`: one shard, warnings-only logs,
limits raised for a 16 MB JSON document), and only the one under test runs. The client runs
in a third container on the other 8 CPUs, on one private Docker network. The numbers are the
best of 3 rounds (requests/s, or ms where marked); `compat/h2h-report.py` makes the table.
The machine also ran someone else's job using about 4 CPUs throughout, so expect ±10%
(single-document writes, bound by the disk's sync time, vary more: ±25% between runs).
Every database is also compacted after the load and after the rounds, its file and live
sizes reported before and after.

Small documents (20,000 of about 300 bytes; a JS view with `_stats`; a Mango index):

| test | conc | CouchDB | LoungeDB | ratio |
|---|---|---|---|---|
| GET one document | 1 | 4,214 | 51,679 | 12× |
| GET one document | 16 | 21,078 | 336,356 | 16× |
| PUT one new document | 1 | 850 | 2,312 | 2.7× |
| PUT one new document | 16 | 5,717 | 2,595 → 3,591 (group commit) → 18,646 (batched) | 0.45× → 0.6-0.9× → 3.4× |
| `_bulk_docs`, 1000 per request | 1 | 39 | 74 → 80 | 1.9-2.5× |
| `_all_docs`, 100 rows | 16 | 6,436 | 159,743 | 25× |
| `_all_docs?include_docs`, 100 rows | 16 | 2,170 | 36,861 | 17× |
| view `key=`, 20 rows | 16 | 12,815 | 210,583 | 16× |
| view reduce `group=true` | 16 | 1,211 | 139,132 | 115× |
| `_find` with an index, 25 rows | 16 | 641 | 55,944 | 87× |
| `_find` without an index (scan of 20k) | 4 | 10.9 | 614 | 56× |
| `_changes?include_docs`, 100 rows | 16 | 1,690 | 24,602 | 15× |
| `_bulk_get`, 100 documents | 16 | 1,444 | 33,315 | 23× |
| load: JS view build, Mango index build | | 42k, 54k docs/s | 74k, 217k docs/s | 1.8×, 4× |

An 8 MiB volume (128³ float32), stored as CouchDB users store one: a JSON list (16 MB of
text), one binary attachment, or 64 attachments of 32³ tiles. LoungeDB also takes a chunked
JData array (zstd, byte-shuffled, 32³ tiles), sent as BJData or JSON, and a plain BJData
typed array. One connection; ms per request:

| test | CouchDB | LoungeDB |
|---|---|---|
| upload: JSON list | 580 | 607 → 442 |
| upload: one attachment | 38 | 63 (each 1 MiB chunk zstd-compressed at rest) → 27.5 (in parallel) |
| upload: 64 tile attachments | 68 | 73 |
| upload: JData tiles as BJData / as JSON | – | 15 / 22.5 (compressed by the client) |
| upload: BJData typed array | – | 61 |
| read whole: JSON list | 236 | 89 |
| read whole: one attachment | 24 | 7.2 |
| read whole: JData doc as JSON (base64 tiles) / as BJData | – | 5.5 / 2.0 |
| read whole: `_region` of everything, raw bytes | – | 1.6 |
| one field: GET the JSON-list document | 235 | 88 |
| one field: GET the attachment's document (stub) | 0.34 | 0.03 |
| one field: `_jpath` on the JData document | – | 0.02 |
| region 32³ on one tile: GET the tile attachment | 0.47 | 0.14 |
| region 32³ on one tile: `_region` | – | 0.06 |
| region 40³ over 8 tiles: 8 parallel tile GETs | 0.99 | 0.23 |
| region 40³ over 8 tiles: `_region` | – | 0.11 |
| update 16³: re-PUT the whole attachment | 65 | 39 |
| update 16³: re-PUT one tile attachment | 5.1 | 1.9 |
| update 16³: `PUT _region` | – | 5.8 → 5.2 |
| `_find` without an index, 200 docs with a 32³ JSON list each | 102 | 45 |
| the same, the arrays as attachments | 3.8 | 0.13 |
| the same, the arrays as JData tiles | – | 0.24 |

What this shows:

- The server, not the format, makes most of the difference: on the same representation
  (JSON documents, attachments) LoungeDB answers 10-100× faster for reads and queries, and
  2-3× for large transfers. Concurrent single-document writes are the exception: CouchDB
  gathers them into one disk sync, and LoungeDB now does too (group commit, `WriteTxn::commit`),
  which brought 16 writers from 0.45× to roughly even.
- BJData and JData matter for array data: a volume read as BJData (2 ms) or raw through
  `_region` (1.6 ms) instead of as a JSON list (89 ms here, 236 ms on CouchDB), uploads of
  15 ms instead of 440-600 ms, and partial reads and writes without the rest of the volume.
  A CouchDB client that keeps its arrays in binary attachments, or tiles them itself, gets
  partial reads too; LoungeDB's `_region` is then 2-9× faster than the same tiles fetched
  from CouchDB, and does the tiling on the server.
- For small documents BJData is no faster than JSON: GET with `Accept: application/bjdata`
  was 311k/s against 336k/s for JSON (the JSON path transcodes the stored bytes; the BJData
  one builds the document first).
- Disk: LoungeDB stores less (zstd at rest), and since the value log (below) its files are
  that size too: 1.00-1.03× their live data, before compaction and after, against CouchDB's
  1.00× of more data. 3 volumes take 15.6-16.8 MiB against CouchDB's 24-25 MiB (0.64-0.70×);
  after the update rounds, 45 MiB against 170 MiB, and both compact back to their live
  data. Before the value log, LoungeDB's files were 1.3-2× their live data even compacted
  (redb rounds each large value up to a power of two), which cancelled the compression.
- `PUT _region` (5 ms) is slower than re-sending one tile attachment (1.9 ms): it decodes and
  re-encodes the tile with zstd and rewrites the document's 64 tile references. Its tile
  commit no longer waits for the disk (the document's commit makes it durable).

### Batched concurrent updates

Single-document writes from 16 clients were slower than CouchDB's (4.5k against 5.6k/s), though
one client was 3.3 times as fast. A durable commit holds redb's write lock while the disk syncs;
the writers that waited meanwhile then each committed alone, and the first of them began the
next sync after one or two commits, so a sync served few writes and nothing else ran while it
did. `update_docs` callers now share the open write transaction (`crates/db/src/batch.rs`):
each applies its documents in turn, with its own validator, and the last one waiting commits
for all, as `couch_db_updater` merges the updates queued for a database. An error or a panic in
one aborts its batch, and the others in it fail with a 500.

`cargo run --release -p lounge-db --example putconc -- <dir> <threads>`, single-document
updates on a file (NVMe, another job running; noisy):

| threads | before | batched |
|---:|---:|---:|
| 1 | 2,100-3,100/s | 2,950/s |
| 4 | 1,800-2,700/s | 7,600/s |
| 16 | 1,400-2,300/s | 9,900-14,100/s |
| 32 | 1,800-2,400/s | 10,800-19,600/s |

Against CouchDB over HTTP (`ROUNDS=1 compat/run-h2h.sh`), PUT with 16 clients went from 4,506 to
18,646/s (p50 0.85 ms), 3.4 times CouchDB's 5,467; nothing else changed.

### Large attachments hashed and compressed in parallel

Uploading one 8 MiB attachment took 57-63 ms against CouchDB's 37-40: CouchDB writes the bytes,
where LoungeDB hashed the blob (SHA-256), each 1 MiB chunk (SHA-256), compressed each chunk
(zstd) and took the MD5 digest, all on one thread. `examples/atttime` timed the blob store at
40 ms and the MD5 at 10. Now the chunks are hashed beside the whole blob, the new ones are
compressed on as many threads as there are cores, and the MD5 is taken while the blob is
stored: the blob store takes 12 ms, and over HTTP (`ROUNDS=1 compat/run-h2h.sh`) the upload
27.5 ms (CouchDB 39.4), and re-PUTting the whole attachment 22 ms (from 38; CouchDB 60).
Blobs of one chunk stay on the caller's thread.

### JSON or BJData responses (2026-12-10)

`cargo run --release -p lounge-http --example formats [seconds]` loads 5,000 small documents,
200 BIDS-like metadata documents (32 channels each, about 4 KB), 100 documents of 10,000 floats
and 100 of 10,000 small integers (sent as JSON lists), a 64³ float32 typed array (sent as
BJData) and a 128³ float32 chunked JData volume (64 zlib tiles of 32³), then asks for the same
things with `Accept: application/json` and `Accept: application/bjdata`. Server and client run
in one process (4 runtime threads each, 8 cores), over HTTP on loopback; decode is the
client's parse (serde_json to `Value`, lounge-bjdata to `JValue`), median.

| request | format | response | 1 client: p50 ms | 16 clients: req/s | client decode | p50 + decode |
|---|---|---:|---:|---:|---:|---:|
| GET a small document (6 fields) | JSON | 171 B | 0.02 | 265,045 | 0.78 µs | 0.02 |
| GET a small document (6 fields) | BJData | 151 B | 0.02 | 280,031 | 0.74 µs | 0.02 |
| GET a 4 KB metadata document (BIDS-like) | JSON | 4.1 KiB | 0.03 | 201,723 | 19.0 µs | 0.05 |
| GET a 4 KB metadata document (BIDS-like) | BJData | 4.1 KiB | 0.04 | 149,770 | 17.6 µs | 0.06 |
| GET 10,000 floats (a JSON list) | JSON | 75.3 KiB | 0.38 | 18,665 | 438 µs | 0.81 |
| GET 10,000 floats (a JSON list) | BJData | 88.0 KiB | 0.32 | 21,253 | 168 µs | 0.48 |
| GET 10,000 small integers (a JSON list) | JSON | 34.7 KiB | 0.23 | 29,462 | 257 µs | 0.49 |
| GET 10,000 small integers (a JSON list) | BJData | 19.6 KiB | 0.30 | 22,544 | 179 µs | 0.48 |
| GET a 64³ float32 typed array (1 MiB) | JSON | 1.54 MiB | 28.0 | 264 | 11.8 ms | 39.9 |
| GET a 64³ float32 typed array (1 MiB) | BJData | 1.00 MiB | 0.89 | 4,402 | 35.6 µs | 0.93 |
| GET a 128³ float32 JData volume (64 zlib tiles) | JSON | 5.04 MiB | 3.34 | 937 | 573 µs | 3.91 |
| GET a 128³ float32 JData volume (64 zlib tiles) | BJData | 3.78 MiB | 0.90 | 1,382 | 63.6 µs | 0.96 |
| `_all_docs?include_docs`, 100 small documents | JSON | 25.5 KiB | 0.10 | 59,366 | 115 µs | 0.22 |
| `_all_docs?include_docs`, 100 small documents | BJData | 23.1 KiB | 0.22 | 30,030 | 119 µs | 0.34 |
| `_all_docs?include_docs`, 10 float lists | JSON | 754.5 KiB | 3.98 | 1,995 | 4.44 ms | 8.42 |
| `_all_docs?include_docs`, 10 float lists | BJData | 880.6 KiB | 3.15 | 1,956 | 1.77 ms | 4.92 |
| `_bulk_get`, 100 small documents | JSON | 19.7 KiB | 0.12 | 52,034 | 104 µs | 0.22 |
| `_bulk_get`, 100 small documents | BJData | 17.5 KiB | 0.27 | 23,103 | 104 µs | 0.37 |
| `_find` (indexed), 100 small documents | JSON | 16.3 KiB | 2.14 | 3,579 | 78.4 µs | 2.22 |
| `_find` (indexed), 100 small documents | BJData | 14.5 KiB | 2.04 | 3,561 | 74.4 µs | 2.11 |
| view, 100 rows | JSON | 4.3 KiB | 0.13 | 53,848 | 21.7 µs | 0.15 |
| view, 100 rows | BJData | 4.0 KiB | 0.15 | 49,867 | 23.3 µs | 0.17 |

| PUT a new document | format | request | 1 client: p50 ms |
|---|---|---:|---:|
| small document | JSON | 101 B | 0.43 |
| small document | BJData | 88 B | 0.47 |
| 4 KB metadata document | JSON | 4.0 KiB | 0.56 |
| 4 KB metadata document | BJData | 4.0 KiB | 0.57 |
| 10,000 floats | JSON | 75.3 KiB | 2.43 |
| 10,000 floats | BJData | 87.9 KiB | 1.59 |
| 64³ float32 typed array | JSON | 1.54 MiB | 37.9 |
| 64³ float32 typed array | BJData | 1.00 MiB | 5.26 |
| 128³ JData volume | JSON | 5.04 MiB | 8.30 |
| 128³ JData volume | BJData | 3.78 MiB | 3.24 |

- A typed array's JSON form is JData's `_ArrayData_`, a list of decimal numbers: writing it
  (28 ms) and parsing it (12 ms) cost 40 times BJData's raw bytes. The tiled volume's JSON
  carries its tiles as base64.
- `_all_docs?include_docs` and `_bulk_get` serve half as many requests as BJData as as JSON:
  their JSON is transcoded from each stored body row by row
  (`lounge_bjdata::write_json_members`), while their BJData is built as a `JValue` and encoded.
  Splicing the stored BJData bodies into the response would remove the difference. The 4 KB
  metadata document is a smaller case of the same (150k against 202k/s).
- Floats with 3 decimals are 7-8 bytes as text and 8 as float64: BJData lists of them are
  larger, but parse 2.6 times faster.

### Large documents: the OpenNeuro digests (2026-12-10)

`compat/bigdocs.py` loads the 1,221 OpenNeuro dataset digests produced by NeuroJSON's
converter into CouchDB 3.5.3 and into LoungeDB. That's 2.67 GB of JSON: median 0.69 MB, 92
documents over 8 MB, the largest 35 MB. Both servers had `max_document_size` raised to
64 MiB and ran in the same image on the same 8 CPUs, with the client on the host.

| test | CouchDB 3.5.3 | LoungeDB |
|---|---:|---:|
| load all, 4 clients (warm file cache) | 15.1 s (177 MB/s) | 12.5 s (214 MB/s) |
| GET a whole document: 10 KB / 700 KB / 3 MB | 0.45 / 2.2 / 10.6 ms | 0.17 / 1.7 / 4.7 ms |
| GET a whole document: 8 / 17 / 35 MB | 33 / 57 / 127 ms | 26 / 41 / 45 ms |
| one member of the 35 MB document | 31 ms (`_find` with `fields`) | 4.0 ms (`_jpath`) |
| GET, change and PUT the 35 MB document | 684 ms | 519 ms |
| build a JS view over every document | 27.3 s | 31.3 s |
| `_find` over every document, no index, `fields: ["_id"]` | 2.0 s | 0.63 s |
| small-document GETs, 8 clients | 14.8k/s, p99 0.9 ms | 19.3k/s, p99 2.1 ms |
| the same, beside 4 clients reading the 35 MB one | 6.9k/s, p99 8.0 ms (16 big/s) | 8.7k/s, p99 8.7 ms (61 big/s) |
| disk after loading | 417 MB | 213 MB |

- **Large documents do cost.** Whole reads and writes take time in proportion to size on
  both servers. While big documents are being read, small reads run at about half speed and
  their p99 latency reaches 8–9 ms. Partial reads avoid most of this: `_jpath`, `fields`,
  and views or `_find` matched against the stored bytes.
- **The view built with JavaScript takes about as long on both servers.** It runs every
  document through the map function: 2.67 GB of JSON parsed by QuickJS in LoungeDB, by
  SpiderMonkey in CouchDB.
- **Two fixes came from this run.**
  - QuickJS's 64 MiB limit failed on the 35 MB digest, and that one failure stopped the whole
    view. Now the limit grows with the document, up to 2 GiB. A map function that still runs
    out of memory or time fails the query, as it does in CouchDB; one that throws leaves its
    document out.
  - A `_find` scan with `fields` decoded every matching document in full, which took
    8.9 s. It now reads the fields from the stored bytes.

### Building views over large documents

`compat/viewbench.py` loads the 1,221 OpenNeuro digests (2.67 GB) and builds two JavaScript
views from scratch. It ran on the same 8 CPUs as the large-documents table above, with the
number of view threads set by `LOUNGEDB_VIEW_THREADS`.

| view | before | 1 thread | 8 threads |
|---|---:|---:|---:|
| one field (`emit(doc['dataset_description.json'].Name)`) | 31.3 s | 4.7 s | 1.2 s |
| walks the whole document (counts every `_DataLink_`) | — | 40.0 s | 9.2 s |

(CouchDB 3.5.3 built the one-field view in 27.3 s.) For reference, parsing and mapping the
same JSON alone took 24.0 s in QuickJS, 4.3 s in V8 (Node 12) and 5.7 s in Python's `json`.

- **Large documents reach the map functions member by member.** A document over 64 KiB is
  given as an object whose top-level members are turned into JSON and parsed when a function
  first reads them. Each member is sealed, and so is the document, as CouchDB's are.
  `Object.keys`, `in` and `JSON.stringify` behave as on a whole document. A map that reads
  one member of a 35 MB digest parses a few KB.
- **Whole documents when the map reads most of them.** Each worker counts how much of the
  documents its map functions read. After 8 documents, if they read most members, it gives
  whole documents from then on, which is quicker for such a map.
- **Workers.** Up to 8 threads (or `LOUNGEDB_VIEW_THREADS`) each have their own QuickJS
  context, and each reads and decodes the documents it maps. Rows are written in the order
  of the changes.
- **A map that walks every member gains only from the threads.** Its cost is the walk
  itself.
- **Members turned into JSON straight from the stored bytes.** A member a map reads is
  written as JSON from its BJData bytes, with no decoded tree in between (members holding
  attachment or tile references are decoded as before).
- **A built-in `_DataLink_` index.** `"map": "_datalinks"`, or the unchanged source of
  pyjdata's `qq/view_links.js`, runs in Rust instead of JavaScript and gives the same rows:
  same keys and values, in the same order, checked on every document of the corpus.
- **Smaller rows.** A row's storage key carries the value's sort key only when the document
  emitted the same key more than once (to keep CouchDB's value order among them). Indexes
  made before are rebuilt once.

Measured later with all four views, on the same 16-core host as "Busy servers" below, the
server pinned to 8 cores (`taskset -c 0-7`) with 8 view threads:

| view | rows | build |
|---|---:|---:|
| one field | 1,177 | 0.4 s |
| walks the whole document | 1,221 | 6.2 s |
| NeuroJSON's link index, JavaScript | 1,220,032 | 18.7 s |
| the same, `_datalinks` | 1,220,032 | 10.9 s |

The link index is mostly writing: its 1.2 million rows took 13.9 s to build before rows
lost the value's sort key, and mapping is about a tenth of it. Making a fresh build's
intermediate commits skip their disk sync didn't change the time, so they still sync.
- **Busy servers.**
  - **Workers in proportion to the work:** one for fewer than 64 pending changes, one more
    per 64.
  - **One budget for all view updates together:** at most `LOUNGEDB_VIEW_THREADS` workers
    (default: the cores, up to 8). An update finding the budget used up still runs, with one
    worker.
  - **Measured on 16 cores:** 8 views of 40,000 documents built at once in 0.48 s, then 8
    clients each wrote 20 documents and queried their own view, 40 times over.
    - With the budget (8), the server peaked at 45 threads (21 at rest). Plain document reads
      stayed at p99 0.19 ms during the builds and 0.44 ms during the updates (0.21 ms idle).
      View queries after a write took p50 7.0 ms, p99 23 ms.
    - With a budget of 64, threads peaked at 101 and the builds were no faster (0.47 s),
      but view queries after a write reached p99 78 ms.
    - A single-document update followed by a view query costs 1.3 ms with 8 workers, against
      1.2 ms with 1.

### Full-text search over the OpenNeuro digests

The 1,221 digests (2.67 GB) with a `_search` index of each dataset's name, authors, license
and README (and the same as a `_nouveau` index), on the 16-core host pinned to 8 cores with
8 index threads:

| | |
|---|---:|
| building the index (first query), single-threaded, whole documents | 28.4 s |
| building it on 8 threads, large documents member by member | 1.1 s |
| index on disk | 2.4 MB |
| `memory` (128 hits, best 10) | 0.32 ms |
| `default:"working memory"` (phrase, 42 hits) | 0.17 ms |
| `subjects:[100 TO *]` (number range, 108 hits) | 0.33 ms |
| `default:schiz*` (prefix: the term dictionary scanned) | 3.7 ms |
| `author:"Russell A. Poldrack"` (13 hits) | 0.09 ms |

The index function reads a few members of each digest, so most of a digest is never turned
into JSON or parsed; the threads come from the views' budget (`LOUNGEDB_VIEW_THREADS`).

Mango `text` indexes over the same digests (`_find` with `$text` and a condition on the
license; build and size, then a query):

| index | build | size | query |
|---|---:|---:|---:|
| all fields (`"index": {}`) | 538 s, 320 s after the changes below | 6.3 GB | 8 ms |
| two fields named | 28 s | 257 MB | 13 ms |
| two fields named, `index_array_lengths: false` | 1.7 s | 0.5 MB | 12 ms |

- An index of all fields holds every value of 2.67 GB of JSON. Its builds went from 538 s
  to 320 s once tantivy indexed on 4 threads for large builds and field types stopped being
  tracked per name (a Mango field's name carries its type, `age_3anumber`).
- Queries were 1.7-1.9 s at first: each one copied the map of field types (millions of
  names), and each document found was decoded whole (35 MB) to check the selector. The map
  is now shared, and the selector is matched on the members it names, read from the stored
  bytes, as `_find` over `_all_docs` does.
- Array lengths are indexed for every array, as CouchDB does (so that `$size` finds them),
  which walks whole documents. Without them, an index of named fields reads only their
  top-level members.

### Large bodies stored member by member

A body of 64 KiB or more is stored in segments: each member of 64 KiB or more compressed
alone, the smaller ones together in chunks of about 128 KiB (cut between members), with an
index of where each top-level member is. Reading `dataset_description.json` of a digest
decompresses that member's segment, not the whole body. The uncompressed bytes are the same,
so revisions and replication do not change, and compaction converts bodies stored before.

On the 1,221 OpenNeuro digests (8 cores):

| | one piece per body | members of 4 KiB+ alone | members of 64 KiB+ alone, 128 KiB chunks |
|---|---:|---:|---:|
| `_aggregate`: datasets by license (one nested field of every digest) | 0.52 s | 0.045 s | 0.058 s |
| `_jpath` of one member of the largest digest (8 MB) | 19 ms | 4.2 ms | 3.3-4.3 ms |
| the database after compaction | 185 MB | 286 MB | 233 MB |

Whole documents read as fast as before (38 ms for the largest). Compression sees less at
once, hence the larger file; the chunks keep that at a quarter.

### Aggregation over the OpenNeuro digests

`_aggregate` on the 1,221 digests (8 cores): datasets by license (a `$group` over every
digest, one nested field read from each) 0.52 s, 1.47 s the first time; BIDS versions and
authors of the 1,031 CC0 datasets (a `$match` on a text index, then a `$facet` of two
`$sortByCount`) 0.37 s. Reading the named fields means decompressing each stored digest
(up to 8 MB), which is most of the time.

A pipeline that reads whole documents (`$objectToArray` of `$$ROOT`: the BIDS version and
the number of `sub-*` members of each digest, then a `$group` with an approximate
`$median`) took 24.5 s, every 35 MB digest opened one after the other. It takes 2.9 s
(1st run 3.2 s) now that the documents are opened on 8 threads and the leading per-document
stages (`$match`, `$project`, `$addFields`/`$set`, `$unset`, `$replaceRoot`) run on each
batch of 16 as it is read: the whole documents (1.3 GB) are never held together, only what
the `$project` leaves, so it also stays within `[aggregate] max_memory`.

### Searching a view's rows

`_design/b/_view/v/_search` over the `_datalinks` view of the digests (1.2 M rows, every
row a search document; 535 MB index), 8 cores:

| | |
|---|---:|
| first query (the build), the map run again on each digest, merges waited for | 48 s |
| tantivy on 4 threads for a view of 64+ pending changes | 30.6 s |
| rows read from the view's index; segment merges finished after the response | 11.3 s |
| `value.suffix:nii.gz AND key.0:ds000030` (2,531 hits) | < 5 ms |
| `value.file:T1w*` (prefix, 9,878 hits) | 60 ms |

Of the 30 s, 19 were tantivy merging the build's segments; the next update of the index
waits for those merges instead. Rows now come from the view (brought up to date first, and
indexed only as far as it went), so a JavaScript map runs once per change, for the view,
and not again for its search index.

### Reading inside encoded files

A real OpenNeuro BOLD image (`ds000001`, 64×64×33×300 int16) encoded by pyjdata three ways,
read through `_raw/...?enc=...&region=$.NIFTIData` on one server. Every region was checked
against numpy's slice of the decoded array.

| layout (file size) | one voxel, all 300 time points | one volume (t=100) | 16×16×11 box × 50 time points |
|---|---:|---:|---:|
| one zlib stream, 4 MiB blocks (`_ArrayZipOffsets_`), 39.1 MB | 1/20 blocks, 8.8 ms | 20/20, 172 ms | 6/20, 57 ms |
| `chunks=[64,64,33,1]` (one tile per volume), 46.2 MB | 300/300 tiles, 251 ms | 1/300, 2.8 ms | 50/300, 44 ms |
| `chunks=[16,16,11,50]` (balanced tiles), 40.2 MB | 6/288, 5.0 ms | 48/288, 37 ms | 1/288, 2.1 ms |

pyjdata writes the image row-major with time last, so time runs fastest in memory:
- In one zlib stream, a voxel's time series lies together (one block), while a volume
  touches every block.
- Tiles shaped for one access pattern make the other expensive.
- Balanced tiles keep every query between 2 and 40 ms, for 3% more space.

Fetching the header (`jpath=$.NIFTIHeader`) reads only the file's structure: 0.4 ms.

### Usage counting

What usage counting costs (`examples/usagecost.rs`). The same requests went to two servers
on loopback, one counting and one with `[loungedb] usage_stats = false`. Each server had 4
worker threads and 20,000 small documents, 1,000 of them with a 2 KiB attachment. Rounds of 2
seconds alternated between the servers, and the best of 3 is shown. The machine has 16
cores, and the client ran in the same process.

| request | clients | counting off (req/s) | counting on (req/s) | change | p99 off / on (ms) |
|---|---:|---:|---:|---:|---:|
| GET one doc (every client the same) | 1 | 55,196 | 53,782 | −2.6% | 0.03 / 0.03 |
| GET one doc (every client the same) | 16 | 369,671 | 358,329 | −3.1% | 0.09 / 0.09 |
| GET one doc (every client the same) | 64 | 408,519 | 403,375 | −1.3% | 0.35 / 0.35 |
| GET doc (20k docs) | 1 | 59,296 | 58,691 | −1.0% | 0.03 / 0.02 |
| GET doc (20k docs) | 16 | 406,230 | 394,959 | −2.8% | 0.09 / 0.09 |
| GET doc (20k docs) | 64 | 450,429 | 440,951 | −2.1% | 0.30 / 0.31 |
| GET attachment 2 KiB (1k docs) | 1 | 43,487 | 41,509 | −4.5% | 0.03 / 0.04 |
| GET attachment 2 KiB (1k docs) | 16 | 316,315 | 303,572 | −4.0% | 0.11 / 0.11 |
| GET attachment 2 KiB (1k docs) | 64 | 362,452 | 356,485 | −1.6% | 0.43 / 0.41 |
| PUT new doc | 1 | 2,184 | 2,191 | +0.3% | 0.62 / 0.64 |
| PUT new doc | 16 | 15,733 | 15,253 | −3.1% | 1.26 / 1.56 |
| PUT new doc | 64 | 33,373 | 33,412 | +0.1% | 2.65 / 2.67 |
| `_all_docs` limit=10 | 1 | 41,967 | 41,270 | −1.7% | 0.04 / 0.04 |
| `_all_docs` limit=10 | 16 | 306,844 | 299,873 | −2.3% | 0.11 / 0.11 |
| `_all_docs` limit=10 | 64 | 346,807 | 344,499 | −0.7% | 0.47 / 0.45 |

Two more runs of PUT gave −0.7%, −1.0% and +0.6% at 1, 16 and 64 clients. A first run had
shown −15% at 1 client, but that was disk-sync noise and did not repeat.

- **Reads** cost 1–4.5%. A read adds two counts (the database's and the document's or
  attachment's), each a key built and added to one of 16 maps, each map with its own lock.
  When every client reads the same document, all of them hit one map's lock, and that case
  costs no more than reads spread over 20,000 documents. At 64 clients the gap narrows to
  0.7–2%, because loopback networking takes over as the limit.
- **Writes** cost nothing measurable. A document write is about 1 ms of work, while counting
  it takes well under a microsecond.
- **Writing counts to disk** happens every 5 seconds on a background thread. It's one
  transaction to the usage file, without a disk sync, adding to two entries per counted key.
  It never touches database files or holds their locks. The measurements above include these
  writes, about 400,000 distinct keys during the 20k-document runs.
- **Space** is a total per counted key, plus one entry per key per day it was used. Days
  older than `usage_days` (400 by default) are removed once a day.

## Designs

- **Compaction alongside reads and writes** (`Store::compact_log`, `Database::compact_with`):
  the value log keeps a set of generations. Compaction moves writers to a new one, copies
  the values of the older ones from a snapshot into another without a lock, and points
  each entry at its copy in short transactions of 1000 entries, if it has not changed
  since the snapshot (one that did refers to the writers' generation). A last commit drops
  the older generations. Revisions are pruned in runs of 1000; data no revision uses is
  found from a snapshot, the documents changed since added under the lock. Only giving the
  B-tree's free pages back (now small: markers, not values) holds the database exclusively.
- **Automatic compaction** (`crates/http/src/smoosh.rs`), after CouchDB's smoosh: an
  updated database's shard files and index files are put in the first channel whose
  priority for them is above 0 (`ratio` file / active > 2, `slack` file - active > 512 MiB,
  `upgrade` a file from before the value log), and each channel compacts one at a time,
  highest first, within its window. `sizes.active` counts the leaves' revisions only, as
  CouchDB's does: an update adds the body it supersedes (and the attachments the new leaf
  no longer uses) to a count of stale bytes, which compaction takes off again.

- **Value log** (`lounge_storage`, the `log` module): tables made with `Table::spilled`
  (document bodies, blob chunks: attachments and JData tiles) keep values of 4000 bytes or
  more in an append-only file next to the database file (`<file>.log.<generation>`), byte
  for byte, and a 21-byte marker (generation, offset, length, CRC-32) in the B-tree. redb
  gives a large value a run of pages whose size is a power of two: measured
  (`crates/storage/examples/pages.rs`), 20 values of
  1 MiB take 42 MiB after compaction, of 700 KB (a compressed chunk) 1.57× their size, of
  1 MiB - 200 bytes 1.05×. The log's end and its bytes in use are committed with the markers;
  appends of a transaction that did not commit are cut off when the file is opened. A
  durable commit syncs the log, with the write lock held, before the B-tree (group commit
  syncs both once for its group). Compaction copies the values in use into a new
  generation in one durable commit (when a quarter of the log is unused, or large values
  of an older file are still in the B-tree, which is how files from before the log move to
  it); readers keep the generations their snapshot refers to until they end.

- **JSON output** (`JValue::write_json`): the same bytes serde_json would produce, without
  building a `serde_json::Value` copy of every response.
- **Lazy member access** (`lounge_bjdata::get_path`), the JSON-Mmap idea of jdai applied to
  stored bodies: a path into a document skips the members and items before it where they lie
  (`skip` is a syntax walk, not a decode) and decodes only the value it reaches. `_find`
  without an index matches selectors through it (`Selector::matches_with`), json indexes read
  their fields through it, and `_jpath` returns a member without decoding the rest. Large
  N-D arrays never sit in the body at all: their payloads are blobs (see the JData notes in
  plan.md), so walking past one is skipping a 40-byte reference.
- **Count blocks** (`lounge_storage::CountBlocks`): CouchDB's `offset` needs the rank of a key,
  which a B-tree without counts gives only by counting. A side table keeps the number of
  entries per block of keys (split above 128, dropped when empty), and a second one the sums
  of runs of up to 64 blocks (groups): a rank is the sum of the groups before the key's
  block's group, of the blocks of that group before it, and a scan within it,
  O(n/(B·G) + G + B). Used for view rows, live document ids (`_all_docs`) and changes
  (`pending`). A fresh view build makes its blocks and groups in one pass at the end.
- **Reduce cache**: a reduce answer is kept per (database, index signature, query) while the
  index's update and purge sequences stay the same; any write that reaches the index
  invalidates it.
- **Map functions** get each document parsed once and sealed (frozen), as CouchDB's query
  server does, and run in sloppy mode as there.
