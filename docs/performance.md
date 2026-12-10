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
