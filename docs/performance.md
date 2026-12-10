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

## Designs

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
  entries per block of keys (split above 512, dropped when empty): a rank is the sum of the
  blocks before the key's block plus a scan within it, O(n/B + B). Used for view rows and for
  live document ids (`_all_docs`). A fresh view build makes its blocks in one pass at the end.
- **Reduce cache**: a reduce answer is kept per (database, index signature, query) while the
  index's update and purge sequences stay the same; any write that reaches the index
  invalidates it.
- **Map functions** get each document parsed once and sealed (frozen), as CouchDB's query
  server does, and run in sloppy mode as there.
