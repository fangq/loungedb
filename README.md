# loungedb

A document database in Rust that speaks CouchDB's HTTP API and replication protocol, with
documents stored as BJData (<https://neurojson.org/bjdata>) and large N-D arrays as
content-addressed, copy-on-write tiles, for NeuroJSON-style data.

License: Apache-2.0 (see LICENSE and NOTICE).

Status: all single-node phases are in: documents, attachments, `_changes`, views, Mango,
users and `_security`, validation functions, and a replicator; CouchDB 3's replicator and
loungedb's own replicate with each other both ways (`compat/run-interop.sh`). See
[docs/plan.md](docs/plan.md) for the phased plan and [docs/compat-matrix.md](docs/compat-matrix.md)
for CouchDB API coverage. Tests cover 95% of the lines (`make coverage`).

| crate | what |
|---|---|
| `lounge-jvalue` | document model (JSON + typed N-D arrays) |
| `lounge-bjdata` | BJData Draft 4 reader/writer (port of jdai; no SoA yet) |
| `lounge-revtree` | revision trees (port of `couch_key_tree`), revs, winner |
| `lounge-collate` | CouchDB collation (ICU/UCA and raw), byte-sortable keys |
| `lounge-storage` | ordered byte KV over redb: tables, snapshots, one writer |
| `lounge-db` | the engine: revision trees, interactive/replicated updates, validation hook, _all_docs, changes, purge, compaction, JData payloads |
| `lounge-blobstore` | content-addressed, chunked, compressed blobs (attachments, array payloads) |
| `lounge-changes` | opaque sequences, update notification |
| `lounge-jdata` | JData codecs, tiles, JSON-Mmap-style paths, region reads/writes |
| `lounge-js` | QuickJS sandbox: map, reduce, validate, filter |
| `lounge-views` | map/reduce indexes |
| `lounge-mango` | Mango selectors |
| `lounge-auth` | users, password hashes, `_security`, validation functions |
| `lounge-replicator` | the replication protocol as a client, and its scheduler |
| `lounge-http` | CouchDB HTTP API (axum) |
| `loungedb` | the server binary |

```sh
cargo run -p loungedb -- --data ./data --admin admin:secret   # serve on 127.0.0.1:5984
scripts/build-fauxton.sh          # build Fauxton (CouchDB's web interface) into share/www: /_utils
compat/run-interop.sh             # replicate with a real CouchDB 3 (Docker), both ways
compat/run-fauxton.sh             # a headless browser walks Fauxton's pages against loungedb
make hooks                        # once: check formatting before each commit
make pretty                       # format the code (cargo fmt)
make lint test                    # clippy and all tests
make coverage                     # line coverage of the tests (scripts/coverage.sh)
cargo run --release -p lounge-http --example bench   # throughput of the main paths
cargo test --workspace            # all tests
fixtures/bjdata/gen.sh            # regenerate BJData fixtures (needs jdai's jdaiconv; JDAICONV=...)
```

**Fauxton.** `scripts/build-fauxton.sh` builds Apache Fauxton (the version CouchDB pins) in
a `node:20` container into `share/www`; loungedb serves it at `http://127.0.0.1:5984/_utils/`
from there (or from `[chttpd] docroot`, or `COUCHDB_FAUXTON_DOCROOT`, as CouchDB reads it).
Databases, documents, views, Mango queries and indexes, permissions, the configuration,
replication, active tasks and the setup page all work through it.

The BJData conformance tests also run fixtures through jdaiconv when it is found
(`$JDAICONV`, or `../jdi/build/jdaiconv`).
