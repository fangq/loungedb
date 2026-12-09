# loungedb

A document database in Rust that speaks CouchDB's HTTP API and replication protocol, with
documents stored as BJData (<https://neurojson.org/bjdata>) and large N-D arrays as
content-addressed, copy-on-write tiles, for NeuroJSON-style data.

License: Apache-2.0 (see LICENSE and NOTICE).

Status: early. See [docs/plan.md](docs/plan.md) for the phased plan and
[docs/compat-matrix.md](docs/compat-matrix.md) for CouchDB API coverage.

| crate | what | state |
|---|---|---|
| `lounge-jvalue` | document model (JSON + typed N-D arrays) | usable |
| `lounge-bjdata` | BJData Draft 4 reader/writer (port of jdai) | usable; no SoA yet |
| `lounge-revtree` | revision trees (port of `couch_key_tree`), revs, winner | complete |
| `lounge-collate` | CouchDB collation (ICU/UCA and raw), byte-sortable keys | complete |
| `lounge-storage` | ordered byte KV over redb: tables, snapshots, one writer | complete |
| the rest | | stubs |

```sh
make hooks                        # once: check formatting before each commit
make pretty                       # format the code (cargo fmt)
make lint test                    # clippy and all tests
cargo test --workspace            # all tests
fixtures/bjdata/gen.sh            # regenerate BJData fixtures (needs jdai's jdaiconv; JDAICONV=...)
```

The BJData conformance tests also run fixtures through jdaiconv when it is found
(`$JDAICONV`, or `../jdi/build/jdaiconv`).
