# Compatibility checks against CouchDB, and the benchmark

Each script runs in Docker: loungedb (and, where needed, CouchDB 3) in containers on a private
network, so that the host's firewall plays no part. Some need network access the first time
(images, packages, sources), cached under `target/` afterwards.

| script | what it checks |
|---|---|
| `run-elixir.sh [mix test args]` | CouchDB's own HTTP integration suite (`test/elixir`, ExUnit) against loungedb, from a CouchDB checkout (`COUCHDB_SRC`, by default the one next to this project), with `mix` in an `elixir:1.18` container. `skip-loungedb.elixir` lists what is left out (partitions, other query languages, rewrite functions, tests that read CouchDB's internals), on top of CouchDB's own `skip.elixir`. `Q=4` runs it on databases of 4 shards, `CLUSTER=3 Q=6` on the first of three nodes. One file: `compat/run-elixir.sh test/elixir/test/basics_test.exs`. All 572 tests pass. |
| `run-pouchdb.sh [suite]` | PouchDB's own suites (integration, find, mapreduce) as PouchDB's CI runs them against CouchDB. All pass. |
| `run-interop.sh` | CouchDB 3's replicator pushes a varied database to loungedb and pulls edits back, and loungedb's replicator does the same the other way; both sides must agree (documents, revisions, conflicts, deletions) and a second round must find nothing to do. |
| `interop.py COUCH_URL LOUNGE_URL [LOUNGE_URL_FROM_COUCH]` | the same against servers you already run |
| `run-fauxton.sh` | a headless Chromium logs in to Fauxton (built by `scripts/build-fauxton.sh`) and walks its pages, then makes changes through them |
| `run-cluster-faults.sh` | three nodes, a database with a copy of each shard on each; a node stopped while writes go on, then started again and brought up to date |
| `run-fuzz.sh [target] [seconds]` | cargo-fuzz on the HTTP layer and the BJData reader, in a nightly-Rust container |
| `run-h2h.sh` | the benchmark against CouchDB 3 (`ROUNDS=3` by default): the same requests to both, on the same CPUs, with the same settings (`h2h.ini`), then each database compacted; `h2h-report.py` makes the tables in the top README and docs/performance.md |
