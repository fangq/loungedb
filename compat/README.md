# Compatibility checks against real CouchDB

| script | what it checks |
|---|---|
| `run-interop.sh` | CouchDB 3's own replicator pushes a varied database to loungedb and pulls edits back; both sides must agree (documents, revisions, conflicts, deletions) and a second round must find nothing to do. Needs Docker; uses `couchdb:3`. |
| `interop.py COUCH_URL LOUNGE_URL [LOUNGE_URL_FROM_COUCH]` | the same against servers you already run |

| `run-elixir.sh [mix test args]` | CouchDB's own HTTP integration suite (`test/elixir`, ExUnit) against loungedb. The suite is copied from a CouchDB checkout (`COUCHDB_SRC`, default the one next to this project) into `target/elixir` and run with `mix` in an `elixir:1.18` container; loungedb runs in a second container on a private network. `skip-loungedb.elixir` lists what is left out (clustering, partitions, other query languages, show/list/rewrite, JWT and proxy auth), on top of CouchDB's own `skip.elixir`. Needs Docker and, the first time, network access (image, hex packages, gun/cowlib/jiffy sources). One file: `compat/run-elixir.sh test/elixir/test/basics_test.exs`. |

Coming (Phase 7): PouchDB's tests.
