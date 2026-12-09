# Compatibility checks against real CouchDB

| script | what it checks |
|---|---|
| `run-interop.sh` | CouchDB 3's own replicator pushes a varied database to loungedb and pulls edits back; both sides must agree (documents, revisions, conflicts, deletions) and a second round must find nothing to do. Needs Docker; uses `couchdb:3`. |
| `interop.py COUCH_URL LOUNGE_URL [LOUNGE_URL_FROM_COUCH]` | the same against servers you already run |

Coming (Phase 7): CouchDB's Elixir suite (`test/elixir`) pointed at loungedb, and PouchDB's tests.
