# CouchDB API compatibility matrix

Status: `todo`, `partial`, `done`, `won't (yet)`. Phase numbers refer to docs/plan.md.
Handler references are to apache/couchdb `src/chttpd/src/`.

## Server

| Endpoint | Phase | Status | CouchDB handler |
|---|---|---|---|
| `GET /` | 3 | done | chttpd_misc:handle_welcome_req |
| `GET /_up` | 3 | done | chttpd_misc |
| `GET /_uuids` | 3 | done | chttpd_misc |
| `GET /_all_dbs` | 3 | done | chttpd_misc |
| `GET/POST /_dbs_info` | 3 | done | chttpd_misc |
| `/_session` (admins and `_users`, cookie + Basic) | 6 | done | chttpd_auth |
| `POST /_replicate` (one-shot, continuous, cancel; doc_ids, selector, filter + query_params, create_target, since_seq) | 6 | done | couch_replicator_httpd |
| `/_scheduler/jobs`, `/_scheduler/docs`, `_replicator` documents | 6 | done | couch_replicator_httpd, doc_processor |
| `/_active_tasks` | 6 | done (replications; database, view and cleanup compactions) | chttpd_misc |
| Automatic compaction (`[smoosh]`: channels, `min_priority`, `min_size`, `concurrency`, `from`/`to`, `[smoosh.ignore]`, `staleness`), `/_node/{node}/_smoosh/status` | – | done (no persisted queues, no `strict_window`; `[smoosh] enabled = false` turns it off) | smoosh |
| `/_db_updates` (from `_global_changes`, which an admin creates, as in CouchDB 3) | 6 | done | global_changes |
| `/_node/{node}/_config` (GET/PUT/DELETE; startup settings apply on restart), `_stats`, `_prometheus`, `_system` (minimal), `/_membership` | 6 | done (`_stats`: requests, methods, status codes, request time, feeds, open dbs; `_prometheus` with the same) | chttpd_node |
| `/_utils` (Fauxton, built by `scripts/build-fauxton.sh`), `/favicon.ico` | – | done | chttpd_misc; `compat/run-fauxton.sh` walks its pages |
| `/_membership` | 8 | done | mem3 |
| `/_reshard`, `/_reshard/state`, `/_reshard/jobs[/{id}[/state]]` (split jobs) | 8 | done | mem3_reshard_httpd |
| `/_node/{node}/_dbs[/{db}]` (the shard map; a `PUT` moves copies) | 8 | done | mem3, node-local `_dbs` |
| `/{db}/_shards[/{docid}]`, `POST /{db}/_sync_shards` | 8 | done | chttpd_db |
| `/_cluster_setup` (states; `enable_single_node`, `enable_cluster`, `finish_cluster`) | 8 | done | setup; nodes come from `[cluster] nodes`, so `add_node` is refused |
| `/_search_analyze`, `/_nouveau_analyze` | – | done | dreyfus_httpd, nouveau_httpd; tantivy in-process |

## Database

| Endpoint | Phase | Status | CouchDB handler (chttpd_db.erl) |
|---|---|---|---|
| `PUT/GET/HEAD/DELETE /{db}` | 3 | done | db_req 690-767 |
| `POST /{db}` | 3 | done | db_req |
| `_all_docs` (GET, POST, `/queries`) | 3 | done | 954-993 |
| `_design_docs`, `_local_docs` | 3 | done | 954-993 |
| `_bulk_docs` | 3 | done | 791 |
| `_bulk_get` | 3 | done | 893 |
| `_revs_diff` | 3 | done | 1015 |
| `_missing_revs` | 3 | done | 995 |
| `_changes` (normal, longpoll, continuous, eventsource) | 3 | done | 119-130, handle_changes_req |
| `_ensure_full_commit` | 3 | done | 789 |
| `_security` | 3 | done | 1044-1059 |
| `_revs_limit` | 3 | done | 1061-1070 |
| `_purge`, `_purged_infos`, `_purged_infos_limit` | 3 | done | 912, 945, 1072 |
| `_compact`, `_compact/{ddoc}` (each index in a file of its own), `_view_cleanup` (unused index files) | 3/5 | done (compaction runs alongside reads and writes) | chttpd_httpd_handlers |
| `_find`, `_index`, `_explain` | 5 | done (json indexes) | mango_httpd |
| `_time_seq`, `_auto_purge` | – | won't (yet) | 1089 |
| `_partition/*`, `_temp_view` | – | won't (yet) | |

## Documents

| Endpoint | Phase | Status | Notes |
|---|---|---|---|
| `GET /{db}/{doc}` (rev, revs, revs_info, open_revs, conflicts, deleted_conflicts, latest, local_seq, meta, atts_since, attachments) | 3 | done | db_doc_req 1210 |
| `PUT /{db}/{doc}` (JSON and multipart/related, new_edits) | 3 | done | 1340 |
| `DELETE`, `COPY` | 3 | done | 1199, 1421 |
| `/{db}/{doc}/{att}` GET (Range), PUT, DELETE | 3 | done (single ranges) | db_attachment_req 1860, 1978 |
| `/{db}/_local/{id}` | 3 | done | 1120-1126 |
| `/{db}/_design/{ddoc}` | 5 | done | 1113 |
| `_design/{ddoc}/_view/{view}` (GET, POST, `/queries`) | 5 | done | couch_mrview_http |
| `_design/{ddoc}/_info` | 5 | done | |
| `_design/{ddoc}/_update/{fn}[/{docid}]` (the request object, code, headers, body/json/base64) | 5 | done | chttpd_show |
| `_design/{ddoc}/_show/{fn}[/{docid}]`, `_list/{fn}[/{ddoc}]/{view}` (also over `_all_docs`) | 5 | done | chttpd_show, couch_mrview_show; CouchDB's render.js and mimeparse.js run as they are |
| `_design/{ddoc}/_rewrite` | 5 | won't (yet) | deprecated in CouchDB |
| `_design/{ddoc}/_search/{index}` (GET, POST: Lucene query syntax, sort, bookmark, counts, ranges, drilldown, groups, highlights, include_fields, stale), `_search_info`, `_search_disk_size`, `/{db}/_search_cleanup` | – | done | dreyfus_httpd; Elixir SearchTest 23/23, DreyfusPurgeTest 13/15 (purge checkpoint documents are not kept) |
| `_design/{ddoc}/_nouveau/{index}` (GET, POST: locale, top_n, counts, ranges, update=false), `_nouveau_info`, `/{db}/_nouveau_cleanup` | – | done | nouveau_httpd; Elixir NouveauTest 34/34 run (4 skipped: partitions, the Java service's port) |
| `/{db}/_index_info` (`type=view,search,nouveau`) | – | done | chttpd_db |
| `PATCH /{db}/{doc}` (JSON Patch RFC 6902 with `incr`, JSON Merge Patch RFC 7386), `PUT`/`DELETE /{db}/{doc}/_jpath/{path}` (LoungeDB) | – | done | not in CouchDB |
| Change hooks: `hooks` in design documents (URL, selector, transform, HMAC), `/{db}/_hooks`, `[hooks]` (LoungeDB) | – | done | not in CouchDB |
| `POST`/`GET /{db}/_aggregate`, `/_aggregate/_explain`, `_design/{ddoc}/_aggregate/{name}`: MongoDB's pipeline (every stage but `$out`, `$merge`, `$densify`, `$geoNear`; `$search`/`$searchMeta` in Atlas Search's syntax) (LoungeDB) | – | done | not in CouchDB |
| `_design/{ddoc}/_view/{view}/_search` (full-text search of a view's rows), `$text` in a view's `_find` (LoungeDB) | – | done | not in CouchDB |
| Per-document readers: `doc_readers` in `_security`, enforced on document reads, `_all_docs`, `_changes`, `_bulk_get`, `_find`, views, search, folders, show/update (LoungeDB) | – | done | not in CouchDB (like CouchDB's per-document `_access` proposal, on a field of the database's choosing) |
| Mango `text` and `nouveau` indexes (`_index` types, `$text`, selectors as Lucene queries, sort, bookmarks, `_explain`, `use_index`) | – | done | mango_idx_text, mango_cursor_text, mango_selector_text, mango_native_proc, mango_*_nouveau; Elixir mango tests of search.elixir 46/46 |

## Known differences

- Attachments of compressible types are stored gzip-encoded as CouchDB stores them. Their
  digests are md5s of LoungeDB's own gzip output, so a revision stored independently on both
  sides can carry different digests (CouchDB's differ across zlib versions in the same way);
  replicated revisions keep the digest they came with. Multi-range requests are answered with
  the whole attachment.
- `_find` without an index, and json indexes, read the fields as stored: a selector on a
  JData array payload (`_ArrayZipData_`) sees the stored reference, not its base64 text.
- Sequences have CouchDB's `N-opaque` form; the opaque part is not CouchDB's Erlang encoding.
- Resharding: split jobs are kept in memory (one cut short by a restart is cleaned up, not
  resumed); ranges are not merged back; views of the new ranges build on first query; a
  `_changes` feed given a sequence from before a split starts over. `/_cluster_setup`
  refuses `add_node`.
- `_find`, views and `_jpath` are otherwise as CouchDB; replication ids are computed from
  CouchDB's inputs but are not byte-identical to CouchDB's.

## LoungeDB extensions (Phase 4)

| Endpoint | Status |
|---|---|
| `Accept: application/bjdata` (and `application/x-bjdata`) on reads and writes | done |
| `GET /{db}/{doc}/_jpath/{path}` (read lazily from the stored BJData) | done |
| `GET/PUT /{db}/{doc}/_region/{path}?r=...` (only the tiles touched are decoded) | done |

## Elixir suite (test/elixir/test) pass rate

`compat/run-elixir.sh` runs CouchDB's own suite (from a CouchDB checkout, `main` as of
2026-12) against LoungeDB in Docker. Last run (2026-12-10): **all 572 tests pass**; 6 more
are excluded by the suite itself. Replication with CouchDB 3.5.3 both ways, by either
side's replicator: passing (`compat/run-interop.sh`).

`compat/run-pouchdb.sh` runs PouchDB's own suites (from its master branch, 2026-12) against
LoungeDB as PouchDB's CI runs them against CouchDB (`SERVER=couchdb-master`, Node): all pass,
integration 1933 tests, find 340, mapreduce 209 (the pending ones are pending upstream).

Both suites also run on databases of 4 shards (`Q=4`, docs/clustering.md step 1): the same
results. The Elixir suite also runs against the first of three nodes with databases of six
shards spread over them (`CLUSTER=3 Q=6 compat/run-elixir.sh`, step 2).

Left out on purpose (`compat/skip-loungedb.elixir`): partitions; CoffeeScript and Erlang
views, filters and lists; rewrite functions; `_index_info`; the disk monitor; tests that read
CouchDB internals (Erlang-encoded sequences, its own revision hashes, a dev cluster's
`local.ini`). CouchDB's quorum and reshard modules are skipped too: they expect a CouchDB dev
cluster and have not been tried against LoungeDB. LoungeDB's own tests cover the same ground
(`crates/http/tests/cluster.rs`, `crates/http/tests/reshard.rs`, `compat/run-cluster-faults.sh`).

The seven that failed before (2026-12-09) and what fixed them: a 304 now carries
`Content-Length: 0` (an empty body of unknown length, which hyper lets the header through
for); `$or` branches that all require a field make an index on it usable; password hashes
are counted fast and slow as `couch_passwords_cache` counts them, a cached password checked
by its fast hash only; Basic `_:_` is no credentials; an admin with a user document has its
roles too; a user document in conflict cannot log in; `_users/_all_docs` and `_changes` are
401 for all but server admins; `doc_ids` are URL-decoded; `[couchdb]
users_db_security_editable`, `[chttpd_auth] pbkdf2_prf` (sha, sha224-512) and
`upgrade_hash_on_auth` (a stored hash made again with today's settings, after the login) are
honoured; and show and list functions run.

Attachments: compressible types are stored gzip-encoded as CouchDB stores them
(`[attachments] compression_level`, `compressible_types`); `att_encoding_info`, encoded
multipart parts and `Content-Encoding: gzip` follow CouchDB; both replicators move them
encoded.

## Access control

| Feature | Phase | Status | Notes |
|---|---|---|---|
| Server admins (`[admins]`, plain or `-pbkdf2:` / `-hashed-` hashes) | 6 | done | |
| `_users` db: pbkdf2-sha256 hashing on save, `couch_users_db` read/write rules, CouchDB's users VDU | 6 | done | `simple`, `pbkdf2` (`[chttpd_auth] pbkdf2_prf`: sha, sha224, sha256, sha384, sha512) and `simple+pbkdf2` verified; `upgrade_hash_on_auth` honoured |
| `_security` members/admins (names and roles), `[couchdb] default_security` (`admin_only`, `everyone`, `admin_local`) | 6 | done | stored in each new database; `_users` security is not editable |
| `/{db}/_access` levels (`public`, `readers`, `members`, `admin_only`, `open`), `_security.readers`, `/_access` page and list (LoungeDB) | – | done | not in CouchDB; readers read, members write |
| `?times=true` (`_times`: created, modified), `_changes` `time` and `since_time`, times kept by LoungeDB-to-LoungeDB replication (LoungeDB) | – | done | not in CouchDB |
| `POST /{db}/_design/{ddoc}/_view/{view}/_find`: Mango selectors over view rows, `key_names`, key range from leading conditions, bookmarks, fields, sort (LoungeDB) | – | done | not in CouchDB |
| `POST /_find` across databases (`dbs` names and patterns, `view`, access-aware, bookmarks across databases, merged sort) (LoungeDB) | – | done | not in CouchDB |
| Built-in `_DataLink_` map: `"map": "_datalinks"`, or NeuroJSON's `view_links.js` recognized by its source; same rows as the JavaScript (LoungeDB) | – | done | not in CouchDB |
| Usage counts: `/{db}/_stats`, `/{db}/{doc}/_stats` (totals, daily, top), replication counted apart, `stats` visibility in `_access`, `loungedb_db_usage_total` in Prometheus (LoungeDB) | – | done | not in CouchDB |
| Folders: `/{db}/_tree/...` path URLs, listings with counts, `folder` on `_all_docs`/`_find`/`_changes`/view `_find`, move, recursive delete, folder usage (LoungeDB) | – | done | not in CouchDB |
| Folders of attachments: `/{db}/{doc}/_files/...` listings, `atts_under`, folder move (atomic, no data copied) and delete in one revision, folder usage (LoungeDB) | – | done | not in CouchDB |
| Document sizes: `/{db}/{doc}/_size` (body, attachments, arrays, revisions; `json=true`), `sizes=true` on `_all_docs`/`_tree`/`_find`, `/{db}/_sizes?top=` (LoungeDB) | – | done | not in CouchDB |
| Original files: `_DataLink_`/`manifest.tsv` file index, `/{db}/{doc}/_raw/...` from an external content store (ranges, ETags) or redirected, `/_cas/...`, `/io/cas.cgi` (LoungeDB) | – | done | not in CouchDB |
| Snapshots: `POST /{db}/{doc}/_snapshot`, `{db}$snapshots` (immutable), `digest.json` + `files.tsv` + `SHA256SUMS` with a checkable identifier, `_snapshots/{v}/_raw`, `_verify`, `/_snapshots/_pinned` (LoungeDB) | – | done | not in CouchDB |
| Bundles: `/{db}/{doc}/_bundle` (and from snapshots) by paths, globs or a Mango selector on file entries; streamed ZIP64 zip with MANIFEST/MISSING, JSON manifest, aria2 input (LoungeDB) | – | done | not in CouchDB |
| Inside stored JData files: `_raw/...?enc=&jpath=` and `&region=&r=`, decoding only the `_ArrayChunks_` tiles or `_ArrayZipOffsets_` zlib blocks needed (LoungeDB) | – | done | not in CouchDB |
| Response budget: `[loungedb] max_inline_bytes` (413 `response_too_large` unless `large=true`; replicators exempt) on doc GET, `_bulk_get`, `include_docs`, `_find`; `max_bundle_bytes` for zips (LoungeDB) | – | done | not in CouchDB |
| `[chttpd_auth] authentication_db` (any database, changed at runtime), `_design/_auth` made as CouchDB makes it | 6 | done | |
| Admins added at runtime under `/_node/../_config/admins` (hashed) | 6 | done | |
| `[chttpd_auth_lockout]`, `[couch_httpd_auth] password_regexp` | 6 | done | |
| `validate_doc_update` in design docs (forbidden/unauthorized) | 6 | done | applied to replicated edits too |
| `require_valid_user`, `public_fields`, `iterations` | 6 | done | as `Config` fields |
| JWT (HS/RS/ES 256-512, `[jwt_keys]`, required claims, roles claim name or path), proxy auth (with or without a secret), `[chttpd] authentication_handlers` | 6 | done | couch_httpd_auth, jwtf |
