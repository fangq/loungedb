# LoungeDB: a CouchDB-compatible document database in Rust, with a BJData core

## Context

CouchDB is written in Erlang, which the user does not work in. The goal is a new document
store, written in Rust, that serves CouchDB's HTTP API and replication protocol well enough
that existing clients and replicators work unchanged: curl, PouchDB, nano, jsonlab's CouchDB
helpers, and CouchDB 3.x itself.

The main target is NeuroJSON-style data: documents that hold large N-D arrays. So storage is
built on a pure-Rust port of the BJData codec from the user's C++ library jdai
(`/drives/bixi1/users/fangq/git/Project/github/jdi`). Large arrays become content-addressed
copy-on-write tiles, which allows partial reads and cheap updates of one region without
breaking CouchDB's append-only MVCC model.

Decisions made:
- Location: `/drives/bixi1/users/fangq/git/Project/github/loungedb` (new Cargo workspace;
  rustc/cargo 1.91 are available).
- Priority: NeuroJSON-style data, alongside core CouchDB compatibility.
- BJData: a pure-Rust port. jdai and `jdaiconv` serve as the conformance oracle.
- Clustering: designed as a late phase only. Everything before it is single node, with
  sequence and ID formats kept opaque so clustering can be added later.
- JSON-Mmap is **not** the storage backbone. It has no cross-document ordering, no
  crash-safe atomic commits, and in-place updates conflict with MVCC. Ordered indexes live
  in a B+tree KV store (redb). BJData is the value encoding.

Reference sources:
- CouchDB (behaviour oracle): `/drives/bixi1/users/fangq/git/Temp/couchdb`
- jdai (BJData oracle): `/drives/bixi1/users/fangq/git/Project/github/jdi`

---

## Architecture

### Workspace layout

```
loungedb/
├── Cargo.toml                 # workspace, shared deps/lints, rust-version = "1.85"
├── crates/
│   ├── bjdata/                # BJData Draft 4 codec (pure Rust)
│   ├── jvalue/                # in-memory document model shared by all crates
│   ├── collate/               # CouchDB collation + memcmp-able key encoding
│   ├── storage/               # KvStore trait; redb backend
│   ├── revtree/               # revision trees (port of couch_key_tree)
│   ├── blobstore/             # content-addressed chunks: attachments + array tiles
│   ├── db/                    # Database engine (couch_db + couch_db_updater)
│   ├── changes/               # update notifier + feed logic
│   ├── js/                    # QuickJS sandbox pool (rquickjs)
│   ├── views/                 # map/reduce indexer (couch_mrview)
│   ├── mango/                 # _find/_index/_explain
│   ├── auth/                  # users, sessions, JWT, _security
│   ├── replicator/            # replication client + _replicator db + _scheduler
│   ├── http/                  # axum router mirroring chttpd
│   └── server/                # `loungedb` binary: config, startup, system dbs
├── compat/                    # scripts to run CouchDB's Elixir suite + PouchDB tests at us
├── fixtures/                  # BJData conformance vectors (regenerated, license-clean)
└── docs/                      # design notes, compatibility matrix
```

Dependency direction (no cycles):
`bjdata → jvalue → collate → storage → revtree → blobstore → db → changes → {js, views, mango} → auth → replicator → http → server`

### Core crates and choices

| Need | Choice |
|---|---|
| Async runtime / HTTP | tokio, axum (hyper 1.x), tower-http (compression, trace, CORS) |
| JSON | serde_json with `preserve_order` + `arbitrary_precision` (number text round-trips exactly) |
| KV store | redb (pure Rust, ACID, MVCC snapshot readers, B+tree, one writer) |
| JS | rquickjs (QuickJS), as CouchDB 3.4+ already uses QuickJS (`src/couch_quickjs`) |
| Collation | icu_collator (ICU4X) for UCA; own raw-codepoint comparator |
| Hashing | md-5 (rev ids, attachment digests), sha2 (blob addresses), xxhash-rust |
| Compression | zstd, lz4_flex, flate2 |
| Auth | pbkdf2, hmac, sha1/sha2, jsonwebtoken |
| Tests | proptest, insta (snapshots), criterion (bench), reqwest (integration) |

### Document model (`jvalue`)

`enum JValue { Null, Bool, Int(i64), UInt(u64), Float(f64), BigNum(Box<str>), Str(Box<str>),
Array(Vec<JValue>), Object(IndexMap<Box<str>, JValue>), NdArray(NdArray), Bytes(Bytes) }`

- Keeps insertion order. Duplicate keys: last one wins on input, matching jiffy's `dedupe_keys`
  behaviour. Verify this against CouchDB.
- `NdArray { dtype, dims, order, complex, data: Bytes | TileRef }`. It serializes to JSON as
  JData annotations (`_ArrayType_`, `_ArraySize_`, `_ArrayData_` or `_ArrayZipData_`), so a
  plain JSON client sees valid JData that jsonlab and jdai understand.
- Conversions: `serde_json::Value <-> JValue`, `bjdata bytes <-> JValue`, plus a lazy
  borrowed view `JRef<'a>` over BJData bytes for Mango, filters and partial reads.

### On-disk layout (one redb file per database: `data/shards/<dbname>.redb`)

| Table | Key | Value |
|---|---|---|
| `meta` | `&str` | update_seq, purge_seq, security obj, uuid, revs_limit, props |
| `by_id` | doc_id (raw UTF-8 bytes) | `DocInfo` (BJData): rev tree with leaf metadata, winning rev, deleted, seq, sizes |
| `by_seq` | u64 seq (BE) | doc_id; the old seq is deleted on every update |
| `bodies` | (doc_id, rev_pos, rev_hash) | body: BJData with a locator header, attachment and tile stubs |
| `local` | `_local/...` id | BJData body + `0-N` rev counter |
| `purge` | purge_seq | (uuid, doc_id, revs) |
| `att_refs`/`blobs` | sha256 | compressed chunk, refcount (shared `blobs.redb` per server) |

View indexes go in a separate file per (db, ddoc signature):
`data/.shards/<db>_design/mrview/<sig>.redb`, with tables `view_<n>`
(collation key + doc_id → value), `id_index` (doc_id → emitted keys per view) and `meta`
(update_seq, purge_seq).

Mango JSON indexes are views with built-in mapping (no JS), stored the same way.

### Body format (BJData, stored in `bodies`)

```
{ "_h": [locator header, fixed-width int64 offsets for top-level members],   # optional, ≥ 4 KiB bodies
  ...user fields in insertion order...,
  large NdArray → {"_ArrayType_":..,"_ArraySize_":..,"_ArrayChunkTiles_":[sha256,...],
                    "_ArrayChunkShape_":[..], "_ArrayZipType_":"zstd"} }
```

`_id`, `_rev`, `_attachments`, `_deleted` and `_revisions` are stripped before storing and
rebuilt on read, as CouchDB does. Arrays at or above `array_tile_threshold` (default 1 MiB)
are tiled with jdai's `chunks::Grid` scheme (`jdi/src/chunks.cpp:42-53`: row-major tile
numbering, edge tiles clipped, complex as two planes; port `Grid`, `meeting`, `scatter`/
`gather`). Unlike jdai's in-file `_ArrayChunkIndex_` + slack, tiles are separate blobs. Each tile
is compressed separately and stored by hash in `blobs`. Unchanged tiles are shared across
revisions.

---

## Phased implementation

Each phase ends with a runnable state and a test gate.

### Phase 0: scaffolding (≈1 week)
- `cargo new --lib` for each crate, workspace lints (`unsafe_code = "forbid"` everywhere
  except, if needed, `bjdata` behind a feature), rustfmt and clippy config, GitHub Actions
  CI (fmt, clippy -D warnings, test on Linux/macOS/Windows), `cargo deny` for licenses.
- License: Apache-2.0 (decided 2026-12-08), like CouchDB; NOTICE credits the ported CouchDB code.
- `docs/compat-matrix.md` lists every CouchDB endpoint with a status column.

### Phase 1: `bjdata` + `jvalue` (≈3 weeks)
Port from `jdi/src/bjdata_read.cpp` and `jdi/src/bjdata_write.cpp`:
- All Draft 4 markers: `Z N T F i U I u l m L M h d D H C S B [ ] { } E`, little-endian.
- Optimized containers `[$t#n`, `[$t#[dims]`, `[$t#[[dims]]` (column-major) → NdArray;
  `{$t#n`, `{#n`, `[#n`.
- SoA containers `[${` / `{${` (read: all variants; write: columnar records). Lower priority:
  a feature flag, done last in the phase.
- Writer: smallest count marker; scalars in their stored dtype (default) or `compact`
  smallest type; uniform numeric lists → typed arrays; `align` padding with `N`.
- Value model mirrors `jdi/include/jdai/value.hpp:73-79,275-343`: numbers carry a dtype tag
  (i8…u64, f16/f32/f64), `H` BigNum kept as decimal text, objects as insertion-ordered
  members, ND arrays with dims, order and complex flag, `E` extension, bytes as 1-D Byte ND.
  In Rust, JSON-parsed integers default to Int64/UInt64, as `src/json.cpp:335-364` does.
- Writer behaviour to match: `count_marker` (`bjdata_write.cpp:134`), `smallest()`/
  `compact_number` (`:297`, `:364`), `uniform()` typed lists (`:1286`, `:1432-1453`),
  `ndarray()` (`:565`), `align` (`:195`). Reader limits: `max_depth` (`bjdata.hpp:31`),
  `need()` bounds checks (`bjdata_read.cpp:91`), counts checked against remaining bytes
  (`:771`, `:831`), dims overflow (`:646`).
- Hardening beyond jdai: UTF-8 validation of strings and keys, `max_depth` (default 256; debug builds need ~3 KiB stack per level),
  `max_alloc` budget, counts checked against the remaining input before reserving, dims
  overflow checks. `cargo fuzz` targets for decode and round-trip.
- `skip_value()` (port of `skip_bjdata`, `bjdata_read.cpp:1518`) and a lazy `JRef` navigator
  built on it (jdai has no lazy view; this part is new design): `get(key)`, `index(i)`, `iter()`, without building the tree.
- Locator header writer and reader: a fixed-width offsets table of top-level members, the
  JSON-Mmap idea (`jdi/include/jdai/mmap.hpp`), embedded as `_h`.
- Conformance: fixtures generated with `jdaiconv` from JSON inputs (`fixtures/bjdata/gen.sh`);
  jdai's own `tests/reference/led-bjdata` may also be reused (the user wrote jdai and cleared
  its code and fixtures for use). Round-trip tests:
  JSON → jdaiconv → .bjd → LoungeDB decode == serde_json decode; LoungeDB encode →
  jdaiconv decode == original.

### Phase 2: `revtree`, `collate` (≈2 weeks)
- `revtree`: port of `couch_key_tree` (merge, stem, get_all_leafs, get_key_leafs, find_missing,
  remove_leafs, count_leafs, fold), winner selection, `_revisions`, `open_revs` and
  conflict listings. Port the eunit tests in
  `src/couch/test/eunit/couch_key_tree_tests.erl` one-to-one, plus proptest
  (merge is commutative and idempotent; stem keeps the leaves).
- Tree shape follows `couch_key_tree.erl`: a forest of `(start_pos, Node)`, with siblings
  sorted by key. Exported functions to port (`:50-64`): `merge` (`:87`), `find_missing`
  (`:211`), `remove_leafs` (`:247`), `get_all_leafs(_full)` (`:367`/`:383`), `get_key_leafs`,
  `get_full_key_paths`, `stem` (`:477`, `stem_path` `:593`), `count_leafs`, `fold`, `map`,
  `mapfold`, `multi_merge`.
- Rev type: `Rev { pos: u64, id: RevId }` where `RevId` is either `Md5([u8;16])` (32-hex form)
  or `Opaque(Box<[u8]>)`. Non-hex revs are legal and must round-trip
  (`couch_doc.erl:76-84, 191-197`). Ordering compares raw bytes, which equals lowercase-hex
  order for md5 ids.
- Winner (`couch_doc.erl:404-422`): sort leaves descending by `(not deleted, pos, rev id)`.
  The same order produces `_conflicts` and `_deleted_conflicts`.
- New rev ids for interactive edits: `pos+1 - md5(canonical BJData of [deleted, prev_pos,
  prev_rev, body, [(att_name, type, md5)...]])`. This mirrors the *inputs* of
  `couch_db.erl:1302-1327` but not Erlang term_to_binary, which the protocol doesn't need:
  replication copies revs unchanged.
- Defaults: `revs_limit` 1000, `purge_infos_limit` 1000 (`couch_bt_engine_header.erl:70,74`).
- `collate`, following `couch_ejson_compare.erl` (`less_erl` `:107-146`) and the NIF
  `src/couch/priv/couch_ejson_compare/couch_ejson_compare.c`:
  - Type order is null < false < true < numbers (by value) < strings < arrays (element-wise,
    shorter prefix first) < objects (key then value pairwise, in stored order, fewer first).
  - View strings and object keys use ICU root collator UCA/DUCET, tertiary, default attributes
    (`ucol_open("")`, `:101`), via icu_collator root locale. View rows sort by (key, doc_id).
  - `options.collation = "raw"` views use Erlang term order (`couch_mrview_util.erl:1309`):
    a separate comparator.
  - `_all_docs`/`by_id`/`_changes` doc ids use raw UTF-8 byte order (redb default).
  - `encode_key(&JValue) -> Vec<u8>`: memcmp-ordered encoding (type tag; order-preserving
    number encoding; ICU sort key bytes + 0x00 terminator for strings; recursive arrays and
    objects with terminators), and the original key stored in the value for output. Golden
    tests: port the key lists from `test/elixir/test/view_collation_test.exs` and
    `view_collation_raw_test.exs`, plus a proptest that `encode_key` order matches the
    comparator order.

### Phase 3: `storage`, `db`, `changes`, minimal `http` (≈5 weeks): **first usable server**
- `storage`: `trait KvStore { begin_read(), begin_write(), range(), get(), put(), delete() }` over
  redb. Keep the trait narrow so an append-only B+tree backend can be added later.
- `db`:
  - One writer task per database (mpsc queue, batching `update_docs` the way
    couch_db_updater groups writes). Readers use redb snapshots.
  - `update_docs(docs, opts{new_edits, all_or_nothing})`: interactive edits (conflict check
    against the leaf rev) and replicated edits (merge paths).
  - `validate_doc_update` hook (wired in Phase 5), `revs_limit` stemming, max doc size, purge,
    `_local` docs, `_security`, compaction (copy live revs into a new redb file, swap atomically).
- `changes`: `tokio::sync::broadcast` per db for update events.
  - Sequences: CouchDB even on one node emits `"<sum>-<base64url(opaque)>"`
    (`fabric_view_changes.erl:420-424`). LoungeDB emits `"<n>-<base64url(bjdata{v:1,seq:n})>"`,
    with the numeric prefix increasing. The format is versioned so Phase 8 can put a shard
    vector there.
  - `since` accepts an integer, `"0"`, `"now"`, or any string. An undecodable seq rewinds
    to 0 instead of failing, like `unpack_seqs` (`:537-552`). The `Last-Event-ID` header
    overrides `since` (`chttpd_db.erl:2414`).
  - Styles `main_only`/`all_docs`; `include_docs`, `conflicts`, `filter=_doc_ids|_selector|_design`;
  feeds normal, longpoll, continuous, eventsource; heartbeat and timeout.
- `http` (axum): `/`, `/_up`, `/_uuids`, `/_all_dbs`, `/_dbs_info`, PUT/GET/HEAD/DELETE `/{db}`,
  `/{db}` POST, `/{db}/{docid}` (GET with rev, revs, revs_info, open_revs, conflicts,
  deleted_conflicts, latest, local_seq, meta, atts_since, attachments), PUT/DELETE/COPY,
  `_all_docs` (GET/POST, keys, startkey/endkey, inclusive_end, descending, skip, limit,
  include_docs, update_seq), `_bulk_docs`, `_bulk_get`, `_revs_diff`, `_missing_revs`,
  `_changes`, `_local/*`, `_local_docs`, `_ensure_full_commit`, `_security`, `_revs_limit`,
  `_compact`, `_purge`. CouchDB error JSON (`{"error":..,"reason":..}`) and status codes; ETags.
- Handlers are modeled on `src/chttpd/src/chttpd_db.erl` `db_req` clauses (`:690-1133`),
  `db_doc_req` (`:1199-1421`) and `db_attachment_req` (`:1860`, `:1978`). Default limits
  from `rel/overlay/etc/default.ini`: `max_document_size` 8000000 (`:81`), but **tiled
  NdArrays and attachments are excluded from this limit**; it applies to the BJData body
  minus tiles. `max_attachment_size` 1 GiB (`:84`), `default_security = admin_only` (`:48`).
- Replication endpoints both directions need, from `couch_replicator_api_wrap.erl`: db info,
  `PUT /db` (create_target), `_changes` (style=all_docs, heartbeat, feed=normal|continuous),
  `_changes?limit=0`, `_ensure_full_commit`, `_revs_diff`, `_bulk_get` (and fallback
  `GET doc?revs=true&open_revs=[..]&latest=true` as `multipart/mixed`), `_bulk_docs
  new_edits=false`, `PUT doc?new_edits=false` as `multipart/related`, GET/PUT `_local/<repid>`.
- Admin party off by default. A temporary single-admin basic auth from config until Phase 6.
- Attachments (inline base64, standalone PUT/GET with Range, `multipart/related` doc+atts,
  `multipart/mixed` for open_revs). Stored as blobs, md5 digest reported as `md5-<b64>`.
  Compression of compressible types (gzip, as CouchDB's default config does).

Gate: replication **from** and **to** a real CouchDB 3.x works with this server as target or
source (CouchDB runs the replication). PouchDB syncs both ways.

### Phase 4: NeuroJSON features (≈3 weeks)
- `blobstore`: sha256-addressed chunks, refcounts updated in the same write transaction as
  the body, GC during compaction.
- Tiling of large NdArrays on write. Read paths:
  - Default JSON: rebuild a JData-annotated object (`_ArrayZipData_` base64 of the
    original-codec stream). Exact jdai/jsonlab compatibility is tested with `jdaiconv`.
  - `Accept: application/bjdata` (or `?format=bjdata`) for doc GET, `_all_docs?include_docs`,
    `_bulk_get` and `_find` returns BJData bytes directly.
- Extensions under a namespaced prefix to avoid clashing with CouchDB:
  - `GET /{db}/{doc}/_jpath/$.meta.subject`: one member via the locator header.
  - `GET /{db}/{doc}/_region/$.image?r=0:32,0:32,0:32`: decompresses only the tiles the
    region touches.
  - `PATCH /{db}/{doc}/_region/$.image?rev=...`: writes a new revision that reuses every
    unchanged tile (copy-on-write).
- Benchmarks (criterion + a load script): doc write/read throughput for JSON and BJData;
  region read vs full read on a 256 MiB volume; storage size compared with CouchDB holding
  the same data.

### Phase 5: `js`, `views`, `mango` (≈5 weeks)
- `js`: an rquickjs runtime pool (one runtime per worker, a context per ddoc, recycled), with a
  memory limit (`[quickjs] memory_limit_bytes`) and an interrupt-handler timeout.
  - Reuse CouchDB's query-server JS (Apache-2.0) unchanged: bundle `share/server/*.js`
    (`util.js`, `state.js`, `views.js`, `filter.js`, `validate.js`, `render.js`,
    `mimeparse.js`, `rewrite_fun.js`, `loop.js`) the way `src/couch_quickjs/build_js.escript:52-67`
    does, but replace `dispatch-quickjs.js` with a small shim. The shim exposes a
    `loungedb_dispatch(cmdJSON) -> respJSON` function that runs the `loop.js` dispatch table
    (`:126-135`: `reset`, `add_fun`, `add_lib`, `map_doc`, `reduce`, `rereduce`, `ddoc` →
    `views|filters|validate_doc_update|updates|shows|lists|rewrites`). Commands then cross
    in-process instead of over a stdin pipe, but the protocol is identical, so behaviour
    matches CouchDB's.
  - The Rust side mirrors `src/couch/src/couch_query_servers.erl` (`add_fun` `:45`, `add_lib`
    `:62`, `map_doc` `:74`, `rereduce` `:176`).
  - Show/list/rewrite are deprecated: wire them last.
- `views`: incremental indexer driven by `by_seq` since the index's update_seq. Sorted by
  `collate::encode_key`. Query params: key, keys, startkey/endkey(_docid), inclusive_end,
  descending, skip, limit, group, group_level, reduce, include_docs, conflicts, update
  (true/false/lazy), stable, update_seq, sorted. Built-in reduces in Rust, following
  `couch_query_servers.erl:195-219` and `finalize` `:99-103`: `_sum` (numbers and arrays of
  numbers), `_count`, `_stats`, `_approx_count_distinct` (HyperLogLog), plus `_top_N`,
  `_bottom_N`, `_first`. Error texts from `:32-39`; `reduce_limit` checks
  (`default.ini:611-622`). Reduce values are cached per B+tree node
  only if needed. Phase-5 default: compute reduces at query time over the range, optimize
  later. View compaction and cleanup (`_view_cleanup`).
- `mango`: selector parser (`$eq $ne $gt $gte $lt $lte $exists $type $in $nin $size $mod
  $regex $and $or $nor $not $all $elemMatch $allMatch $keyMapMatch $beginsWith`), matcher
  over `JRef` (lazy BJData), `_index` (json type; text/nouveau out of scope), index selection
  matching CouchDB's rules, `_find` (fields, sort, limit, skip, bookmark, use_index,
  execution_stats), `_explain`. Port tests from `src/mango/test/*.py` by pointing them at LoungeDB.
- Design-doc handling: `_design/*` docs, `_info`, `_view/*`, `language: query`.

### Phase 6: `auth`, `replicator`, server polish (≈4 weeks)
- `auth`: `_users` db with pbkdf2-sha256 password hashing (CouchDB format), Basic, Cookie
  (`_session`, `AuthSession` HMAC), JWT (`jwt_keys` config), proxy auth optional; server
  admins in config; `_security` members and admins per db; validate_doc_update for `_users`;
  `_config` read/write for admins.
- `replicator`: client implementing CouchDB's protocol. The replication id follows the
  inputs of CouchDB's version 4 (`couch_replicator_ids.erl:41,85-133`: server uuid, source,
  target, filter/doc_ids/selector, `winning_revs_only`, `since_seq`, `+continuous`,
  `+create_target`). The id is local to the replicator, so an exact hash match isn't
  required. Checkpoint docs `_local/<rep_id>` hold `session_id`, `source_last_seq`,
  `replication_id_version`, `history` (`couch_replicator_scheduler_job.erl:890-915`), and on
  resume the source and target checkpoints are compared by session_id (`:1050-1104`);
  `_changes` → `_revs_diff` → `_bulk_get` (fallback open_revs) → `_bulk_docs new_edits=false`
  + attachments). `POST /_replicate`, `_replicator` db, `_scheduler/jobs`, `_scheduler/docs`,
  continuous and one-shot, filters and selectors, `doc_ids`, `since_seq`, retry and backoff.
- Server: CouchDB-style ini config (`default.ini` + `local.ini`, plus env overrides),
  `/_node/_local/_config`, `/_node/_local/_stats`, `/_node/_local/_system`, Prometheus
  metrics, `/_active_tasks`, `/_db_updates`, logs, graceful shutdown, `_up` health.

### Phase 7: compatibility hardening (ongoing, ≈3 weeks focused)
- Run CouchDB's Elixir suite (`test/elixir`) against LoungeDB. It's configured by
  `EX_COUCH_URL` (default `http://127.0.0.1:15984`, `test/elixir/lib/couch/http.ex:77`) and
  `EX_USERNAME`/`EX_PASSWORD` (default `adm`/`pass`), with `MIX_ENV=integration`, plus
  `--include test/config/suite.elixir --exclude test/config/skip.elixir` (`Makefile:248-257`).
  `compat/run-elixir.sh` starts LoungeDB on port 15984 with admin `adm:pass`, then runs mix with
  our own exclude file `compat/skip-loungedb.elixir`.
  - Core target set (from Phase 3 on, growing per phase): basics, all_docs, bulk_docs,
    conflicts, rev_stemming, changes, local_docs, attachments*, uuids, view*, reduce*,
    view_collation*, security_validation, users_db, cookie_auth, replication, mango/*.
  - Skipped: cluster_with/without_quorum, reshard_*, partition_*, search/dreyfus/nouveau,
    erlang_views, coffee, proxyauth, disk_monitor. jwtauth stays skipped until Phase 6.
  - Track the pass rate per file in `docs/compat-matrix.md`.
- PouchDB's HTTP-adapter test suite against LoungeDB.
- Fuzz the HTTP layer (request smuggling, huge headers, malformed multipart) and BJData.

### Phase 8: clustering (late, design-level only)
- Shards: `q` shards per db (hash of doc_id with CouchDB's crc32 ranges), each shard an
  ordinary LoungeDB `db` instance. Node membership in a `_nodes` db; shard map in `_dbs`,
  mirroring `mem3`.
- Coordinator (`fabric` equivalent): fan out to `n` replicas, quorum `r`/`w`, merge results
  (k-way merge for `_all_docs` and views, min-seq vectors for `_changes`). The opaque seq
  format becomes a real encoded vector, which the earlier opaque handling already allows.
- Internal RPC over a persistent connection (tonic/gRPC or a custom framed protocol), with
  internal replication (`mem3_sync`) for anti-entropy, using the Phase 6 replicator core.
- Shard moves and resharding: only after everything above is stable.

---

## What happens first after approval
This plan is many months of work. The first implementation session does:
1. Phase 0: create `/drives/bixi1/users/fangq/git/Project/github/loungedb` (git init, workspace,
   all crate stubs compiling, CI, `docs/compat-matrix.md` seeded from the endpoint inventory above).
2. Phase 2 `revtree`: the full port with the key-tree eunit tests. It has no dependencies, it is
   the highest-risk logic, and it is the fastest to validate.
3. Phase 1 `bjdata` decoder plus round-trip tests against `jdaiconv` (encoder next session).
Each later phase is a separate session, which starts by re-reading this plan.

## Key risks and mitigations
- **Revision trees and `new_edits=false` semantics**: replication bugs are subtle. Mitigate
  with a direct port of the key-tree tests, proptest, and replication round-trips against real
  CouchDB in CI (a docker `couchdb:3` service).
- **Collation fidelity**: ICU4X versus the ICU version CouchDB uses may differ on edge cases.
  Golden tests; document any differences.
- **redb single-writer throughput**: one writer per database (not per server) plus batching.
  Benchmark in Phase 3. Keep `KvStore` narrow so an append-only backend can replace redb.
- **Large-number fidelity**: `arbitrary_precision` keeps the original number text. BJData
  stores `H` for numbers that don't fit; check JSON → BJData → JSON round-trips byte for byte
  on numbers.
- **Scope creep**: show/list/rewrite, `_nouveau`/`_search`, partitioned dbs and
  `_reshard` are excluded unless needed later; each is listed as "won't do yet" in the
  compatibility matrix.

## Verification
- Per crate: `cargo test -p <crate>`; workspace: `cargo test --workspace`,
  `cargo clippy --workspace -- -D warnings`, `cargo fuzz run bjdata_decode` (time-boxed in CI).
- BJData conformance: `fixtures/gen.sh` (calls `jdaiconv` from the jdi build) plus round-trip
  tests in both directions.
- Server smoke test: `cargo run -p server -- --config dev.ini`, then
  `curl -X PUT admin:pw@localhost:5984/db`, PUT/GET a doc, `_changes`, `_all_docs`.
- Interop: `docker run couchdb:3`; `POST /_replicate` in both directions between CouchDB and
  LoungeDB, then compare `_all_docs?include_docs=true&conflicts=true` on both sides.
- CouchDB suite: `compat/run-elixir.sh`, i.e. in
  `/drives/bixi1/users/fangq/git/Temp/couchdb`:
  `EX_COUCH_URL=http://127.0.0.1:15984 EX_USERNAME=adm EX_PASSWORD=pass MIX_ENV=integration
  mix test --include test/elixir/test/config/suite.elixir --exclude <LoungeDB skip file>`
  (needs Elixir/mix installed). The same suite run against real CouchDB (`make elixir`) is
  the baseline.
- NeuroJSON: store a NIfTI-derived JData doc via jsonlab/jdai Python, fetch it as JSON and
  BJData, read a 32³ region, PATCH a region, and confirm the new revision reuses all other tiles
  (blob count grows only by the changed tiles).
