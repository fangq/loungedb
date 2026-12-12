![LoungeDB](https://neurojson.org/wiki/upload/neurojson_banner_long.png)

# LoungeDB: a CouchDB-compatible document database in Rust, with BJData storage and N-D arrays read and written by region

- **Copyright:** (C) 2026 Qianqian Fang \<q.fang at neu.edu\>
- **License:** Apache License 2.0; see LICENSE and NOTICE
- **Version:** 0.1.0
- **Github:** https://github.com/fangq/loungedb
- **Related:** [NeuroJSON](https://neurojson.org), [BJData](https://neurojson.org/bjdata),
  [JData](https://neurojson.org/jdata), [jdai](https://github.com/NeuroJSON/jdai)
- **Acknowledgement:** This project is part of the [NeuroJSON project](https://neurojson.org)
  supported by US National Institute of Health (NIH)
  grant [U24-NS124027](https://reporter.nih.gov/project-details/10308329)

[![CI](https://github.com/fangq/loungedb/actions/workflows/ci.yml/badge.svg)](https://github.com/fangq/loungedb/actions/workflows/ci.yml)

## Table of Contents

- [What's New](#whats-new)
- [Introduction](#introduction)
- [Features](#features)
- [API beyond CouchDB](#api-beyond-couchdb)
- [Installation](#installation)
- [Getting started](#getting-started)
- [Storing and reading N-D arrays](#storing-and-reading-n-d-arrays)
- [Access levels](#access-levels)
- [Indexing `_DataLink_` URLs](#indexing-_datalink_-urls)
- [Searching views](#searching-views)
- [Full-text search](#full-text-search)
- [Writing part of a document](#writing-part-of-a-document)
- [Change hooks](#change-hooks)
- [Aggregation](#aggregation)
- [Document times](#document-times)
- [Folders](#folders)
- [Original files](#original-files)
- [Bundles](#bundles)
- [Snapshots](#snapshots)
- [Document sizes](#document-sizes)
- [Usage counts](#usage-counts)
- [Configuration](#configuration)
- [Compatibility with CouchDB](#compatibility-with-couchdb)
- [Performance](#performance)
- [Design](#design)
- [Testing](#testing)
- [Contribution and Feedback](#contribution-and-feedback)
- [Acknowledgement](#acknowledgement)

## What's New

### LoungeDB 0.1.0

- **First release** — one server, written in Rust, that answers CouchDB 3's HTTP API and
  replication protocol: documents and revisions, attachments, `_changes`, views (JavaScript
  map/reduce), Mango (`_find`, `_index`), users and `_security`, validation functions, show,
  list and update functions, the replicator and its scheduler, and clustering (shards, copies
  on several nodes, shard moves and splits). CouchDB's own Elixir test suite passes in full
  (572 of 572), as do PouchDB's suites; CouchDB 3 and LoungeDB replicate with each other both
  ways; Fauxton, CouchDB's web interface, runs on it unchanged.
- **BJData storage** — documents are stored as [BJData](https://neurojson.org/bjdata), the
  binary JSON of the NeuroJSON project, and documents can be written and read as BJData
  instead of JSON (`Content-Type`/`Accept: application/bjdata`), typed N-D arrays as binary.
- **N-D arrays by region** — [JData](https://neurojson.org/jdata) arrays stored in tiles are
  kept tile by tile, each tile named by its content; `GET /{db}/{doc}/_region/{path}?r=...`
  decodes only the tiles a region meets, and `PUT` writes a region as a new revision that
  shares every unchanged tile with the old one. `GET /{db}/{doc}/_jpath/{path}` reads one
  member of a document without decoding the rest.
- **Fast** — measured against CouchDB 3.5.3 on the same machine: 10-25 times as many
  document reads, listings and view queries per second, 60-120 times for reduces and Mango
  queries, 3.4 times the single-document writes and twice the bulk-write throughput; a volume stored the same way reads 2.6-3 times
  faster, and 100 times faster as BJData than as a JSON list on CouchDB. See
  [Performance](#performance).
- **Small files** — values compressed at rest, and large ones kept byte for byte in an
  append-only value log beside the B-tree: array data takes about two thirds of CouchDB's
  space.
- **Compaction alongside reads and writes, and by itself** — after CouchDB's smoosh, with its
  channels and settings.
- **Aggregation** — `POST /{db}/_aggregate` runs MongoDB's aggregation pipeline, every stage
  but `$out`/`$merge`/`$densify`/`$geoNear`: `$group`, `$lookup` and `$graphLookup` across
  databases, `$setWindowFields`, `$facet`, `$bucket`, and full-text `$search`/`$searchMeta`
  in Atlas Search's syntax. Pipelines can be kept in design documents
  (`/_design/{ddoc}/_aggregate/{name}`), and `_aggregate/_explain` shows the plan.
- **Full-text search in the server** — CouchDB's `_search` and `_nouveau` and Mango `text`
  indexes, answered by tantivy with no Java service, plus search over a view's rows
  (`/_design/{ddoc}/_view/{view}/_search`).

## Introduction

LoungeDB is a document database that serves the HTTP API of
[Apache CouchDB](https://couchdb.apache.org) 3, so that the tools made for CouchDB work with it
unchanged: curl, PouchDB, nano, Fauxton, CouchDB's own replicator, and the NeuroJSON tools
([jsonlab](https://github.com/NeuroJSON/jsonlab), [jdai](https://github.com/NeuroJSON/jdai))
that read and write CouchDB databases. It is written from scratch in Rust: one binary, no
Erlang runtime, no other service to run.

It was made for data like [NeuroJSON](https://neurojson.org)'s: JSON documents that carry
large N-D arrays (MRI volumes, meshes, time series) as JData annotations. CouchDB stores such
an array as base64 text inside the document, or as an opaque attachment; either way, reading a
slice means reading the whole thing, and changing a voxel means writing the whole thing again.
LoungeDB understands the arrays. A volume sent as a chunked JData array, for instance

```json
{"subject": "sub-01",
 "vol": {"_ArrayType_": "single", "_ArraySize_": [128, 128, 128], "_ArrayZipType_": "zstd",
         "_ArrayShuffle_": 4, "_ArrayChunks_": [32, 32, 32],
         "_ArrayZipData_": ["KLUv/WQAgFWU...", "KLUv/WQAgF2F...", "..."]}}
```

is stored with each of its 64 tiles apart, as binary, named by its SHA-256. Reading a 40³ block
decodes the 8 tiles it meets; writing one changes those tiles and shares the other 56 with the
previous revision. The document reads back exactly as it was written, as JSON or as BJData, so
that clients that know nothing of tiles see an ordinary CouchDB document.

What CouchDB does, LoungeDB does the same way, down to its error messages, its revision
trees and its collation, and this is checked against CouchDB's and
PouchDB's own test suites, against a running CouchDB 3, and through Fauxton (see
[Testing](#testing)).

## Features

**CouchDB, as clients see it**

- Documents, revisions and conflicts as CouchDB keeps them: revision trees ported from
  `couch_key_tree`, `new_edits=false`, `_revs_diff`, `_bulk_get`, `open_revs`, `_purge`,
  `_revs_limit`, `_local` documents.
- Attachments: inline, standalone, multipart (`multipart/related` and `multipart/mixed`),
  `Range` requests, gzip-encoded at rest for compressible types as CouchDB stores them.
- `_changes`: normal, longpoll, continuous and eventsource feeds, filters (`_doc_ids`,
  `_selector`, `_design`, `_view`, JavaScript), `include_docs`, `style=all_docs`.
- Views: JavaScript map/reduce in QuickJS (the engine CouchDB 3.4+ offers), the built-in
  reduces (`_sum`, `_count`, `_stats`, `_approx_count_distinct`), ICU collation, every query
  option; show, list and update functions with CouchDB's own `render.js`.
- Mango: `_find`, `_index` (json indexes), `_explain`, with CouchDB's index selection.
- Security: server admins, the `_users` database (PBKDF2 with SHA-1 to SHA-512), cookie,
  Basic, JWT and proxy authentication, `_security` members and admins, `validate_doc_update`,
  lockouts after failed logins.
- Replication: `_replicate` and the `_replicator` database, one-shot and continuous, filters,
  selectors, `doc_ids`, checkpoints; `/_scheduler/jobs` and `/_scheduler/docs`.
- Clustering: databases of `q` shards with `n` copies over several nodes, quorum reads and
  writes, internal replication, shard moves by editing the shard map, `/_reshard` splits.
- Operations: `/_node/{node}/_config` (CouchDB's ini files, changed at runtime), `_stats`,
  `_prometheus`, `/_active_tasks`, `/_db_updates`, `/_membership`, `/_cluster_setup`, and
  Fauxton at `/_utils`.

**Beyond CouchDB** (every endpoint and parameter in one table:
[API beyond CouchDB](#api-beyond-couchdb))

- **BJData in and out**: `Content-Type: application/bjdata` on writes (documents,
  `_bulk_docs`, request bodies), `Accept: application/bjdata` on reads (documents, `_all_docs`,
  `_bulk_get`, `_find`, view results). Typed arrays travel as binary: a 128³ volume of floats
  is 8 MiB, not 16 MB of decimal text or 11 MB of base64.
- **`_region`**: a box of an N-D array (`?r=10:42,0:64,5`) read as raw bytes
  (`Accept: application/octet-stream`, the type and size in `X-JData-*` headers), as BJData or
  as JData-annotated JSON, or written as a new revision. Only the tiles the box meets are
  decoded; decoded tiles are cached by content.
- **`_jpath`**: one member of a document by a JSON-Mmap path (`$.meta.subject`,
  `$.vol._ArraySize_[2]`), read from the stored BJData without decoding the rest.
- **Copy-on-write tiles**: a revision that changes some tiles of an array shares the others
  with every revision and document that holds them; equal attachments are stored once too.
- **Compression at rest**: document bodies of 1 KiB or more and data chunks are
  zstd-compressed when that saves a tenth or more; incompressible data is recognized from a
  4 KiB probe and stored as it is. Bodies of 64 KiB or more are compressed member by member
  (a large member alone, smaller ones in chunks of about 128 KiB), so a query that reads a
  few fields of a large document decompresses only those; compaction converts bodies stored
  before. Over the OpenNeuro digests: a `_find`/`_aggregate` over one field of every digest
  9× faster, `_jpath` 5×, for 26% more disk than one piece per body.
- **Fast view builds over large documents**: map functions run on several threads (up to
  8, or `LOUNGEDB_VIEW_THREADS`, shared by all view updates at once, and fewer for small
  updates). A large document's members are parsed only when a map
  reads them, as JSON written straight from the stored bytes. Over 2.67 GB of OpenNeuro
  digests a one-field view builds in 0.4-1.2 s, against 31 s before and 27 s in CouchDB
  ([measurements](docs/performance.md#building-views-over-large-documents)).
- **Built-in `_DataLink_` index**: a view with `"map": "_datalinks"` (or the unchanged
  source of pyjdata's `qq/view_links.js`) indexes every `_DataLink_` URL of a document in
  Rust, with the same rows as the JavaScript; 1.2 million links build in 10.9 s against
  18.7 s.
- **Full-text search, in-process**: CouchDB's `_search` (Clouseau's API) and `_nouveau`,
  with Lucene's query syntax, analyzers, sorting, bookmarks, facet counts and ranges,
  drill-down, groups and highlights, answered by [tantivy](https://github.com/quickwit-oss/tantivy)
  inside the server instead of a separate Java service. Over the OpenNeuro digests an index
  builds in 1.1 s and answers in under 4 ms. Mango `text` and `nouveau` indexes and `$text`
  work too, and a view's rows can be searched by their keys and values
  (`/{db}/_design/{ddoc}/_view/{view}/_search`, LoungeDB): the 1.2 million rows of a
  `_datalinks` view index in 11 s, then answer in milliseconds
  ([Full-text search](#full-text-search)).
- **Writing part of a document**: `PATCH /{db}/{doc}` with a JSON Patch (RFC 6902, plus an
  `incr` counter) or a JSON Merge Patch (RFC 7386), or `PUT`/`DELETE` one member at
  `/{db}/{doc}/_jpath/{path}`; without a `rev`, it applies to the current revision
  ([Writing part of a document](#writing-part-of-a-document)).
- **Change hooks**: a design document's `hooks` send matching changes (a Mango selector,
  an optional JavaScript transform) to a URL as they happen, at least once, resuming after
  restarts and retrying failures ([Change hooks](#change-hooks)).
- **Aggregation**: `POST /{db}/_aggregate` runs MongoDB's pipeline over a database: 27
  stages (`$match`, `$group`, `$unwind`, `$lookup`, `$graphLookup`, `$unionWith`,
  `$setWindowFields`, `$facet`, `$bucket`, ...), all of MongoDB's accumulators and most
  of its expression operators, and full-text `$search`/`$searchMeta` over search indexes
  or a view's rows. It reads through `_find`'s indexes, and only the fields it names. A
  pipeline that needs whole documents reads them on several threads and runs its first
  per-document stages as they arrive. Pipelines can be named in design documents
  (`GET /{db}/_design/{ddoc}/_aggregate/{name}`), and `POST /{db}/_aggregate/_explain`
  shows the plan ([Aggregation](#aggregation)).
- **Group commit**: concurrent writers share one transaction and one disk sync, as
  `couch_db_updater` gathers the updates waiting for it.
- **Per-document readers**: documents for named users or roles only within a database
  (embargoed datasets), hidden from everyone else in every listing
  ([Access levels](#access-levels)).
- **Access levels**: public read-only, listed readers, members, or admins only, set with
  `PUT /{db}/_access` or on a web page at `/_access`
  ([Access levels](#access-levels)). CouchDB has only members, who both read and write.
- **`_find` on views**: Mango selectors over a view's rows, with named key items
  (`{"age": {"$gte": 30}, "sex": "F", "visits": {"$gt": 5}}` on `emit([age, sex, visits])`),
  bookmarks, fields and sort ([Searching views](#searching-views)).
- **Search across databases**: `POST /_find` runs one Mango query, or one view `_find`,
  over many databases (`"dbs": ["study*"]`), only those the user may read
  ([Searching views](#searching-views)).
- **Folders**: ids as paths (`study1/sub-01/T1w`), addressed as `/{db}/_tree/study1/sub-01/T1w`,
  listed folder by folder with document counts, filtered by folder in `_find`, `_changes` and
  `_all_docs`, and moved or deleted whole ([Folders](#folders)).
- **Original files from a content store**: a dataset digest's `_DataLink_`s and `manifest.tsv`
  index its files by content hash. `/{db}/{doc}/_raw/<path>` serves them from a store
  outside the database, or redirects to where they live ([Original files](#original-files)).
- **Selective downloads**: `/{db}/{doc}/_bundle` packs the files picked by path, pattern or
  metadata into one zip, or lists them for a download manager ([Bundles](#bundles)).
- **Snapshots for citation (DOIs)**: `POST /{db}/{doc}/_snapshot` freezes a digest and its
  file list, with an identifier anyone can check with `sha256sum`
  ([Snapshots](#snapshots)).
- **Document sizes**: `/{db}/{doc}/_size` gives a document's body, attachments and array data,
  as data and as stored; `sizes=true` on listings; `/{db}/_sizes` lists the largest
  ([Document sizes](#document-sizes)).
- **Usage counts**: reads, writes and downloads per database, document and attachment,
  and view and `_find` queries, in totals and by day, with replication counted apart; open to
  readers, the public or admins only ([Usage counts](#usage-counts)).
- **Document times**: when each document was created and each revision written, and when
  each change happened, on request (`?times=true`), with `_changes?since_time=`
  ([Document times](#document-times)). CouchDB keeps no times.
- **Compaction alongside reads and writes, started by itself** after CouchDB's smoosh
  (`[smoosh]`), with progress in `/_active_tasks`.

## API beyond CouchDB

Everything CouchDB serves, LoungeDB serves the same way; these are the additions. `{db}`,
`{doc}` and `{ddoc}` as in CouchDB's API (`{ddoc}` without `_design/`); `{path}` a JSON-Mmap
path (`$.a.b[2]`) or a folder path (`sub-01/anat/`) as the row says.

**N-D arrays and parts of documents**

| request | what it does | see |
|---|---|---|
| `Content-Type: application/bjdata` on writes; `Accept: application/bjdata` on reads | documents, `_bulk_docs`, `_all_docs`, `_bulk_get`, `_find` and views in BJData, typed arrays as binary | [N-D arrays](#storing-and-reading-n-d-arrays) |
| `GET /{db}/{doc}/_region/{path}?r=0:32,:,5` | a box of an N-D array, decoding only the tiles it meets (raw bytes, BJData or JSON) | [N-D arrays](#storing-and-reading-n-d-arrays) |
| `PUT /{db}/{doc}/_region/{path}?r=...&rev=` | writes a box: a new revision sharing every untouched tile | [N-D arrays](#storing-and-reading-n-d-arrays) |
| `GET /{db}/{doc}/_jpath/{path}` | one member, read without decoding the rest | [N-D arrays](#storing-and-reading-n-d-arrays) |
| `PUT`/`DELETE /{db}/{doc}/_jpath/{path}` (`?create=true`) | writes or removes one member as a new revision | [Writing part of a document](#writing-part-of-a-document) |
| `PATCH /{db}/{doc}` | JSON Patch (RFC 6902, plus `incr`) or JSON Merge Patch (RFC 7386); without `rev`, on the current revision | [Writing part of a document](#writing-part-of-a-document) |

**Querying and search**

| request | what it does | see |
|---|---|---|
| `POST /{db}/_aggregate` (`GET ?pipeline=`) | MongoDB's aggregation pipeline: 27 stages, `$lookup` across databases, `$search`/`$searchMeta` | [Aggregation](#aggregation) |
| `POST /{db}/_aggregate/_explain` | the `_find` plan and fields read that feed a pipeline, and the stages after | [Aggregation](#aggregation) |
| `GET\|POST /{db}/_design/{ddoc}/_aggregate/{name}` | a pipeline kept in the design document's `aggregations`, with `vars` | [Aggregation](#aggregation) |
| `POST /{db}/_design/{ddoc}/_view/{view}/_find` | Mango selectors over a view's rows (`key_names`), bookmarks, fields, sort, `$text` | [Searching views](#searching-views) |
| `GET\|POST /{db}/_design/{ddoc}/_view/{view}/_search?q=` | full-text search of a view's rows by `key`, `key.N`, `value.field`, `id` | [Full-text search](#full-text-search) |
| `POST /_find` (`"dbs": ["study*"]`, optional `"view"`) | one Mango or view query over many databases, those the user may read | [Across databases](#across-databases) |
| `"map": "_datalinks"` in a view | the built-in `_DataLink_` index (same rows as NeuroJSON's `view_links.js`) | [`_DataLink_` URLs](#indexing-_datalink_-urls) |

`_search`, `_nouveau`, Mango `text`/`nouveau` indexes and `$text` are CouchDB's API, served
inside LoungeDB with no separate search service.

**Access and organization**

| request | what it does | see |
|---|---|---|
| `GET`/`PUT /{db}/_access` | access level: `public`, `readers`, `members`, `admin_only`, `open`; who may see usage counts | [Access levels](#access-levels) |
| `GET /_access` | a web page (or, as JSON, a list) of the databases and their levels | [Access levels](#access-levels) |
| `doc_readers` in `/{db}/_security` | documents visible only to named users or roles, in every listing | [Access levels](#access-levels) |
| `GET /{db}/_tree/{path}` (trailing `/` for a folder) | documents by path id; folder listings with counts | [Folders](#folders) |
| `POST /{db}/_tree/{folder}/` `{"move_to"}`; `DELETE ...?recursive=true` | moves or deletes a folder of documents | [Folders](#folders) |
| `folder=` on `_all_docs`, `_changes`, `_find`, view `_find` | only the documents under a folder | [Folders](#folders) |
| `GET /{db}/{doc}/_files/{path}` (`depth=`, `stats=true`) | a document's attachments as folders | [Folders of attachments](#folders-of-attachments) |
| `POST`/`DELETE /{db}/{doc}/_files/{folder}/` | moves or deletes a folder of attachments in one revision | [Folders of attachments](#folders-of-attachments) |
| `GET /{db}/{doc}?atts_under={folder}` | the document with only the attachments under a folder | [Folders of attachments](#folders-of-attachments) |

**Data management**

| request | what it does | see |
|---|---|---|
| `?times=true` on reads, `_all_docs`, `_bulk_get`, `_changes`; `_changes?since_time=` | when each document was created and modified; changes since a time (`-2h`) | [Document times](#document-times) |
| `GET /{db}/{doc}/_size`, `?sizes=true` on listings, `GET /{db}/_sizes?top=` | sizes of body, attachments, arrays and revisions, as data and as stored | [Document sizes](#document-sizes) |
| `GET /{db}/_stats`, `/{db}/{doc}/_stats` (`days=`, `top=`, `metric=`) | reads, writes and bytes per database, document and attachment; daily history | [Usage counts](#usage-counts) |
| `GET /{db}/{doc}/_raw/{path}` (`enc=`, `jpath=`, `region=&r=`, `local=true`) | the original files a digest lists, from a content store; inside JData encodings | [Original files](#original-files) |
| `GET /_cas/{algo}:{hex}`, `/io/cas.cgi?action=get&hash=` | a stored object by content hash | [Original files](#original-files) |
| `GET\|POST /{db}/{doc}/_bundle` (`paths=`, `include=`, `exclude=`, `selector`, `format=manifest\|aria2`) | many original files as one streamed zip, a JSON manifest, or an aria2 download list | [Bundles](#bundles) |
| `POST /{db}/{doc}/_snapshot` | an immutable, checkable version of a dataset and its file list | [Snapshots](#snapshots) |
| `GET /{db}/{doc}/_snapshots/{v}[/files.tsv\|/SHA256SUMS\|/_raw/...\|/_bundle\|/_verify]` | a snapshot, its files and its check | [Snapshots](#snapshots) |
| `GET /_snapshots/_pinned` | the store objects that snapshots keep (server admins) | [Snapshots](#snapshots) |
| `large=true` | a response past `[loungedb] max_inline_bytes` anyway | [Large responses](#large-responses) |

**Integration**

| request | what it does | see |
|---|---|---|
| `hooks` in a design document | matching changes sent to a URL (selector, JavaScript transform, HMAC signature), at least once | [Change hooks](#change-hooks) |
| `GET /{db}/_hooks`, `POST /{db}/_hooks/{ddoc}/{name}?since=now\|0` | each hook's state; moves where a hook resumes | [Change hooks](#change-hooks) |

## Installation

LoungeDB needs Rust 1.90 or newer (from [rustup](https://rustup.rs) or your system).

```shell
git clone https://github.com/fangq/loungedb.git
cd loungedb
cargo build --release
./target/release/loungedb --data ./data --admin admin:secret
```

It then serves `http://127.0.0.1:5984/`. The options:

```text
loungedb [--config FILE.ini]... [--data DIR] [--bind ADDR] [--admin NAME:PASSWORD]... [--log]
```

| option | default | what |
|---|---|---|
| `--data DIR` | `./data` | where the databases are kept |
| `--bind ADDR` | `127.0.0.1:5984` | address and port to listen on |
| `--admin NAME:PASSWORD` | none | a server admin (repeat for more; also `LOUNGEDB_ADMINS=a:pw,b:pw`). Without any, every request is an admin's (an "admin party", as in early CouchDB) |
| `--config FILE.ini` | none | CouchDB-style ini files, read in order (see [Configuration](#configuration)) |
| `--log` | off | log every request |

Fauxton, CouchDB's web interface, is built from its source (the version CouchDB pins) in a
Docker container, and is then served at `http://127.0.0.1:5984/_utils/`:

```shell
scripts/build-fauxton.sh          # into share/www (or [chttpd] docroot)
```

## Getting started

Everything works as with CouchDB:

```shell
H=http://admin:secret@127.0.0.1:5984
curl -X PUT $H/scans                                           # a database
curl -X PUT $H/scans/sub-01 -H 'Content-Type: application/json' \
     -d '{"site": "boston", "age": 31, "modality": "T1w"}'    # a document
curl $H/scans/sub-01                                           # read it
curl -X POST $H/scans/_index -H 'Content-Type: application/json' \
     -d '{"index": {"fields": ["age"]}}'                       # a Mango index
curl -X POST $H/scans/_find -H 'Content-Type: application/json' \
     -d '{"selector": {"age": {"$gt": 30}}}'                   # a query that uses it
curl "$H/scans/_changes?include_docs=true"                     # the changes feed
curl -X POST $H/_replicate -H 'Content-Type: application/json' \
     -d '{"source": "scans", "target": "http://admin:pw@couchdb:5984/scans", "create_target": true}'
```

PouchDB, nano, couchdb-python, jsonlab and the other CouchDB clients connect to it as they
connect to CouchDB.

## Storing and reading N-D arrays

A JData array in a document is stored apart from the document's other values: its payload
(`_ArrayZipData_`) is decoded from base64 and kept as binary. An array compressed in N-D tiles
(`_ArrayChunks_`, as jdai and jsonlab write them) is kept tile by tile, which is what makes
regions cheap. With [jdai](https://github.com/NeuroJSON/jdai)'s `jdaiconv`, for instance:

```shell
# a JSON document whose "vol" is a 3-D list of numbers -> a BJData document whose "vol" is
# an array in 32x32x32 tiles, zstd-compressed and byte-shuffled
jdaiconv -n -z zstd -s --chunks 32,32,32 scan.json scan.bjd

curl -X PUT $H/scans/sub-02 -H 'Content-Type: application/bjdata' --data-binary @scan.bjd
```

or, in Python, `jdai.save(doc, "scan.bjd", compression="zstd", shuffle=True, chunks="auto")`.
The same document sent as JSON (base64 payloads) is stored the same way.

Then:

```shell
# the whole document, as JSON (JData annotations, base64 payloads), as clients expect
curl $H/scans/sub-02

# the whole document as BJData: typed arrays and payloads as binary
curl $H/scans/sub-02 -H 'Accept: application/bjdata' -o sub-02.bjd

# one member, without decoding the rest
curl "$H/scans/sub-02/_jpath/\$.subject"                 # "sub-02"
curl "$H/scans/sub-02/_jpath/\$.vol._ArraySize_[2]"      # 128

# a region: start:end per dimension (end excluded), one index, or ':' for all of it
curl "$H/scans/sub-02/_region/\$.vol?r=32:64,32:64,32:64" \
     -H 'Accept: application/octet-stream' -o block.raw   # 32x32x32 values, row-major
#    X-JData-Type: double    X-JData-Size: 32,32,32    X-JData-Order: row
curl "$H/scans/sub-02/_region/\$.vol?r=64,:,:"            # one slice, as a JData array (JSON)

# write a region: a new revision, sharing every tile the region does not meet
curl -X PUT "$H/scans/sub-02/_region/\$.vol?rev=1-...&r=40:56,40:56,40:56" \
     -H 'Content-Type: application/octet-stream' --data-binary @patch.raw
```

A region write takes raw bytes of the array's type in its order (or a BJData typed array) and
answers with the new revision, as a document write does. Old revisions read as they were
(`?rev=`) until compaction, and replication carries the arrays to CouchDB as ordinary JData.

## Access levels

CouchDB's `_security` names a database's admins and members, and members both read and
write. LoungeDB adds read-only access, so these common settings need no validation function:

| level | who reads | who writes |
|---|---|---|
| `public` | everyone, without logging in | admins, and the users and roles in `write` |
| `readers` | the users and roles in `read` (and writers) | admins, and the users and roles in `write` |
| `members` | the users and roles in `write` | the same (CouchDB's members) |
| `admin_only` | admins | admins (CouchDB's default for a new database) |
| `open` | everyone | everyone (CouchDB's empty members) |

"Admins" are the server admins and the database's own admins (`admins`, kept as it is unless
given).

```sh
# anyone reads; server admins and bob write
curl -X PUT "$H/atlas/_access" -d '{"level": "public", "write": {"names": ["bob"]}}'
# ann and the "lab" role read; only admins write
curl -X PUT "$H/study1/_access" -d '{"level": "readers", "read": {"names": ["ann"], "roles": ["lab"]}}'
curl "$H/study1/_access"
# {"db":"study1","level":"readers","read":{"public":false,"names":["ann"],"roles":["lab"]},
#  "write":{"names":[],"roles":[]},"admins":{"names":[],"roles":[]}}
```

Open `http://127.0.0.1:5984/_access` in a browser for the same as a page: log in, pick a
database (the ones you administer are listed), choose a level, and list users and roles.
`GET /_access` with `Accept: application/json` gives that list.

The level is kept in `_security`: `public` and `readers` add a `readers` object there
(`{"public": true}`, or names and roles), and writers are the members. A reader who tries to
write gets 401 (anonymous) or 403, as a CouchDB validation function would answer. Readers may
still write `_local` documents, where replicators keep their checkpoints, so a public
database can be replicated from by anyone. Design documents, as in CouchDB, need a database
admin. The `_users` database keeps its own rules.

**Per-document readers** (embargoed datasets): with `"doc_readers": "<field>"` in
`_security`, a document whose field holds names (`["ann"]`) or `{"names": [...], "roles":
[...]}` is for those users and the database's admins only; documents without the field are
for every reader of the database.

```sh
curl -X PUT http://adm:pass@127.0.0.1:5984/openneuro/_security \
     -d '{"readers": {"public": true}, "doc_readers": "embargo_readers"}'
curl -X PUT http://adm:pass@127.0.0.1:5984/openneuro/ds009999 \
     -d '{"name": "Under review", "embargo_readers": {"roles": ["reviewers"]}}'
```

- For anyone else such a document is not there (404, as one that does not exist), in every
  form: the document, its attachments and members (`_jpath`, `_raw`, `_files`, ...), by
  folder path, through show and update functions, and to patch (a JSON Patch `test` would
  read it). It is left out of `_all_docs` (a `keys` row says `not_found`), `_changes`,
  `_bulk_get`, `_find` (before `limit` counts), view rows, view `_find`, search hits,
  folder listings, `_sizes` and usage top lists. Replicating from the database, a user gets
  the documents they may read.
- Only the readers field is read to decide, from the stored bytes.
- Reductions, and search `counts`, `ranges` and groups, would count the hidden documents
  in: they are for the database's admins (403 for others; `reduce=false` works).
- What still shows: `total_rows` and `offset` count every document, a view page can have
  fewer rows than `limit`, and folder names and counts include hidden documents. Writing is
  not restricted: who may write may write any document (members, as before).

## Indexing `_DataLink_` URLs

NeuroJSON's link index (pyjdata's `qq/view_links.js`) walks each document for `_DataLink_`
URLs. LoungeDB runs it in Rust when a view's map is `"_datalinks"` or that function's
source, unchanged, so a design document written for CouchDB keeps working on both:

```sh
curl -X PUT http://adm:pass@127.0.0.1:5984/openneuro/_design/qq \
     -d '{"views": {"links": {"map": "_datalinks"}}}'
curl 'http://adm:pass@127.0.0.1:5984/openneuro/_design/qq/_view/links?startkey=["ds000001"]&endkey=["ds000001",{}]'
```

Each URL (once per document, ignoring a `:$` path after it) gives a row
`[doc id, file suffix, size]` -> `{path, url, file, suffix, ref, algo, hash}`, in the order
and with the values the JavaScript gives. Reduces, queries and view `_find` work as on any
view.

## Searching views

A CouchDB view query selects one range of keys. With a composite key such as
`[age, sex, visits]`, it can't ask for "age 30 to 40, female, more than 5 visits".
`POST /{db}/_design/{ddoc}/_view/{view}/_find` takes a Mango selector instead:

```js
// the view: name its key's items
{"views": {"subjects": {
   "map": "function (d) { emit([d.age, d.sex, d.visits], d.site); }",
   "key_names": ["age", "sex", "visits"]}}}
```

```sh
curl -X POST "$H/study1/_design/q/_view/subjects/_find" -H 'Content-Type: application/json' -d '{
  "selector": {"age": {"$gte": 30, "$lte": 40}, "sex": "F", "visits": {"$gt": 5},
               "value": {"$in": ["boston", "nyc"]}},
  "limit": 50}'
# {"rows":[{"id":"sub-07","key":[31,"F",8],"value":"boston"}, ...],
#  "bookmark":"WzMx...","range":{"start_key":[30],"end_key":[40,{}]}}
```

A row is matched as `{"id", "key", "value", "doc"}`, plus a field for each named key item.
Without `key_names` (in the view, or in the request), select on `key.0`, `key.1` and so on. A
selector on `doc.*` reads each row's document, as `include_docs` would.

- Equality on the leading key items and a range on the next one become the key range that
  is scanned. Every other condition, including `$or`, `$regex`, `$elemMatch` and conditions on
  the value or the document, is checked row by row as the view is read. The answer gives the
  `range` used, and a `warning` when it had to read the whole view.
- `limit` (default 25) and `skip` count matching rows. A full page carries a `bookmark`;
  send it back to get the next page.
- Also accepted: `descending`, `include_docs`, `conflicts`, `times`, `update`
  (`true`, `false`, `lazy`), `fields` (row fields to return, e.g. `["id", "age", "doc.name"]`)
  and `sort` (`[{"visits": "desc"}, "id"]`, done in memory over every match).
- It works on databases with several shards, and answers in BJData with
  `Accept: application/bjdata`.

### Across databases

`POST /_find` runs a `_find` (or, with `"view": "ddoc/view"`, a view `_find`) on many
databases and gathers the answers. Each row gives the database it came from:

```sh
curl -X POST "$H/_find" -H 'Content-Type: application/json' -d '{
  "dbs": ["study*", "atlas"], "selector": {"modality": "T1w", "age": {"$gt": 60}},
  "fields": ["_id", "subject"], "limit": 20}'
# {"rows":[{"db":"study1","doc":{"_id":"sub-07","subject":"07"}}, ...],
#  "bookmark":"...","dbs":["study1","study2","atlas"]}

curl -X POST "$H/_find" -H 'Content-Type: application/json' -d '{"dbs": ["study*"], "view": "q/subjects",
  "selector": {"sex": "F", "visits": {"$gt": 5}}}'
# {"rows":[{"db":"study1","id":"sub-07","key":[31,"F",8],"value":"boston"}, ...], ...}
```

- `dbs` lists names and patterns (`*`, `?`). Without it, every database is searched. Names
  that start with `_` are searched only when given exactly.
- A database matched by a pattern is skipped when the user may not read it, or, with
  `view`, when it doesn't have that view. A database named exactly is an error in both
  cases. `dbs` in the answer lists the databases searched.
- Without `sort`, databases are searched in name order, one after another, until the page is
  full. The `bookmark` carries on from there, across databases.
- With `sort`, all databases are searched in parallel and the results merged. Page through
  them with `skip`. Each database's own `_find` still needs an index for the sort, as in
  CouchDB.
- Per-database warnings, such as a missing index, are collected under `warnings`.

## Full-text search

Design documents define search indexes as CouchDB does: `indexes` for `_search` (the API of
Clouseau, CouchDB's Lucene service) and `nouveau` for `_nouveau`. Their functions call
`index()` instead of `emit()`:

```sh
cat >search.json <<'END'
{"indexes": {"ds": {
  "analyzer": {"name": "perfield", "default": "standard", "fields": {"license": "keyword"}},
  "index": "function (doc) { var d = doc['dataset_description.json'] || {}; if (d.Name) { index('default', d.Name); index('name', d.Name, {store: true}); } if (doc.README) index('default', doc.README); (d.Authors || []).forEach(function (a) { index('author', a, {facet: true}); }); if (d.License) index('license', d.License, {facet: true}); }"
}}}
END
curl -X PUT http://adm:pass@127.0.0.1:5984/openneuro/_design/s -d @search.json
curl 'http://adm:pass@127.0.0.1:5984/openneuro/_design/s/_search/ds?q=working%20memory&counts=%5B%22license%22%5D'
curl -G http://adm:pass@127.0.0.1:5984/openneuro/_design/s/_search/ds \
     --data-urlencode 'q=author:"Russell A. Poldrack"' --data-urlencode 'sort="name<string>"'
```

A function that throws (here, `index()` given `undefined`) leaves that document out, as in
CouchDB, so check optional fields first.

- **Queries** use Lucene's syntax: `field:term`, `"phrases"~slop`, `prefix*`, `wild?card`,
  `fuzzy~1`, `/regex/`, `[a TO b]` and `{a TO b}` (numbers or terms, `*` open), `AND`, `OR`,
  `NOT`, `+`, `-`, groups and `^boost`. A term without a field searches `default`.
  Prefix, wildcard, regex and fuzzy terms are lowercased when the field's analyzer
  lowercases text, as Lucene does: `T1w*` and `t1w*` both find `T1w_group.html`. The
  standard analyzer splits `sub-01_T1w.nii.gz` into `sub` and `01_t1w.nii.gz`, so match
  inside a name with `*T1w*`.
- **Analyzers**: `standard`, `keyword`, `simple`, `whitespace`, `classic`, `email`, and
  languages (`english`, `german`, ... with stemming and stop words), per field with
  `perfield`, or with stop words of your own; `/_search_analyze` shows the terms they make.
- **Results**: `limit`, `bookmark` (the next page), `sort` (`"-field<number>"`, `"<score>"`),
  `include_docs`, `include_fields`, `counts` and `ranges` (facets), `drilldown`,
  `group_field`, `highlight_fields`, `stale=ok`.
- **Nouveau** (`/_nouveau/{index}`, typed `index("text"|"string"|"double"|"stored", ...)`)
  takes the same queries, with numbers in the request's `locale`, `top_n` counts and its own
  response shape.
- An index lives beside the database's view indexes, follows its changes (purges too), and
  is built on several threads, reading large documents member by member as views do.
  `_search_info`, `_nouveau_info`, `/{db}/_index_info`, `_search_cleanup` and
  `_nouveau_cleanup` work as in CouchDB. On a database of several shards each shard is
  searched and the results merged.
- **Views**: `GET|POST /{db}/_design/{ddoc}/_view/{view}/_search?q=...` searches a view's
  rows: each row is indexed by its key (`key`, `key.0`, ...), value (`value`,
  `value.title`, ...) and document id (`id`), every string also in the default field, and
  answered as a view's row (`id`, `key`, `value`, and its score in `order`). `$text` in a
  view's `_find` (`{"$text": "memory", "key": {"$gte": [...]}}`) and `$search` with
  `"view"` in a pipeline use the same index. The query parameters are `_search`'s (`limit`,
  `bookmark`, `sort`, `counts`, `ranges`, `include_docs`, `stale=ok`). The index is built
  from the view's own rows, so a JavaScript map runs once per change, and it follows the
  view as documents change.

```sh
# the _datalinks view of the digests: key [dataset, suffix, size], value {path, url, file, ...}
curl 'http://adm:pass@127.0.0.1:5984/openneuro/_design/b/_view/v/_search?q=value.file:*T1w*%20AND%20key.0:ds000030&limit=2'
# {"total_rows":265,"bookmark":"W1s...","rows":[{"id":"ds000030","key":["ds000030",".nii.gz",12252454],
#   "value":{"path":"$.sub-10193.anat.sub-10193_T1w\\.nii\\.gz","url":"https://...","file":"sub-10193_T1w.nii.gz",...},
#   "order":[10.26,0]}, ...]}
curl -X POST http://adm:pass@127.0.0.1:5984/openneuro/_design/b/_view/v/_find -H 'Content-Type: application/json' \
     -d '{"selector": {"$text": "value.suffix:nii.gz", "key": {"$gte": ["ds000030"], "$lt": ["ds000031"]}}}'
```

- **Mango** `text` and `nouveau` indexes (`POST /{db}/_index` with `"type": "text"`, of all
  fields or some, with `default_field`, `partial_filter_selector`, `index_array_lengths`)
  answer `_find` when no json index can, `$text` included: the selector becomes a Lucene
  query (`_explain` shows it) and each document found is checked against the selector.
  JData array data (`_ArrayZipData_`, `_ArrayData_`, `_ByteStream_`: bytes, or long lists of
  numbers) is left out of them; the arrays' annotations (`_ArrayType_`, `_ArraySize_`) stay.

```sh
curl -X POST http://adm:pass@127.0.0.1:5984/openneuro/_index -H 'Content-Type: application/json' -d '{"type": "text", "index": {
  "index_array_lengths": false,
  "fields": [{"name": "dataset_description\\.json.Name", "type": "string"},
             {"name": "dataset_description\\.json.License", "type": "string"}]}}'
curl -X POST http://adm:pass@127.0.0.1:5984/openneuro/_find -H 'Content-Type: application/json' \
     -d '{"selector": {"$text": "working memory", "dataset_description\\.json.License": "CC0"}}'
```

  Over large documents, name the fields: an index of all fields of the OpenNeuro digests
  takes 6 GB and minutes to build, one of two fields 0.5 MB and under 2 s. Array lengths
  (`$size`) are indexed for every array of a document, named or not, as in CouchDB, unless
  `index_array_lengths` is false.

## Writing part of a document

A client changes one member of a large document without sending the document back, as
Couchbase's sub-document operations do, with the web's standard formats:

```sh
# JSON Patch (RFC 6902): add, remove, replace, move, copy, test; and incr (LoungeDB)
curl -X PATCH 'http://adm:pass@127.0.0.1:5984/openneuro/ds000001?rev=3-...' \
     -H 'Content-Type: application/json-patch+json' \
     -d '[{"op": "test", "path": "/status", "value": "draft"},
          {"op": "replace", "path": "/status", "value": "released"},
          {"op": "add", "path": "/keywords/-", "value": "fMRI"},
          {"op": "incr", "path": "/downloads", "value": 1}]'
# JSON Merge Patch (RFC 7386): members merged in, null removes one
curl -X PATCH http://adm:pass@127.0.0.1:5984/openneuro/ds000001 \
     -H 'Content-Type: application/merge-patch+json' -d '{"curator": "QF", "draft_notes": null}'
# one member by JSON-Mmap path (create=true makes the objects on the way)
curl -X PUT 'http://adm:pass@127.0.0.1:5984/openneuro/ds000001/_jpath/$.review.score?create=true' -d '4'
curl -X DELETE 'http://adm:pass@127.0.0.1:5984/openneuro/ds000001/_jpath/$.review'
```

- Each change is a new revision, checked by validation functions and replicated as any
  other: CouchDB replicas and clients see an ordinary edit. Attachments and array tiles stay.
- With `rev` (or `If-Match`), a newer revision is a conflict (409), as for `PUT`. Without,
  the change applies to the current revision; changes to one document then go one at a time,
  and one is tried again if another write came in between, so counters (`incr`) lose no
  increment.
- A failed `test` is 412 and changes nothing (a patch applies whole or not at all); a path
  that is not there is 409; the document's own members (`_id`, `_rev`, `_attachments`, ...)
  cannot be patched.
- On an 8 MB OpenNeuro digest a patch takes 0.15 s; reading the document, changing it and
  writing it back took 0.27 s in the server and 22 MB over the network.

## Change hooks

A design document's `hooks` call a URL with a database's changes as they happen, e.g. to
start a conversion pipeline, or mint a DOI, when a dataset is released:

```json
{"_id": "_design/pipeline",
 "hooks": {"released": {
   "url": "https://pipeline.example.org/openneuro",
   "selector": {"status": "released"},
   "transform": "function (doc) { return {id: doc._id, version: doc.version}; }",
   "secret": "pipeline"
 }}}
```

Each matching change is sent, in batches, as `POST` with
`{"db", "hook", "last_seq", "results": [{"seq", "id", "rev", "value"}]}` (`"doc"` instead of
`"value"` without a transform, with `include_docs`, the default).

- **Which changes**: those of documents (not design documents) that match `selector`;
  deletions only with `"deleted": true`; a `transform` that returns `null` (or throws) leaves
  a change out. `batch_size` (100) bounds a request.
- **At least once**: where each hook is is kept in a `_local` document. Delivery resumes
  after a restart. A failed delivery (an error status, no answer in `[hooks] timeout`
  seconds) is tried again after 1 s, then 2, 4, ... up to 10 minutes, and later changes wait.
  `since`: `"now"` (the default) starts with the changes after the hook is first seen, `0`
  from the database's first.
- **Trust**: `headers` are sent as given. With `secret`, `X-LoungeDB-Signature:
  sha256=<hex>` carries the body's HMAC with `[hooks] secret.<name>`, from the server's
  configuration rather than the design document (which readers see).
  `[hooks] allowed_hosts` (`host`, `*.domain`, `*`) limits where hooks may send.
  `[hooks] enabled = false` turns them off.
- **Watching**: `GET /{db}/_hooks` (database admins) lists each hook, where it is, how many
  changes it delivered and how many wait, and its last error; `POST
  /{db}/_hooks/{ddoc}/{name}?since=now|0` moves it.

## Aggregation

`POST /{db}/_aggregate` runs a MongoDB aggregation pipeline over the database's documents:
summaries computed in the server, with nothing defined beforehand (views need a design
document and an index build).

```sh
curl -X POST http://adm:pass@127.0.0.1:5984/openneuro/_aggregate -H 'Content-Type: application/json' -d '{"pipeline": [
  {"$match": {"dataset_description\\.json.License": "CC0"}},
  {"$facet": {
    "bids":    [{"$sortByCount": "$dataset_description\\.json.BIDSVersion"}, {"$limit": 3}],
    "authors": [{"$unwind": "$dataset_description\\.json.Authors"},
                {"$sortByCount": "$dataset_description\\.json.Authors"}, {"$limit": 3}]}}],
  "execution_stats": true}'
```
```json
{"docs": [{"bids": [{"_id": "1.0.2", "count": 121}, {"_id": "1.8.0", "count": 89}, ...],
           "authors": [{"_id": "James F Cavanagh", "count": 16}, ...]}],
 "execution_stats": {"docs_examined": 1031, "fields_read": [...], "execution_time_ms": 372}}
```

- **Stages**: `$match` (a Mango selector, with `$expr`; MongoDB's
  `{"$text": {"$search": ...}}` too), `$project`, `$addFields`/`$set`, `$unset`,
  `$replaceRoot`/`$replaceWith`, `$group`, `$bucket`, `$bucketAuto`, `$unwind`, `$sort`,
  `$skip`, `$limit`, `$count`, `$sortByCount`, `$sample`, `$facet`, `$redact`, `$lookup`
  (equality, `let` + `pipeline`, or both), `$graphLookup`, `$unionWith`, `$setWindowFields`
  (`$rank`, `$denseRank`, `$documentNumber`, `$shift`, `$locf`, `$linearFill`, any
  accumulator over `documents` or `range` windows), `$fill`, `$documents`, and `$search` /
  `$searchMeta` (below). `from` and `coll` name another database of the server.
- **Accumulators**: `$count`, `$sum`, `$avg`, `$min`, `$max`, `$first`, `$last`, `$push`,
  `$addToSet`, `$mergeObjects`, `$stdDevPop`, `$stdDevSamp`, `$median`, `$percentile`,
  `$top`, `$bottom`, `$topN`, `$bottomN`, `$firstN`, `$lastN`, `$maxN`, `$minN`.
- **Expressions** as MongoDB's: `"$a.b"` (through arrays: `"$authors.name"` is the list of
  names), variables (`$$ROOT`, `$$CURRENT`, `$$NOW`, `$let`, `$map`, `$filter`, `$reduce`,
  `$lookup`'s `let`), `$getField` for names with dots (or `\.` as in Mango), arithmetic,
  strings and regular expressions (`$regexMatch`, `$regexFind`, ...), arrays and sets
  (`$slice`, `$zip`, `$sortArray`, `$setUnion`, ...), objects (`$mergeObjects`,
  `$objectToArray`), dates (ISO 8601 strings or milliseconds: `$year`, `$dateToString`,
  `$dateAdd`, `$dateDiff`, ...), conversions (`$convert`, `$toInt`, ...), `$cond`,
  `$switch`, `$ifNull`, `$meta`.
- **Full-text search** as the first stage, in MongoDB Atlas Search's syntax: `$search`
  over a search index (`"index": "ddoc/name"`: `_search`, `_nouveau`, or a Mango text
  index) or a view's rows (`"view": "ddoc/view"`), with `text`, `phrase`, `wildcard`,
  `regex`, `range`, `equals`, `in`, `exists`, `queryString`/`lucene` and `compound`
  (`must`, `filter`, `should`, `mustNot`); hits in score order, `{"$meta": "searchScore"}`
  for their scores. `$searchMeta` counts them and their facets (`string` values,
  `number` buckets).

```sh
# the five datasets that best match "working memory" (a _search index), with their scores
curl -X POST http://adm:pass@127.0.0.1:5984/openneuro/_aggregate -H 'Content-Type: application/json' -d '{"pipeline": [
  {"$search": {"index": "s/ds", "text": {"query": "working memory", "path": "default"}}},
  {"$limit": 5},
  {"$project": {"name": "$dataset_description\\.json.Name", "score": {"$meta": "searchScore"}}}]}'
# NIfTI files per dataset, from a view's rows
curl -X POST http://adm:pass@127.0.0.1:5984/openneuro/_aggregate -H 'Content-Type: application/json' -d '{"pipeline": [
  {"$search": {"view": "b/v", "text": {"query": ".nii.gz", "path": "value.suffix"}}},
  {"$group": {"_id": {"$arrayElemAt": ["$key", 0]}, "files": {"$sum": 1},
              "bytes": {"$sum": {"$arrayElemAt": ["$key", 2]}}}},
  {"$sort": {"bytes": -1}}, {"$limit": 3}]}'
# hits and facet counts only
curl -X POST http://adm:pass@127.0.0.1:5984/openneuro/_aggregate -H 'Content-Type: application/json' -d '{"pipeline": [
  {"$searchMeta": {"index": "s/ds", "facet": {"operator": {"text": {"query": "memory", "path": "default"}},
                   "facets": {"license": {"type": "string", "path": "license"}}}}}]}'
```

- **Kept in design documents**: `"aggregations": {"name": {"pipeline": [...], "vars":
  {...}}}`, run with `GET|POST /{db}/_design/{ddoc}/_aggregate/{name}`. The request's
  `vars` (a JSON query parameter, or in a POST body) replace the design document's, for the
  pipeline's `$$` variables; `execution_stats=true` adds the statistics.

```sh
curl -X PUT http://adm:pass@127.0.0.1:5984/openneuro/_design/stats -d '{"aggregations": {
  "by_license": {"pipeline": [
     {"$match": {"$expr": {"$gte": [{"$size": {"$ifNull": ["$dataset_description\\.json.Authors", []]}}, "$$min"]}}},
     {"$sortByCount": "$dataset_description\\.json.License"}],
   "vars": {"min": 1}}}}'
curl -G http://adm:pass@127.0.0.1:5984/openneuro/_design/stats/_aggregate/by_license \
     --data-urlencode 'vars={"min": 10}'
# the plan: the _find that feeds the pipeline (its index), the fields read, the stages after
curl -X POST http://adm:pass@127.0.0.1:5984/openneuro/_aggregate/_explain -H 'Content-Type: application/json' -d '{"pipeline": [
  {"$match": {"dataset_description\\.json.License": "CC0"}}, {"$count": "n"}]}'
# {"input":"_find","selector":{...},"index":{"ddoc":null,"name":"_all_docs","type":"special",...},
#  "fields_read":["_id"],"stages":["$count"]}
```

- **How it reads**: the leading `$match`es are one `_find` (with the index `_find` would
  choose; `use_index` passes through), over every shard, with per-document readers
  applied. Only the fields later stages name are read, from the stored bytes, unless the
  output is whole documents (`fields_read` says which). Whole documents (a pipeline that
  reads `$$ROOT`) are opened on several threads, and the per-document stages at the
  start of the rest (`$match`, `$project`, `$addFields`/`$set`, `$unset`,
  `$replaceRoot`) run on each batch as it is read, so what a `$project` drops is never
  all held at once: over the 1,221 OpenNeuro digests (2.7 GB) such a pipeline takes 3 s.
  `$lookup` reads the documents it joins in one query, `$sort` then `$limit` keeps only
  the best. `POST /{db}/_aggregate/_explain` shows the plan.
- **Limits**: values compare in CouchDB's collation (not BSON's). Stages that hold data
  stop at `[aggregate] max_memory` (100 MiB). The result obeys the response budget
  (`large=true`). Not done: `$densify`, `$geoNear`; not planned: `$out` and `$merge`
  (they would write past revisions and validation).

## Document times

LoungeDB records when each revision is written. A document's `_times` gives when it was
created and when the revision read was written. It is never stored in the body, so clients
that don't ask never see it:

```sh
curl "$H/study1/sub-01?times=true"
# {"_id":"sub-01","_rev":"2-...","age":31,
#  "_times":{"created":"2026-12-10T14:02:11.218Z","modified":"2026-12-10T15:40:03.007Z"}}

# each change with the time it was written; only the changes since a time
curl "$H/study1/_changes?times=true"
curl "$H/study1/_changes?since_time=2026-12-10T15:00:00Z&include_docs=true"
# the changes of the last 2 hours (or 30s, 15m, 7d, 1w; a leading "-" is optional)
curl "$H/study1/_changes?since_time=-2h"
```

`times=true` works on document reads (also with `rev=` and `open_revs`), `_all_docs`, view
queries with `include_docs`, `_bulk_get` and `_changes`. `since_time` takes an ISO 8601 date
or time (`2026-12-10`, `2026-12-10T15:00Z`, `2026-12-10 10:00-05:00`), milliseconds since
1970, or a span back from now (`45s`, `15m`, `2h`, `1.5d`, `1w`). It filters the feed, so it
combines with `since`, `limit`, `descending`, filters and `feed=continuous`.

- `created` is the time the document was first written here. A document that is deleted and
  then written again counts as created again.
- `modified` is the time this revision was written.
- A change's `time` is when it was written on this server. Times never go backwards, even if
  the system clock does, so they follow the update sequence.
- Replication between LoungeDB databases keeps the original `created` and `modified` times.
  The replicator asks for `_times` only when the database info of both ends lists the
  `times` feature (`"loungedb": {"features": ["times"]}`). Revisions that come from CouchDB,
  or that CouchDB's replicator copies, are timed when they arrive.
- A `_times` member sent with a new edit is ignored. One sent with a replicated revision
  (`new_edits=false`) is kept.
- Revisions written by a LoungeDB version older than this have no times (`null`).

## Folders

Document ids can be paths. CouchDB already allows `/` in ids, and because LoungeDB sorts ids
by their bytes, a folder's documents form one contiguous range of ids. LoungeDB uses that range to
treat a database as a tree:

```sh
# documents by path: no %2F needed (the CouchDB form /study1/study1%2Fsub-01%2FT1w still works)
curl -X PUT "$H/atlas/_tree/study1/sub-01/T1w" -d '{"modality": "T1w"}'
curl "$H/atlas/_tree/study1/sub-01/T1w"

# a folder (note the trailing /): its subfolders, with their document counts, and documents
curl "$H/atlas/_tree/study1/"
# {"path":"study1/","total_docs":5210,"delimiter":"/",
#  "folders":[{"name":"sub-01","path":"study1/sub-01/","docs":118}, ...],
#  "docs":[{"id":"study1/readme","name":"readme","rev":"1-..."}],"bookmark":null}
curl "$H/atlas/_tree/study1/?depth=2&limit=100&include_docs=true"
```

- **Listing** reads only one entry per subfolder, then jumps past it. Each folder's `docs`
  count comes from the id index's count blocks rather than from reading the folder. A
  subfolder therefore costs a few index lookups however many documents it holds.
  - Parameters: `depth` (1 to 64), `limit` (default 1000, counting folders and documents),
    `bookmark` for the next page, `include_docs`, and `counts=false`.
  - At the root, design documents are left out.
- **Filters**:
  - `_all_docs?folder=study1/sub-01`.
  - `_changes?folder=study1`, to follow or replicate a subtree.
  - `_find` with `"folder": "study1"` and optional `"depth": 1`. This reads only that range
    of ids and combines with any selector.
  - View `_find` and the cross-database `POST /_find` take `folder` too.
- **Moving** a folder:

  ```sh
  curl -X POST "$H/atlas/_tree/study1/sub-01/" -H 'Content-Type: application/json' -d '{"move_to": "archive/sub-01"}'
  ```

  - Each document is copied to the new path, with its attachments and arrays, and then
    deleted.
  - Documents can't be renamed, so the move is not atomic. The old ids become deleted
    revisions, which replicas pick up.
  - A document whose new id already exists stays where it was and is listed under `errors`.
  - Moved documents get new times and new revision histories.
- **Deleting** a folder: `DELETE .../_tree/study1/sub-01/?recursive=true` deletes every
  document under it. The root can't be deleted this way.
- **Usage counts**: `.../_tree/study1/?stats=true` sums the counts of the folder's documents
  and attachments. The same visibility applies as for `/{db}/_stats`.
- **Other delimiters**: `delimiter=` uses another separator, so ids written as
  `study1--sub-01--T1w` are `.../_tree/study1/sub-01/T1w?delimiter=--`. A `_find` `depth`
  needs a one-character delimiter.
- **Attachments** of a document addressed by path use the CouchDB form,
  `/{db}/study1%2Fsub-01%2FT1w/image.png`.
- Folders exist only as id prefixes, so there are no empty folders. Writes and reads follow
  the database's access level; there is no per-folder access.

### Folders of attachments

Attachment names can be paths too: `PUT /{db}/scan/func/run-1/bold.nii.gz` stores the
attachment `func/run-1/bold.nii.gz`, as in CouchDB. LoungeDB treats them as a tree inside
the document:

```sh
curl "$H/atlas/scan/_files/func/"            # subfolders (files, bytes) and files (size, type, digest)
curl "$H/atlas/scan/_files/?depth=2"
curl "$H/atlas/scan?atts_under=func/run-1/"  # the document with only those attachments
                                             # (with attachments=true: only their data)
curl -X POST "$H/atlas/scan/_files/func/" -H 'Content-Type: application/json' -d '{"move_to": "old/func", "rev": "3-..."}'
curl -X DELETE "$H/atlas/scan/_files/anat/?rev=4-..."
curl "$H/atlas/scan/_files/func/?stats=true" # usage counts of the files, summed
```

- A move or delete is one new revision, so it's atomic. A move doesn't copy any data: the
  stored files are shared by content, and only their names change.
- Moved files take the new revision as their `revpos`. Replicas therefore receive them as new
  attachments, data included, while unchanged files still travel as stubs.
- A move onto names that already exist is refused with `409 file_exists`. Both a move and a
  delete need the document's current `rev` (`?rev=`, `If-Match`, or `"rev"` in a move's body).
- `delimiter=` works as for `_tree`.

Attachment folders fit files that belong together and change together, such as one scan's
files, up to a few thousand per document. Each upload is a new revision carrying the whole
list of attachments, so uploads slow down as the list grows (about 0.6 ms each at 100
attachments, 2.4 ms at 3,000). Uploads to one document can't run in parallel: each needs the
latest revision. A multipart `PUT` stores many files in one revision. Large or concurrently
written collections are better as one document per file, in the document folders above.

## Original files

A dataset digest (NeuroJSON's conversion of a folder of files into one JSON document) keeps
metadata inline and points to each data file with a `_DataLink_`:

```
https://neurojson.io/io/cas.cgi?action=get&db=<db>&doc=<ds>
   &hash=<algo>:<hex>                      the original file's content hash: its identity
   [&ehash=<algo>:<hex>&enc=_zlib.bnii]    a derived encoding (JData), and its own hash
   &size=<bytes>&file=<path>[:$.<key>]     its path in the dataset (last)
```

A digest may also carry its full file list as an attachment, `manifest.tsv`, with one
`<algo>:<hex> TAB <size> TAB <path>` line per file. That covers files that have no link, such
as tables converted inline.

LoungeDB indexes these per document and serves the files from a content-addressed store
outside the database. The store is read, never written, and nothing is copied into the
database:

```ini
[loungedb]
cas = sha256:/data/store/objects, md5:/data/cas-md5/objects   ; <root>/<h0:2>/<h2:4>/<hex>
[raw_fallback]
openneuro = https://s3.amazonaws.com/openneuro.org/{doc}/{file}   ; or [loungedb] raw_fallback
```

```sh
curl "$H/openneuro/ds000001/_raw/sub-01/anat/sub-01_T1w.nii.gz"              # the original file
curl "$H/openneuro/ds000001/_raw/sub-01/anat/sub-01_T1w.nii.gz?enc=_zlib.bnii" # its JData encoding
curl -r 0-351 "$H/openneuro/ds000001/_raw/sub-01/anat/sub-01_T1w.nii.gz"     # a byte range
curl "$H/openneuro/ds000001/_raw/sub-01/?local=true"   # files under a folder: path, hashes, size, encodings, stored here?
curl "$H/_cas/sha256:<hex>"                            # by hash (server admins, or [loungedb] cas_public = true)
curl "$H/io/cas.cgi?db=openneuro&doc=ds000001&hash=...&file=..."   # the links as written
```

- **Original files** are looked up under every hash known for them: the manifest's (MD5 in
  git-annex mirrors) and the link's. When the store has none of them, the request is
  redirected to `raw_fallback`, a template with `{db}`, `{doc}`, `{file}` and `{hash}`.
- **Encodings** are looked up under their own hash (`ehash`), or as `<hash><enc>` for links
  written before `ehash` existed. In those older links `hash` names the encoding, so it is
  not taken as the original's hash.
- **Who can read them:** files follow the database's access. `/io/cas.cgi` with `db` and
  `doc` serves an object if the request may read that document and the document lists the
  object. By hash alone, it serves only server admins, unless the store is public.
- **How they're served:** responses support byte ranges, conditional GETs on the
  content-hash ETag, and `Cache-Control: immutable`, with the file's name in
  `Content-Disposition`.
- **Usage counts:** downloads are counted (`raw_reads`, `raw_read_bytes`, and
  `raw_redirects` for ones sent elsewhere) per database and per file.
- **Reading inside encoded files.** An encoded file (or any stored BJData/JData file) can be
  read in part, without downloading it:

  ```sh
  # one member: the NIfTI header (small JData arrays come back as plain values)
  curl "$H/openneuro/ds000001/_raw/sub-01/func/bold.nii.gz?enc=_zlib.bnii&jpath=\$.NIFTIHeader"
  # a region of an array (start:end per dimension, end excluded; an index; or ':' for all)
  curl -H 'Accept: application/octet-stream' \
       "$H/openneuro/ds000001/_raw/sub-01/func/bold.nii.gz?enc=_zlib.bnii&region=\$.NIFTIData&r=10,20,5,:"
  #    X-JData-Type: int16    X-JData-Size: 1,1,1,300    X-Region-Decoded: 1/20; read=1980258
  ```

  - **How the file is read.** LoungeDB reads the file's structure, but only notes where
    the large payloads are. Then it decodes no more than the region needs:
    - with `_ArrayChunks_`, the tiles the region meets;
    - with one zlib payload and `_ArrayZipOffsets_` (the block index pyjdata's
      multi-threaded zlib writes), the 4 MiB blocks that hold the region's bytes;
    - otherwise, the whole payload.
  - **`X-Region-Decoded`** says how many blocks or tiles were decoded, out of how many, and
    the bytes read.
  - **Format.** Without `Accept: application/octet-stream`, the region comes back as a JData
    array: JSON, or BJData with `Accept: application/bjdata`.
  - **Size limit.** `jpath` returns at most 64 MiB of array data. Larger arrays are read
    by region.

  Which regions are cheap depends on how the array was written
  ([measurements](docs/performance.md#reading-inside-encoded-files)). A row-major 4-D image
  in one zlib stream keeps each voxel's time series together, but spreads a volume over
  every block. Balanced tiles (`chunks=[16,16,11,50]` in pyjdata for a 64×64×33×300 image)
  make every shape of query cheap, for about 3% more space.
- **The index** is cached per document revision, so a new revision is indexed again.

## Bundles

`/{db}/{doc}/_bundle` picks files from a dataset digest's file index ([Original files](#original-files))
and sends them together:

```sh
# the T1-weighted images, as one zip of the original files under their paths
curl -X POST "$H/openneuro/ds000001/_bundle" -H 'Content-Type: application/json' -o t1.zip -d '{"include": ["sub-*/anat/*T1w*"]}'
# the 4-D images (by the header each file has in the digest), as a list for aria2c
curl -X POST "$H/openneuro/ds000001/_bundle" -H 'Content-Type: application/json' -d '{"selector": {"NIFTIHeader.Dim.0": 4}, "format": "aria2"}' > list.txt
aria2c -i list.txt --check-integrity=true
# GET works too; lists comma-separated
curl "$H/openneuro/ds000001/_bundle?paths=sub-01/,participants.tsv&format=manifest"
curl "$H/openneuro/ds000001/_snapshots/1.0.2/_bundle?include=**/*.tsv" -o tables.zip   # from a snapshot
```

- **Choosing files.** The criteria combine:
  - `paths`: files, or folders ending in `/`.
  - `include` and `exclude`: patterns on the path, where `*` matches within a folder, `**`
    across folders, and `?` one character.
  - `selector`: a Mango selector matched against each file's entry in the digest (the object
    at its path, such as its NIfTI header).
  - `encodings: true`: adds each file's derived encodings (`<path>_zlib.bnii`).
- **`format: zip`** (the default) streams the zip as it is read. It holds:
  - the files the store has, under their paths;
  - the digest, as `<doc>.json`;
  - `MANIFEST.tsv`: the files it holds, as a snapshot's `files.tsv` lists them;
  - `MISSING.tsv`: path, size, hashes and URL of each file the store lacks.

  Entries are stored, not deflated, since most data files are already compressed. ZIP64 is
  used where sizes or offsets need it.
- **`format: manifest`** (JSON) lists each file's path, size, hashes, URL and whether the
  store has it.
- **`format: aria2`** is an input file for `aria2c -i`, with each file's URL, output path and
  checksum. URLs use the request's host, or `[loungedb] public_url`.
- **Access and counts:** bundles follow the database's access, and are counted
  (`bundles` per database, `bundled` per file).

## Snapshots

A DOI must point at something that never changes. CouchDB keeps no old revisions: compaction
drops them. A snapshot freezes a document together with the list of every file it describes,
by content hash:

```sh
curl -X POST "$H/openneuro/ds000001/_snapshot" -H 'Content-Type: application/json' -d '{"version": "1.0.2", "note": "OpenNeuro 1.0.2"}'
# {"ok":true,"doc":"ds000001","version":"1.0.2",
#  "snapshot":"sha256:6f1c…","source_rev":"7-…","created":"2026-12-11T…","files":133,"bytes":2416199965}

curl "$H/openneuro/ds000001/_snapshots"                     # the versions
curl "$H/openneuro/ds000001/_snapshots/1.0.2"               # the document, byte for byte as it was
curl "$H/openneuro/ds000001/_snapshots/1.0.2/files.tsv"     # path, size, hashes, encodings
curl "$H/openneuro/ds000001/_snapshots/1.0.2/SHA256SUMS"
curl "$H/openneuro/ds000001/_snapshots/1.0.2/_raw/sub-01/anat/sub-01_T1w.nii.gz"   # a file as listed then
curl "$H/openneuro/ds000001/_snapshots/1.0.2/_verify?deep=true"
```

- **What is frozen.** A snapshot is a document `ds000001@1.0.2` in the companion database
  `openneuro$snapshots`, with three attachments:
  - `digest.json`: the document's exact bytes;
  - `files.tsv`: one line per file, sorted by path, giving the path, size, the original's
    hashes (`md5:…,sha256:…`) and the encodings with their own hashes
    (`_zlib.bnii=sha256:…`);
  - `SHA256SUMS`: the checksums of those two files.
- **The identifier** is the SHA-256 of `SHA256SUMS`. It fixes the document's bytes and,
  through `files.tsv`, every file's. Checking it needs nothing from LoungeDB:
  `sha256sum -c SHA256SUMS && sha256sum SHA256SUMS`.
- **The original's hash is required.** Every listed file must have one, from a link's
  `hash` or a `manifest.tsv` line. Otherwise the snapshot is refused, since a file without
  one could not be cited.
- **Snapshots never change.**
  - The companion database takes no edits over HTTP, even from admins.
  - A server admin may withdraw a snapshot (`DELETE …/_snapshots/1.0.2`), or replicate the
    companion database to a mirror.
  - Its access is admins-only by default. Readers of `openneuro` read snapshots through
    `/openneuro/{doc}/_snapshots/…`.
- **Making a snapshot** takes a database admin.
- **Checking a snapshot.** `_verify` reports:
  - whether the snapshot is intact;
  - which files are in the store with the right size, and with `deep=true` the right
    hashes, which means reading them;
  - which files the store doesn't hold.

  Files the store doesn't hold are listed with their hashes, so a downloader can check
  copies fetched elsewhere.
- **Cross-database search** leaves snapshot companions out of patterns, unless they are
  named.
- **The pinned list.** `GET /_snapshots/_pinned` (server admins) lists the store objects that
  snapshots cite, which a clean-up of the store must keep. It is plain text, one object per
  line, sorted, each once:
  - every hash of every original file (`md5:…`, `sha256:…`);
  - every encoding under its own hash, both bare and with its suffix
    (`sha256:…_zlib.bnii`), since a store may name it either way.

  Options:
  - `live=true` adds the objects the documents link now;
  - `db=` keeps to one database;
  - `format=tsv` gives each object with what cites it (`db/doc@version`, or `db/doc`).

  A withdrawn snapshot's objects drop out of the list unless something else cites them.

  ```sh
  curl -u admin:pw "$H/_snapshots/_pinned?live=true" > keep.txt
  find /data/store/objects -type f -printf 'sha256:%f\n' | sort > present.txt
  comm -23 present.txt keep.txt > deletable.txt   # in the store, cited by nothing
  ```

### Large responses

Datasets behind these documents can be many gigabytes. To keep a request from carrying all of
it by accident, a document's response may hold at most `[loungedb] max_inline_bytes` (default
64 MiB, `0` for no limit) of attachment data and N-D array data stored apart. The limit
applies to:
- `GET /{db}/{doc}` with `attachments=true` (JSON or multipart), and to documents holding
  large arrays;
- `_bulk_get`;
- `include_docs` on `_all_docs`, `_changes` and views;
- `_find`.

A document over the limit is answered with `413 response_too_large`. The reason points to the
ways to read it in parts:

```json
{"error":"response_too_large","reason":"v carries 6000 bytes of attachment and array data, more than the 4000 allowed ([loungedb] max_inline_bytes): read attachments one by one (/{db}/{doc}/{name}), arrays by region (_region, _jpath), files with _raw or _bundle; or ask with large=true"}
```

- **Asking for more.** `large=true` asks for the whole document anyway.
- **Replicators** are not held to the limit, since they need the data. That covers CouchDB's
  replicator, LoungeDB's own, `open_revs`, and `_bulk_get` with `revs=true`.
- **In `_bulk_get`**, only the document over the limit gets the error.
- **Not limited:** stubs (a plain `GET` lists attachments without their data), single
  attachments, `_raw` files, `_region` and `_jpath`.
- **Cheap to check.** The check uses the lengths stored for each attachment and array, so
  nothing large is read to decide.
- **Bundles.** A `_bundle` zip may hold at most `[loungedb] max_bundle_bytes` (default
  4 GiB, `0` for no limit), unless it is asked for with `large=true`. Its `manifest` and
  `aria2` lists are not limited.

## Document sizes

```sh
curl "$H/atlas/sub-01/_size"          # ?rev= for another revision
# {"id":"sub-01","rev":"3-...",
#  "body":{"bytes":1430,"stored":812},
#  "attachments":{"count":3,"bytes":48211043,"stored":31002211},
#  "arrays":{"tiles":64,"bytes":8388608,"stored":2316881},
#  "total":{"bytes":56601081,"stored":33319904},
#  "revisions":{"leaves":1,"bytes":1430}}
curl "$H/atlas/sub-01/_size?json=true"   # also "json": the bytes of the document as JSON

curl "$H/atlas/_all_docs?sizes=true"     # each row's {"bytes", "stored"}
curl "$H/atlas/_tree/study1/?sizes=true" # each document's, and each folder's total
curl -X POST "$H/atlas/_find" -H 'Content-Type: application/json' -d '{"selector": {...}, "sizes": true}'   # "sizes", in the order of "docs"
curl "$H/atlas/_sizes?top=20"            # the largest documents (folder= for one folder)
```

- `bytes` is the data and `stored` is what it takes on disk. The body is BJData,
  zstd-compressed when that saves at least a tenth. Attachments are gzip-encoded when their
  type compresses, and the blob store compresses their chunks further.
- `arrays` counts the N-D array payloads stored apart from the body (`_ArrayZipData_`). An
  array written as a plain list (`_ArrayData_`) stays in the body and counts there.
- `revisions` counts the leaf revisions kept (conflicts) and the uncompressed size of their
  bodies, which is CouchDB's active size of the document.
- The size of a document's JSON is measured only with `json=true`, because measuring it
  means writing the document out, arrays and all.
- `_size` reads one document's body and its tiles' records. Listing sizes and folder totals
  read every document listed. `_sizes` reads every document in the database or folder.
- Attachments and array tiles are stored once by content. `stored` counts the data a document
  refers to, each piece once, but other documents may share it. Deleting a document can
  therefore free less than its `stored` size.

## Usage counts

LoungeDB counts how each database is used:

| scope | counts |
|---|---|
| database | `doc_reads`, `doc_writes`, `doc_deletes`, `att_reads`, `att_read_bytes`, `att_writes`, `att_write_bytes`, `all_docs_queries`, `find_queries`, `view_queries`, `view_find_queries`, `changes_requests`, `region_reads`, `jpath_reads` |
| document | `reads`, `writes`, `deletes`, `region_reads`, `jpath_reads` |
| attachment | `reads`, `read_bytes`, `writes`, `write_bytes` |

Replicators' traffic is counted under `replicated_*` names instead, such as
`replicated_doc_reads` and `replicated_doc_writes`. That way a mirror copying a database
doesn't inflate its download counts. A request counts as replication when it comes from a
replicator (CouchDB's user agent, or LoungeDB's own replicator), asks for `open_revs`, uses
`_bulk_get` with `revs=true`, or writes with `new_edits=false`. Only successful requests are
counted.

```sh
curl "$H/atlas/_stats"                  # totals
curl "$H/atlas/_stats?days=30"          # and one entry per day (UTC), or from=2026-11-01&to=...
curl "$H/atlas/_stats?top=10"           # the 10 most read documents and attachments
curl "$H/atlas/_stats?top=10&metric=read_bytes"
curl "$H/atlas/sub-01/_stats?days=7"    # one document and its attachments
# {"db":"atlas","id":"sub-01","totals":{"reads":412,"writes":3},
#  "attachments":{"T1w.nii.gz":{"reads":97,"read_bytes":1588592640,"writes":1,"write_bytes":16377472}},
#  "daily":[{"day":"2026-12-04","reads":51}, ...]}
```

Who can see the counts is a database setting: `readers` (the default: anyone who can read
the database), `public` (anyone, even when the database itself is closed), or `admins`. Set
it with `PUT /{db}/_access {"stats": "public"}`, together with a level or on its own, or on
the `/_access` page. Server admins also get every database's totals in
`/_node/_local/_prometheus`, as `loungedb_db_usage_total{db, metric}`.

Counts are gathered in memory and written every 5 seconds to `.loungedb/usage.redb` in the
data directory. They're never written to the database files, they aren't replicated, and
deleting a database deletes its counts. A crash loses at most the last few seconds of counts.
Each node of a cluster counts the requests it answers.

Daily counts are kept for `[loungedb] usage_days` days (default 400; `0` keeps them all).
Totals are kept forever. `[loungedb] usage_stats = false` turns counting off. Counting costs
1–4% of throughput on the fastest requests (small document and attachment reads at about
400,000 per second), and nothing measurable on writes
([measurements](docs/performance.md#usage-counting)).

## Configuration

LoungeDB reads CouchDB's ini files (`--config default.ini --config local.ini`, later files
winning), and its settings can be read and changed at runtime through
`/_node/_local/_config`, as CouchDB's. The sections it understands include:

| section | settings |
|---|---|
| `[admins]` | server admins (plain or `-pbkdf2-` hashed passwords) |
| `[chttpd]` | `bind_address`, `port`, `max_http_request_size`, `require_valid_user`, `docroot`, `authentication_handlers` |
| `[couchdb]` | `max_document_size`, `default_security`, `users_db_security_editable`, `node_name` |
| `[chttpd_auth]` | `authentication_db`, `iterations`, `pbkdf2_prf`, `secret`, `timeout`, `public_fields`, `upgrade_hash_on_auth` |
| `[jwt_keys]`, `[jwt_auth]` | JWT keys and required claims |
| `[attachments]` | `compression_level`, `compressible_types` |
| `[cluster]` | `q`, `n`, `nodes`, `secret`, `sync_interval_ms` |
| `[smoosh]`, `[smoosh.<channel>]` | automatic compaction (below) |
| `[aggregate]` | `max_memory` ([Aggregation](#aggregation)) |
| `[hooks]` | change hooks: `enabled`, `allowed_hosts`, `timeout`, `secret.<name>` ([Change hooks](#change-hooks)) |
| `[log]` | `level` |

**Automatic compaction** runs by default, as CouchDB's smoosh does: a database whose file is
more than twice its data in use (`ratio_dbs`), or has more than 512 MiB to give back
(`slack_dbs`), is compacted in the background, one at a time; files from before the value log
are upgraded (`upgrade_dbs`); view indexes likewise (`*_views`), and index files that no
design document uses any more are removed (`index_cleanup`). Each channel takes CouchDB's
settings (`priority`, `min_priority`, `max_priority`, `min_size`, `max_size`, `min_changes`,
`concurrency`, `from`, `to`), `[smoosh.ignore]` leaves databases alone, and
`[smoosh] enabled = false` turns it off. Compactions in progress are in `/_active_tasks`;
`/_node/_local/_smoosh/status` shows the queues.

## Compatibility with CouchDB

**Checked by CouchDB's and PouchDB's own tests.** CouchDB's HTTP integration suite
(`test/elixir`, 572 tests) passes in full on databases of one shard, of four, and on the first
of three nodes of a cluster. PouchDB's suites pass as they pass against CouchDB (integration
1933, find 340, mapreduce 209). CouchDB 3.5.3's replicator and LoungeDB's replicate with each
other both ways, revisions, conflicts and deletions included. A headless browser walks
Fauxton's pages and edits through them. The status of every endpoint is in
[docs/compat-matrix.md](docs/compat-matrix.md).

**Not implemented:** partitioned databases, rewrite functions (deprecated in CouchDB), `_temp_view`, and views,
filters or lists in Erlang or CoffeeScript. A LoungeDB node cannot join a CouchDB cluster
(the two replicate over HTTP instead).

**Known differences:**

- Sequences have CouchDB's `N-opaque` form, but the opaque part is LoungeDB's own; clients
  that treat sequences as opaque, as the API asks, see no difference.
- Revision ids of edits made here are md5 hashes of LoungeDB's own encoding, not of Erlang
  terms: the same edit made on CouchDB and on LoungeDB gets different ids. Replicated
  revisions keep theirs.
- Digests of attachments of compressible types are md5 hashes of LoungeDB's gzip output
  (CouchDB's differ between zlib versions the same way). A request for several byte ranges
  gets the whole attachment.
- Resharding: split jobs do not survive a restart, ranges are not merged back, and a
  `_changes` feed given a sequence from before a split starts over.
- Automatic compaction keeps no queue across restarts, and has no `strict_window`.

## Performance

`compat/run-h2h.sh` runs the same HTTP requests against CouchDB 3.5.3 (the `couchdb:3`
Docker image) and LoungeDB: both in that image, on the same 4 CPU cores, with the same
settings (one shard, quiet logs), one at a time, with the client in a third container on
other cores. The figures are the best of 3 rounds (the rows marked * are from one round after
later changes), on an AMD Ryzen 7 9800X3D also running another job (expect ±10%; single-document writes, bound by the disk's sync time, vary more).

**Small documents** (20,000 of about 300 bytes, a JavaScript view with `_stats`, a Mango
index on one field); requests per second, the higher the better:

| test | clients | CouchDB 3.5.3 | LoungeDB | LoungeDB ÷ CouchDB |
|---|---:|---:|---:|---:|
| GET one document | 1 | 4,135 | 41,786 | 10× |
| GET one document | 16 | 21,365 | 333,629 | 16× |
| PUT one new document | 1 | 709 | 2,326 | 3.3× |
| PUT one new document* | 16 | 5,552 | 18,646 | 3.4× |
| `_bulk_docs`, 1000 documents per request | 1 | 40 | 79 | 2.0× |
| `_all_docs`, 100 rows | 16 | 6,539 | 164,334 | 25× |
| `_all_docs?include_docs`, 100 rows | 16 | 2,205 | 36,773 | 17× |
| view, `key=`, 20 rows | 16 | 12,506 | 213,722 | 17× |
| view reduce, `group=true` | 16 | 1,192 | 142,561 | 120× |
| `_find` with an index, 25 rows | 16 | 645 | 56,117 | 87× |
| `_find` without an index (all 20,000 scanned) | 4 | 11 | 643 | 58× |
| `_changes?include_docs`, 100 rows | 16 | 1,711 | 24,613 | 14× |
| `_bulk_get`, 100 documents | 16 | 1,460 | 32,551 | 22× |
| building the view (documents per second) | | 42,725 | 64,897 | 1.5× |
| building the Mango index (documents per second) | | 52,922 | 171,291 | 3.2× |

**An 8 MiB volume** (128³ float32, a smooth field with noise), stored as CouchDB users
store one: a JSON list (16 MB of text), one binary attachment, or 64 attachments of 32³ tiles;
and on LoungeDB also as a chunked JData array (32³ tiles, zstd, byte-shuffled), sent as BJData
or as JSON, and as a plain BJData typed array. One client; milliseconds, the lower the better:

| test | CouchDB 3.5.3 | LoungeDB |
|---|---:|---:|
| upload: JSON list | 562 | 434 |
| upload: one attachment* | 39 | 28 |
| upload: 64 tile attachments | 71 | 63 |
| upload: JData tiles as BJData / as JSON | – | 13 / 21 |
| upload: BJData typed array | – | 53 |
| read all: JSON list | 232 | 89 |
| read all: one attachment | 23 | 7.4 |
| read all: JData document as JSON (base64 tiles) / as BJData | – | 5.3 / 1.7 |
| read all: `_region` of the whole array, raw | – | 1.7 |
| one field of the document: GET the JSON-list document | 227 | 87 |
| one field: GET the attachment's document (a stub) | 0.34 | 0.02 |
| one field: `_jpath` on the JData document | – | 0.02 |
| a 32³ block on one tile: GET that tile attachment | 0.45 | 0.15 |
| a 32³ block on one tile: `_region` | – | 0.06 |
| a 40³ block over 8 tiles: 8 tile attachments, in parallel | 0.90 | 0.25 |
| a 40³ block over 8 tiles: `_region` | – | 0.11 |
| change a 16³ block: PUT the whole attachment again* | 60 | 22 |
| change a 16³ block: PUT one tile attachment again | 5.0 | 2.1 |
| change a 16³ block: `PUT _region` | – | 5.6 |
| `_find` without an index over 200 documents, each with a 32³ JSON list | 101 | 45 |
| ... each with a 32³ attachment | 3.3 | 0.14 |
| ... each with a 32³ JData array in tiles | – | 0.24 |

**Disk** (files on disk, with the data in use in brackets; MiB):

| data | CouchDB 3.5.3 | LoungeDB |
|---|---:|---:|
| 20,000 small documents, view and index | 7.4 (7.3) | 8.5 (6.1); compacted 6.2 |
| 3 volumes as JSON lists | 25.1 (25.1) | 16.0 (15.8) |
| 3 volumes as one attachment each | 24.1 (24.0) | 15.9 (15.7) |
| 3 volumes as 64 tile attachments each | 24.0 (24.0) | 16.8 (16.6) |
| 3 volumes as JData tiles | – | 16.1 (15.9) |
| 3 volumes as one attachment each, after 20 changes of a 16³ block | 170.1 (24.2) | 44.6 (15.7) |
| ... compacted | 24.1 (24.0) | 15.8 (15.7) |

LoungeDB compresses what it stores and keeps its files within a few percent of their data
(see [Design](#design)); an update writes the changed chunks of an attachment only. Both
servers compact back to their data in use. (Disk figures from a one-round run after the
3-round one; the update figures differ between the two by the number of updates.)

**What this means.**

- **The server makes most of the difference, not the format.** With the same data stored
  the same way (JSON documents, attachments), LoungeDB answers document reads, listings and
  view queries 10-25 times faster, reduces and Mango queries 60-120 times faster, writes
  single documents 3.4 times as fast (one client or 16) and in bulk about twice as fast, and
  moves large documents and attachments 1.4-3 times faster.
- **BJData and JData matter for arrays.** A volume reads in 1.7 ms as BJData or raw through
  `_region`, against 232 ms as a JSON list on CouchDB; it uploads in 13 ms as BJData tiles,
  against 430-560 ms as a JSON list; and reading or changing a part of it costs what that
  part costs.
- **Against CouchDB at its best with arrays** (the client tiles the volume into attachments
  itself), `_region` is still 7-8 times faster, and the server does the tiling.
- **For small documents BJData is not faster than JSON**: LoungeDB writes JSON straight from
  the stored BJData, without building the document (see [JSON or BJData](#json-or-bjdata)).
- **Where it costs more:** changing a block through `_region` costs more than PUTting the one
  tile attachment it falls in (5.6 against 2.1 ms: the tile is decoded and encoded again, and
  the document's 64 tile references rewritten), though less than CouchDB's 5.0 ms for that
  tile.

### JSON or BJData

The same requests answered as JSON and as BJData (`Accept: application/bjdata`), from
`cargo run --release -p lounge-http --example formats`: server and client in one process,
HTTP on loopback, 8 cores. *Decode* is the client's time to parse the response (serde_json
into a `serde_json::Value`, lounge-bjdata into a `JValue`); JSON / BJData in each cell:

| request | response | 1 client, p50 (ms) | 16 clients (req/s) | decode |
|---|---:|---:|---:|---:|
| GET a small document (6 fields) | 171 B / 151 B | 0.02 / 0.02 | 265k / 280k | 0.8 / 0.7 µs |
| GET a 4 KB metadata document | 4.1 / 4.1 KiB | 0.03 / 0.04 | 202k / 150k | 19 / 18 µs |
| GET 10,000 floats (a JSON list) | 75 / 88 KiB | 0.38 / 0.32 | 18.7k / 21.3k | 438 / 168 µs |
| GET 10,000 small integers | 35 / 20 KiB | 0.23 / 0.30 | 29.5k / 22.5k | 257 / 179 µs |
| GET a 64³ float32 typed array | 1.54 / 1.00 MiB | 28 / 0.89 | 264 / 4,402 | 11.8 ms / 36 µs |
| GET a 128³ float32 JData volume (zlib tiles) | 5.04 / 3.78 MiB | 3.3 / 0.90 | 937 / 1,382 | 573 / 64 µs |
| `_all_docs?include_docs`, 100 small documents | 25.5 / 23.1 KiB | 0.10 / 0.22 | 59.4k / 30.0k | 115 / 119 µs |
| `_all_docs?include_docs`, 10 float lists | 755 / 881 KiB | 4.0 / 3.2 | 2.0k / 2.0k | 4.4 / 1.8 ms |
| `_bulk_get`, 100 small documents | 19.7 / 17.5 KiB | 0.12 / 0.27 | 52.0k / 23.1k | 104 / 104 µs |
| `_find` (indexed), 100 small documents | 16.3 / 14.5 KiB | 2.1 / 2.0 | 3.6k / 3.6k | 78 / 74 µs |
| view, 100 rows | 4.3 / 4.0 KiB | 0.13 / 0.15 | 53.8k / 49.9k | 22 / 23 µs |

Sending the same documents (PUT, one client, p50): a small or 4 KB document 0.4-0.6 ms either
way; 10,000 floats 2.4 / 1.6 ms; the 64³ typed array 38 / 5.3 ms; the JData volume 8.3 / 3.2 ms.

- **Arrays are where BJData pays.** A typed array has no JSON form but a list of decimal
  numbers (JData `_ArrayData_`): 1.5 MiB that takes 28 ms to write and 12 ms to parse, against
  1 MiB of raw floats served in 0.9 ms and decoded in 36 µs, 40 times faster end to end. Tiled
  JData travels as base64 text in JSON, a third larger and 4 times slower to serve.
- **Lists of numbers** parse 1.5-2.5 times faster as BJData; floats with few decimals are
  smaller as text (7 bytes) than as float64 (8), small integers smaller as BJData.
- **Ordinary documents gain nothing**: sizes within 10-15%, parse times equal. Listings
  (`_all_docs`, `_bulk_get`) are slower as BJData for now: their JSON is written straight
  from the stored bytes, their BJData through a document tree.

More on what was measured, and on LoungeDB's own benchmarks, in
[docs/performance.md](docs/performance.md).

## Design

LoungeDB is a Cargo workspace of small crates, each with its own tests:

| crate | what |
|---|---|
| `lounge-jvalue` | the document model: JSON values and typed N-D arrays |
| `lounge-bjdata` | BJData Draft 4 reader and writer (a port of jdai's), lazy member access |
| `lounge-jdata` | JData codecs (zlib, gzip, zstd, lz4, byte shuffling), N-D tile grids, regions |
| `lounge-revtree` | revision trees (a port of CouchDB's `couch_key_tree`), revision ids |
| `lounge-collate` | CouchDB's collation (ICU UCA, and raw) as byte-sortable keys |
| `lounge-storage` | the key-value layer over [redb](https://github.com/cberner/redb): snapshots, group commit, the value log, compaction |
| `lounge-blobstore` | content-addressed, chunked, compressed blobs (attachments, array tiles) |
| `lounge-db` | a database: updates, revisions, attachments, JData payloads, purge, compaction |
| `lounge-changes` | sequences and update notification |
| `lounge-js` | the QuickJS sandbox: map, reduce, filters, validation, show/list/update |
| `lounge-views` | map/reduce indexes, one file per design document |
| `lounge-mango` | Mango selectors and index selection |
| `lounge-auth` | users, password hashes, sessions, JWT, `_security` |
| `lounge-replicator` | the replication protocol as a client, and its scheduler |
| `lounge-fabric` | shards, copies on several nodes, quorums, merged results |
| `lounge-http` | CouchDB's HTTP API (axum), clustering, automatic compaction |
| `loungedb` | the server |

**Storage.** Each database (or shard) is one [redb](https://github.com/cberner/redb) file, an
ACID B-tree with snapshot reads, plus an append-only value log beside it
(`<file>.log.<generation>`). Document ids, sequences and revision trees live in the B-tree;
document bodies and data chunks of 4000 bytes or more go to the log, byte for byte, with a
marker (where, how long, a CRC-32) in the B-tree. redb gives a large value pages whose size is
a power of two, which no compaction gives back (files 1.3 to 2 times their data); the log does
not round, and files stay within a few percent of their data. Concurrent writers share disk
transactions and syncs (group commit): each applies its documents to the open transaction,
and the last one waiting commits for all; a commit syncs the log before the B-tree that points
into it.

**Compaction** runs while reads and writes go on: writers move to a new generation of the log,
the data still in use is copied from a snapshot into another without a lock, and each entry is
pointed at its copy in short transactions unless it changed meanwhile. CouchDB's semantics are
kept: old revisions stay readable until compaction prunes them, and `sizes.active` counts the
leaf revisions only.

**Documents** are BJData, read lazily: a Mango selector, a JSON index or `_jpath` reads the
members it needs and skips the others where they lie (the JSON-Mmap idea), and a document goes
out as JSON straight from its stored bytes. View rows are kept under byte-sortable keys in ICU
collation order, with counts per block, so that `skip` and `offset` cost little.

More in [docs/plan.md](docs/plan.md) (the design and its phases),
[docs/clustering.md](docs/clustering.md), [docs/performance.md](docs/performance.md) and
[docs/compat-matrix.md](docs/compat-matrix.md).

## Testing

```shell
make lint test                      # clippy, and the workspace's tests
make coverage                       # line coverage (95%)
compat/run-elixir.sh                # CouchDB's Elixir suite against LoungeDB
Q=4 compat/run-elixir.sh            # ... on databases of 4 shards
CLUSTER=3 Q=6 compat/run-elixir.sh  # ... on a cluster of 3 nodes
compat/run-pouchdb.sh               # PouchDB's suites
compat/run-interop.sh               # replication with CouchDB 3, both ways
compat/run-fauxton.sh               # a headless browser through Fauxton's pages
compat/run-cluster-faults.sh        # a node stopped and started again under writes
compat/run-h2h.sh                   # the benchmark against CouchDB above
compat/run-fuzz.sh                  # fuzzing of the HTTP layer and BJData
```

The `compat` scripts run in Docker; the Elixir suite comes from a checkout of CouchDB's source
(`COUCHDB_SRC`); see [compat/README.md](compat/README.md).

## Contribution and Feedback

LoungeDB is an open-source project: you can use it, change it, and send your changes back so
that everyone can enjoy the improvement. Get the source with

```shell
git clone https://github.com/fangq/loungedb.git loungedb
```

make your changes, and submit them as a pull request on GitHub. Before committing, run
`make pretty` (formatting) and `make lint test`; `make hooks` installs a hook that checks the
formatting before each commit. Questions and suggestions are welcome as GitHub issues.

## Acknowledgement

LoungeDB follows [Apache CouchDB](https://couchdb.apache.org) (Apache License 2.0): its
revision trees are ported from `couch_key_tree`, its query server runs CouchDB's `render.js`
and `mimeparse.js` unchanged, and its behaviour is checked against CouchDB's own tests. Its
BJData reader and writer are a port of [jdai](https://github.com/NeuroJSON/jdai)'s. It builds
on these open-source libraries, among others (see `Cargo.lock` and NOTICE):

1. **redb**: https://github.com/cberner/redb — the B-tree store (MIT or Apache 2.0)
2. **rquickjs and QuickJS**: https://github.com/DelSkayn/rquickjs — JavaScript for views and
   design functions (MIT)
3. **ICU4X**: https://github.com/unicode-org/icu4x — Unicode collation (Unicode License v3)
4. **tokio, axum, hyper**: https://tokio.rs — the HTTP server (MIT)
5. **zstd, lz4_flex, flate2**: compression (BSD, MIT, and MIT or Apache 2.0)
6. **reqwest**: https://github.com/seanmonstar/reqwest — the HTTP client of the replicator
   and the cluster (MIT or Apache 2.0)
7. **mimalloc**: https://github.com/microsoft/mimalloc — the server's allocator (MIT)

Fauxton (https://github.com/apache/couchdb-fauxton, Apache License 2.0) is not included: it is
built from its source by `scripts/build-fauxton.sh`.
