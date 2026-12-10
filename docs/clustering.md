# Clustering (Phase 8): design

Status: steps 1-4 (below) are built: databases of several shards, spread over several
nodes, with copies of each shard kept the same by internal replication (`lounge-fabric`,
`PUT /db?q=N&n=M`, `[cluster] q`, `n`, `nodes`), copies moved by editing the shard map, and
ranges split by `/_reshard` jobs. This note picks up where plan.md's Phase 8 leaves
off and ties each part to what exists in the code now. CouchDB's own modules are named
where loungedb follows them (`mem3`, `fabric`, `rexi`).

## Goals and limits

- Several loungedb nodes serve one set of databases. Each database is split into `q`
  shards, and each shard is kept on `n` nodes. A client can talk to any node and sees the
  same HTTP API as on one node, including `_changes`, views, `_find` and replication.
- A node that is down, or a partition, does not stop reads and writes while a quorum of
  copies is reachable. Copies converge afterwards.
- **Not a goal: joining a CouchDB cluster.** CouchDB nodes talk Erlang distribution to each
  other. loungedb and CouchDB clusters still replicate with each other over HTTP, as they
  already do (`compat/run-interop.sh`).
- Single-node behaviour stays exactly as it is. A database with `q=1` on one node is the
  database of today.

## Data model

**Shards.** A database has `q` ranges of the 32-bit hash space: `[0, 2^32/q)` and so on, the
last one ending at `ffffffff`, as `mem3_util:make_key_ranges/1` makes them. A document goes
to the range holding `crc32(doc id)` (`mem3_hash:crc32/1`). `_local` documents hash the same
way. A shard is an ordinary `lounge_db::Database` file:
`<data>/shards/<lo>-<hi>/<db>.<suffix>.redb`. `<suffix>` is the creation time, as CouchDB's
`shard_suffix`, so a database made again under the same name never meets old files. Each
shard's indexes sit beside it (`.<file>_design/`, as `lounge_views::files` already does).

**Shard map.** This is the `_dbs` database, replicated to every node. It holds one document
per database, in CouchDB's form: `by_node` (node → ranges), `by_range` (range → nodes),
`shard_suffix`, `props` and a `changelog`. Using the same form lets CouchDB's tools and
`/_dbs` readers make sense of it.

**Membership.** The `_nodes` database: one document per node (`couchdb@host`-style name, and
the node's URL here). `[cluster] seedlist` names the nodes to contact first. `/_up` answers
404 until `_nodes`, `_dbs` and `_users` have been synced from a seed, as CouchDB does.
`/_membership` lists `all_nodes` and `cluster_nodes`.

Defaults come from `[cluster] q` and `n` (CouchDB: 2 and 3). `PUT /db?q=8&n=3` overrides
them, and `placement` (zones) comes last.

## How nodes talk

**As built (step 2): one internal endpoint, `POST /_cluster/rpc/<op>`, one operation per
shard method** (`lounge_fabric::remote`, `lounge_views::remote`), BJData both ways, signed
with HMAC-SHA256 of `[cluster] secret`. The plan below was to reuse the public endpoints;
the coordinator turned out to need operations they do not offer as they are (unfinalized
reductions, raw scans, feeds with full revision trees, writes with their validator), so the
operations follow `Database`'s methods instead. What follows is the original reasoning,
kept for the parts that still hold (a shard is a database; HTTP/2 between nodes).

**Planned: over the HTTP API itself, not a new RPC protocol.** A shard is a database, and every
operation a coordinator needs on a shard (open_revs, `_bulk_docs` with `new_edits=false`,
`_all_docs` ranges, `_changes`, view queries, `_revs_diff`, `_local` docs) is already an
endpoint with tests and fuzzing behind it. Internal requests go to
`/_node/_local/_shards/<shard name>/...`, which `handle_as` routes to the shard's
`Database` as the cluster's system user.
- **Transport:** persistent HTTP/2 between nodes (reqwest with `http2`, already a dependency
  of the replicator).
- **Authentication:** an HMAC header over the request with `[cluster] secret`, shared by the
  nodes. It is checked before anything else, and those paths are never open to other
  credentials.
- **Replicator:** its `Transport` trait already abstracts the endpoint. A `ShardTransport`
  adds the shard prefix, so the replicator core serves internal replication unchanged.

The cost is serialising to JSON or BJData between nodes, where Erlang sends terms. For
document bodies we can send `Accept: application/bjdata`, which the API already offers. If
profiling ever shows the HTTP layer dominates, a framed protocol can replace the transport
behind the same calls.

## The coordinator (`fabric`)

Every request that names a database goes through a coordinator on the node that received
it. Per operation:

| Operation | Fan-out | Answer when | Merge |
|---|---|---|---|
| doc GET | the `n` copies of its range | `r` (default quorum, `n/2+1`) agree, or all have answered | newest by revision tree; differing copies get a read repair (write the missing revisions with `new_edits=false`) |
| doc PUT/DELETE, `_bulk_docs` | `n` copies per document's range | `w` have written | 201 at `w`, 202 when fewer answered before the timeout, as `fabric_doc_update` |
| `_all_docs`, views | one copy per range | every range answered | k-way merge in key order (ids: raw bytes; views: `lounge_collate` sort keys, already memcmp-ordered); `skip`/`limit` applied after the merge |
| reduce | one copy per range | every range answered | each range reduces its part; the coordinator rereduces (built-ins in Rust, JS via `rereduce`) |
| `_changes` | one copy per range | streams | rows interleaved as they come; the sequence is a vector (below) |
| `_find` | one copy per range | every range answered | merge by the sort, or unsorted; the bookmark holds a position per range |
| db info | one copy per range | every range answered | sums of counts and sizes; `update_seq` is the vector |

**Choosing the copy** for range-wide reads: a local copy if there is one, else the first
live node in `by_range` order. If a copy fails mid-stream, the coordinator restarts that
range on another copy from the last key or sequence it passed on, as `fabric_streams` does.

**Sequences.** `lounge_changes::format_seq` already writes a versioned opaque part
(`"<n>-" + base64url([1, n])`). Version 2 carries `[(node, range, seq)]`, the same
information as `fabric_view_changes:pack_seqs/1`. The numeric prefix is the sum of the
`seq`s, so clients that read it as a number still see it grow. Reading a version-2 sequence
on another node maps each range to any copy. A copy that has not reached that `seq` replays
a little more, which `_changes` allows (CouchDB's "rewind"). A version-1 sequence, an integer
or any other value still works: it means 0 for every range.

**Views and indexes** stay per shard. Each shard copy indexes its own documents with
today's incremental indexer, and the coordinator only merges. `stable=true&update=false`
reads the copies chosen above. `_view_cleanup` and `_compact/{ddoc}` fan out to every copy.

## Internal replication (`mem3_sync`, `mem3_rep`)

Copies of a range converge in two ways:
- **After each write.** A node that wrote a document pushes the change to the other copies
  when they missed the write (they were down, or answered after `w`).
- **Continuously, anti-entropy.** For each range and pair of copies, the replicator core
  (changes → revs_diff → bulk_get → bulk_docs) runs over `ShardTransport`. Its checkpoints
  are `_local/shard-sync-<hash of source, target>`, as `mem3_rep` names them, with purge
  infos replicated too.

**Security objects** are replicated like `_dbs` documents (`mem3_sync_security`).

## Changing the cluster

- **Adding a node:** it joins through the seedlist and gets no shards until a placement
  change (below).
- **Moving a shard:** add a copy in `by_node`/`by_range` (it fills by internal replication),
  wait until it has caught up, then drop the old copy, as `_reshard`'s move jobs do. Writes
  continue throughout, because the old copy keeps answering until the map changes.
- **Splitting a range** (resharding): two new shard files fill from the old one by the hash
  of each document's id (step 4 below).

## Order of work

1. **Done.** Shard routing on one node: `q` local shards per database, a coordinator doing
   the merges, version-2 sequences. Single-node tests and the Elixir suite must still pass
   with `q=4`; merges are where most bugs will be, and they are testable without a network.
   - `lounge-fabric::Db`: routing by `crc32(id)`, batches split and answered in order,
     `_all_docs`/`_local_docs` merged, `_changes` shard by shard with `SeqVec` resume points.
   - `lounge-views::shards`: map rows merged in index order, reductions rereduced across
     shards (`_first`/`_last` break ties by doc id, as `couch_query_servers` does).
   - The shard map is `_dbs` (CouchDB's document form); files are
     `shards/<lo>-<hi>/<db>.<suffix>.redb`; system databases keep one shard.
   - Differential property tests compare databases of 1, 3 and 4 shards (documents,
     `_all_docs`, feeds read in pages, every view query and reduce).
   - With `q=4` (`LOUNGEDB_Q=4`, `Q=4 compat/run-*.sh`): every Rust test, the Elixir suite
     (517 of 524, the same as one shard) and all of PouchDB's suites pass.
   - Left for later: a view's `update_seq` is the shards' sum, not a vector.
2. **Done (one copy of each shard).** `_dbs` on every node and the internal transport:
   - membership is static (`[cluster] nodes = name=url, ...` on every node, `[cluster]
     secret`); a new database's ranges go to the nodes in turn, its map is sent to every
     node, which makes its own shard files; deletion goes to every node;
   - a remote shard has the methods of a local one; feeds and scans page; writes carry their
     validator as data and are validated where the shard is; views and `_find` merge over
     local and remote shards alike; feeds of databases with remote shards look again every
     half second (writes through other nodes notify nothing here);
   - tests: the differential tests also run with half the shards behind a loopback that sends
     every call through bytes; three nodes over real HTTP in one test process; and
     `CLUSTER=3 Q=6 compat/run-elixir.sh` (three containers, the suite against the first):
     517 of 524, as on one node.
   - Left for step 3: `_users`, `_replicator` and the other system databases stay on each
     node; a node that is down when a database is made or deleted misses it.
3. **Done, without quorum answers or read repair.** Copies and internal replication:
   - a range's `n` copies (`?n=`, `[cluster] n`, 3 by default, at most the nodes) on nodes
     `i, i+1, ...`; reads from the first copy that answers, writes to every copy (a
     document's answer the first success); feeds tag each range's sequence with the copy
     read, and start a range over when resumed on another copy;
   - each node pushes its copies to the others every `[cluster] sync_interval_ms` (2000):
     changes after a checkpoint (`_local/shard-sync-<node>`), the revisions the target lacks,
     written as replicated edits; a copy made late also gets the security object;
   - the shard map (`_dbs`) is synced the same way, so a node away when a database is made
     or deleted learns of it (it closes databases gone from the map and removes shard files
     no map uses); creating or deleting does not wait for nodes that are away;
   - tests: differential tests with 3 copies and with a copy of every range never answering;
     diverging copies converge; three nodes over HTTP (writes while a node is gone, its
     catch-up, a node away while databases are made and deleted);
     `compat/run-cluster-faults.sh` stops a container during writes in Docker; and
     `CLUSTER=3 Q=4 compat/run-elixir.sh` (3 copies): 517 of 524, as on one node.
   - Not done: `w`/`r` quorums (a write is a success as soon as one copy has it, never
     202), read repair (a copy back from away answers stale reads until the next round),
     `_users` and the other system databases shared between nodes, purges and `_local`
     documents between copies, and a security object changed while a copy was away.
4. **Done.** Shard moves, then resharding:
   - the shard map names its ranges (`by_range`), so ranges need not be equal; a feed's
     sequence tags each range's part with a mark of the copy's node, not its place, so it
     keeps naming that copy when copies change (a sequence of another layout, as after a
     split, starts over);
   - **moving a copy**: `GET`, edit and `PUT /_node/_local/_dbs/{db}` (`by_range`; a stale
     `_rev`, a changed `shard_suffix` or ranges that do not cover the hash space are
     refused). Add the new copy first: it is made where it is named and filled by internal
     replication; once it has caught up, drop the old one from the map. Every node opens the
     database again with the new map as it learns of it (keeping the files it has open); a
     node that lost a copy keeps the file a few seconds, for requests under way, then drains
     it into the copies that hold its range now (a write that reached it late is not lost)
     and removes it. Replacing a copy in one step works too, but reads of that range can
     miss documents until the drain has run;
   - **splitting**: `POST /_reshard/jobs {"type": "split", "db": ...}` (every range, or one
     by `range` or `shard`). A job copies each node's copy of the range into two half files
     by the hash of each id (`_local` documents too), tops them off until a pass finds
     nothing new, puts the halves in the map on the same nodes, and waits for the old file
     to be drained and removed; `/_reshard/state` and a job's `state` stop and resume
     jobs. A database of one file is split the same way, its file being the whole range;
     its file is drained into the halves. Jobs are kept in memory: one cut short by a
     restart leaves half files no map names, which are drained back and removed;
   - `GET /{db}/_shards`, `/{db}/_shards/{docid}`, `POST /{db}/_sync_shards`;
   - tests: a range moved between nodes and another split on a third node, through HTTP,
     with writes during the split (`tests/cluster.rs`); a database of one file split while
     written to, a half split again, jobs stopped and resumed (`tests/reshard.rs`); the
     Elixir suite on one shard, four, and three nodes: 572 of 572.
   - Not done: views are built for the halves when first queried (CouchDB builds them
     before switching), and merging ranges back.

## Risks

- **Merged `_changes` and sequence vectors** are where CouchDB itself has had subtle bugs
  (rewinds, duplicate rows). The property to test: following a feed from any sequence it
  gave, on any node, never misses a change.
- **Quorum timeouts versus slow nodes:** answering 202 too often confuses clients. Use
  CouchDB's `[fabric] request_timeout` defaults and expose per-node latency in `_stats`.
- **Merged views** must use the same collation everywhere. Every node gets the same
  `lounge_collate` version, and indexes record their collator (they already do), so a mixed
  cluster refuses to merge views made with different ones.
