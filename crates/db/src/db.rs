//! One database: documents, their revision trees and sequences, in one store file.
//!
//! The update path follows CouchDB's `couch_db:update_docs/3` and `couch_db_updater`:
//!
//! - **Interactive edits** (`new_edits=true`): an edit must name a current leaf of the tree in
//!   `_rev` (or none, for a new document or one whose winner is deleted), else it is a
//!   conflict. It gets a new revision id. Re-creating a deleted document grafts the new
//!   revision onto the winning deleted one.
//! - **Replicated edits** (`new_edits=false`): the given revision path is merged into the tree
//!   as it is, conflicts and all. A revision already stored keeps its body; one that only
//!   lengthens a known path adds just the path.
//! - **all_or_nothing**: interactive revision ids, but merged as replicated edits (so they may
//!   create conflicts), and nothing is written if any document is rejected.
//!
//! Every document id changed by a batch gets the next update sequence; its previous sequence
//! leaves the `by_seq` table, so `by_seq` lists each document once, at its last change. Trees
//! are stemmed to `revs_limit` after each batch. All of a batch commits atomically.

use std::collections::{HashMap, HashSet};
use std::ops::Bound;
use std::path::Path;
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use lounge_jvalue::{JValue, Object};
use lounge_revtree::keytree::{self, MergeResult, TreeValue};
use lounge_revtree::rev::revs_to_path;
use lounge_revtree::{Rev, RevId};
use lounge_storage::{Reader, Store, Table, Write};
use md5::{Digest, Md5};

use crate::atts::{self, Att, AttData, StoredAtt, StoredBody};
use crate::doc::{validate_doc_id, Doc, Revs};
use crate::info::{put_varint, DocTree, FullDocInfo, Leaf, RevValue};
use crate::Error;

pub(crate) const META: Table = Table::new("meta");
pub(crate) const BY_ID: Table = Table::new("by_id");
pub(crate) const BY_SEQ: Table = Table::new("by_seq");
pub(crate) const BODIES: Table = Table::spilled("bodies");

pub(crate) const UPDATE_SEQ: &[u8] = b"update_seq";
/// Bytes of revisions that are no longer leaves (their bodies, and attachments their leaves
/// no longer use), stored until compaction drops them: not counted as active, as CouchDB
/// counts the leaves' sizes only.
pub(crate) const STALE: &[u8] = b"stale_bytes";
pub(crate) const DOC_COUNT: &[u8] = b"doc_count";
pub(crate) const DOC_DEL_COUNT: &[u8] = b"doc_del_count";
const REVS_LIMIT: &[u8] = b"revs_limit";
/// Counts of live documents by block of ids, for `_all_docs` offsets.
pub(crate) const ID_BLOCKS: Table = Table::new("id_blocks");
/// Count blocks over `by_seq` (every entry): how many changes come after a sequence.
pub(crate) const SEQ_BLOCKS: Table = Table::new("seq_blocks");
/// The groups of the id blocks, and of the seq blocks.
pub(crate) const ID_GROUPS: Table = Table::new("id_groups");
pub(crate) const SEQ_GROUPS: Table = Table::new("seq_groups");
/// Set (to [`BLOCKS_LAYOUT`]) once the seq blocks are kept as they are now: databases made
/// before them, or before their groups, get them on open.
const SEQ_BLOCKS_KEPT: &[u8] = b"seq_blocks";
/// The same for the id blocks.
const ID_BLOCKS_KEPT: &[u8] = b"id_blocks";
/// 1: blocks; 2: blocks in groups.
const BLOCKS_LAYOUT: &[u8] = &[2];
/// Most counted entries of a block, and most blocks of a group.
const BLOCK_MAX: u64 = 128;
const GROUP_MAX: u64 = 64;

fn live(v: &[u8]) -> bool {
    matches!(FullDocInfo::peek_deleted(v), Ok(false))
}

/// The count blocks of the live document ids.
pub(crate) fn id_blocks() -> lounge_storage::CountBlocks<'static> {
    lounge_storage::CountBlocks {
        blocks: ID_BLOCKS,
        items: BY_ID,
        prefix_len: 0,
        max: BLOCK_MAX,
        counted: &live,
        groups: Some((ID_GROUPS, GROUP_MAX)),
    }
}

fn any(_: &[u8]) -> bool {
    true
}

/// The count blocks of the changes (`by_seq`).
pub(crate) fn seq_blocks() -> lounge_storage::CountBlocks<'static> {
    lounge_storage::CountBlocks {
        blocks: SEQ_BLOCKS,
        items: BY_SEQ,
        prefix_len: 0,
        max: BLOCK_MAX,
        counted: &any,
        groups: Some((SEQ_GROUPS, GROUP_MAX)),
    }
}

/// Records a document's change at `seq`, counted.
pub(crate) fn put_seq(w: &mut dyn Write, seq: u64, id: &str) -> Result<(), Error> {
    w.put(BY_SEQ, &seq.to_be_bytes(), id.as_bytes())?;
    seq_blocks().add(w, &seq.to_be_bytes())?;
    Ok(())
}

/// Forgets a document's earlier change at `seq`.
pub(crate) fn delete_seq(w: &mut dyn Write, seq: u64) -> Result<(), Error> {
    if w.delete(BY_SEQ, &seq.to_be_bytes())? {
        seq_blocks().remove(w, &seq.to_be_bytes())?;
    }
    Ok(())
}

/// Keeps the id blocks in step with a document going live or not.
pub(crate) fn count_live(w: &mut dyn Write, id: &str, was: bool, is: bool) -> Result<(), Error> {
    match (was, is) {
        (false, true) => id_blocks().add(w, id.as_bytes())?,
        (true, false) => id_blocks().remove(w, id.as_bytes())?,
        _ => {}
    }
    Ok(())
}

/// Changes to the count blocks gathered over a write, applied together.
#[derive(Default)]
pub(crate) struct BlockCounts {
    pub seq_gone: Vec<Vec<u8>>,
    pub seq_new: Vec<Vec<u8>>,
    pub id_gone: Vec<Vec<u8>>,
    pub id_new: Vec<Vec<u8>>,
}

impl BlockCounts {
    /// [`count_live`], gathered.
    pub fn live(&mut self, id: &str, was: bool, is: bool) {
        match (was, is) {
            (false, true) => self.id_new.push(id.as_bytes().to_vec()),
            (true, false) => self.id_gone.push(id.as_bytes().to_vec()),
            _ => {}
        }
    }

    pub fn apply(self, w: &mut dyn Write) -> Result<(), Error> {
        seq_blocks().apply(w, self.seq_gone, self.seq_new)?;
        id_blocks().apply(w, self.id_gone, self.id_new)?;
        Ok(())
    }
}

/// CouchDB's default `revs_limit`.
pub const DEFAULT_REVS_LIMIT: u64 = 1000;

/// How `update_docs` treats the documents.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UpdateOptions {
    /// false: replicated edits (`new_edits=false`).
    pub new_edits: bool,
    /// Apply all or none; edits may then create conflicts.
    pub all_or_nothing: bool,
}

impl Default for UpdateOptions {
    fn default() -> Self {
        UpdateOptions {
            new_edits: true,
            all_or_nothing: false,
        }
    }
}

/// A `validate_doc_update` hook: called for each document an update brings a body for (not
/// for one that only lengthens a known path), with the revision it replaces when that is
/// stored (the edited revision, or for a replicated edit its closest stored ancestor). An
/// error rejects that document alone.
pub trait Validator {
    fn validate(&self, new: &Doc, old: Option<&Doc>) -> Result<(), Error>;

    /// The validator as data, for a shard on another node to rebuild and run inside its own
    /// write (`None`: it cannot be sent; `Null`: no validation).
    fn wire(&self) -> Option<lounge_jvalue::JValue> {
        None
    }
}

/// The validator that accepts everything.
pub struct NoValidation;

impl Validator for NoValidation {
    fn validate(&self, _: &Doc, _: Option<&Doc>) -> Result<(), Error> {
        Ok(())
    }

    fn wire(&self) -> Option<lounge_jvalue::JValue> {
        Some(lounge_jvalue::JValue::Null)
    }
}

/// Database statistics, as `GET /{db}` reports them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DbInfo {
    pub update_seq: u64,
    pub doc_count: u64,
    pub doc_del_count: u64,
}

/// What `open_doc` adds to a document.
#[derive(Clone, Debug, Default)]
pub struct OpenOptions {
    /// This revision instead of the winner (deleted revisions are returned too).
    pub rev: Option<Rev>,
    /// `_revisions`: the revision ids from this one back.
    pub revs: bool,
    /// `_revs_info`: each revision back, with whether its body is available.
    pub revs_info: bool,
    /// `_conflicts`: the other live leaves.
    pub conflicts: bool,
    /// `_deleted_conflicts`: the other deleted leaves.
    pub deleted_conflicts: bool,
    /// `_local_seq`: the sequence of the document's last change.
    pub local_seq: bool,
    /// `_times` (LoungeDB): when the document was created and the revision written.
    pub times: bool,
    /// Only the attachments whose names start with this (LoungeDB's `atts_under`: one
    /// folder of a document's files).
    pub atts_under: Option<String>,
    /// The most attachment and array data (bytes) a document may carry out (LoungeDB's
    /// response budget): beyond it, the read fails (413) instead of building it.
    pub max_inline: Option<u64>,
    /// Attachment data inline (base64) instead of stubs.
    pub attachments: bool,
    /// Data only for the attachments changed since the latest of these revisions found on
    /// the document's path (implies `attachments` for those).
    pub atts_since: Option<Vec<Rev>>,
    /// For attachments whose data is wanted, say `"follows": true` instead of inlining it
    /// (the caller sends the data in a multipart body, in `_attachments` order).
    pub att_follows: bool,
    /// JData array payloads as byte arrays (for BJData responses) instead of base64.
    pub binary: bool,
    /// `att_encoding_info`: say which attachments are stored gzip-encoded; data that follows
    /// is then sent encoded.
    pub att_encoding_info: bool,
}

/// A database.
pub struct Database {
    name: String,
    /// The file, when there is one.
    path: Option<std::path::PathBuf>,
    /// Unique to this open database (indexes in memory are kept by it).
    instance: u64,
    /// Shared by transactions; taken exclusively to compact the file.
    store: RwLock<Store>,
    /// Which attachments are stored gzip-encoded.
    att_compression: RwLock<crate::atts::AttCompression>,
    design_gen: std::sync::atomic::AtomicU64,
    /// Blobs stored ahead of the document that will refer to them (a region write stores its
    /// tiles, then the new revision), and when: compaction leaves them alone for a while.
    pub(crate) fresh_blobs: std::sync::Mutex<HashMap<lounge_blobstore::BlobId, std::time::Instant>>,
    /// Concurrent updates, grouped into one commit.
    batch: crate::batch::Batcher,
    /// The times of changes, never going back.
    clock: crate::time::Clock,
}

pub(crate) fn u64_be(b: Option<Vec<u8>>) -> u64 {
    b.and_then(|v| v.try_into().ok()).map(u64::from_be_bytes).unwrap_or(0)
}

/// The key of a stored revision body: varint id length, id, position (8 bytes), revision id.
pub(crate) fn body_key(id: &str, rev: &Rev) -> Vec<u8> {
    let mut k = Vec::with_capacity(id.len() + rev.id.as_bytes().len() + 12);
    put_varint(&mut k, id.len() as u64);
    k.extend_from_slice(id.as_bytes());
    k.extend_from_slice(&rev.pos.to_be_bytes());
    k.extend_from_slice(rev.id.as_bytes());
    k
}

/// A stored body: a version byte, then the fields as BJData.
pub(crate) fn encode_body(body: &Object) -> Result<Vec<u8>, Error> {
    let mut out = vec![1u8];
    lounge_bjdata::encode_into(
        &JValue::Object(body.clone()),
        &lounge_bjdata::WriteOptions::storage(),
        &mut out,
    )
    .map_err(|e| Error::Corrupt(e.to_string()))?;
    Ok(out)
}

pub(crate) fn decode_body(b: &[u8]) -> Result<Object, Error> {
    match b.split_first() {
        Some((1, rest)) => match lounge_bjdata::decode(rest) {
            Ok(JValue::Object(o)) => Ok(o),
            Ok(_) => Err(Error::Corrupt("a stored body that is not an object".into())),
            Err(e) => Err(Error::Corrupt(e.to_string())),
        },
        _ => Err(Error::Corrupt("unknown body version".into())),
    }
}

/// A new revision id: md5 over the deletion flag, the previous revision and the body (the
/// inputs of `couch_db:new_revid/1`, though not its Erlang term encoding).
fn new_rev_id(deleted: bool, prev: Option<&Rev>, body: &[u8]) -> RevId {
    let mut h = Md5::new();
    h.update(b"lounge-rev-1");
    h.update([deleted as u8]);
    let mut p = Vec::new();
    match prev {
        Some(r) => {
            put_varint(&mut p, r.pos);
            put_varint(&mut p, r.id.as_bytes().len() as u64);
            p.extend_from_slice(r.id.as_bytes());
        }
        None => put_varint(&mut p, 0),
    }
    h.update(&p);
    h.update(body);
    RevId::from_bytes(&h.finalize())
}

/// A document prepared for the updater.
struct Prepared {
    idx: usize,
    doc: Doc,
    /// Revision path after any new revision id (newest first).
    revs: Revs,
    /// The body to store and its encoding, unless only the revision path is merged.
    body: Option<(StoredBody, Vec<u8>)>,
}

impl Database {
    /// Opens (or creates) the database stored at `path`.
    pub fn open(name: &str, path: impl AsRef<Path>) -> Result<Database, Error> {
        let p = path.as_ref().to_path_buf();
        Database::with_store(name, Store::open(&p)?, Some(p))
    }

    /// A database in memory, for tests.
    pub fn in_memory(name: &str) -> Result<Database, Error> {
        Database::with_store(name, Store::in_memory()?, None)
    }

    fn with_store(name: &str, store: Store, path: Option<std::path::PathBuf>) -> Result<Database, Error> {
        static INSTANCES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        if store.read()?.get(META, ID_BLOCKS_KEPT)?.as_deref() != Some(BLOCKS_LAYOUT) {
            let mut w = store.write()?;
            id_blocks().rebuild(&mut w)?;
            w.put(META, ID_BLOCKS_KEPT, BLOCKS_LAYOUT)?;
            w.commit()?;
        }
        if store.read()?.get(META, SEQ_BLOCKS_KEPT)?.as_deref() != Some(BLOCKS_LAYOUT) {
            let mut w = store.write()?;
            seq_blocks().rebuild(&mut w)?;
            w.put(META, SEQ_BLOCKS_KEPT, BLOCKS_LAYOUT)?;
            w.commit()?;
        }
        Ok(Database {
            name: name.into(),
            path,
            instance: INSTANCES.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            store: RwLock::new(store),
            att_compression: RwLock::new(Default::default()),
            design_gen: std::sync::atomic::AtomicU64::new(0),
            fresh_blobs: Default::default(),
            batch: Default::default(),
            clock: Default::default(),
        })
    }

    /// A count that grows after every committed change to a design document: what a cache
    /// of design documents (with [`Database::instance`]) is kept by.
    pub fn design_gen(&self) -> u64 {
        self.design_gen.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn design_changed(&self) {
        self.design_gen.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// The database's file (`None` in memory).
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// A number no other database opened by this process has.
    pub fn instance(&self) -> u64 {
        self.instance
    }

    /// Which attachments later writes store gzip-encoded (`[attachments]` settings).
    pub fn set_att_compression(&self, c: crate::atts::AttCompression) {
        let mut g = self.att_compression.write().unwrap_or_else(|e| e.into_inner());
        if *g != c {
            *g = c;
        }
    }

    /// A read snapshot of the database's store (indexes were kept in the same file once).
    pub fn read_txn(&self) -> Result<lounge_storage::ReadTxn, Error> {
        Ok(self.store().read()?)
    }

    /// The store's write transaction (to clear indexes kept in the same file once).
    pub fn write_txn(&self) -> Result<lounge_storage::WriteTxn, Error> {
        Ok(self.store().write()?)
    }

    pub(crate) fn store(&self) -> RwLockReadGuard<'_, Store> {
        self.store.read().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn store_mut(&self) -> RwLockWriteGuard<'_, Store> {
        self.store.write().unwrap_or_else(|e| e.into_inner())
    }

    pub fn info(&self) -> Result<DbInfo, Error> {
        let r = self.store().read()?;
        Ok(DbInfo {
            update_seq: u64_be(r.get(META, UPDATE_SEQ)?),
            doc_count: u64_be(r.get(META, DOC_COUNT)?),
            doc_del_count: u64_be(r.get(META, DOC_DEL_COUNT)?),
        })
    }

    /// The update and purge sequences, read together: what an index compares with its own.
    pub fn seqs(&self) -> Result<(u64, u64), Error> {
        let r = self.store().read()?;
        Ok((
            u64_be(r.get(META, UPDATE_SEQ)?),
            u64_be(r.get(META, crate::maint::PURGE_SEQ)?),
        ))
    }

    /// The bytes in use, and the free ones within the file (what redb reports).
    /// `(active, free)`: bytes in use (the revisions that are leaves) and bytes compaction
    /// would give back.
    pub fn space(&self) -> Result<(u64, u64), Error> {
        let (used, free) = self.store().space()?;
        let stale = u64_be(self.store().read()?.get(META, STALE)?).min(used);
        Ok((used - stale, free + stale))
    }

    /// `(file, active)`: bytes on disk (the database file and its value log; in memory, what
    /// the store holds, free space included) and bytes in use, as `sizes` reports them.
    pub fn sizes(&self) -> Result<(u64, u64), Error> {
        let (active, free) = self.space()?;
        let file = match &self.path {
            Some(p) => lounge_storage::disk_size(p),
            None => active + free,
        };
        Ok((file, active))
    }

    /// Whether the file is of a layout from before the value log (compaction upgrades it).
    pub fn needs_upgrade(&self) -> bool {
        self.store().needs_upgrade()
    }

    pub fn revs_limit(&self) -> Result<u64, Error> {
        let r = self.store().read()?;
        Ok(r.get(META, REVS_LIMIT)?.map_or(DEFAULT_REVS_LIMIT, |v| u64_be(Some(v))))
    }

    pub fn set_revs_limit(&self, limit: u64) -> Result<(), Error> {
        if limit == 0 {
            return Err(Error::BadRequest("revs_limit must be positive".into()));
        }
        let mut w = self.store().write()?;
        w.put(META, REVS_LIMIT, &limit.to_be_bytes())?;
        w.commit()?;
        Ok(())
    }

    /// The revision record of a document id.
    pub fn doc_info(&self, id: &str) -> Result<Option<FullDocInfo>, Error> {
        load_info(&self.store().read()?, id)
    }

    // ---- updates ----------------------------------------------------------------------------

    /// Applies documents: one result per document, in order, `Ok(rev)` with the revision
    /// stored (for replicated edits, the one given).
    pub fn update_docs(&self, docs: Vec<Doc>, opts: UpdateOptions) -> Result<Vec<Result<Rev, Error>>, Error> {
        self.update_docs_with(docs, opts, &NoValidation)
    }

    /// `update_docs`, with each document that brings a body checked by `v` first.
    pub fn update_docs_with(
        &self,
        docs: Vec<Doc>,
        opts: UpdateOptions,
        v: &dyn Validator,
    ) -> Result<Vec<Result<Rev, Error>>, Error> {
        // concurrent calls share a transaction and its commit
        let (results, design) = self
            .batch
            .run(|| Ok(self.store().write()?), |txn| self.apply_docs(txn, docs, opts, v))?;
        if design {
            self.design_changed();
        }
        Ok(results)
    }

    /// Applies documents to a write transaction (not committing it): the results, and whether
    /// a design document changed.
    fn apply_docs(
        &self,
        txn: &lounge_storage::WriteTxn,
        docs: Vec<Doc>,
        opts: UpdateOptions,
        v: &dyn Validator,
    ) -> Result<(Vec<Result<Rev, Error>>, bool), Error> {
        let n = docs.len();
        let mut results: Vec<Option<Result<Rev, Error>>> = vec![None; n];
        // the tables opened once for the whole batch
        let mut w = txn.writer();
        let revs_limit = w
            .get(META, REVS_LIMIT)?
            .map_or(DEFAULT_REVS_LIMIT, |v| u64_be(Some(v)))
            .max(1);

        // group by id, in order of first appearance
        let mut order: Vec<String> = Vec::new();
        let mut groups: HashMap<String, Vec<(usize, Doc)>> = HashMap::new();
        for (i, mut doc) in docs.into_iter().enumerate() {
            // revisions past revs_limit would be stemmed right after the merge: leaving them
            // out first gives the same tree, and keeps a long history (thousands of
            // revisions, #4204) from becoming a path that deep, which the tree's recursive
            // walks could not take
            doc.revs.ids.truncate(revs_limit as usize);
            if let Err(e) = validate_doc_id(&doc.id) {
                results[i] = Some(Err(e));
                continue;
            }
            if doc.id.starts_with("_local/") {
                results[i] = Some(Err(Error::BadRequest(
                    "_local documents are not updated with update_docs".into(),
                )));
                continue;
            }
            if doc.revs.ids.len() as u64 > doc.revs.start {
                results[i] = Some(Err(Error::DocValidation(
                    "_revisions.start is less than the number of ids.".into(),
                )));
                continue;
            }
            if !opts.new_edits && doc.revs.ids.is_empty() {
                results[i] = Some(Err(Error::BadRequest("new_edits=false needs a _rev".into())));
                continue;
            }
            if !groups.contains_key(&doc.id) {
                order.push(doc.id.clone());
            }
            groups.entry(doc.id.clone()).or_default().push((i, doc));
        }

        // prepare against the stored trees
        let comp = self.att_compression.read().unwrap_or_else(|e| e.into_inner()).clone();
        let mut old_infos: HashMap<String, FullDocInfo> = HashMap::new();
        let mut prepared: HashMap<String, Vec<Prepared>> = HashMap::new();
        for id in &order {
            let old = load_info(&w, id)?;
            let group = groups.remove(id).expect("grouped");
            let p = if opts.new_edits {
                prep_interactive(&mut w, old.as_ref(), group, opts.all_or_nothing, v, &comp, &mut results)?
            } else {
                prep_replicated(&mut w, old.as_ref(), group, v, &comp, &mut results)?
            };
            prepared.insert(id.clone(), p);
            old_infos.insert(id.clone(), old.unwrap_or_else(|| FullDocInfo::new(id)));
        }
        if opts.all_or_nothing && results.iter().any(|r| matches!(r, Some(Err(_)))) {
            // nothing written but attachments no document refers to (compaction removes them)
            return Ok((
                results.into_iter().map(|r| r.unwrap_or(Err(Error::Aborted))).collect(),
                false,
            ));
        }

        // the time of these changes: not before any change already stored
        for old in old_infos.values() {
            self.clock.seen(old.updated);
        }
        let now = self.clock.now();
        // merge, in order, each id once
        let mut seq = u64_be(w.get(META, UPDATE_SEQ)?);
        let mut design = false;
        let mut counts = BlockCounts::default();
        let (mut docs_live, mut docs_deleted) = (u64_be(w.get(META, DOC_COUNT)?), u64_be(w.get(META, DOC_DEL_COUNT)?));
        let mut stale = 0u64;
        let replicated = !opts.new_edits || opts.all_or_nothing;
        for id in &order {
            let old = &old_infos[id];
            let new_seq = seq + 1;
            let mut info = old.clone();
            let mut written: Vec<(Rev, StoredBody, Leaf)> = Vec::new();
            // the earliest creation time a replicated revision brings
            let mut created_given: Option<u64> = None;
            for p in prepared.remove(id).unwrap_or_default() {
                let size = p.body.as_ref().map_or(0, |(_, b)| b.len() as u64);
                // a replicated revision keeps the times it was made with (LoungeDB's `_times`)
                let given = if opts.new_edits { None } else { p.doc.times };
                if let Some(c) = given.map(|t| t.created).filter(|&c| c != 0) {
                    created_given = Some(created_given.map_or(c, |g: u64| g.min(c)));
                }
                let leaf = Leaf {
                    deleted: p.doc.deleted,
                    seq: new_seq,
                    size,
                    time: given.map(|t| t.modified).filter(|&m| m != 0).unwrap_or(now),
                };
                let outcome = if replicated {
                    replicated_merge(&info.tree, &p.revs, &leaf, p.body.is_none())
                        .map(|t| (t, p.revs.rev().expect("revs")))
                } else {
                    let bytes = p.body.as_ref().map_or(&[][..], |(_, b)| b.as_slice());
                    match interactive_merge(&info, &p.doc, &p.revs, &leaf, bytes) {
                        Ok(x) => Some(x),
                        Err(e) => {
                            results[p.idx] = Some(Err(e));
                            continue;
                        }
                    }
                };
                match outcome {
                    Some((tree, rev)) => {
                        info.tree = tree;
                        if let Some((mut b, _)) = p.body {
                            // a re-created document's new attachments take its real revpos
                            if rev.pos != p.revs.start {
                                for a in &mut b.atts {
                                    if a.revpos == p.revs.start {
                                        a.revpos = rev.pos;
                                    }
                                }
                            }
                            written.push((rev.clone(), b, leaf));
                        }
                        results[p.idx] = Some(Ok(rev));
                    }
                    None => {
                        results[p.idx] = Some(Ok(p.revs.rev().expect("revs")));
                    }
                }
            }
            info.tree = keytree::stem(&info.tree, revs_limit as usize);
            info.deleted = info.all_deleted();
            if info.tree == old.tree {
                continue;
            }
            seq = new_seq;
            info.seq = seq;
            info.updated = now;
            // created: when the document first came here (or was made, as a replicated
            // revision says); a document deleted and written again is created again
            let recreated = opts.new_edits && old.deleted && !info.deleted;
            if old.tree.is_empty() || recreated {
                info.created = created_given.unwrap_or(now);
            } else if let Some(c) = created_given {
                if info.created == 0 || c < info.created {
                    info.created = c;
                }
            }
            // bodies: the new revisions still in the tree, and none of those stemmed away
            let (now, _) = keytree::get(
                &info.tree,
                &written
                    .iter()
                    .map(|(r, _, _)| (r.pos, r.id.clone()))
                    .collect::<Vec<_>>(),
            );
            let kept: HashSet<(Option<Leaf>, u64, RevId)> = now
                .into_iter()
                .map(|(v, (pos, path))| (v.leaf().cloned(), pos, path[0].clone()))
                .collect();
            for (rev, body, leaf) in &written {
                if kept.contains(&(Some(leaf.clone()), rev.pos, rev.id.clone())) {
                    w.put(BODIES, &body_key(id, rev), &body.encode()?)?;
                }
            }
            // leaves that are leaves no more, their bodies kept until compaction: stale
            let still = stored_revs(&info.tree);
            let leaves_now = leaf_sizes(&info.tree);
            // the data the new leaves use (attachments, array tiles), and its chunks: made
            // when a leaf is superseded
            let mut kept: Option<(HashSet<lounge_blobstore::BlobId>, HashSet<[u8; 32]>)> = None;
            for (rev, size) in leaf_sizes(&old.tree) {
                if leaves_now.contains_key(&rev) || !still.contains(&rev) {
                    continue;
                }
                stale += size;
                // the data it uses that the new leaves do not (of small bodies: a large one is
                // not read for this)
                if size >= 1 << 16 {
                    continue;
                }
                let Some(b) = w.get(BODIES, &body_key(id, &rev))? else {
                    continue;
                };
                let Ok(b) = StoredBody::decode(&b) else { continue };
                let mut used: HashSet<lounge_blobstore::BlobId> = b.atts.iter().map(|a| a.blob).collect();
                crate::jdata::blob_refs(&JValue::Object(b.fields), &mut used);
                if used.is_empty() {
                    continue;
                }
                if kept.is_none() {
                    let mut blobs = HashSet::new();
                    for (_, nb, _) in &written {
                        blobs.extend(nb.atts.iter().map(|a| a.blob));
                        crate::jdata::blob_refs(&JValue::Object(nb.fields.clone()), &mut blobs);
                    }
                    let mut chunks = HashSet::new();
                    for blob in &blobs {
                        chunks.extend(lounge_blobstore::chunk_ids(&w, blob)?);
                    }
                    kept = Some((blobs, chunks));
                }
                let (blobs, chunks) = kept.as_ref().expect("made");
                // as stored (compressed at rest, or not), as the store counts it, and only the
                // chunks the new leaves' data does not share (an attachment changed in part
                // keeps its other chunks)
                for blob in used.iter().filter(|b| !blobs.contains(*b)) {
                    stale += lounge_blobstore::stored_size(&w, blob, chunks)?;
                }
            }
            for gone in stored_revs(&old.tree).difference(&still) {
                w.delete(BODIES, &body_key(id, gone))?;
            }
            // the count blocks are brought up to date once, after the batch
            if old.seq != 0 && w.delete(BY_SEQ, &old.seq.to_be_bytes())? {
                counts.seq_gone.push(old.seq.to_be_bytes().to_vec());
            }
            w.put(BY_SEQ, &seq.to_be_bytes(), id.as_bytes())?;
            counts.seq_new.push(seq.to_be_bytes().to_vec());
            design |= id.starts_with("_design/");
            w.put(BY_ID, id.as_bytes(), &info.encode())?;
            counts.live(id, !old.tree.is_empty() && !old.deleted, !info.deleted);
            // counts
            if !old.tree.is_empty() {
                if old.deleted {
                    docs_deleted -= 1;
                } else {
                    docs_live -= 1;
                }
            }
            if info.deleted {
                docs_deleted += 1;
            } else {
                docs_live += 1;
            }
        }
        counts.apply(&mut w)?;
        w.put(META, UPDATE_SEQ, &seq.to_be_bytes())?;
        w.put(META, DOC_COUNT, &docs_live.to_be_bytes())?;
        if stale > 0 {
            let was = u64_be(w.get(META, STALE)?);
            w.put(META, STALE, &(was + stale).to_be_bytes())?;
        }
        w.put(META, DOC_DEL_COUNT, &docs_deleted.to_be_bytes())?;
        Ok((
            results
                .into_iter()
                .map(|r| r.expect("every document has a result"))
                .collect(),
            design,
        ))
    }

    // ---- reads ------------------------------------------------------------------------------

    /// A document as `GET /{db}/{id}` returns it: the winner (not found when it is deleted), or
    /// the revision asked for (deleted or not, while its body is stored).
    pub fn open_doc(&self, id: &str, o: &OpenOptions) -> Result<Object, Error> {
        let r = self.store().read()?;
        open_doc_in(&r, id, o)
    }

    /// [`Database::open_docs`] as JSON text.
    pub fn open_docs_text(
        &self,
        list: &[(String, Option<Rev>)],
        o: &OpenOptions,
    ) -> Result<Vec<Result<Vec<u8>, Error>>, Error> {
        let r = self.store().read()?;
        let mut o = o.clone();
        Ok(list
            .iter()
            .map(|(id, rev)| {
                o.rev = rev.clone();
                open_doc_text_in(&r, id, &o).map(|t| t.json)
            })
            .collect())
    }

    /// [`Database::open_doc`] as JSON text.
    pub fn open_doc_text(&self, id: &str, o: &OpenOptions) -> Result<DocText, Error> {
        let r = self.store().read()?;
        open_doc_text_in(&r, id, o)
    }

    /// Documents (each at the revision given, else its winner), in one snapshot: what a feed
    /// with `include_docs` reads for a page of rows.
    pub fn open_docs(
        &self,
        list: &[(String, Option<Rev>)],
        o: &OpenOptions,
    ) -> Result<Vec<Result<Object, Error>>, Error> {
        let r = self.store().read()?;
        let mut o = o.clone();
        Ok(list
            .iter()
            .map(|(id, rev)| {
                o.rev = rev.clone();
                open_doc_in(&r, id, &o)
            })
            .collect())
    }
}

fn open_doc_in(r: &(impl Reader + ?Sized), id: &str, o: &OpenOptions) -> Result<Object, Error> {
    let info = load_info(r, id)?.ok_or(Error::NotFound("missing"))?;
    let rev = chosen_rev(&info, o)?;
    let (doc, path) = read_rev(r, &info, &rev)?.ok_or(Error::NotFound("missing"))?;
    doc_json(r, doc, &path, &info, o)
}

/// The revision `o` asks for, else the winner (not found when it is deleted).
fn chosen_rev(info: &FullDocInfo, o: &OpenOptions) -> Result<Rev, Error> {
    match &o.rev {
        Some(rev) => Ok(rev.clone()),
        None => match info.winner() {
            None => Err(Error::NotFound("missing")),
            Some((_, true)) => Err(Error::NotFound("deleted")),
            Some((w, false)) => Ok(w),
        },
    }
}

/// A document as JSON text, with its revision.
#[derive(Clone, Debug)]
pub struct DocText {
    pub json: Vec<u8>,
    pub rev: Rev,
}

/// [`open_doc_in`] as JSON text. A body with nothing JSON shows another way (attachments,
/// N-D arrays, array data stored apart), opened with none of the members that need its
/// history, is written straight from its stored bytes.
pub(crate) fn open_doc_text_in(r: &(impl Reader + ?Sized), id: &str, o: &OpenOptions) -> Result<DocText, Error> {
    let b = r.get(BY_ID, id.as_bytes())?.ok_or(Error::NotFound("missing"))?;
    // one unbranched path, its last revision asked for (or the winner), with nothing that
    // needs the path: the tree is not built
    if !o.revs && !o.revs_info && !o.local_seq && !o.times && !o.binary {
        if let Some((last, Some(deleted))) = FullDocInfo::peek_last(&b)? {
            if o.rev.as_ref().is_none_or(|r| *r == last) {
                if o.rev.is_none() && deleted {
                    return Err(Error::NotFound("deleted"));
                }
                if let Some(json) = body_text(r, id, &last, deleted, None)? {
                    return Ok(DocText { json, rev: last });
                }
            }
        }
    }
    let info = FullDocInfo::decode(id, &b)?;
    let rev = chosen_rev(&info, o)?;
    let json = rev_text(r, &info, &rev, o)?.ok_or(Error::NotFound("missing"))?;
    Ok(DocText { json, rev })
}

/// A stored revision's JSON (as [`doc_json`] makes it) as text; None when it is not stored.
/// A body with nothing JSON shows another way (attachments, N-D arrays, array data stored
/// apart), opened with none of the members that need more than its path, is written
/// straight from its stored bytes.
pub(crate) fn rev_text(
    r: &(impl Reader + ?Sized),
    info: &FullDocInfo,
    rev: &Rev,
    o: &OpenOptions,
) -> Result<Option<Vec<u8>>, Error> {
    let simple = !o.revs_info
        && !o.local_seq
        && !o.times
        && !o.binary
        && (!(o.conflicts || o.deleted_conflicts) || keytree::count_leafs(&info.tree) == 1);
    if simple {
        if let Some(json) = doc_text(r, info, rev, o.revs)? {
            return Ok(Some(json));
        }
    }
    let Some((doc, path)) = read_rev(r, info, rev)? else {
        return Ok(None);
    };
    let mut json = Vec::with_capacity(256);
    JValue::Object(doc_json(r, doc, &path, info, o)?).write_json(&mut json);
    Ok(Some(json))
}

/// A stored revision's JSON as [`doc_json`] writes it with no options but `revs`, from
/// the stored bytes; None when that takes decoding (or the revision is not stored).
fn doc_text(r: &(impl Reader + ?Sized), info: &FullDocInfo, rev: &Rev, revs: bool) -> Result<Option<Vec<u8>>, Error> {
    let (found, _) = keytree::get_full_key_paths(&info.tree, &[(rev.pos, rev.id.clone())]);
    let Some((_, path)) = found.into_iter().next() else {
        return Ok(None);
    };
    let RevValue::Leaf(leaf) = &path[0].1 else {
        return Ok(None);
    };
    let mut ids = path.iter().map(|(k, _)| k);
    body_text(r, &info.id, rev, leaf.deleted, if revs { Some(&mut ids) } else { None })
}

/// [`doc_text`] of a leaf: its revisions listed (as `_revisions`) when `path` is given.
pub(crate) fn body_text(
    r: &(impl Reader + ?Sized),
    id: &str,
    rev: &Rev,
    deleted: bool,
    path: Option<&mut dyn Iterator<Item = &RevId>>,
) -> Result<Option<Vec<u8>>, Error> {
    let Some(bytes) = r.get(BODIES, &body_key(id, rev))? else {
        return Ok(None);
    };
    let Some(fields) = StoredBody::fields_without_atts(&bytes)? else {
        return Ok(None);
    };
    use std::fmt::Write as _;
    let mut out = Vec::with_capacity(fields.len() * 2 + 64);
    out.extend_from_slice(b"{\"_id\":");
    lounge_jvalue::write_json_str(id, &mut out);
    out.extend_from_slice(b",\"_rev\":");
    let mut text = String::with_capacity(48);
    rev.write_text(&mut text);
    lounge_jvalue::write_json_str(&text, &mut out);
    let at = out.len();
    out.push(b',');
    match lounge_bjdata::write_json_members(&fields, &lounge_bjdata::ReadOptions::default(), &mut out) {
        None => return Ok(None),
        Some(0) => out.truncate(at),
        Some(_) => {}
    }
    if deleted {
        out.extend_from_slice(b",\"_deleted\":true");
    }
    if let Some(path) = path {
        // as doc_json lists them: no more than revs_limit
        let limit = r.get(META, REVS_LIMIT)?.map_or(DEFAULT_REVS_LIMIT, |v| u64_be(Some(v))) as usize;
        let _ = write!(Utf8Out(&mut out), ",\"_revisions\":{{\"start\":{},\"ids\":[", rev.pos);
        for (i, rid) in path.take(limit).enumerate() {
            if i > 0 {
                out.push(b',');
            }
            lounge_jvalue::write_json_str(&lounge_revtree::rev::id_to_str(rev.pos, rid), &mut out);
        }
        out.extend_from_slice(b"]}");
    }
    out.push(b'}');
    Ok(Some(out))
}

/// `write!` into a byte buffer.
struct Utf8Out<'a>(&'a mut Vec<u8>);

impl std::fmt::Write for Utf8Out<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0.extend_from_slice(s.as_bytes());
        Ok(())
    }
}

/// A stored revision as JSON, with the members `o` asks for, in CouchDB's order.
pub(crate) fn doc_json(
    r: &(impl Reader + ?Sized),
    mut doc: Doc,
    path: &RevPath,
    info: &FullDocInfo,
    o: &OpenOptions,
) -> Result<Object, Error> {
    // the fields moved, not copied (the rest of the document is still read below)
    let mut out = doc.take_json();
    let doc = &doc;
    let pos = doc.revs.start;
    if o.revs {
        // no more than revs_limit, even before stemming has caught up (couch_doc:to_json_obj)
        let limit = r.get(META, REVS_LIMIT)?.map_or(DEFAULT_REVS_LIMIT, |v| u64_be(Some(v))) as usize;
        let ids: Vec<JValue> = doc
            .revs
            .ids
            .iter()
            .take(limit)
            .map(|i| JValue::Str(lounge_revtree::rev::id_to_str(pos, i).into()))
            .collect();
        let mut m = Object::new();
        m.insert("start".into(), JValue::Int(pos as i64));
        m.insert("ids".into(), JValue::Array(ids));
        out.insert("_revisions".into(), JValue::Object(m));
    }
    if o.revs_info {
        let list = path
            .iter()
            .enumerate()
            .map(|(i, (rid, v))| {
                let status = match v {
                    RevValue::Leaf(l) if l.deleted => "deleted",
                    RevValue::Leaf(_) => "available",
                    RevValue::Missing => "missing",
                };
                let mut m = Object::new();
                m.insert(
                    "rev".into(),
                    JValue::Str(Rev::new(pos - i as u64, rid.clone()).to_string().into()),
                );
                m.insert("status".into(), JValue::Str(status.into()));
                JValue::Object(m)
            })
            .collect();
        out.insert("_revs_info".into(), JValue::Array(list));
    }
    if o.local_seq {
        out.insert("_local_seq".into(), JValue::Int(info.seq as i64));
    }
    if o.times {
        let modified = path.first().and_then(|(_, v)| v.leaf()).map_or(0, |l| l.time);
        let t = crate::DocTimes {
            created: info.created,
            modified,
        };
        out.insert("_times".into(), t.to_json());
    }
    // a tree with one leaf has no conflicts: no need to sort them out
    if (o.conflicts || o.deleted_conflicts) && keytree::count_leafs(&info.tree) > 1 {
        let leaves = info.leaves();
        let list = |deleted: bool| -> Vec<JValue> {
            leaves
                .iter()
                .skip(1)
                .filter(|l| l.deleted == deleted)
                .map(|l| JValue::Str(l.rev.to_string().into()))
                .collect()
        };
        if o.conflicts {
            let c = list(false);
            if !c.is_empty() {
                out.insert("_conflicts".into(), JValue::Array(c));
            }
        }
        if o.deleted_conflicts {
            let c = list(true);
            if !c.is_empty() {
                out.insert("_deleted_conflicts".into(), JValue::Array(c));
            }
        }
    }
    if let Some(max) = o.max_inline {
        let in_atts: u64 = doc
            .atts
            .iter()
            .filter(|a| o.atts_under.as_deref().is_none_or(|p| a.name.starts_with(p)) && wants_data(doc, a, o))
            .map(|a| a.length.unwrap_or(0))
            .sum();
        let mut in_arrays = 0u64;
        crate::jdata::payload_lengths(&out, &mut in_arrays);
        if in_atts + in_arrays > max {
            return Err(Error::Other {
                status: 413,
                error: "response_too_large",
                reason: format!(
                    "{} carries {} bytes of attachment and array data, more than the {max} allowed \
                     ([loungedb] max_inline_bytes): read attachments one by one (/{{db}}/{{doc}}/{{name}}), \
                     arrays by region (_region, _jpath), files with _raw or _bundle; or ask with large=true",
                    doc.id,
                    in_atts + in_arrays
                ),
            });
        }
    }
    if !doc.atts.is_empty() {
        let atts = atts_json(r, doc, o)?;
        if !atts.is_empty() || o.atts_under.is_none() {
            out.insert("_attachments".into(), JValue::Object(atts));
        }
    }
    // array payloads stored apart read back as the base64 they came as
    let mut v = JValue::Object(out);
    crate::jdata::expand(r, &mut v, o.binary)?;
    if !o.binary {
        crate::jdata::annotate(&mut v);
    }
    let JValue::Object(out) = v else {
        unreachable!("an object stays an object")
    };
    Ok(out)
}

/// `couch_db:find_ancestor_rev_pos/2`: the position of the latest of `since` on the path.
fn ancestor_pos(revs: &Revs, since: &[Rev]) -> u64 {
    for (i, id) in revs.ids.iter().enumerate() {
        let pos = revs.start - i as u64;
        if since.iter().any(|r| r.pos == pos && r.id == *id) {
            return pos;
        }
    }
    0
}

/// Whether an attachment's data goes out with the document under `o`.
pub(crate) fn wants_data(doc: &Doc, a: &Att, o: &OpenOptions) -> bool {
    match &o.atts_since {
        Some(since) => a.revpos.unwrap_or(0) > ancestor_pos(&doc.revs, since),
        None => o.attachments,
    }
}

/// `_attachments` as `couch_att:to_json/4` writes it.
fn atts_json(r: &(impl Reader + ?Sized), doc: &Doc, o: &OpenOptions) -> Result<Object, Error> {
    let mut m = Object::new();
    for a in &doc.atts {
        let AttData::Stored(blob) = &a.data else { continue };
        if o.atts_under.as_deref().is_some_and(|p| !a.name.starts_with(p)) {
            continue;
        }
        let mut p = Object::new();
        p.insert("content_type".into(), JValue::Str(a.content_type.as_str().into()));
        p.insert("revpos".into(), JValue::Int(a.revpos.unwrap_or(0) as i64));
        if let Some(d) = a.digest {
            p.insert(
                "digest".into(),
                JValue::Str(
                    format!(
                        "md5-{}",
                        base64::Engine::encode(&base64::engine::general_purpose::STANDARD, d)
                    )
                    .into(),
                ),
            );
        }
        let length = JValue::Int(a.length.unwrap_or(0) as i64);
        if !wants_data(doc, a, o) {
            p.insert("length".into(), length);
            p.insert("stub".into(), JValue::Bool(true));
        } else if o.att_follows {
            p.insert("length".into(), length);
            p.insert("follows".into(), JValue::Bool(true));
        } else {
            let bytes = lounge_blobstore::get(r, blob)?
                .ok_or_else(|| Error::Corrupt(format!("attachment {} lost its data", a.name)))?;
            // inline data is always decoded (couch_att:to_json/4)
            let bytes = if a.gzip {
                crate::atts::gunzip_data(&a.name, &bytes)?
            } else {
                bytes
            };
            p.insert(
                "data".into(),
                JValue::Str(base64::Engine::encode(&base64::engine::general_purpose::STANDARD, bytes).into()),
            );
        }
        // the encoding is told when asked for (att_encoding_info), and always with data that
        // follows, which then goes out encoded (chttpd_db's multipart responses)
        if (o.att_encoding_info || o.att_follows) && a.gzip {
            p.insert("encoding".into(), JValue::Str("gzip".into()));
            p.insert(
                "encoded_length".into(),
                JValue::Int(a.encoded_length.unwrap_or(0) as i64),
            );
        }
        m.insert(a.name.as_str().into(), JValue::Object(p));
    }
    Ok(m)
}

pub(crate) fn load_info(r: &(impl Reader + ?Sized), id: &str) -> Result<Option<FullDocInfo>, Error> {
    match r.get(BY_ID, id.as_bytes())? {
        Some(b) => Ok(Some(FullDocInfo::decode(id, &b)?)),
        None => Ok(None),
    }
}

/// The revisions of a tree whose bodies are stored.
/// The leaves with stored bodies, and their bodies' sizes.
pub(crate) fn leaf_sizes(tree: &DocTree) -> HashMap<Rev, u64> {
    keytree::fold(tree, HashMap::new(), |mut acc, pos, k, v, leaf| {
        if let (true, Some(l)) = (leaf, v.leaf()) {
            acc.insert(Rev::new(pos, k.clone()), l.size);
        }
        acc
    })
}

pub(crate) fn stored_revs(tree: &DocTree) -> HashSet<Rev> {
    keytree::fold(tree, HashSet::new(), |mut acc, pos, k, v, _| {
        if v.leaf().is_some() {
            acc.insert(Rev::new(pos, k.clone()));
        }
        acc
    })
}

/// A stored revision as a document (with its revision path, newest first) and the
/// `(id, value)` path from it to its root. `None` when the revision or its body is not stored.
pub(crate) type RevPath = Vec<(RevId, RevValue)>;

pub(crate) fn read_rev(
    r: &(impl Reader + ?Sized),
    info: &FullDocInfo,
    rev: &Rev,
) -> Result<Option<(Doc, RevPath)>, Error> {
    let (found, _) = keytree::get_full_key_paths(&info.tree, &[(rev.pos, rev.id.clone())]);
    let Some((_, path)) = found.into_iter().next() else {
        return Ok(None);
    };
    let RevValue::Leaf(leaf) = &path[0].1 else {
        return Ok(None);
    };
    let Some(bytes) = r.get(BODIES, &body_key(&info.id, rev))? else {
        return Ok(None);
    };
    let body = StoredBody::decode(&bytes)?;
    let doc = Doc {
        id: info.id.clone(),
        revs: Revs {
            start: rev.pos,
            ids: path.iter().map(|(k, _)| k.clone()).collect(),
        },
        deleted: leaf.deleted,
        body: body.fields,
        atts: body.atts.iter().map(StoredAtt::to_att).collect(),
        times: Some(crate::DocTimes {
            created: info.created,
            modified: leaf.time,
        }),
    };
    Ok(Some((doc, path)))
}

/// The attachments of the closest stored revision on a path (`ids[skip..]`), when any of
/// `atts` is a stub that needs them.
fn ancestor_atts(
    r: &(impl Reader + ?Sized),
    id: &str,
    revs: &Revs,
    skip: usize,
    atts: &[Att],
) -> Result<Option<Vec<StoredAtt>>, Error> {
    if !atts.iter().any(|a| a.data == AttData::Stub) {
        return Ok(None);
    }
    for (i, rid) in revs.ids.iter().enumerate().skip(skip) {
        let rev = Rev::new(revs.start - i as u64, rid.clone());
        if let Some(b) = r.get(BODIES, &body_key(id, &rev))? {
            return Ok(Some(StoredBody::decode(&b)?.atts));
        }
    }
    Ok(None)
}

/// The stored body of a prepared document: its fields and its resolved attachments.
fn prepare_body(
    w: &mut dyn Write,
    doc: &Doc,
    skip: usize,
    new_revpos: Option<u64>,
    comp: &crate::atts::AttCompression,
) -> Result<(StoredBody, Vec<u8>), Error> {
    let disk = ancestor_atts(w, &doc.id, &doc.revs, skip, &doc.atts)?;
    let atts = atts::resolve(w, &doc.id, &doc.atts, disk.as_deref(), new_revpos, comp)?;
    // JData array payloads go to the blobstore; the body keeps references
    let mut fields = JValue::Object(doc.body.clone());
    crate::jdata::externalize(w, &mut fields)?;
    let JValue::Object(fields) = fields else {
        unreachable!("an object stays an object")
    };
    let body = StoredBody { fields, atts };
    // revision ids hash the plain form, so they do not depend on the compressor
    let bytes = body.encode_plain()?;
    Ok((body, bytes))
}

/// `prep_and_validate_updates` for interactive edits: conflicts against the stored tree,
/// attachments resolved, and new revision ids.
fn prep_interactive(
    w: &mut dyn Write,
    old: Option<&FullDocInfo>,
    group: Vec<(usize, Doc)>,
    allow_conflict: bool,
    v: &dyn Validator,
    comp: &crate::atts::AttCompression,
    results: &mut [Option<Result<Rev, Error>>],
) -> Result<Vec<Prepared>, Error> {
    let leaf_revs: HashSet<Rev> = old
        .map(|o| o.leaves().into_iter().map(|l| l.rev).collect())
        .unwrap_or_default();
    let mut out = Vec::new();
    for (idx, doc) in group {
        let ok = match (old, doc.rev()) {
            (None, None) => true,
            (None, Some(_)) => false,
            (Some(_), Some(prev)) => leaf_revs.contains(&prev) || allow_conflict,
            (Some(o), None) => o.deleted || allow_conflict,
        };
        if !ok {
            results[idx] = Some(Err(Error::Conflict));
            continue;
        }
        // the revision edited, or when re-creating a deleted document, its winner
        let prior = match (old, doc.rev()) {
            (Some(o), Some(prev)) => Some((o, prev)),
            (Some(o), None) => o.winner().map(|(r, _)| (o, r)),
            _ => None,
        };
        let old_doc = match prior {
            Some((o, prev)) => read_rev(w, o, &prev)?.map(|(d, _)| d),
            None => None,
        };
        if let Err(e) = v.validate(&doc, old_doc.as_ref()) {
            results[idx] = Some(Err(e));
            continue;
        }
        // stubs refer to the revision edited: the first of doc.revs
        let start = doc.revs.start + 1;
        let (body, bytes) = match prepare_body(w, &doc, 0, Some(start), comp) {
            Ok(b) => b,
            Err(e) if e.is_document_error() => {
                results[idx] = Some(Err(e));
                continue;
            }
            Err(e) => return Err(e),
        };
        let prev = doc.rev();
        let id = new_rev_id(doc.deleted, prev.as_ref(), &bytes);
        let mut ids = vec![id];
        ids.extend(doc.revs.ids.iter().cloned());
        let revs = Revs { start, ids };
        out.push(Prepared {
            idx,
            doc,
            revs,
            body: Some((body, bytes)),
        });
    }
    Ok(out)
}

/// `prep_and_validate_replicated_updates`: which documents bring a new revision (with its
/// body), which only lengthen a known path, and which are already stored.
fn prep_replicated(
    w: &mut dyn Write,
    old: Option<&FullDocInfo>,
    group: Vec<(usize, Doc)>,
    v: &dyn Validator,
    comp: &crate::atts::AttCompression,
    results: &mut [Option<Result<Rev, Error>>],
) -> Result<Vec<Prepared>, Error> {
    let mut out = Vec::new();
    // stubs refer to the closest stored ancestor of the new revision
    let mut with_body = |w: &mut dyn Write, idx: usize, doc: Doc, results: &mut [Option<Result<Rev, Error>>]| {
        let old_doc = closest_ancestor(w, &doc)?;
        if let Err(e) = v.validate(&doc, old_doc.as_ref()) {
            results[idx] = Some(Err(e));
            return Ok(());
        }
        match prepare_body(w, &doc, 1, None, comp) {
            Ok(b) => {
                let revs = doc.revs.clone();
                out.push(Prepared {
                    idx,
                    doc,
                    revs,
                    body: Some(b),
                });
                Ok(())
            }
            Err(e) if e.is_document_error() => {
                results[idx] = Some(Err(e));
                Ok(())
            }
            Err(e) => Err(e),
        }
    };
    let Some(old) = old else {
        for (idx, doc) in group {
            with_body(w, idx, doc, results)?;
        }
        return Ok(out);
    };
    let old_leaves: HashSet<Rev> = old.leaves().into_iter().map(|l| l.rev).collect();
    let paths: Vec<_> = group
        .iter()
        .map(|(_, d)| {
            revs_to_path(
                d.revs.start,
                &d.revs.ids,
                RevValue::Leaf(placeholder()),
                RevValue::Missing,
            )
        })
        .collect();
    let new_tree = keytree::multi_merge(&old.tree, &paths);
    let new_leaves: HashSet<Rev> = keytree::get_all_leafs(&new_tree)
        .into_iter()
        .map(|(_, (pos, p))| Rev::new(pos, p[0].clone()))
        .collect();
    let mut revs_only = Vec::new();
    for (idx, doc) in group {
        let rev = doc.rev().expect("checked");
        if new_leaves.contains(&rev) && !old_leaves.contains(&rev) {
            with_body(w, idx, doc, results)?;
        } else if new_tree != old.tree {
            let revs = doc.revs.clone();
            revs_only.push(Prepared {
                idx,
                doc,
                revs,
                body: None,
            });
        } else {
            results[idx] = Some(Ok(rev));
        }
    }
    out.extend(revs_only);
    Ok(out)
}

/// A document opened member by member ([`Database::doc_members`]): what is not a field
/// (`_id`, `_rev`, `_conflicts`, `_attachments`, ...) as JSON text, and the fields as the byte
/// ranges of their stored BJData, decoded only when wanted.
pub struct DocMembers {
    /// `_id` and `_rev`, as JSON: (key, text).
    pub head: Vec<(String, String)>,
    /// The fields' BJData.
    pub fields: std::sync::Arc<Vec<u8>>,
    /// Each field: its key and where its value is in `fields`.
    pub members: Vec<(String, std::ops::Range<usize>)>,
    /// The other members after the fields (`_deleted`, `_conflicts`, `_attachments`, ...).
    pub tail: Vec<(String, String)>,
}

impl DocMembers {
    /// A field's JSON, as [`Database::open_doc`] would give it: written from the stored bytes,
    /// or (what JSON shows another way: typed arrays, ...) decoded and rendered.
    pub fn field_json(fields: &[u8]) -> String {
        let mut out = Vec::with_capacity(fields.len() + 16);
        if lounge_bjdata::write_json_value(fields, &lounge_bjdata::ReadOptions::default(), &mut out).is_some() {
            return String::from_utf8(out).unwrap_or_default();
        }
        match lounge_bjdata::decode(fields) {
            Ok(mut v) => {
                crate::jdata::annotate(&mut v);
                v.to_json_string()
            }
            Err(_) => "null".into(),
        }
    }
}

/// A body that holds array data stored apart (a blob reference): its members are not
/// written from the bytes alone.
fn holds_blob_refs(fields: &[u8]) -> bool {
    let kind = crate::jdata::BLOB_REF.to_le_bytes();
    fields.windows(kind.len()).any(|w| w == kind)
}

impl Database {
    /// The winner of a document, member by member ([`DocMembers`]), when its fields take at
    /// least `min` bytes stored and are of the kind this reads: None for smaller documents,
    /// and for those holding array data stored apart (open those whole).
    pub fn doc_members(&self, id: &str, o: &OpenOptions, min: usize) -> Result<Option<DocMembers>, Error> {
        let r = self.store().read()?;
        let info = load_info(&r, id)?.ok_or(Error::NotFound("missing"))?;
        let rev = chosen_rev(&info, o)?;
        let (found, _) = keytree::get_full_key_paths(&info.tree, &[(rev.pos, rev.id.clone())]);
        let Some((_, path)) = found.into_iter().next() else {
            return Err(Error::NotFound("missing"));
        };
        let RevValue::Leaf(leaf) = &path[0].1 else {
            return Err(Error::NotFound("missing"));
        };
        let bytes = r
            .get(BODIES, &body_key(&info.id, &rev))?
            .ok_or(Error::NotFound("missing"))?;
        let (fields, atts) = StoredBody::split(&bytes)?;
        if fields.len() < min || holds_blob_refs(&fields) {
            return Ok(None);
        }
        let Some(members) = lounge_bjdata::object_members(&fields, &lounge_bjdata::ReadOptions::default()) else {
            return Ok(None);
        };
        // what is not a field, as open_doc gives it
        let doc = Doc {
            id: info.id.clone(),
            revs: Revs {
                start: rev.pos,
                ids: path.iter().map(|(k, _)| k.clone()).collect(),
            },
            deleted: leaf.deleted,
            body: Object::new(),
            atts: atts.iter().map(StoredAtt::to_att).collect(),
            times: Some(crate::DocTimes {
                created: info.created,
                modified: leaf.time,
            }),
        };
        let meta = doc_json(&r, doc, &path, &info, o)?;
        let (mut head, mut tail) = (Vec::new(), Vec::new());
        for (k, v) in meta {
            let pair = (k.to_string(), v.to_json_string());
            if &*k == "_id" || &*k == "_rev" {
                head.push(pair);
            } else {
                tail.push(pair);
            }
        }
        Ok(Some(DocMembers {
            head,
            fields: std::sync::Arc::new(fields.into_owned()),
            members,
            tail,
        }))
    }
}

/// The closest stored ancestor of a replicated revision (`ids[1..]`), as a document.
fn closest_ancestor(w: &dyn Write, doc: &Doc) -> Result<Option<Doc>, Error> {
    let Some(info) = load_info(w, &doc.id)? else {
        return Ok(None);
    };
    for (i, rid) in doc.revs.ids.iter().enumerate().skip(1) {
        let rev = Rev::new(doc.revs.start - i as u64, rid.clone());
        if let Some((d, _)) = read_rev(w, &info, &rev)? {
            return Ok(Some(d));
        }
    }
    Ok(None)
}

fn placeholder() -> Leaf {
    Leaf {
        deleted: false,
        seq: 0,
        size: 0,
        time: 0,
    }
}

/// `merge_rev_tree/5` for interactive edits: the edit must extend a branch.
fn interactive_merge(
    info: &FullDocInfo,
    doc: &Doc,
    revs: &Revs,
    leaf: &Leaf,
    body_bytes: &[u8],
) -> Result<(DocTree, Rev), Error> {
    if info.deleted && !info.tree.is_empty() {
        // re-creating a deleted document: graft onto the winning (deleted) revision
        if revs.start != 1 || doc.deleted {
            return Err(Error::Conflict);
        }
        let (win, _) = info.winner().expect("a non-empty tree has a winner");
        let new_id = new_rev_id(false, Some(&win), body_bytes);
        let path = revs_to_path(
            win.pos + 1,
            &[new_id.clone(), win.id.clone()],
            RevValue::Leaf(leaf.clone()),
            RevValue::Missing,
        );
        return match keytree::merge(&info.tree, &path) {
            (tree, MergeResult::NewLeaf) => Ok((tree, Rev::new(win.pos + 1, new_id))),
            _ => Err(Error::Corrupt("document re-creation failed".into())),
        };
    }
    let path = revs_to_path(revs.start, &revs.ids, RevValue::Leaf(leaf.clone()), RevValue::Missing);
    match keytree::merge(&info.tree, &path) {
        (tree, MergeResult::NewLeaf) => Ok((tree, revs.rev().expect("new revision"))),
        _ => Err(Error::Conflict),
    }
}

/// `replicated_merge/2` (with `replicated_new_rev/3`): `None` to ignore the document.
fn replicated_merge(tree: &DocTree, revs: &Revs, leaf: &Leaf, revs_only: bool) -> Option<DocTree> {
    let path = revs_to_path(revs.start, &revs.ids, RevValue::Leaf(leaf.clone()), RevValue::Missing);
    let new_rev = |tree: &DocTree| {
        if revs_only {
            None
        } else {
            Some(keytree::merge(tree, &path).0)
        }
    };
    let rev = revs.rev().expect("revs");
    let (found, missing) = keytree::get_full_key_paths(tree, &[(rev.pos, rev.id.clone())]);
    match found.first() {
        Some((_, p)) if missing.is_empty() => {
            // a revision we have keeps its stored value; the path may still patch history
            let value = p[0].1.clone();
            let path1 = keytree::map(std::slice::from_ref(&path), |_, _, v, is_leaf| {
                if is_leaf {
                    value.clone()
                } else {
                    v.clone()
                }
            });
            let (merged, result) = keytree::merge(tree, &path1[0]);
            if result == MergeResult::InternalNode {
                return Some(merged);
            }
            let folded = keytree::stem(&merged, 0x7FFF_FFFF);
            if keytree::get_all_leafs(&folded).iter().any(|(v, _)| v.is_missing()) {
                new_rev(tree)
            } else {
                Some(folded)
            }
        }
        _ => new_rev(tree),
    }
}

impl Database {
    /// Every stored document id, in order (deleted ones too).
    pub fn doc_ids(&self) -> Result<Vec<String>, Error> {
        let r = self.store().read()?;
        let mut out = Vec::new();
        r.scan(BY_ID, Bound::Unbounded, Bound::Unbounded, false, &mut |k, _| {
            out.push(String::from_utf8_lossy(k).into_owned());
            true
        })?;
        Ok(out)
    }
}
