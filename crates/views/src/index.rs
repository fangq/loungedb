//! A design document's views, kept in a file of their own ([`crate::files`]) and updated from
//! the database's changes (`couch_mrview`).
//!
//! Tables, keyed by the index signature (16 bytes; databases written before indexes had files
//! of their own kept every index in these tables of the database's file):
//! - `view_rows`: signature, view number (2 bytes), the key's collation sort key, the document
//!   id (escaped, terminated), the value's sort key (only when the document emitted the key
//!   more than once: its rows of one key come in value order, as CouchDB sorts them), an emit
//!   counter (4 bytes) -> BJData `[key, doc id, value]`;
//! - `view_ids`: signature, document id -> the row keys that document emitted;
//! - `view_meta`: signature -> the update and purge sequences indexed, the collator, and the
//!   row count of each view.

use std::collections::{HashMap, HashSet};
use std::ops::Bound;
use std::sync::{Arc, Mutex, OnceLock};

use lounge_collate::{write_sort_key, Collation, COLLATOR_VERSION};
use lounge_db::{ChangesStyle, Database, OpenOptions};
use lounge_js::Js;
use lounge_jvalue::{JValue, Object};
use lounge_storage::{Reader, Table, Write};
use md5::{Digest, Md5};

use crate::reduce::{self, Reduce};
use crate::Error;

pub const ROWS: Table = Table::new("view_rows");
pub const IDS: Table = Table::new("view_ids");
pub const META: Table = Table::new("view_meta");
/// Row counts by block of keys, for offsets: key = the first row key a block covers (the
/// first block of a view starts at the view's prefix), value = its rows (u64 BE).
pub const BLOCKS: Table = Table::new("view_blocks");
/// Sums of runs of blocks (count and blocks, u64 BE each), keyed by the first row key a
/// group covers; a view's first group starts at its prefix.
pub const GROUPS: Table = Table::new("view_groups");

/// A block splits in two above this many rows; a group above this many blocks.
const BLOCK_MAX: u64 = 128;
const GROUP_MAX: u64 = 64;

/// Stored with the collator version: indexes made before count blocks (or their groups), or
/// before rows left out the value's sort key when it isn't needed, are rebuilt.
const LAYOUT: &str = "+blocks4";

/// Documents mapped per write transaction while indexing.
const BATCH: usize = 500;

/// How a view's rows are made.
#[derive(Clone, Debug)]
pub enum Map {
    /// A JavaScript map function.
    Js(String),
    /// Mango's json indexes: the key is the list of these fields' values, for documents that
    /// have them all (and match the partial filter, when there is one).
    Fields(Vec<Vec<String>>, Option<lounge_mango::Selector>),
    /// A map computed in Rust ([`crate::builtin`]): `_datalinks`, or the source it stands for.
    Builtin(crate::builtin::Builtin),
}

#[derive(Clone, Debug)]
pub struct ViewDef {
    pub name: String,
    pub map: Map,
    pub reduce: Option<Reduce>,
    /// The view's `options.collation` (CouchDB's per-view option), or the design document's.
    pub collation: Collation,
}

/// The views of one design document.
#[derive(Clone, Debug)]
pub struct ViewIndex {
    pub ddoc_id: String,
    pub sig: [u8; 16],
    pub language: String,
    pub views: Vec<ViewDef>,
    pub include_design: bool,
    /// `options.local_seq`: map functions see `_local_seq`.
    pub local_seq: bool,
    ddoc_json: String,
}

fn hex(b: &[u8]) -> String {
    lounge_revtree::rev::hex(b)
}

/// A Mango field name (`a.b`, with `\.` for a dot in a name) as path steps.
pub fn field_path(name: &str) -> Vec<String> {
    let mut out = vec![String::new()];
    let mut esc = false;
    for c in name.chars() {
        match (esc, c) {
            (false, '\\') => esc = true,
            (false, '.') => out.push(String::new()),
            (_, c) => {
                out.last_mut().expect("non-empty").push(c);
                esc = false;
            }
        }
    }
    out
}

/// The value at a field path of a document.
pub fn field_value<'a>(doc: &'a Object, path: &[String]) -> Option<&'a JValue> {
    let (first, rest) = path.split_first()?;
    let mut v = doc.get(first.as_str())?;
    for p in rest {
        v = v.as_object()?.get(p.as_str())?;
    }
    Some(v)
}

impl ViewIndex {
    /// The views of a design document, `None` when it has none.
    pub fn from_ddoc(id: &str, ddoc: &Object) -> Result<Option<ViewIndex>, Error> {
        let language = ddoc
            .get("language")
            .and_then(JValue::as_str)
            .unwrap_or("javascript")
            .to_string();
        let Some(JValue::Object(views)) = ddoc.get("views") else {
            return Ok(None);
        };
        let opts = ddoc.get("options").and_then(JValue::as_object);
        let collation = Collation::from_option(opts.and_then(|o| o.get("collation")).and_then(JValue::as_str));
        let include_design = matches!(opts.and_then(|o| o.get("include_design")), Some(JValue::Bool(true)));
        let local_seq = matches!(opts.and_then(|o| o.get("local_seq")), Some(JValue::Bool(true)));
        let mut defs = Vec::new();
        for (name, v) in views {
            if &**name == "lib" {
                continue;
            }
            let JValue::Object(v) = v else {
                return Err(Error::BadRequest(format!("View {name} must be an object")));
            };
            let map = match (language.as_str(), v.get("map")) {
                ("query", Some(JValue::Object(m))) => {
                    let fields = match m.get("fields") {
                        Some(JValue::Object(f)) => f.keys().map(|k| field_path(k)).collect(),
                        Some(JValue::Array(a)) => a.iter().filter_map(JValue::as_str).map(field_path).collect(),
                        _ => {
                            return Err(Error::BadRequest(format!(
                                "View {name}: a query index needs map.fields"
                            )))
                        }
                    };
                    let partial = match m.get("partial_filter_selector") {
                        Some(sel) => Some(lounge_mango::Selector::parse(sel).map_err(|e| Error::BadRequest(e.0))?),
                        None => None,
                    };
                    Map::Fields(fields, partial)
                }
                (_, Some(JValue::Str(src))) => match crate::builtin::Builtin::of(src) {
                    Some(b) => Map::Builtin(b),
                    None => Map::Js(src.to_string()),
                },
                _ => return Err(Error::BadRequest(format!("View {name} must have a map function"))),
            };
            let reduce = match v.get("reduce") {
                None | Some(JValue::Null) => None,
                Some(JValue::Str(r)) => Some(Reduce::from_source(r)?),
                Some(_) => return Err(Error::BadRequest(format!("View {name}: reduce must be a string"))),
            };
            let view_collation = match v
                .get("options")
                .and_then(JValue::as_object)
                .and_then(|o| o.get("collation"))
            {
                Some(c) => Collation::from_option(c.as_str()),
                None => collation,
            };
            defs.push(ViewDef {
                name: name.to_string(),
                map,
                reduce,
                collation: view_collation,
            });
        }
        if defs.is_empty() {
            return Ok(None);
        }
        // the signature covers what the rows depend on
        let mut sig_src = Object::new();
        sig_src.insert("language".into(), JValue::Str(language.as_str().into()));
        sig_src.insert("views".into(), JValue::Object(views.clone()));
        if let Some(o) = opts {
            sig_src.insert("options".into(), JValue::Object(o.clone()));
        }
        let sig: [u8; 16] = Md5::digest(serde_json::Value::from(&JValue::Object(sig_src)).to_string()).into();
        let ddoc_json = serde_json::Value::from(&JValue::Object(ddoc.clone())).to_string();
        Ok(Some(ViewIndex {
            ddoc_id: id.to_string(),
            sig,
            language,
            views: defs,
            include_design,
            local_seq,
            ddoc_json,
        }))
    }

    pub fn signature(&self) -> String {
        hex(&self.sig)
    }

    pub fn view(&self, name: &str) -> Option<(usize, &ViewDef)> {
        self.views.iter().enumerate().find(|(_, v)| v.name == name)
    }

    fn prefix(&self, view: usize) -> Vec<u8> {
        let mut p = self.sig.to_vec();
        p.extend_from_slice(&(view as u16).to_be_bytes());
        p
    }

    /// The JS context for this design document's functions.
    /// The design document the index is made from.
    pub fn ddoc_body(&self) -> Object {
        match serde_json::from_str::<serde_json::Value>(&self.ddoc_json).map(JValue::from) {
            Ok(JValue::Object(o)) => o,
            _ => Object::new(),
        }
    }

    pub fn js(&self) -> Result<Js, Error> {
        let js = Js::with_defaults()?;
        js.set_ddoc(&self.ddoc_json)?;
        Ok(js)
    }
}

/// What an index has indexed.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Meta {
    pub seq: u64,
    pub purge_seq: u64,
    pub collator: String,
    pub counts: Vec<u64>,
}

impl Meta {
    fn encode(&self) -> Vec<u8> {
        let mut o = Object::new();
        o.insert("seq".into(), JValue::UInt(self.seq));
        o.insert("purge_seq".into(), JValue::UInt(self.purge_seq));
        o.insert("collator".into(), JValue::Str(self.collator.as_str().into()));
        o.insert(
            "counts".into(),
            JValue::Array(self.counts.iter().map(|&c| JValue::UInt(c)).collect()),
        );
        lounge_bjdata::encode(&JValue::Object(o), &lounge_bjdata::WriteOptions::storage()).expect("plain values encode")
    }

    fn decode(b: &[u8]) -> Meta {
        let Ok(v) = lounge_bjdata::decode(b) else {
            return Meta::default();
        };
        let n = |k: &str| match v.get(k) {
            Some(JValue::Int(i)) => *i as u64,
            Some(JValue::UInt(u)) => *u,
            _ => 0,
        };
        let counts = match v.get("counts") {
            Some(JValue::Array(a)) => a
                .iter()
                .map(|x| if let JValue::Int(i) = x { *i as u64 } else { 0 })
                .collect(),
            Some(JValue::NdArray(a)) => (0..a.len() as usize)
                .filter_map(|i| a.element(i))
                .map(|x| if let JValue::Int(i) = x { i as u64 } else { 0 })
                .collect(),
            _ => Vec::new(),
        };
        Meta {
            seq: n("seq"),
            purge_seq: n("purge_seq"),
            collator: v
                .get("collator")
                .and_then(JValue::as_str)
                .unwrap_or_default()
                .to_string(),
            counts,
        }
    }
}

/// Serializes updates of one index (per database and signature).
/// The lock of one index of one open database (shards of a database share its name, so the
/// instance keeps them apart).
fn lock_for(db: u64, sig: &[u8; 16]) -> Arc<Mutex<()>> {
    static LOCKS: OnceLock<Mutex<HashMap<(u64, [u8; 16]), Arc<Mutex<()>>>>> = OnceLock::new();
    let mut m = LOCKS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    m.entry((db, *sig)).or_default().clone()
}

/// What each index was last found current with: its file, the database's update and purge
/// sequences then. A query that finds them unchanged reads nothing more.
type Fresh = HashMap<(u64, [u8; 16]), (std::sync::Weak<crate::files::IndexFile>, u64, u64)>;

fn fresh() -> std::sync::MutexGuard<'static, Fresh> {
    static FRESH: OnceLock<Mutex<Fresh>> = OnceLock::new();
    FRESH
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

fn push_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn read_varint(b: &[u8], at: &mut usize) -> Option<u64> {
    let mut v = 0u64;
    for shift in (0..64).step_by(7) {
        let c = *b.get(*at)?;
        *at += 1;
        v |= ((c & 0x7F) as u64) << shift;
        if c & 0x80 == 0 {
            return Some(v);
        }
    }
    None
}

fn encode_keys(keys: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    push_varint(&mut out, keys.len() as u64);
    for k in keys {
        push_varint(&mut out, k.len() as u64);
        out.extend_from_slice(k);
    }
    out
}

fn decode_keys(b: &[u8]) -> Vec<Vec<u8>> {
    let mut at = 0;
    let n = read_varint(b, &mut at).unwrap_or(0);
    let mut out = Vec::new();
    for _ in 0..n {
        let Some(len) = read_varint(b, &mut at) else { break };
        let Some(end) = at.checked_add(len as usize) else { break };
        let Some(k) = b.get(at..end) else { break };
        out.push(k.to_vec());
        at += len as usize;
    }
    out
}

/// The document id as it ends a row key: escaped (0 as 0 255) and terminated (0 1).
pub fn push_doc_id(out: &mut Vec<u8>, id: &str) {
    for &b in id.as_bytes() {
        out.push(b);
        if b == 0 {
            out.push(0xFF);
        }
    }
    out.extend_from_slice(&[0, 1]);
}

/// The rows one document emits: per view, `(key, value)` pairs.
type Emitted = Vec<Vec<(JValue, JValue)>>;

/// A document's rows as stored: (view, storage key, encoded row).
type Prepared = Vec<(usize, Vec<u8>, Vec<u8>)>;

/// Documents this large (roughly, as JSON) reach the map functions member by member, parsed
/// when read ([`lounge_js::Js::map_lazy`]); smaller ones whole, which is quicker for them.
pub const LAZY_MIN: usize = 64 << 10;

/// Whether large documents go to the map functions member by member: while they read
/// little of them. After a few, if they read most members (a map that walks the whole
/// document), whole documents are quicker, and are given from then on.
#[derive(Default)]
pub struct Adapt {
    docs: usize,
    read: usize,
    members: usize,
}

impl Adapt {
    const TRIAL: usize = 8;

    pub fn lazy(&self) -> bool {
        self.docs < Self::TRIAL || self.read * 2 < self.members
    }

    pub fn saw(&mut self, read: usize, members: usize) {
        self.docs += 1;
        self.read += read;
        self.members += members;
    }
}

/// About how many bytes a value takes as JSON.
fn approx_size(o: &Object) -> usize {
    let mut n = 2;
    for (k, v) in o {
        n += k.len() + 4;
        let _ = walk_size(v, &mut n, usize::MAX);
    }
    n
}

/// Whether a document is larger than `limit` (about, as JSON); stops counting there.
fn larger_than(o: &Object, limit: usize) -> bool {
    let mut n = 0;
    for (k, v) in o {
        n += k.len() + 4;
        if walk_size(v, &mut n, limit).is_err() {
            return true;
        }
    }
    false
}

fn walk_size(v: &JValue, n: &mut usize, limit: usize) -> Result<(), ()> {
    *n += match v {
        JValue::Str(s) => s.len() + 2,
        JValue::BigNum(s) => s.len(),
        JValue::NdArray(a) => a.data.len() * 2,
        JValue::Ext { bytes, .. } => bytes.len() * 2,
        JValue::Object(_) | JValue::Array(_) => 2,
        _ => 8,
    };
    if *n > limit {
        return Err(());
    }
    match v {
        JValue::Object(o) => {
            for (k, x) in o {
                *n += k.len() + 4;
                walk_size(x, n, limit)?;
            }
        }
        JValue::Array(a) => {
            for x in a {
                *n += 1;
                walk_size(x, n, limit)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Changes per worker: an update with fewer pending maps on one thread (starting more costs
/// more than it saves), and takes one more per this many, up to the budget.
const CHANGES_PER_WORKER: u64 = 64;

/// The view workers running now, in every update: together at most [`view_threads`], so
/// that many busy views do not each take every core (and its memory) at once.
static WORKERS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Workers taken from the shared budget, given back when dropped (search index updates take
/// theirs from it too).
pub struct Workers(pub usize);

impl Workers {
    /// For `pending` changes: one, and more as the work and the budget allow. One is always
    /// granted (an update never waits for another to finish).
    pub fn take(pending: u64) -> Workers {
        use std::sync::atomic::Ordering;
        let budget = view_threads();
        let want = (pending.div_ceil(CHANGES_PER_WORKER) as usize).clamp(1, budget);
        let mut got = 1;
        let _ = WORKERS.fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
            got = want.min(budget.saturating_sub(used)).max(1);
            Some(used + got)
        });
        Workers(got)
    }
}

impl Drop for Workers {
    fn drop(&mut self) {
        WORKERS.fetch_sub(self.0, std::sync::atomic::Ordering::AcqRel);
    }
}

/// Threads mapping documents in view updates, all together: `LOUNGEDB_VIEW_THREADS`, else the
/// cores (at most 8).
fn view_threads() -> usize {
    std::env::var("LOUNGEDB_VIEW_THREADS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |n| n.get()).min(8))
        .max(1)
}

impl ViewIndex {
    pub(crate) fn read_meta(&self, r: &(impl Reader + ?Sized)) -> Result<Meta, Error> {
        Ok(r.get(META, &self.sig)?.map(|b| Meta::decode(&b)).unwrap_or_default())
    }

    /// The indexed state.
    pub fn meta(&self, db: &Database) -> Result<Meta, Error> {
        self.read_meta(&self.file(db)?.read()?)
    }

    /// This index's store.
    pub fn file(&self, db: &Database) -> Result<std::sync::Arc<crate::files::IndexFile>, Error> {
        crate::files::file(db, &self.sig)
    }

    fn delete_prefix(w: &mut dyn Write, t: Table, prefix: &[u8]) -> Result<(), Error> {
        let mut keys = Vec::new();
        w.scan(t, Bound::Included(prefix), Bound::Unbounded, false, &mut |k, _| {
            if k.starts_with(prefix) {
                keys.push(k.to_vec());
                true
            } else {
                false
            }
        })?;
        for k in keys {
            w.delete(t, &k)?;
        }
        Ok(())
    }

    /// Removes everything this index stored.
    pub fn clear(&self, db: &Database) -> Result<(), Error> {
        fresh().remove(&(db.instance(), self.sig));
        let mut w = self.file(db)?.write()?;
        Self::delete_prefix(&mut w, ROWS, &self.sig)?;
        Self::delete_prefix(&mut w, IDS, &self.sig)?;
        Self::delete_prefix(&mut w, BLOCKS, &self.sig)?;
        Self::delete_prefix(&mut w, GROUPS, &self.sig)?;
        w.delete(META, &self.sig)?;
        w.commit()?;
        Ok(())
    }

    /// The rows (key, value) one document has in view number `view`, as the index holds them
    /// (bring it up to date first).
    pub fn doc_rows(&self, db: &Database, view: usize, id: &str) -> Result<Vec<(JValue, JValue)>, Error> {
        let r = self.file(db)?.read()?;
        let mut ik = self.sig.to_vec();
        ik.extend_from_slice(id.as_bytes());
        let Some(b) = r.get(IDS, &ik)? else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for k in decode_keys(&b) {
            if k.len() < 18 || u16::from_be_bytes([k[16], k[17]]) as usize != view {
                continue;
            }
            if let Some(v) = r.get(ROWS, &k)? {
                let (key, _, value) = decode_row(&v)?;
                out.push((key, value));
            }
        }
        Ok(out)
    }

    /// Removes a document's rows; returns how many each view lost.
    fn remove_doc(&self, w: &mut dyn Write, id: &str, counts: &mut [u64]) -> Result<(), Error> {
        let mut ik = self.sig.to_vec();
        ik.extend_from_slice(id.as_bytes());
        if let Some(b) = w.get(IDS, &ik)? {
            for k in decode_keys(&b) {
                if w.delete(ROWS, &k)? {
                    block_remove(w, &k)?;
                    let v = u16::from_be_bytes([k[16], k[17]]) as usize;
                    if let Some(c) = counts.get_mut(v) {
                        *c = c.saturating_sub(1);
                    }
                }
            }
            w.delete(IDS, &ik)?;
        }
        Ok(())
    }

    /// A document's rows as stored: (view, storage key, encoded row). Pure work, done by the
    /// workers that mapped the document.
    fn prepare(&self, id: &str, emitted: &Emitted) -> Result<Prepared, Error> {
        let mut rows = Vec::new();
        let mut n = 0u32;
        for (vi, list) in emitted.iter().enumerate() {
            let coll = self.views[vi].collation;
            let sort_keys: Vec<Vec<u8>> = list
                .iter()
                .map(|(k, _)| {
                    let mut s = Vec::new();
                    write_sort_key(k, coll, &mut s);
                    s
                })
                .collect();
            // rows of one document with equal keys sort by value (as CouchDB's duplicates do):
            // only they carry the value's sort key, which can be most of a row's size
            let mut times: HashMap<&[u8], usize> = HashMap::new();
            for s in &sort_keys {
                *times.entry(s.as_slice()).or_insert(0) += 1;
            }
            for ((k, v), sk) in list.iter().zip(&sort_keys) {
                let mut key = self.prefix(vi);
                key.extend_from_slice(sk);
                push_doc_id(&mut key, id);
                if times[sk.as_slice()] > 1 {
                    write_sort_key(v, coll, &mut key);
                }
                key.extend_from_slice(&n.to_be_bytes());
                n += 1;
                let row = JValue::Array(vec![k.clone(), JValue::Str(id.into()), v.clone()]);
                let bytes = lounge_bjdata::encode(&row, &lounge_bjdata::WriteOptions::storage())
                    .map_err(|e| Error::BadRequest(e.to_string()))?;
                rows.push((vi, key, bytes));
            }
        }
        Ok(rows)
    }

    /// Writes a document's prepared rows (and its entry in the id index).
    fn add_doc(
        &self,
        w: &mut dyn Write,
        id: &str,
        rows: &Prepared,
        counts: &mut [u64],
        fresh: bool,
    ) -> Result<(), Error> {
        for (vi, key, bytes) in rows {
            w.put(ROWS, key, bytes)?;
            if !fresh {
                block_add(w, key)?;
            }
            counts[*vi] += 1;
        }
        if !rows.is_empty() {
            let mut ik = self.sig.to_vec();
            ik.extend_from_slice(id.as_bytes());
            let all: Vec<Vec<u8>> = rows.iter().map(|(_, k, _)| k.clone()).collect();
            w.put(IDS, &ik, &encode_keys(&all))?;
        }
        Ok(())
    }

    /// What a document emits in each field view, read lazily from its stored fields.
    fn emit_fields(&self, id: &str, raw: &[u8]) -> Emitted {
        let ro = lounge_bjdata::ReadOptions::default();
        let mut lookup = |path: &[String]| -> Option<JValue> {
            match path {
                [p] if p == "_id" => Some(JValue::Str(id.into())),
                _ => {
                    let steps: Vec<lounge_bjdata::Step> = path.iter().map(|p| lounge_bjdata::Step::Key(p)).collect();
                    lounge_bjdata::get_path(raw, &steps, &ro).ok().flatten()
                }
            }
        };
        let mut out = vec![Vec::new(); self.views.len()];
        for (i, v) in self.views.iter().enumerate() {
            if let Map::Fields(fields, partial) = &v.map {
                let vals: Option<Vec<JValue>> = fields.iter().map(|p| lookup(p)).collect();
                let admitted = partial.as_ref().is_none_or(|s| s.matches_with(&mut lookup));
                if let (Some(vals), true) = (vals, admitted) {
                    out[i].push((JValue::Array(vals), JValue::Null));
                }
            }
        }
        out
    }

    /// What a document emits in each view.
    /// What a document emits in each view. A map function that throws leaves the document out
    /// of its view; one that runs out of time or memory fails the update.
    /// What a large document emits, given member by member from its stored bytes
    /// ([`lounge_db::Database::doc_members`]): a field is written as JSON only if a map
    /// function reads it. The views are all JavaScript ones.
    fn emit_members(
        &self,
        js: &(Js, Vec<Option<lounge_js::FnId>>),
        id: &str,
        m: lounge_db::DocMembers,
        adapt: &mut Adapt,
    ) -> Result<Emitted, Error> {
        let (js, ids) = js;
        let mut out = vec![Vec::new(); self.views.len()];
        let js_views: Vec<usize> = (0..self.views.len()).collect();
        let fns: Vec<lounge_js::FnId> = ids.iter().map(|f| f.expect("JavaScript views")).collect();
        js.ensure_memory(m.fields.len().saturating_mul(24));
        let text = |v: String| -> lounge_js::Member { Box::new(move || v.clone()) };
        let mut members: Vec<(String, lounge_js::Member)> =
            Vec::with_capacity(m.head.len() + m.members.len() + m.tail.len());
        for (k, v) in m.head {
            members.push((k, text(v)));
        }
        for (k, r) in m.members {
            let fields = m.fields.clone();
            members.push((
                k,
                Box::new(move || lounge_db::DocMembers::field_json(&fields[r.clone()])),
            ));
        }
        for (k, v) in m.tail {
            members.push((k, text(v)));
        }
        let n = members.len();
        let r = js.map_lazy(&fns, members);
        adapt.saw(js.lazy_reads(), n);
        match r {
            Ok(results) => {
                for (i, r) in js_views.iter().zip(results) {
                    if let Ok(rows) = r {
                        out[*i] = rows.into_iter().map(|(k, v)| (k.into(), v.into())).collect();
                    }
                }
                Ok(out)
            }
            Err(e) => {
                eprintln!("view {}: the map functions failed on document {id}: {e}", self.ddoc_id);
                Err(e.into())
            }
        }
    }

    /// How much of large documents the map functions read so far (`adapt`) decides whether
    /// the next is given to them member by member or whole.
    fn emit_with(
        &self,
        js: Option<&(Js, Vec<Option<lounge_js::FnId>>)>,
        id: &str,
        doc: Object,
        adapt: &mut Adapt,
    ) -> Result<Emitted, Error> {
        let mut out = vec![Vec::new(); self.views.len()];
        let mut js_views = Vec::new();
        let doc_v = JValue::Object(doc);
        for (i, v) in self.views.iter().enumerate() {
            match &v.map {
                Map::Fields(fields, partial) => {
                    let JValue::Object(doc) = &doc_v else { unreachable!() };
                    let vals: Option<Vec<JValue>> = fields.iter().map(|p| field_value(doc, p).cloned()).collect();
                    let admitted = partial.as_ref().is_none_or(|s| s.matches(&doc_v));
                    if let (Some(vals), true) = (vals, admitted) {
                        out[i].push((JValue::Array(vals), JValue::Null));
                    }
                }
                Map::Js(_) => js_views.push(i),
                Map::Builtin(b) => {
                    let JValue::Object(doc) = &doc_v else { unreachable!() };
                    out[i] = b.map(doc);
                }
            }
        }
        if let (Some((js, ids)), false) = (js, js_views.is_empty()) {
            let fns: Vec<lounge_js::FnId> = js_views.iter().map(|&i| ids[i].expect("compiled")).collect();
            let JValue::Object(doc) = doc_v else { unreachable!() };
            let r = if adapt.lazy() && larger_than(&doc, LAZY_MIN) {
                // a large document: each top-level member turned into JSON, and parsed, only
                // if a map function reads it
                let size = approx_size(&doc);
                js.ensure_memory(size.saturating_mul(24));
                let n = doc.len();
                let members: Vec<(String, lounge_js::Member)> = doc
                    .into_iter()
                    .map(|(k, v)| {
                        let m: lounge_js::Member = Box::new(move || v.to_json_string());
                        (k.to_string(), m)
                    })
                    .collect();
                let r = js.map_lazy(&fns, members);
                adapt.saw(js.lazy_reads(), n);
                r
            } else {
                let text = JValue::Object(doc).to_json_string();
                // room for the parsed document
                js.ensure_memory(text.len().saturating_mul(24));
                js.map(&fns, &text)
            };
            match r {
                Ok(results) => {
                    for (i, r) in js_views.iter().zip(results) {
                        // a function that throws leaves the document out of its view
                        if let Ok(rows) = r {
                            out[*i] = rows.into_iter().map(|(k, v)| (k.into(), v.into())).collect();
                        }
                    }
                }
                // out of time or memory: the query fails, as CouchDB's does (an exception
                // only leaves the document out, above); the context is not used again
                Err(e) => {
                    eprintln!("view {}: the map functions failed on document {id}: {e}", self.ddoc_id);
                    return Err(e.into());
                }
            }
        }
        Ok(out)
    }

    /// Brings the index up to the database's current state; returns the sequence indexed.
    pub fn update(&self, db: &Database) -> Result<u64, Error> {
        let key = (db.instance(), self.sig);
        let (update_seq, purge_seq) = db.seqs()?;
        let file = self.file(db)?;
        let current = |f: &Fresh| match f.get(&key) {
            Some((w, seq, p)) if *p == purge_seq && *seq >= update_seq && w.ptr_eq(&Arc::downgrade(&file)) => {
                Some(*seq)
            }
            _ => None,
        };
        if let Some(seq) = current(&fresh()) {
            return Ok(seq);
        }
        let lock = lock_for(db.instance(), &self.sig);
        let _held = lock.lock().unwrap_or_else(|e| e.into_inner());
        let seq = self.update_held(db)?;
        // what this build saw at least: a later write or purge makes the next query look again
        fresh().insert(key, (Arc::downgrade(&file), seq, purge_seq));
        Ok(seq)
    }

    fn update_held(&self, db: &Database) -> Result<u64, Error> {
        let mut meta = self.meta(db)?;
        // raw views are marked one by one ("raw" alone when the first is the only one, as
        // indexes written before per-view collation have it)
        let raws: String = self
            .views
            .iter()
            .map(|v| if v.collation == Collation::Raw { 'r' } else { 'u' })
            .collect();
        let collator = if !raws.contains('r') {
            format!("{COLLATOR_VERSION}{LAYOUT}")
        } else if raws.chars().all(|c| c == 'r') {
            format!("raw{LAYOUT}")
        } else {
            format!("{COLLATOR_VERSION}:{raws}{LAYOUT}")
        };
        if meta.collator != collator || meta.counts.len() != self.views.len() {
            if meta.collator != collator && !meta.collator.is_empty() {
                self.clear(db)?;
            }
            meta = Meta {
                seq: 0,
                purge_seq: 0,
                collator,
                counts: vec![0; self.views.len()],
            };
        }
        // purged documents leave the index (those that remain come back through the changes)
        let purge_seq = db.purge_seq()?;
        if purge_seq > meta.purge_seq {
            let infos = db.purged_infos(meta.purge_seq)?;
            let mut w = self.file(db)?.write()?;
            for p in &infos {
                self.remove_doc(&mut w, &p.id, &mut meta.counts)?;
            }
            meta.purge_seq = purge_seq;
            w.put(META, &self.sig, &meta.encode())?;
            w.commit()?;
        }
        // up to date: no JavaScript to start (most queries of an index end here)
        if meta.seq > 0 && db.info()?.update_seq <= meta.seq {
            return Ok(meta.seq);
        }
        // views that read documents (not only some fields from the stored bytes)
        let has_js = self.views.iter().any(|v| matches!(v.map, Map::Js(_) | Map::Builtin(_)));
        // a context with the design document's functions (one per worker)
        let make_js = || -> Result<(Js, Vec<Option<lounge_js::FnId>>), Error> {
            let js = self.js()?;
            let mut ids = Vec::new();
            for v in &self.views {
                ids.push(match &v.map {
                    Map::Js(src) => Some(js.compile(src)?),
                    Map::Fields(..) | Map::Builtin(_) => None,
                });
            }
            Ok((js, ids))
        };
        // a fresh build from nothing: no document has rows to remove yet (the changes list each
        // document once)
        let fresh = meta.seq == 0;
        // a fresh build counts its rows in blocks at the end, in one pass; until then the
        // index is marked partial, so an interrupted build starts over
        let done_tag = meta.collator.clone();
        if fresh {
            meta.collator = format!("{done_tag}+partial");
        }
        // the map functions run on worker threads, each with its own context; documents go to
        // them as they come, and their rows are written in the order of the changes
        // workers by the work pending and what other updates leave of the budget
        let taken = if has_js {
            Some(Workers::take(db.pending_changes(meta.seq).unwrap_or(u64::MAX)))
        } else {
            None
        };
        let threads = taken.as_ref().map_or(0, |w| w.0);
        std::thread::scope(|scope| -> Result<(), Error> {
            let (job_tx, job_rx) = std::sync::mpsc::sync_channel::<(usize, String)>(threads * 4 + 1);
            let job_rx = Arc::new(Mutex::new(job_rx));
            let (res_tx, res_rx) = std::sync::mpsc::channel::<(usize, Result<Option<Prepared>, Error>)>();
            for _ in 0..threads {
                let (rx, tx, make_js) = (job_rx.clone(), res_tx.clone(), &make_js);
                scope.spawn(move || {
                    let js = make_js();
                    let mut adapt = Adapt::default();
                    // map functions see the conflicts, as couch_mrview_updater opens docs
                    let o = OpenOptions {
                        conflicts: true,
                        local_seq: self.local_seq,
                        ..Default::default()
                    };
                    loop {
                        let job = rx.lock().unwrap_or_else(|e| e.into_inner()).recv();
                        let Ok((slot, id)) = job else { return };
                        // each worker reads (and decodes) the documents it maps; a large one
                        // member by member from its stored bytes, while its maps read little
                        let all_js = self.views.iter().all(|v| matches!(v.map, Map::Js(_)));
                        let members = match &js {
                            Ok(_) if all_js && adapt.lazy() => db.doc_members(&id, &o, LAZY_MIN),
                            _ => Ok(None),
                        };
                        let r = match (&js, members) {
                            (Err(e), _) => Err(e.clone()),
                            (Ok(js), Ok(Some(m))) => self.emit_members(js, &id, m, &mut adapt).map(Some),
                            (_, Err(lounge_db::Error::NotFound(_))) => Ok(None),
                            (_, Err(e)) => Err(e.into()),
                            (Ok(js), Ok(None)) => match db.open_doc(&id, &o) {
                                Ok(doc) => self.emit_with(Some(js), &id, doc, &mut adapt).map(Some),
                                Err(lounge_db::Error::NotFound(_)) => Ok(None),
                                Err(e) => Err(e.into()),
                            },
                        };
                        // the rows' keys and bytes made here too, not on the writing thread
                        let r = r.and_then(|e| e.map(|e| self.prepare(&id, &e)).transpose());
                        if tx.send((slot, r)).is_err() {
                            return;
                        }
                    }
                });
            }
            drop(res_tx);
            let result = (|| -> Result<(), Error> {
                loop {
                    let mut batch = Vec::new();
                    db.changes(meta.seq, false, ChangesStyle::MainOnly, &mut |c| {
                        batch.push((c.seq, c.id, c.deleted));
                        batch.len() < BATCH
                    })?;
                    let Some(&(last, _, _)) = batch.last() else { break };
                    let mut work: Vec<(String, Option<Prepared>)> = Vec::with_capacity(batch.len());
                    let mut pending = 0usize;
                    for (_, id, deleted) in batch {
                        let skip = deleted || (id.starts_with("_design/") && !self.include_design);
                        if skip {
                            work.push((id, None));
                        } else if !has_js {
                            // field indexes read only their fields, from the stored bytes
                            let e = db.raw_fields(&id)?.map(|raw| self.emit_fields(&id, &raw));
                            let p = e.map(|e| self.prepare(&id, &e)).transpose()?;
                            work.push((id, p));
                        } else {
                            job_tx
                                .send((work.len(), id.clone()))
                                .map_err(|_| Error::Corrupt("the view workers stopped".into()))?;
                            pending += 1;
                            work.push((id, None));
                        }
                    }
                    // the batch's rows, as the workers finish them
                    for _ in 0..pending {
                        let (slot, r) = res_rx
                            .recv()
                            .map_err(|_| Error::Corrupt("the view workers stopped".into()))?;
                        work[slot].1 = r?;
                    }
                    let file = self.file(db)?;
                    let txn = file.write()?;
                    // the index's tables opened once for the batch
                    let mut w = txn.writer();
                    for (id, emitted) in &work {
                        if !fresh {
                            self.remove_doc(&mut w, id, &mut meta.counts)?;
                        }
                        if let Some(e) = emitted {
                            self.add_doc(&mut w, id, e, &mut meta.counts, fresh)?;
                        }
                    }
                    meta.seq = last;
                    w.put(META, &self.sig, &meta.encode())?;
                    drop(w);
                    txn.commit()?;
                }
                Ok(())
            })();
            // the workers end with the jobs
            drop(job_tx);
            result
        })?;
        if fresh {
            let mut w = self.file(db)?.write()?;
            blocks().rebuild_within(&mut w, &self.sig)?;
            meta.collator = done_tag;
            w.put(META, &self.sig, &meta.encode())?;
            w.commit()?;
        }
        Ok(meta.seq)
    }
}

/// Every row counts.
fn every(_: &[u8]) -> bool {
    true
}

/// The count blocks of the view rows (per view: signature and view number, 18 bytes).
fn blocks() -> lounge_storage::CountBlocks<'static> {
    lounge_storage::CountBlocks {
        blocks: BLOCKS,
        items: ROWS,
        prefix_len: 18,
        max: BLOCK_MAX,
        counted: &every,
        groups: Some((GROUPS, GROUP_MAX)),
    }
}

fn block_add(w: &mut dyn Write, key: &[u8]) -> Result<(), Error> {
    Ok(blocks().add(w, key)?)
}

fn block_remove(w: &mut dyn Write, key: &[u8]) -> Result<(), Error> {
    Ok(blocks().remove(w, key)?)
}

/// How many rows of a view sort before `key` (or up to it, when `inclusive`). `None` for
/// an empty view.
pub(crate) fn rank(r: &(impl Reader + ?Sized), key: &[u8], inclusive: bool) -> Result<Option<u64>, Error> {
    Ok(blocks().rank(r, key, inclusive)?)
}

/// Which index signatures a database's design documents use (for `_view_cleanup`).
pub fn live_signatures(db: &Database) -> Result<HashSet<[u8; 16]>, Error> {
    let q = lounge_db::AllDocsQuery {
        start: Some("_design/".into()),
        end: Some("_design0".into()),
        inclusive_end: false,
        include_docs: true,
        ..Default::default()
    };
    let mut out = HashSet::new();
    for row in db.all_docs(&q)?.rows {
        if let Some(doc) = row.doc {
            if let Ok(Some(ix)) = ViewIndex::from_ddoc(&row.id, &doc) {
                out.insert(ix.sig);
            }
        }
    }
    Ok(out)
}

/// Deletes the indexes no design document uses any more, and what indexes written before
/// they had files of their own left in the database's file.
pub fn cleanup(db: &Database) -> Result<usize, Error> {
    let live = live_signatures(db)?;
    cleanup_with(db, &live)
}

/// [`cleanup`] keeping the indexes of `live` (for a shard: the signatures of the whole
/// database's design documents, which may be stored on other shards).
pub fn cleanup_with(db: &Database, live: &HashSet<[u8; 16]>) -> Result<usize, Error> {
    let dead: Vec<[u8; 16]> = crate::files::signatures(db)
        .into_iter()
        .filter(|s| !live.contains(s))
        .collect();
    for sig in &dead {
        crate::files::remove(db, sig)?;
    }
    let legacy = !db.read_txn()?.is_empty(META)?;
    if legacy {
        let mut w = db.write_txn()?;
        for t in [ROWS, IDS, BLOCKS, GROUPS, META] {
            ViewIndex::delete_prefix(&mut w, t, &[])?;
        }
        w.commit()?;
    }
    Ok(dead.len())
}

pub(crate) fn decode_row(b: &[u8]) -> Result<(JValue, String, JValue), Error> {
    match lounge_bjdata::decode(b) {
        Ok(JValue::Array(mut a)) if a.len() == 3 => {
            let value = a.pop().expect("3");
            let id = match a.pop().expect("3") {
                JValue::Str(s) => s.to_string(),
                _ => String::new(),
            };
            Ok((a.pop().expect("3"), id, value))
        }
        _ => Err(Error::Corrupt("a bad view row".into())),
    }
}

/// `_info` for an index over shards: sizes and sequences summed, compacting if any is.
pub fn info_shards(ix: &ViewIndex, shards: &[lounge_fabric::Range]) -> Result<JValue, Error> {
    let one = |r: &lounge_fabric::Range| {
        crate::shards::on_copies(r, |d| match d {
            lounge_fabric::Shard::Local(d) => info(ix, d),
            lounge_fabric::Shard::Remote(r) => crate::remote::remote_info(r, ix),
        })
    };
    let mut out = one(&shards[0])?;
    for d in &shards[1..] {
        let more = one(d)?;
        let (JValue::Object(o), JValue::Object(m)) = (&mut out, more) else {
            continue;
        };
        let n = |v: Option<&JValue>| match v {
            Some(JValue::Int(i)) => (*i).max(0) as u64,
            Some(JValue::UInt(u)) => *u,
            _ => 0,
        };
        let add = |a: Option<&JValue>, b: Option<&JValue>| JValue::UInt(n(a) + n(b));
        for k in ["update_seq", "purge_seq"] {
            let v = add(o.get(k), m.get(k));
            o.insert(k.into(), v);
        }
        if let (Some(JValue::Object(so)), Some(JValue::Object(sm))) = (o.get_mut("sizes"), m.get("sizes")) {
            for k in ["file", "active", "external"] {
                let v = add(so.get(k), sm.get(k));
                so.insert(k.into(), v);
            }
        }
        if m.get("compact_running") == Some(&JValue::Bool(true)) {
            o.insert("compact_running".into(), JValue::Bool(true));
        }
    }
    Ok(out)
}

/// `_info`'s numbers for an index.
pub fn info(ix: &ViewIndex, db: &Database) -> Result<JValue, Error> {
    let m = ix.meta(db)?;
    let f = ix.file(db)?;
    let (file, active) = f.sizes()?;
    let mut sizes = Object::new();
    sizes.insert("file".into(), JValue::UInt(file));
    sizes.insert("active".into(), JValue::UInt(active));
    sizes.insert("external".into(), JValue::UInt(active));
    let mut o = Object::new();
    o.insert("signature".into(), JValue::Str(ix.signature().into()));
    o.insert("language".into(), JValue::Str(ix.language.as_str().into()));
    o.insert("sizes".into(), JValue::Object(sizes));
    o.insert("update_seq".into(), JValue::Int(m.seq as i64));
    o.insert("purge_seq".into(), JValue::Int(m.purge_seq as i64));
    o.insert("updater_running".into(), JValue::Bool(false));
    o.insert("compact_running".into(), JValue::Bool(f.compacting()));
    o.insert("waiting_clients".into(), JValue::Int(0));
    o.insert("waiting_commit".into(), JValue::Bool(false));
    o.insert(
        "collator_versions".into(),
        JValue::Array(vec![JValue::Str(m.collator.as_str().into())]),
    );
    Ok(JValue::Object(o))
}

/// The member name of a reduce result that marks a `reduce_overflow_error` (its value is the
/// reason); the row is rendered as CouchDB's error row.
pub const OVERFLOW: &str = "\u{0}reduce_overflow_error";

/// The reduce limit of CouchDB's query server (`[query_server_config] reduce_limit`, with
/// `reduce_limit_threshold` 5000 and `reduce_limit_ratio` 2): a JavaScript reduce whose
/// output is long and not much shorter than its input is an error.
fn overflow(input: &[&serde_json::Value], out: &serde_json::Value) -> Option<JValue> {
    let out_len = out.to_string().len();
    if out_len <= 5000 {
        return None;
    }
    let in_len: usize = input.iter().map(|v| v.to_string().len()).sum();
    if out_len * 2 <= in_len {
        return None;
    }
    let mut o = Object::new();
    o.insert(
        OVERFLOW.into(),
        JValue::Str(
            format!("Reduce output must shrink more rapidly: input size: {in_len} output size: {out_len}").into(),
        ),
    );
    Some(JValue::Object(o))
}

pub(crate) fn reduce_with(
    r: &Reduce,
    js: &mut Option<(Js, lounge_js::FnId)>,
    ix: &ViewIndex,
    keys: &[JValue],
    values: &[JValue],
    finalize: bool,
) -> Result<JValue, Error> {
    const CHUNK: usize = 1000;
    match r {
        Reduce::Js(src) => {
            if js.is_none() {
                let j = ix.js()?;
                let f = j.compile(src)?;
                *js = Some((j, f));
            }
            let (j, f) = js.as_ref().expect("set");
            let to = |v: &[JValue]| serde_json::Value::Array(v.iter().map(serde_json::Value::from).collect());
            // reduce in chunks, then rereduce the partial results
            let mut partial = Vec::new();
            for (kc, vc) in keys.chunks(CHUNK).zip(values.chunks(CHUNK)) {
                let ks = serde_json::Value::Array(kc.iter().map(serde_json::Value::from).collect());
                let vs = to(vc);
                let out = j.reduce(*f, &ks, &vs, false)?;
                if let Some(e) = overflow(&[&ks, &vs], &out) {
                    return Ok(e);
                }
                partial.push(JValue::from(out));
            }
            if partial.len() == 1 {
                Ok(partial.pop().expect("one"))
            } else {
                let vs = to(&partial);
                let out = j.reduce(*f, &serde_json::Value::Null, &vs, true)?;
                Ok(overflow(&[&vs], &out).unwrap_or_else(|| out.into()))
            }
        }
        b => {
            // the built-ins see the keys alone, but _first and _last, which break ties by
            // doc id (couch_query_servers:builtin_first_last/3)
            let keys: Vec<JValue> = if matches!(b, Reduce::First | Reduce::Last) {
                keys.to_vec()
            } else {
                keys.iter()
                    .map(|k| match k {
                        JValue::Array(p) if p.len() == 2 => p[0].clone(),
                        k => k.clone(),
                    })
                    .collect()
            };
            let mut partial = Vec::new();
            for (kc, vc) in keys.chunks(CHUNK).zip(values.chunks(CHUNK)) {
                partial.push(reduce::builtin(b, kc, vc, false)?);
            }
            let v = if partial.len() <= 1 {
                partial.pop().unwrap_or(reduce::builtin(b, &[], &[], false)?)
            } else {
                reduce::builtin(b, &[], &partial, true)?
            };
            Ok(if finalize { reduce::finalize(b, v) } else { v })
        }
    }
}
