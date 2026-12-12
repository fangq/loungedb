//! A search index: its definition in a design document, its tantivy index (a directory of
//! its own beside the database's view indexes), and its updates from the database's changes.
//!
//! Fields are dynamic, as CouchDB's index functions name them; they go into tantivy JSON
//! fields keyed by field name:
//! - `t<i>`: text, cut into terms by the index's `i`-th distinct analyzer (with positions);
//! - `s`: strings whole (exact matches, sorting, counts, drill-down);
//! - `n`: numbers as doubles (ranges, sorting, range counts);
//! - `st`: the stored fields (`store: true`), as JSON;
//! - `_id`: the document id.
//!
//! The sequences indexed and each field's type are kept in the commit's payload, so they
//! change together with the index.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

use lounge_db::{ChangesStyle, Database, OpenOptions};
use lounge_js::Js;
use lounge_jvalue::{JValue, Object};
use lounge_views::{Adapt, Workers, LAZY_MIN};
use md5::{Digest, Md5};
use tantivy::schema::{
    BytesOptions, Field, IndexRecordOption, JsonObjectOptions, OwnedValue, Schema, TextFieldIndexing, FAST, STORED,
    STRING,
};
use tantivy::{Index, IndexReader, IndexWriter, ReloadPolicy, TantivyDocument, Term};

use crate::analyzer::{Analyzer, Analyzers, Flavor};
use crate::mango::MangoDef;
use crate::Error;

/// Documents indexed per commit.
const BATCH: usize = 1000;

/// Strings longer than this go to the exact-string field only when they are facets: long
/// text is searched by its terms.
const MAX_EXACT: usize = 1024;

/// A field name as a key of a JSON field: tantivy reads `.` and `\` in paths.
pub fn enc(name: &str) -> String {
    name.replace('\\', "\u{1d}").replace('.', "\u{1e}")
}

/// What a field holds, as queries need to know.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// Analyzed text.
    Text,
    /// Strings matched whole.
    Str,
    Num,
}

impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Kind::Text => "text",
            Kind::Str => "string",
            Kind::Num => "number",
        }
    }
    fn parse(s: &str) -> Option<Kind> {
        match s {
            "text" => Some(Kind::Text),
            "string" => Some(Kind::Str),
            "number" => Some(Kind::Num),
            _ => None,
        }
    }
}

/// An index of a design document.
#[derive(Clone, Debug)]
pub struct SearchDef {
    pub flavor: Flavor,
    pub ddoc_id: String,
    pub name: String,
    pub src: String,
    pub analyzers: Analyzers,
    pub sig: [u8; 16],
    /// A Mango index (`_index` of type `text` or `nouveau`): fields made without JavaScript.
    pub mango: Option<Arc<MangoDef>>,
    /// A view's rows, indexed for search (`_view/{v}/_search`).
    pub view: Option<Arc<ViewSource>>,
    ddoc_json: String,
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// The member of a design document holding indexes of a flavor.
pub fn member(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Search => "indexes",
        Flavor::Nouveau => "nouveau",
    }
}

impl SearchDef {
    /// The index `name` of a design document.
    pub fn from_ddoc(ddoc_id: &str, ddoc: &Object, flavor: Flavor, name: &str) -> Result<SearchDef, Error> {
        let missing = || match flavor {
            Flavor::Search => Error::NotFound(format!("{name} not found.")),
            Flavor::Nouveau => Error::NotFound(format!("no index named {name} in {ddoc_id}")),
        };
        let Some(JValue::Object(all)) = ddoc.get(member(flavor)) else {
            return Err(missing());
        };
        let Some(JValue::Object(def)) = all.get(name) else {
            return Err(missing());
        };
        let (src, mango) = match def.get("index") {
            Some(JValue::Str(s)) => (s.to_string(), None),
            // Mango's: a definition, its analyzer beside it
            Some(JValue::Object(m)) => (String::new(), Some(Arc::new(MangoDef::from_json(m)?))),
            _ => return Err(Error::BadRequest(format!("index {name} must have an index function"))),
        };
        let analyzers = match (flavor, &mango) {
            (_, Some(_)) => Analyzers::from_analyzer(def.get("analyzer"), flavor)?,
            (Flavor::Search, None) => Analyzers::from_search(def.get("analyzer"))?,
            (Flavor::Nouveau, None) => {
                Analyzers::from_nouveau(def.get("default_analyzer"), def.get("field_analyzers"))?
            }
        };
        // the signature covers what the index holds
        let mut sig_src = Object::new();
        sig_src.insert("flavor".into(), JValue::Str(member(flavor).into()));
        for k in ["analyzer", "default_analyzer", "field_analyzers"] {
            if let Some(v) = def.get(k) {
                sig_src.insert(k.into(), v.clone());
            }
        }
        sig_src.insert("index".into(), def.get("index").cloned().unwrap_or(JValue::Null));
        let sig: [u8; 16] = Md5::digest(JValue::Object(sig_src).to_json_string()).into();
        Ok(SearchDef {
            flavor,
            ddoc_id: ddoc_id.to_string(),
            name: name.to_string(),
            src,
            analyzers,
            sig,
            mango,
            view: None,
            ddoc_json: JValue::Object(ddoc.clone()).to_json_string(),
        })
    }

    /// Every valid index of a flavor in a design document.
    pub fn all(ddoc_id: &str, ddoc: &Object, flavor: Flavor) -> Vec<SearchDef> {
        let Some(JValue::Object(all)) = ddoc.get(member(flavor)) else {
            return Vec::new();
        };
        all.keys()
            .filter_map(|n| SearchDef::from_ddoc(ddoc_id, ddoc, flavor, n).ok())
            .collect()
    }

    pub fn signature(&self) -> String {
        hex(&self.sig)
    }
}

/// A view whose rows a search index holds: each row a search document, its key, value and
/// id indexed (`key`, `key.0`, `value.name`, ..., every string also in `default`), key and
/// value stored.
#[derive(Clone, Debug)]
pub struct ViewSource {
    pub view: String,
    /// The view's number in its design document.
    pub n: usize,
    /// The design document's views: the rows are read from their index.
    pub index: lounge_views::ViewIndex,
}

impl SearchDef {
    /// The search index of a view's rows.
    pub fn for_view(ddoc_id: &str, ddoc: &Object, view: &str) -> Result<SearchDef, Error> {
        let ix = lounge_views::ViewIndex::from_ddoc(ddoc_id, ddoc)
            .map_err(|e| Error::BadRequest(e.to_string()))?
            .ok_or_else(|| Error::NotFound(format!("{ddoc_id} has no views")))?;
        let (_, v) = ix
            .view(view)
            .ok_or_else(|| Error::NotFound(format!("missing_named_view: {view}")))?;
        if matches!(v.map, lounge_views::Map::Fields(..)) {
            return Err(Error::BadRequest("a Mango json index's view cannot be searched".into()));
        }
        let mut sig_src = Object::new();
        sig_src.insert("flavor".into(), JValue::Str("view-search".into()));
        sig_src.insert("views".into(), JValue::Str(hex(&ix.sig).into()));
        sig_src.insert("view".into(), JValue::Str(view.into()));
        let sig: [u8; 16] = Md5::digest(JValue::Object(sig_src).to_json_string()).into();
        Ok(SearchDef {
            flavor: Flavor::Search,
            ddoc_id: ddoc_id.to_string(),
            name: format!("_view/{view}"),
            src: match &v.map {
                lounge_views::Map::Js(s) => s.clone(),
                _ => String::new(),
            },
            analyzers: Analyzers::from_search(None)?,
            sig,
            mango: None,
            view: Some(Arc::new(ViewSource {
                view: view.to_string(),
                n: ix.view(view).map_or(0, |(n, _)| n),
                index: ix.clone(),
            })),
            ddoc_json: JValue::Object(ddoc.clone()).to_json_string(),
        })
    }
}

fn view_error(e: lounge_views::Error) -> Error {
    Error::Internal(format!("the view: {e}"))
}

/// The name of the entry that ends one search document's entries and begins the next (a
/// view's rows).
const ROW_BREAK: &str = "\u{0}row";

/// The entries of a view's row.
fn row_entries(id: &str, key: &JValue, value: &JValue, out: &mut Vec<Entry>) {
    fn flat(name: &str, v: &JValue, depth: usize, out: &mut Vec<Entry>) {
        match v {
            JValue::Str(s) => {
                out.push(Entry::new(name, Some(Kind::Text), Val::Str(s.to_string())));
                out.push(Entry::new("default", Some(Kind::Text), Val::Str(s.to_string())));
            }
            JValue::Int(i) => out.push(Entry::new(name, Some(Kind::Num), Val::Num(*i as f64))),
            JValue::UInt(u) => out.push(Entry::new(name, Some(Kind::Num), Val::Num(*u as f64))),
            JValue::Float(f) => out.push(Entry::new(name, Some(Kind::Num), Val::Num(*f))),
            JValue::BigNum(s) => {
                if let Ok(f) = s.parse::<f64>() {
                    out.push(Entry::new(name, Some(Kind::Num), Val::Num(f)));
                }
            }
            JValue::Bool(b) => out.push(Entry::new(name, Some(Kind::Str), Val::Str(b.to_string()))),
            JValue::Array(items) if depth < 4 => {
                for (i, x) in items.iter().enumerate() {
                    flat(&format!("{name}.{i}"), x, depth + 1, out);
                    // the items' values under the array's name too
                    match x {
                        JValue::Str(s) => out.push(Entry::new(name, Some(Kind::Text), Val::Str(s.to_string()))),
                        x => {
                            if let Some(f) = number(x) {
                                out.push(Entry::new(name, Some(Kind::Num), Val::Num(f)));
                            }
                        }
                    }
                }
            }
            JValue::Object(o) if depth < 4 => {
                for (k, x) in o {
                    flat(&format!("{name}.{k}"), x, depth + 1, out);
                }
            }
            _ => {}
        }
    }
    fn number(v: &JValue) -> Option<f64> {
        match v {
            JValue::Int(i) => Some(*i as f64),
            JValue::UInt(u) => Some(*u as f64),
            JValue::Float(f) => Some(*f),
            _ => None,
        }
    }
    out.push(Entry::new("id", Some(Kind::Str), Val::Str(id.to_string())));
    flat("key", key, 0, out);
    flat("value", value, 0, out);
    out.push(Entry::stored("key", serde_json::Value::from(key)));
    out.push(Entry::stored("value", serde_json::Value::from(value)));
    out.push(Entry::new(ROW_BREAK, None, Val::Str(String::new())));
}

/// What an index has indexed.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Meta {
    pub seq: u64,
    pub purge_seq: u64,
    pub fields: BTreeMap<String, Kind>,
}

impl Meta {
    fn encode(&self) -> String {
        let mut f = serde_json::Map::new();
        for (k, v) in &self.fields {
            f.insert(k.clone(), serde_json::Value::String(v.as_str().into()));
        }
        serde_json::json!({"v": 1, "seq": self.seq, "purge_seq": self.purge_seq, "fields": f}).to_string()
    }
    fn decode(s: &str) -> Meta {
        let v: serde_json::Value = serde_json::from_str(s).unwrap_or_default();
        let mut m = Meta {
            seq: v["seq"].as_u64().unwrap_or(0),
            purge_seq: v["purge_seq"].as_u64().unwrap_or(0),
            fields: BTreeMap::new(),
        };
        if let Some(o) = v["fields"].as_object() {
            for (k, t) in o {
                if let Some(kind) = t.as_str().and_then(Kind::parse) {
                    m.fields.insert(k.clone(), kind);
                }
            }
        }
        m
    }
}

/// The tantivy fields.
pub(crate) struct Fields {
    pub id: Field,
    pub st: Field,
    pub s: Field,
    pub n: Field,
    pub t: Vec<Field>,
}

/// An open index.
pub struct Engine {
    pub(crate) index: Index,
    pub(crate) reader: IndexReader,
    pub(crate) f: Fields,
    /// The distinct analyzers; text of field `x` goes to `t[slot(x)]`.
    pub(crate) analyzers: Vec<Analyzer>,
    pub(crate) def: SearchDef,
    path: Option<PathBuf>,
    /// Held while updating: the last writer's segment merges, finishing on their own thread
    /// (joined before the next writer opens).
    update: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// The meta last committed.
    meta: Mutex<Arc<Meta>>,
    /// Whether it was ever committed (built, if only from no documents).
    built: std::sync::atomic::AtomicBool,
}

fn schema(n_analyzers: usize) -> Schema {
    let mut sb = Schema::builder();
    sb.add_text_field("_id", STRING | STORED | FAST);
    sb.add_bytes_field("st", BytesOptions::default().set_stored());
    let raw = TextFieldIndexing::default()
        .set_tokenizer("raw")
        .set_index_option(IndexRecordOption::Basic);
    sb.add_json_field(
        "s",
        JsonObjectOptions::default()
            .set_indexing_options(raw.clone())
            .set_fast(Some("raw")),
    );
    sb.add_json_field(
        "n",
        JsonObjectOptions::default().set_indexing_options(raw).set_fast(None),
    );
    for i in 0..n_analyzers {
        sb.add_json_field(
            &format!("t{i}"),
            JsonObjectOptions::default().set_indexing_options(
                TextFieldIndexing::default()
                    .set_tokenizer(&format!("a{i}"))
                    .set_index_option(IndexRecordOption::WithFreqsAndPositions),
            ),
        );
    }
    sb.build()
}

fn io(e: impl std::fmt::Display) -> Error {
    Error::Internal(e.to_string())
}

type Registry = Mutex<HashMap<(u64, [u8; 16]), Arc<Engine>>>;

fn registry() -> &'static Registry {
    static R: OnceLock<Registry> = OnceLock::new();
    R.get_or_init(Default::default)
}

/// Where a database's search indexes of a flavor are.
pub fn dir_of(db: &Database, flavor: Flavor) -> Option<PathBuf> {
    db.path().map(|p| {
        lounge_views::files::index_dir(p).join(match flavor {
            Flavor::Search => "search",
            Flavor::Nouveau => "nouveau",
        })
    })
}

impl Engine {
    /// The index of a definition in a database (opened, or made, on first use).
    pub fn open(db: &Database, def: &SearchDef) -> Result<Arc<Engine>, Error> {
        let key = (db.instance(), def.sig);
        let mut reg = registry().lock().unwrap_or_else(|e| e.into_inner());
        if let Some(e) = reg.get(&key) {
            return Ok(e.clone());
        }
        let analyzers = def.analyzers.distinct();
        let schema = schema(analyzers.len());
        let path = dir_of(db, def.flavor).map(|d| d.join(def.signature()));
        let index = match &path {
            Some(p) => {
                std::fs::create_dir_all(p).map_err(io)?;
                let dir = tantivy::directory::MmapDirectory::open(p).map_err(io)?;
                let existing = Index::exists(&dir).map_err(io)?;
                let opened = if existing {
                    Index::open(dir.clone()).ok().filter(|i| i.schema() == schema)
                } else {
                    None
                };
                match opened {
                    Some(i) => i,
                    None => {
                        if existing {
                            // made by another version: start over
                            drop(dir);
                            std::fs::remove_dir_all(p).map_err(io)?;
                            std::fs::create_dir_all(p).map_err(io)?;
                        }
                        let dir = tantivy::directory::MmapDirectory::open(p).map_err(io)?;
                        Index::create(dir, schema.clone(), Default::default()).map_err(io)?
                    }
                }
            }
            None => Index::create_in_ram(schema.clone()),
        };
        for (i, a) in analyzers.iter().enumerate() {
            index.tokenizers().register(&format!("a{i}"), a.text_analyzer());
        }
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .map_err(io)?;
        let get = |n: &str| schema.get_field(n).map_err(io);
        let f = Fields {
            id: get("_id")?,
            st: get("st")?,
            s: get("s")?,
            n: get("n")?,
            t: (0..analyzers.len())
                .map(|i| get(&format!("t{i}")))
                .collect::<Result<_, _>>()?,
        };
        let payload = index.load_metas().ok().and_then(|m| m.payload);
        let built = std::sync::atomic::AtomicBool::new(payload.is_some());
        let mut meta = payload.map(|p| Meta::decode(&p)).unwrap_or_default();
        if def.mango.is_some() {
            // a Mango index's field names carry their types
            meta.fields.clear();
        }
        let e = Arc::new(Engine {
            index,
            reader,
            f,
            analyzers,
            def: def.clone(),
            path,
            update: Mutex::new(None),
            meta: Mutex::new(Arc::new(meta)),
            built,
        });
        reg.insert(key, e.clone());
        Ok(e)
    }

    /// Whether the index was ever built.
    pub fn built(&self) -> bool {
        self.built.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// What was last committed.
    pub fn meta(&self) -> Arc<Meta> {
        self.meta.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// What a field holds. A Mango index's field names say it (`age_3anumber`); other
    /// indexes keep each field's first type.
    pub fn kind_of(&self, meta: &Meta, name: &str) -> Option<Kind> {
        if self.def.mango.is_none() {
            return meta.fields.get(name).copied();
        }
        let strings = match self.def.flavor {
            Flavor::Search => Kind::Text,
            Flavor::Nouveau => Kind::Str,
        };
        Some(match name {
            "$default" => Kind::Text,
            "$fieldnames" => strings,
            n if n.ends_with("_3anumber") || n.ends_with("_3alength") => Kind::Num,
            n if n.ends_with("_3astring") => strings,
            n if n.ends_with("_3atext") => Kind::Text,
            _ => Kind::Str,
        })
    }

    /// The `t` field of a field's text.
    pub(crate) fn text_field(&self, name: &str) -> Field {
        let a = self.def.analyzers.of(name);
        let i = self.analyzers.iter().position(|x| x == a).unwrap_or(0);
        self.f.t[i]
    }

    pub(crate) fn analyzer(&self, name: &str) -> &Analyzer {
        self.def.analyzers.of(name)
    }

    /// Bytes on disk.
    pub fn disk_size(&self) -> u64 {
        fn walk(p: &std::path::Path) -> u64 {
            std::fs::read_dir(p)
                .map(|rd| {
                    rd.flatten()
                        .map(|e| match e.metadata() {
                            Ok(m) if m.is_dir() => walk(&e.path()),
                            Ok(m) => m.len(),
                            Err(_) => 0,
                        })
                        .sum()
                })
                .unwrap_or(0)
        }
        match &self.path {
            Some(p) => walk(p),
            None => self
                .reader
                .searcher()
                .space_usage()
                .map(|u| u.total().get_bytes())
                .unwrap_or(0),
        }
    }

    /// Documents in the index.
    pub fn doc_count(&self) -> u64 {
        self.reader.searcher().num_docs()
    }

    /// Brings the index up to the database's state; returns what it then holds.
    pub fn update(&self, db: &Database) -> Result<Arc<Meta>, Error> {
        let (update_seq, purge_seq) = db.seqs()?;
        {
            let m = self.meta.lock().unwrap_or_else(|e| e.into_inner());
            if m.seq >= update_seq && m.purge_seq >= purge_seq && self.built() {
                return Ok(m.clone());
            }
        }
        let mut held = self.update.lock().unwrap_or_else(|e| e.into_inner());
        let mut meta = (*self.meta()).clone();
        if meta.seq >= update_seq && meta.purge_seq >= purge_seq && self.built() {
            return Ok(self.meta());
        }
        // a large build indexes on several threads (tantivy's), each with its own memory
        let pending = db.pending_changes(meta.seq).unwrap_or(0);
        // (a view's rows are many search documents per change)
        let threads = if pending >= 4 * BATCH as u64 || (self.def.view.is_some() && pending >= 64) {
            4
        } else {
            1
        };
        // one writer at a time: the last one's merges end first
        if let Some(merging) = held.take() {
            let _ = merging.join();
        }
        // (an earlier engine of these files may still be merging: its lock is waited for)
        let mut tries = 0;
        let mut writer: IndexWriter = loop {
            match self.index.writer_with_num_threads(threads, threads * 50_000_000) {
                Err(tantivy::TantivyError::LockFailure(..)) if tries < 1200 => {
                    tries += 1;
                    std::thread::sleep(std::time::Duration::from_millis(100));
                }
                r => break r.map_err(io)?,
            }
        };
        let r = self.update_with(db, &mut writer, &mut meta, purge_seq).and_then(|_| {
            if self.built() {
                Ok(())
            } else {
                self.commit(&mut writer, &meta)
            }
        });
        if let Err(e) = r {
            let _ = writer.rollback();
            return Err(e);
        }
        // what was committed is searched now; merging the new segments (long after a large
        // build) goes on without the request
        *held = Some(std::thread::spawn(move || {
            let _ = writer.wait_merging_threads();
        }));
        Ok(self.meta())
    }

    /// A context with the index function.
    fn indexer(&self) -> Result<Option<(Js, lounge_js::FnId)>, Error> {
        if self.def.mango.is_some() {
            return Ok(None);
        }
        // a view: its rows are read from the view's index
        if self.def.view.is_some() {
            return Ok(None);
        }
        let js = Js::with_defaults()?;
        js.set_ddoc(&self.def.ddoc_json)?;
        let f = js.compile(&self.def.src)?;
        Ok(Some((js, f)))
    }

    fn update_with(
        &self,
        db: &Database,
        writer: &mut IndexWriter,
        meta: &mut Meta,
        purge_seq: u64,
    ) -> Result<(), Error> {
        // a view's rows: the view brought up to date first, and indexed no further than it
        let cap = match &self.def.view {
            Some(v) => v.index.update(db).map_err(view_error)?,
            None => u64::MAX,
        };
        // purged documents leave the index; what remains of them is indexed again
        if purge_seq > meta.purge_seq {
            let infos = db.purged_infos(meta.purge_seq)?;
            let ix = self.indexer()?;
            let mut adapt = Adapt::default();
            for p in &infos {
                writer.delete_term(Term::from_field_text(self.f.id, &p.id));
                if let Some(e) = self.entries_of(db, ix.as_ref(), &p.id, &mut adapt)? {
                    self.add(writer, &p.id, e, meta)?;
                }
            }
            meta.purge_seq = purge_seq;
            self.commit(writer, meta)?;
        }
        let pending = db.pending_changes(meta.seq).unwrap_or(u64::MAX);
        if pending == 0 {
            return Ok(());
        }
        // the index function runs on worker threads (from the views' budget), each with its
        // own context, reading the documents it indexes; fields are added in change order
        let taken = Workers::take(pending);
        let threads = taken.0;
        type Res = (usize, Result<Option<Vec<Entry>>, Error>);
        std::thread::scope(|scope| -> Result<(), Error> {
            let (job_tx, job_rx) = std::sync::mpsc::sync_channel::<(usize, String)>(threads * 4 + 1);
            let job_rx = Arc::new(Mutex::new(job_rx));
            let (res_tx, res_rx) = std::sync::mpsc::channel::<Res>();
            for _ in 0..threads {
                let (rx, tx) = (job_rx.clone(), res_tx.clone());
                scope.spawn(move || {
                    let ix = self.indexer();
                    let mut adapt = Adapt::default();
                    loop {
                        let job = rx.lock().unwrap_or_else(|e| e.into_inner()).recv();
                        let Ok((slot, id)) = job else { return };
                        let r = match &ix {
                            Err(e) => Err(e.clone()),
                            Ok(ix) => self.entries_of(db, ix.as_ref(), &id, &mut adapt),
                        };
                        if tx.send((slot, r)).is_err() {
                            return;
                        }
                    }
                });
            }
            drop(res_tx);
            let stopped = || Error::Internal("the search index workers stopped".into());
            let result = (|| -> Result<(), Error> {
                loop {
                    let mut batch = Vec::new();
                    db.changes(meta.seq, false, ChangesStyle::MainOnly, &mut |c| {
                        if c.seq > cap {
                            return false;
                        }
                        batch.push((c.seq, c.id, c.deleted));
                        batch.len() < BATCH
                    })?;
                    let Some(&(last, _, _)) = batch.last() else { break };
                    let mut work: Vec<(String, Option<Vec<Entry>>)> = Vec::with_capacity(batch.len());
                    let mut waiting = 0usize;
                    for (_, id, deleted) in batch {
                        if !deleted && !id.starts_with("_design/") {
                            job_tx.send((work.len(), id.clone())).map_err(|_| stopped())?;
                            waiting += 1;
                        }
                        work.push((id, None));
                    }
                    for _ in 0..waiting {
                        let (slot, r) = res_rx.recv().map_err(|_| stopped())?;
                        work[slot].1 = r?;
                    }
                    for (id, entries) in work {
                        writer.delete_term(Term::from_field_text(self.f.id, &id));
                        if let Some(e) = entries {
                            self.add(writer, &id, e, meta)?;
                        }
                    }
                    meta.seq = last;
                    self.commit(writer, meta)?;
                }
                Ok(())
            })();
            drop(job_tx);
            result
        })
    }

    fn commit(&self, writer: &mut IndexWriter, meta: &Meta) -> Result<(), Error> {
        let mut p = writer.prepare_commit().map_err(io)?;
        p.set_payload(&meta.encode());
        p.commit().map_err(io)?;
        self.reader.reload().map_err(io)?;
        *self.meta.lock().unwrap_or_else(|e| e.into_inner()) = Arc::new(meta.clone());
        self.built.store(true, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    /// What the index function makes of the current revision of a document: `None` when it
    /// has none, or the function threw. A large document goes to it member by member, each
    /// turned into JSON when read, while the function reads little of them.
    fn entries_of(
        &self,
        db: &Database,
        ix: Option<&(Js, lounge_js::FnId)>,
        id: &str,
        adapt: &mut Adapt,
    ) -> Result<Option<Vec<Entry>>, Error> {
        let o = OpenOptions::default();
        if let Some(v) = &self.def.view {
            return self.view_entries(db, id, v);
        }
        let Some((js, f)) = ix else {
            // a Mango index: its fields straight from the document
            let mango = self.def.mango.as_ref().expect("a Mango index without a function");
            // only some fields, and nothing that needs the rest (array lengths, a partial
            // filter selector): only their top-level members are read
            if let Some(tops) = mango.top_members() {
                match db.doc_members(id, &o, 0) {
                    Err(lounge_db::Error::NotFound(_)) => return Ok(None),
                    Err(e) => return Err(e.into()),
                    Ok(Some(m)) => {
                        let mut doc = Object::new();
                        doc.insert("_id".into(), JValue::Str(id.into()));
                        for (k, r) in &m.members {
                            if tops.contains(k) {
                                let text = lounge_db::DocMembers::field_json(&m.fields[r.clone()]);
                                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
                                    doc.insert(k.as_str().into(), JValue::from(v));
                                }
                            }
                        }
                        return Ok(Some(mango.entries(&JValue::Object(doc), self.def.flavor)));
                    }
                    Ok(None) => {}
                }
            }
            return match db.open_doc(id, &o) {
                Ok(d) => Ok(Some(mango.entries(&JValue::Object(d), self.def.flavor))),
                Err(lounge_db::Error::NotFound(_)) => Ok(None),
                Err(e) => Err(e.into()),
            };
        };
        let kind = match self.def.flavor {
            Flavor::Search => "search",
            Flavor::Nouveau => "nouveau",
        };
        let members = if adapt.lazy() {
            db.doc_members(id, &o, LAZY_MIN)
        } else {
            Ok(None)
        };
        let out = match members {
            Err(lounge_db::Error::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
            Ok(Some(m)) => {
                js.ensure_memory(m.fields.len().saturating_mul(24));
                let text = |v: String| -> lounge_js::Member { Box::new(move || v.clone()) };
                let mut list: Vec<(String, lounge_js::Member)> = Vec::new();
                for (k, v) in m.head {
                    list.push((k, text(v)));
                }
                for (k, r) in m.members {
                    let fields = m.fields.clone();
                    list.push((
                        k,
                        Box::new(move || lounge_db::DocMembers::field_json(&fields[r.clone()])),
                    ));
                }
                for (k, v) in m.tail {
                    list.push((k, text(v)));
                }
                let n = list.len();
                let r = js.index_lazy(&[*f], list, kind)?;
                adapt.saw(js.lazy_reads(), n);
                r
            }
            Ok(None) => {
                let doc = match db.open_doc(id, &o) {
                    Ok(d) => d,
                    Err(lounge_db::Error::NotFound(_)) => return Ok(None),
                    Err(e) => return Err(e.into()),
                };
                let text = JValue::Object(doc).to_json_string();
                js.ensure_memory(text.len().saturating_mul(24));
                js.index_doc(&[*f], &text, kind)?
            }
        };
        // a function that throws leaves the document out
        match out.into_iter().next() {
            Some(Ok(list)) => Ok(Some(self.entries(list))),
            _ => Ok(None),
        }
    }

    /// A view's rows of a document, as entries (rows ended by [`ROW_BREAK`]), read from the
    /// view's index (brought up to date before).
    fn view_entries(&self, db: &Database, id: &str, v: &ViewSource) -> Result<Option<Vec<Entry>>, Error> {
        let rows = v.index.doc_rows(db, v.n, id).map_err(view_error)?;
        let mut out = Vec::new();
        for (k, val) in &rows {
            row_entries(id, k, val, &mut out);
        }
        Ok(Some(out))
    }

    /// Adds a document's fields (several search documents when [`ROW_BREAK`] separates them).
    fn add(&self, writer: &mut IndexWriter, id: &str, entries: Vec<Entry>, meta: &mut Meta) -> Result<(), Error> {
        if entries.iter().any(|e| e.name == ROW_BREAK) {
            let mut one = Vec::new();
            for e in entries {
                if e.name == ROW_BREAK {
                    self.add_one(writer, id, std::mem::take(&mut one), meta)?;
                } else {
                    one.push(e);
                }
            }
            return Ok(());
        }
        self.add_one(writer, id, entries, meta)
    }

    /// Adds one search document, each field keeping its first type.
    fn add_one(&self, writer: &mut IndexWriter, id: &str, entries: Vec<Entry>, meta: &mut Meta) -> Result<(), Error> {
        if entries.is_empty() {
            return Ok(());
        }
        // a view's rows hold what they hold: a field of another type in a later row is kept in
        // that type's column, without failing the index
        let lax = self.def.view.is_some();
        let mut clash: Vec<String> = Vec::new();
        // a Mango index's names carry their types: nothing to keep or check
        let typed_names = self.def.mango.is_some();
        for e in entries.iter().filter(|_| !typed_names) {
            let Some(k) = e.kind else { continue };
            match meta.fields.get(&e.name) {
                None => {
                    meta.fields.insert(e.name.clone(), k);
                }
                Some(&old) if old == k => {}
                Some(&old) => {
                    let strings = |x: Kind| x != Kind::Num;
                    if self.def.flavor == Flavor::Search && strings(old) && strings(k) {
                        // analyzed and whole strings of one field: searched as text
                        meta.fields.insert(e.name.clone(), Kind::Text);
                    } else if !clash.contains(&e.name) {
                        clash.push(e.name.clone());
                    }
                }
            }
        }
        if !clash.is_empty() && !lax {
            return Err(Error::BadRequest(format!(
                "Inconsistent data types used for the following fields: {}.",
                clash.join(", ")
            )));
        }
        writer.add_document(self.document(id, &entries)).map_err(io)?;
        Ok(())
    }

    /// The fields a function indexed, checked.
    fn entries(&self, list: Vec<serde_json::Value>) -> Vec<Entry> {
        let mut out = Vec::new();
        for v in list {
            let e = match self.def.flavor {
                Flavor::Search => Entry::search(v),
                Flavor::Nouveau => Entry::nouveau(v),
            };
            if let Some(e) = e {
                out.push(e);
            }
        }
        out
    }

    fn document(&self, id: &str, entries: &[Entry]) -> TantivyDocument {
        let mut d = TantivyDocument::default();
        d.add_text(self.f.id, id);
        let mut s: BTreeMap<String, Vec<OwnedValue>> = BTreeMap::new();
        let mut n: BTreeMap<String, Vec<OwnedValue>> = BTreeMap::new();
        let mut t: Vec<BTreeMap<String, Vec<OwnedValue>>> = vec![BTreeMap::new(); self.f.t.len()];
        let mut stored: Vec<(String, serde_json::Value)> = Vec::new();
        for e in entries {
            let key = enc(&e.name);
            match (&e.value, e.kind) {
                (Val::Num(x), Some(_)) => n.entry(key).or_default().push(OwnedValue::F64(*x)),
                (Val::Str(x), Some(Kind::Str)) => s.entry(key).or_default().push(OwnedValue::Str(x.clone())),
                (Val::Str(x), Some(Kind::Text)) => {
                    let slot = self.slot(&e.name);
                    t[slot].entry(key.clone()).or_default().push(OwnedValue::Str(x.clone()));
                    // `_search`'s strings also sort, count and drill down whole
                    if self.def.flavor == Flavor::Search && (e.facet || x.len() <= MAX_EXACT) {
                        s.entry(key).or_default().push(OwnedValue::Str(x.clone()));
                    }
                }
                _ => {}
            }
            if e.store {
                stored.push((e.name.clone(), e.value.json()));
            }
        }
        let obj = |m: BTreeMap<String, Vec<OwnedValue>>| -> BTreeMap<String, OwnedValue> {
            m.into_iter()
                .map(|(k, mut v)| {
                    (
                        k,
                        if v.len() == 1 {
                            v.pop().expect("one")
                        } else {
                            OwnedValue::Array(v)
                        },
                    )
                })
                .collect()
        };
        if !s.is_empty() {
            d.add_object(self.f.s, obj(s));
        }
        if !n.is_empty() {
            d.add_object(self.f.n, obj(n));
        }
        for (i, m) in t.into_iter().enumerate() {
            if !m.is_empty() {
                d.add_object(self.f.t[i], obj(m));
            }
        }
        if !stored.is_empty() {
            // a field stored more than once keeps all its values, in order (stored values
            // are strings and numbers, so an array is always such a list)
            let mut o = serde_json::Map::new();
            for (k, v) in stored {
                match o.get_mut(&k) {
                    None => {
                        o.insert(k, v);
                    }
                    Some(serde_json::Value::Array(a)) => a.push(v),
                    Some(old) => {
                        let prev = std::mem::take(old);
                        *old = serde_json::Value::Array(vec![prev, v]);
                    }
                }
            }
            d.add_bytes(self.f.st, serde_json::Value::Object(o).to_string().as_bytes());
        }
        d
    }

    fn slot(&self, name: &str) -> usize {
        let a = self.def.analyzers.of(name);
        self.analyzers.iter().position(|x| x == a).unwrap_or(0)
    }
}

/// A value indexed.
#[derive(Clone, Debug)]
pub(crate) enum Val {
    Str(String),
    Num(f64),
    /// A value only stored (a view row's key or value).
    Json(serde_json::Value),
}

impl Val {
    fn json(&self) -> serde_json::Value {
        match self {
            Val::Json(v) => v.clone(),
            Val::Str(s) => serde_json::Value::String(s.clone()),
            Val::Num(x) => {
                // a double, written as one (`0.0`)
                let t = if x.fract() == 0.0 && x.abs() < 1e16 {
                    format!("{x:.1}")
                } else {
                    format!("{x}")
                };
                serde_json::from_str(&t).unwrap_or(serde_json::Value::Null)
            }
        }
    }
}

/// A field a function indexed.
#[derive(Clone, Debug)]
pub(crate) struct Entry {
    name: String,
    /// `None`: only stored.
    kind: Option<Kind>,
    value: Val,
    store: bool,
    facet: bool,
}

fn truthy(v: Option<&serde_json::Value>) -> bool {
    match v {
        Some(serde_json::Value::Bool(b)) => *b,
        Some(serde_json::Value::String(s)) => matches!(s.as_str(), "yes" | "true"),
        _ => false,
    }
}

impl Entry {
    pub(crate) fn new(name: &str, kind: Option<Kind>, value: Val) -> Entry {
        Entry {
            name: name.to_string(),
            kind,
            value,
            store: false,
            facet: false,
        }
    }

    /// A value only stored, returned with the hits.
    pub(crate) fn stored(name: &str, value: serde_json::Value) -> Entry {
        Entry {
            name: name.to_string(),
            kind: None,
            value: Val::Json(value),
            store: true,
            facet: false,
        }
    }

    #[cfg(test)]
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// `_search`'s `[name, value, options]`.
    fn search(v: serde_json::Value) -> Option<Entry> {
        let serde_json::Value::Array(mut a) = v else {
            return None;
        };
        let opts = a.pop()?;
        let value = a.pop()?;
        let name = a.pop()?.as_str()?.to_string();
        let index = match opts.get("index") {
            None | Some(serde_json::Value::Null) => "analyzed".to_string(),
            Some(serde_json::Value::Bool(true)) => "analyzed".into(),
            Some(serde_json::Value::Bool(false)) => "no".into(),
            Some(serde_json::Value::String(s)) => s.to_lowercase(),
            Some(_) => "analyzed".into(),
        };
        let (value, kind) = match value {
            serde_json::Value::String(s) => {
                let k = match index.as_str() {
                    "no" | "false" => None,
                    "not_analyzed" | "not_analyzed_no_norms" => Some(Kind::Str),
                    _ => Some(Kind::Text),
                };
                (Val::Str(s), k)
            }
            serde_json::Value::Number(n) => (
                Val::Num(n.as_f64()?),
                (!matches!(index.as_str(), "no" | "false")).then_some(Kind::Num),
            ),
            // Clouseau indexes booleans as their names, whole
            serde_json::Value::Bool(b) => (
                Val::Str(b.to_string()),
                (!matches!(index.as_str(), "no" | "false")).then_some(Kind::Str),
            ),
            _ => return None,
        };
        Some(Entry {
            name,
            kind,
            value,
            store: truthy(opts.get("store")),
            facet: truthy(opts.get("facet")),
        })
    }

    /// `_nouveau`'s `{"@type", name, value, store, facet}`.
    fn nouveau(v: serde_json::Value) -> Option<Entry> {
        let name = v.get("name")?.as_str()?.to_string();
        let value = match v.get("value")? {
            serde_json::Value::String(s) => Val::Str(s.clone()),
            serde_json::Value::Number(n) => Val::Num(n.as_f64()?),
            _ => return None,
        };
        let kind = match v.get("@type")?.as_str()? {
            "string" => Some(Kind::Str),
            "text" => Some(Kind::Text),
            "double" => Some(Kind::Num),
            _ => None,
        };
        let store = kind.is_none() || truthy(v.get("store"));
        Some(Entry {
            name,
            kind,
            value,
            store,
            facet: truthy(v.get("facet")),
        })
    }
}

/// Forgets a database's open indexes (deleted or closed); with `delete` their files go too
/// (they are in the database's index directory, which deleting the database removes).
pub fn forget(instance: u64) {
    registry()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .retain(|(i, _), _| *i != instance);
}

/// The signatures of a database's indexes of a flavor on disk or open.
pub fn signatures(db: &Database, flavor: Flavor) -> Vec<String> {
    let mut out: Vec<String> = registry()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .filter(|((i, _), e)| *i == db.instance() && e.def.flavor == flavor)
        .map(|(_, e)| e.def.signature())
        .collect();
    if let Some(d) = dir_of(db, flavor) {
        if let Ok(rd) = std::fs::read_dir(d) {
            for e in rd.flatten() {
                let n = e.file_name().to_string_lossy().into_owned();
                if n.len() == 32 && !out.contains(&n) {
                    out.push(n);
                }
            }
        }
    }
    out
}

/// Removes the indexes of a flavor whose signatures are not in `live` (`_search_cleanup`,
/// `_nouveau_cleanup`, `_view_cleanup`); returns how many went.
pub fn cleanup(db: &Database, flavor: Flavor, live: &[String]) -> usize {
    let mut n = 0;
    let gone: Vec<String> = signatures(db, flavor)
        .into_iter()
        .filter(|s| !live.contains(s))
        .collect();
    for s in gone {
        registry()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(i, _), e| !(*i == db.instance() && e.def.flavor == flavor && e.def.signature() == s));
        if let Some(d) = dir_of(db, flavor) {
            if std::fs::remove_dir_all(d.join(&s)).is_ok() {
                n += 1;
            }
        }
    }
    n
}
