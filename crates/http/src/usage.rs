//! Usage counts (LoungeDB): how often each database, document and attachment is read and
//! written, and how often views and `_find` are queried; in totals and by UTC day.
//!
//! Counts gather in memory (one small map per shard of a hash, so requests rarely wait on
//! each other) and are added to a server-wide file, `.loungedb/usage.redb` in the data
//! directory, every few seconds and before they are read. Database files are never written
//! for them, and they are neither replicated nor compacted away; deleting a database
//! deletes its counts. Each node of a cluster counts the requests it answers.
//!
//! A count's key: database, 0, scope (`D` the database, `O` a document, `A` an
//! attachment), then for a document its id and 0, for an attachment also its name and 0,
//! then the metric's name. Totals are kept by key, days by key, 0, day number (big-endian
//! u32, days since 1970).

use std::collections::HashMap;
use std::hash::BuildHasher;
use std::ops::Bound;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use lounge_storage::{Reader, Store, Table};

const TOTALS: Table = Table::new("totals");
const DAILY: Table = Table::new("daily");
const SHARDS: usize = 16;
const FLUSH_EVERY: Duration = Duration::from_secs(5);

/// What a count is of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scope<'a> {
    Db,
    Doc(&'a str),
    Att(&'a str, &'a str),
}

/// The key of a count.
pub fn key(db: &str, scope: Scope<'_>, metric: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(db.len() + metric.len() + 48);
    k.extend_from_slice(db.as_bytes());
    k.push(0);
    match scope {
        Scope::Db => k.push(b'D'),
        Scope::Doc(id) => {
            k.push(b'O');
            k.extend_from_slice(id.as_bytes());
            k.push(0);
        }
        Scope::Att(id, name) => {
            k.push(b'A');
            k.extend_from_slice(id.as_bytes());
            k.push(0);
            k.extend_from_slice(name.as_bytes());
            k.push(0);
        }
    }
    k.extend_from_slice(metric.as_bytes());
    k
}

/// Today, in days since 1970 (UTC).
pub fn today() -> u32 {
    (lounge_db::time::now_ms() / 86_400_000) as u32
}

pub struct Usage {
    /// The file (in memory when the server is); opened on first use.
    store: OnceLock<Option<Store>>,
    dir: Option<std::path::PathBuf>,
    /// Counts not yet in the file: (day, key) -> how many.
    pending: [Mutex<HashMap<(u32, Vec<u8>), u64>>; SHARDS],
    hasher: std::collections::hash_map::RandomState,
    /// One flush at a time.
    flushing: Mutex<()>,
    /// Off: `[loungedb] usage_stats = false`.
    pub(crate) enabled: std::sync::atomic::AtomicBool,
    /// Days of daily counts kept (`[loungedb] usage_days`, default 400; 0: all).
    pub(crate) keep_days: std::sync::atomic::AtomicU32,
    /// The day old daily counts were last removed.
    pruned: std::sync::atomic::AtomicU32,
}

impl Usage {
    pub fn new(data_dir: Option<&std::path::Path>) -> Arc<Usage> {
        let u = Arc::new(Usage {
            store: OnceLock::new(),
            dir: data_dir.map(|d| d.join(".loungedb")),
            pending: Default::default(),
            hasher: Default::default(),
            flushing: Mutex::new(()),
            enabled: std::sync::atomic::AtomicBool::new(true),
            keep_days: std::sync::atomic::AtomicU32::new(400),
            pruned: std::sync::atomic::AtomicU32::new(0),
        });
        let weak: Weak<Usage> = Arc::downgrade(&u);
        let _ = std::thread::Builder::new()
            .name("usage-flush".into())
            .spawn(move || loop {
                std::thread::sleep(FLUSH_EVERY);
                match weak.upgrade() {
                    Some(u) => {
                        let _ = u.flush();
                        u.prune(false);
                    }
                    None => return,
                }
            });
        u
    }

    fn store(&self) -> Option<&Store> {
        self.store
            .get_or_init(|| match &self.dir {
                None => Store::in_memory().ok(),
                Some(d) => {
                    std::fs::create_dir_all(d).ok()?;
                    Store::open(d.join("usage.redb")).ok()
                }
            })
            .as_ref()
    }

    pub fn enabled(&self) -> bool {
        self.enabled.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Adds `n` to a count.
    pub fn add(&self, db: &str, scope: Scope<'_>, metric: &str, n: u64) {
        if n == 0 || !self.enabled() {
            return;
        }
        let k = key(db, scope, metric);
        let shard = (self.hasher.hash_one(&k) as usize) % SHARDS;
        let mut m = self.pending[shard].lock().unwrap_or_else(|e| e.into_inner());
        *m.entry((today(), k)).or_insert(0) += n;
    }

    /// Writes the counts gathered so far into the file.
    pub fn flush(&self) -> Result<(), lounge_storage::Error> {
        let _one = self.flushing.lock().unwrap_or_else(|e| e.into_inner());
        let mut all: Vec<((u32, Vec<u8>), u64)> = Vec::new();
        for shard in &self.pending {
            let taken = std::mem::take(&mut *shard.lock().unwrap_or_else(|e| e.into_inner()));
            all.extend(taken);
        }
        if all.is_empty() {
            return Ok(());
        }
        let Some(store) = self.store() else {
            return Ok(());
        };
        let mut w = store.write()?;
        // counts are not worth a disk sync each: a crash loses a few seconds of them
        w.set_durable(false)?;
        let read = |w: &lounge_storage::WriteTxn, t: Table, k: &[u8]| -> Result<u64, lounge_storage::Error> {
            Ok(w.get(t, k)?
                .and_then(|v| <[u8; 8]>::try_from(v.as_slice()).ok())
                .map_or(0, u64::from_be_bytes))
        };
        for ((day, k), n) in all {
            let total = read(&w, TOTALS, &k)? + n;
            w.put(TOTALS, &k, &total.to_be_bytes())?;
            let mut dk = k;
            dk.push(0);
            dk.extend_from_slice(&day.to_be_bytes());
            let daily = read(&w, DAILY, &dk)? + n;
            w.put(DAILY, &dk, &daily.to_be_bytes())?;
        }
        w.commit()
    }

    /// The totals under a key prefix (after flushing): (the key after the prefix, count).
    pub fn totals(&self, prefix: &[u8]) -> Vec<(Vec<u8>, u64)> {
        let _ = self.flush();
        let mut out = Vec::new();
        let Some(store) = self.store() else { return out };
        let Ok(r) = store.read() else { return out };
        let _ = r.scan(TOTALS, Bound::Included(prefix), Bound::Unbounded, false, &mut |k, v| {
            if !k.starts_with(prefix) {
                return false;
            }
            let n = <[u8; 8]>::try_from(v).map_or(0, u64::from_be_bytes);
            out.push((k[prefix.len()..].to_vec(), n));
            true
        });
        out
    }

    /// The daily counts of the keys under a prefix, days `from..=to`: (key after the
    /// prefix, day, count).
    pub fn days(&self, prefix: &[u8], from: u32, to: u32) -> Vec<(Vec<u8>, u32, u64)> {
        let _ = self.flush();
        let mut out = Vec::new();
        let Some(store) = self.store() else { return out };
        let Ok(r) = store.read() else { return out };
        let _ = r.scan(DAILY, Bound::Included(prefix), Bound::Unbounded, false, &mut |k, v| {
            if !k.starts_with(prefix) {
                return false;
            }
            if k.len() < prefix.len() + 5 {
                return true;
            }
            let (rest, day) = k.split_at(k.len() - 4);
            let day = u32::from_be_bytes(day.try_into().expect("4 bytes"));
            if (from..=to).contains(&day) {
                let n = <[u8; 8]>::try_from(v).map_or(0, u64::from_be_bytes);
                // without the 0 before the day
                out.push((rest[prefix.len()..rest.len() - 1].to_vec(), day, n));
            }
            true
        });
        out
    }

    /// Removes the daily counts older than `keep_days`, once a day (or now, `force`).
    pub fn prune(&self, force: bool) {
        use std::sync::atomic::Ordering;
        let keep = self.keep_days.load(Ordering::Relaxed);
        let today = today();
        if keep == 0 || (!force && self.pruned.load(Ordering::Relaxed) == today) {
            return;
        }
        self.pruned.store(today, Ordering::Relaxed);
        let oldest = today.saturating_sub(keep - 1);
        let Some(store) = self.store() else { return };
        let Ok(mut w) = store.write() else { return };
        let mut old = Vec::new();
        let _ = w.scan_keys(DAILY, Bound::Unbounded, Bound::Unbounded, false, &mut |k| {
            if let Some(day) = k
                .len()
                .checked_sub(4)
                .map(|at| u32::from_be_bytes(k[at..].try_into().expect("4")))
            {
                if day < oldest {
                    old.push(k.to_vec());
                }
            }
            true
        });
        for k in old {
            let _ = w.delete(DAILY, &k);
        }
        let _ = w.commit();
    }

    /// Forgets a database's counts (it was deleted).
    pub fn forget(&self, db: &str) {
        let mut prefix = db.as_bytes().to_vec();
        prefix.push(0);
        for shard in &self.pending {
            shard
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|(_, k), _| !k.starts_with(&prefix));
        }
        let Some(store) = self.store() else { return };
        let Ok(mut w) = store.write() else { return };
        for t in [TOTALS, DAILY] {
            let mut keys = Vec::new();
            let _ = w.scan_keys(t, Bound::Included(&prefix), Bound::Unbounded, false, &mut |k| {
                if !k.starts_with(&prefix) {
                    return false;
                }
                keys.push(k.to_vec());
                true
            });
            for k in keys {
                let _ = w.delete(t, &k);
            }
        }
        let _ = w.commit();
    }
}

/// What a request reads or asks, for its counts once it is answered (writes of documents
/// are counted where they are written, [`count_writes`]).
pub struct Seen {
    db: String,
    what: What,
    replicated: bool,
    /// Bytes the request brought (an attachment written).
    body_len: u64,
}

enum What {
    DocRead(String),
    /// An original file of a digest (`_raw`), by its path.
    RawRead(String, String),
    AttRead(String, String),
    AttWrite(String, String),
    Region(String),
    Jpath(String),
    Query(&'static str),
}

/// Whether a request is a replicator's: CouchDB's (its user agent), this server's own
/// replicator, or a revision fetch as replicators make it (`open_revs`, `_bulk_get` with
/// `revs=true`, PouchDB's included).
pub fn is_replication(req: &crate::util::Req) -> bool {
    req.header("user-agent").is_some_and(|ua| ua.contains("Replicator"))
        || req.header(INTERNAL).is_some()
        || req.param("open_revs").is_some()
        || (req.path.get(1).is_some_and(|p| p == "_bulk_get") && req.param("revs") == Some("true"))
}

/// The header this server's replicator's own requests carry.
pub const INTERNAL: &str = "x-loungedb-replicator";

/// What `req` will count, if anything.
pub fn seen(req: &crate::util::Req) -> Option<Seen> {
    use axum::http::Method;
    let p: Vec<&str> = req.path.iter().map(String::as_str).collect();
    let db = *p.first()?;
    if db.starts_with('_') {
        return None;
    }
    let get = req.method == Method::GET;
    let doc_id = |rest: &[&str]| -> Option<(String, usize)> {
        match rest {
            ["_design", d, ..] => Some((format!("_design/{d}"), 2)),
            [id, ..] if !id.starts_with('_') => Some((id.to_string(), 1)),
            _ => None,
        }
    };
    let what = match &p[1..] {
        // a document by its path
        ["_tree", steps @ .., last] if get && !last.is_empty() && req.param("stats").is_none() => {
            let delim = req.param("delimiter").unwrap_or("/");
            let mut id = steps.join(delim);
            if !id.is_empty() {
                id.push_str(delim);
            }
            id.push_str(last);
            What::DocRead(id)
        }
        ["_tree", ..] => return None,
        [id, "_raw", steps @ .., last] if get && !id.starts_with('_') && !last.is_empty() => {
            let mut path = steps.join("/");
            if !path.is_empty() {
                path.push('/');
            }
            path.push_str(last);
            What::RawRead(id.to_string(), path)
        }
        ["_all_docs" | "_design_docs", ..] => What::Query("all_docs_queries"),
        ["_find"] => What::Query("find_queries"),
        ["_changes"] => What::Query("changes_requests"),
        ["_design", _, "_view", _] | ["_design", _, "_view", _, "queries"] => What::Query("view_queries"),
        ["_design", _, "_view", _, "_find"] => What::Query("view_find_queries"),
        ["_design", _, "_view" | "_info" | "_show" | "_list" | "_update" | "_rewrite", ..] => return None,
        rest => {
            let (id, n) = doc_id(rest)?;
            match &rest[n..] {
                [] if get => What::DocRead(id),
                ["_region", ..] if get => What::Region(id),
                ["_jpath", ..] if get => What::Jpath(id),
                [first, ..] if first.starts_with('_') => return None,
                [] => return None,
                att => {
                    let name = att.join("/");
                    match req.method {
                        Method::GET => What::AttRead(id, name),
                        Method::PUT => What::AttWrite(id, name),
                        _ => return None,
                    }
                }
            }
        }
    };
    Some(Seen {
        db: db.to_string(),
        what,
        replicated: is_replication(req),
        body_len: req.body.len() as u64,
    })
}

impl Seen {
    /// Counts the request, answered with `status` and `len` bytes (when known).
    pub fn record(self, u: &Usage, status: u16, len: Option<u64>) {
        let redirected = status == 302 && matches!(self.what, What::RawRead(..));
        if !(200..300).contains(&status) && status != 304 && !redirected {
            return;
        }
        let db = self.db.as_str();
        let rep = |m: &'static str, r: &'static str| if self.replicated { r } else { m };
        match &self.what {
            What::DocRead(id) => {
                u.add(db, Scope::Db, rep("doc_reads", "replicated_doc_reads"), 1);
                u.add(db, Scope::Doc(id), rep("reads", "replicated_reads"), 1);
            }
            What::AttRead(id, name) => {
                let bytes = if status == 304 { 0 } else { len.unwrap_or(0) };
                u.add(db, Scope::Db, rep("att_reads", "replicated_att_reads"), 1);
                u.add(db, Scope::Db, rep("att_read_bytes", "replicated_att_read_bytes"), bytes);
                u.add(db, Scope::Att(id, name), rep("reads", "replicated_reads"), 1);
                u.add(
                    db,
                    Scope::Att(id, name),
                    rep("read_bytes", "replicated_read_bytes"),
                    bytes,
                );
            }
            What::RawRead(id, path) if redirected => {
                // fetched from elsewhere: counted, its bytes unknown here
                u.add(db, Scope::Db, rep("raw_redirects", "replicated_raw_redirects"), 1);
                u.add(db, Scope::Att(id, path), "raw_redirects", 1);
            }
            What::RawRead(id, path) => {
                let bytes = if status == 304 { 0 } else { len.unwrap_or(0) };
                u.add(db, Scope::Db, "raw_reads", 1);
                u.add(db, Scope::Db, "raw_read_bytes", bytes);
                u.add(db, Scope::Att(id, path), "raw_reads", 1);
                u.add(db, Scope::Att(id, path), "raw_read_bytes", bytes);
            }
            What::AttWrite(id, name) => {
                u.add(db, Scope::Db, "att_writes", 1);
                u.add(db, Scope::Db, "att_write_bytes", self.body_len);
                u.add(db, Scope::Att(id, name), "writes", 1);
                u.add(db, Scope::Att(id, name), "write_bytes", self.body_len);
            }
            What::Region(id) => {
                u.add(db, Scope::Db, "region_reads", 1);
                u.add(db, Scope::Doc(id), "region_reads", 1);
            }
            What::Jpath(id) => {
                u.add(db, Scope::Db, "jpath_reads", 1);
                u.add(db, Scope::Doc(id), "jpath_reads", 1);
            }
            What::Query(m) => {
                let m = if self.replicated && *m == "changes_requests" {
                    "replicated_changes_requests"
                } else {
                    m
                };
                u.add(db, Scope::Db, m, 1);
            }
        }
    }
}

/// Counts the documents a write stored: written, deleted, or replicated in.
pub fn count_writes(u: &Usage, db: &str, docs: &[(String, bool)], replicated: bool) {
    for (id, deleted) in docs {
        let m = match (replicated, *deleted) {
            (true, _) => "replicated_writes",
            (false, true) => "deletes",
            (false, false) => "writes",
        };
        u.add(db, Scope::Doc(id), m, 1);
        let dm = match m {
            "replicated_writes" => "replicated_doc_writes",
            "deletes" => "doc_deletes",
            _ => "doc_writes",
        };
        u.add(db, Scope::Db, dm, 1);
    }
}

// ---- the endpoints ------------------------------------------------------------------------

use lounge_jvalue::{JValue, Object};

use crate::couch::{Couch, DbHandle};
use crate::util::{json, obj, s, ApiError, ApiResult, Req};

/// Who may see a database's counts (`_security.stats`): `public`, `readers` (the default)
/// or `admins`.
pub fn visibility(sec: &JValue) -> &'static str {
    match sec.get("stats").and_then(JValue::as_str) {
        Some("public") => "public",
        Some("admins") => "admins",
        _ => "readers",
    }
}

pub(crate) fn check_visible(couch: &Couch, h: &DbHandle, req: &Req) -> Result<(), ApiError> {
    match visibility(&crate::access::sec_json(h)?) {
        "public" => Ok(()),
        "admins" => crate::access::check_db_admin(h, req),
        _ => crate::access::check_member(couch, h, req),
    }
}

/// A day number as `2026-12-10`.
fn day_text(day: u32) -> String {
    lounge_db::time::iso(u64::from(day) * 86_400_000)[..10].to_string()
}

/// `from`/`to` (dates or times) or `days` (the last N, today included): the days asked
/// for, if any.
fn day_range(req: &Req) -> Result<Option<(u32, u32)>, ApiError> {
    let day_of = |k: &str| -> Result<Option<u32>, ApiError> {
        match req.param(k) {
            None => Ok(None),
            Some(t) => lounge_db::time::parse_since(t)
                .map(|ms| Some((ms / 86_400_000) as u32))
                .ok_or_else(|| {
                    ApiError::bad_request(format!("{k} must be a date such as 2026-12-01, or a span such as 30d"))
                }),
        }
    };
    let today = today();
    if let Some(n) = req.param("days") {
        let n: u32 = n
            .parse()
            .ok()
            .filter(|n| (1..=3660).contains(n))
            .ok_or_else(|| ApiError::bad_request("days must be 1 to 3660"))?;
        return Ok(Some((today + 1 - n, today)));
    }
    match (day_of("from")?, day_of("to")?) {
        (None, None) => Ok(None),
        (from, to) => Ok(Some((from.unwrap_or(0), to.unwrap_or(today)))),
    }
}

fn metrics_object(list: impl IntoIterator<Item = (String, u64)>) -> Object {
    let mut o = Object::new();
    for (m, n) in list {
        o.insert(m.as_str().into(), JValue::UInt(n));
    }
    o.sort_keys();
    o
}

/// Daily counts as `[{"day": "2026-12-10", metric: n, ...}, ...]`, every day of the range
/// (days without counts too).
fn daily_series(rows: Vec<(String, u32, u64)>, from: u32, to: u32) -> JValue {
    let mut by_day: std::collections::BTreeMap<u32, Vec<(String, u64)>> = std::collections::BTreeMap::new();
    for (m, day, n) in rows {
        by_day.entry(day).or_default().push((m, n));
    }
    // a long range with few counts: only the days that have some
    let dense = to.saturating_sub(from) <= 366;
    let days: Vec<u32> = if dense {
        (from..=to).collect()
    } else {
        by_day.keys().copied().collect()
    };
    JValue::Array(
        days.into_iter()
            .map(|d| {
                let mut o = metrics_object(by_day.remove(&d).unwrap_or_default());
                o.insert_before(0, "day".into(), s(day_text(d)));
                JValue::Object(o)
            })
            .collect(),
    )
}

fn split0(b: &[u8]) -> Vec<String> {
    b.split(|c| *c == 0)
        .map(|p| String::from_utf8_lossy(p).into_owned())
        .collect()
}

/// `GET /{db}/_stats`: the database's totals; `?days=30` (or `from`, `to`) a daily series;
/// `?top=N` the documents and attachments most read (`metric=` another count to rank by).
pub fn db_stats(couch: &Couch, h: &DbHandle, req: &Req) -> ApiResult {
    if !matches!(req.method, axum::http::Method::GET | axum::http::Method::HEAD) {
        return Err(ApiError::method_not_allowed("GET,HEAD"));
    }
    check_visible(couch, h, req)?;
    let u = &couch.usage;
    let db = h.db.name();
    let prefix = |scope: u8| {
        let mut p = db.as_bytes().to_vec();
        p.push(0);
        p.push(scope);
        p
    };
    let totals = u
        .totals(&prefix(b'D'))
        .into_iter()
        .map(|(k, n)| (String::from_utf8_lossy(&k).into_owned(), n));
    let mut out = vec![
        ("db", s(db)),
        ("visibility", s(visibility(&crate::access::sec_json(h)?))),
        ("totals", JValue::Object(metrics_object(totals))),
    ];
    if let Some((from, to)) = day_range(req)? {
        let rows = u
            .days(&prefix(b'D'), from, to)
            .into_iter()
            .map(|(k, d, n)| (String::from_utf8_lossy(&k).into_owned(), d, n))
            .collect();
        out.push(("daily", daily_series(rows, from, to)));
    }
    if let Some(top) = req.param("top") {
        let n: usize = top
            .parse()
            .ok()
            .filter(|n| (1..=1000).contains(n))
            .ok_or_else(|| ApiError::bad_request("top must be 1 to 1000"))?;
        let metric = req.param("metric").unwrap_or("reads");
        // documents: id -> counts
        let mut docs: std::collections::HashMap<String, Vec<(String, u64)>> = Default::default();
        for (k, c) in u.totals(&prefix(b'O')) {
            if let [id, m] = split0(&k).as_slice() {
                docs.entry(id.clone()).or_default().push((m.clone(), c));
            }
        }
        let mut atts: std::collections::HashMap<(String, String), Vec<(String, u64)>> = Default::default();
        for (k, c) in u.totals(&prefix(b'A')) {
            if let [id, name, m] = split0(&k).as_slice() {
                atts.entry((id.clone(), name.clone())).or_default().push((m.clone(), c));
            }
        }
        let rank = |v: &Vec<(String, u64)>| v.iter().find(|(m, _)| m == metric).map_or(0, |(_, c)| *c);
        // documents with readers the user is not among: left out
        let readers = crate::access::doc_filter(h, req)?;
        let readable = |id: &str| readers.as_ref().is_none_or(|f| f.admits_id(h, id));
        let mut d: Vec<_> = docs.into_iter().filter(|(id, v)| rank(v) > 0 && readable(id)).collect();
        d.sort_by(|a, b| rank(&b.1).cmp(&rank(&a.1)).then(a.0.cmp(&b.0)));
        let mut a: Vec<_> = atts
            .into_iter()
            .filter(|((id, _), v)| rank(v) > 0 && readable(id))
            .collect();
        a.sort_by(|x, y| rank(&y.1).cmp(&rank(&x.1)).then(x.0.cmp(&y.0)));
        out.push((
            "top_docs",
            JValue::Array(
                d.into_iter()
                    .take(n)
                    .map(|(id, v)| {
                        let mut o = metrics_object(v);
                        o.insert_before(0, "id".into(), s(id));
                        JValue::Object(o)
                    })
                    .collect(),
            ),
        ));
        out.push((
            "top_attachments",
            JValue::Array(
                a.into_iter()
                    .take(n)
                    .map(|((id, name), v)| {
                        let mut o = metrics_object(v);
                        o.insert_before(0, "name".into(), s(name));
                        o.insert_before(0, "id".into(), s(id));
                        JValue::Object(o)
                    })
                    .collect(),
            ),
        ));
    }
    Ok(json(200, &obj(out)))
}

/// `GET /{db}/{doc}/_stats`: a document's counts and its attachments'; `?days=` as for the
/// database.
pub fn doc_stats(couch: &Couch, h: &DbHandle, id: &str, req: &Req) -> ApiResult {
    if !matches!(req.method, axum::http::Method::GET | axum::http::Method::HEAD) {
        return Err(ApiError::method_not_allowed("GET,HEAD"));
    }
    check_visible(couch, h, req)?;
    let u = &couch.usage;
    let db = h.db.name();
    let prefix = |scope: u8| {
        let mut p = db.as_bytes().to_vec();
        p.push(0);
        p.push(scope);
        p.extend_from_slice(id.as_bytes());
        p.push(0);
        p
    };
    let totals = u
        .totals(&prefix(b'O'))
        .into_iter()
        .map(|(k, n)| (String::from_utf8_lossy(&k).into_owned(), n));
    let mut atts: std::collections::BTreeMap<String, Vec<(String, u64)>> = Default::default();
    for (k, c) in u.totals(&prefix(b'A')) {
        if let [name, m] = split0(&k).as_slice() {
            atts.entry(name.clone()).or_default().push((m.clone(), c));
        }
    }
    let mut out = vec![
        ("db", s(db)),
        ("id", s(id)),
        ("totals", JValue::Object(metrics_object(totals))),
        (
            "attachments",
            JValue::Object(
                atts.into_iter()
                    .map(|(n, v)| (n.into_boxed_str(), JValue::Object(metrics_object(v))))
                    .collect(),
            ),
        ),
    ];
    if let Some((from, to)) = day_range(req)? {
        let rows = u
            .days(&prefix(b'O'), from, to)
            .into_iter()
            .map(|(k, d, n)| (String::from_utf8_lossy(&k).into_owned(), d, n))
            .collect();
        out.push(("daily", daily_series(rows, from, to)));
    }
    Ok(json(200, &obj(out)))
}

/// Each database's totals, for `_prometheus`: (db, metric, count).
pub fn all_db_totals(couch: &Couch) -> Vec<(String, String, u64)> {
    let mut out = Vec::new();
    for db in couch.all_dbs() {
        let mut p = db.as_bytes().to_vec();
        p.push(0);
        p.push(b'D');
        for (k, n) in couch.usage.totals(&p) {
            out.push((db.clone(), String::from_utf8_lossy(&k).into_owned(), n));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_add_up_by_total_and_day() {
        let u = Usage::new(None);
        u.add("db", Scope::Db, "doc_reads", 2);
        u.add("db", Scope::Doc("a"), "reads", 1);
        u.add("db", Scope::Att("a", "x.png"), "reads", 1);
        u.add("db", Scope::Att("a", "x.png"), "read_bytes", 100);
        u.add("db2", Scope::Db, "doc_reads", 5);
        u.flush().unwrap();
        u.add("db", Scope::Db, "doc_reads", 3);
        let t = u.totals(b"db\0D");
        assert_eq!(t, vec![(b"doc_reads".to_vec(), 5)]);
        let d = u.days(b"db\0D", 0, u32::MAX);
        assert_eq!(d, vec![(b"doc_reads".to_vec(), today(), 5)]);
        assert_eq!(u.totals(b"db\0A").len(), 2);
        // days past the ones kept go; totals stay
        u.keep_days.store(1, std::sync::atomic::Ordering::Relaxed);
        {
            let store = u.store().unwrap();
            let mut w = store.write().unwrap();
            let mut k = key("db", Scope::Db, "doc_reads");
            k.push(0);
            k.extend_from_slice(&(today() - 3).to_be_bytes());
            w.put(DAILY, &k, &7u64.to_be_bytes()).unwrap();
            w.commit().unwrap();
        }
        assert_eq!(u.days(b"db\0D", 0, u32::MAX).len(), 2);
        u.prune(true);
        assert_eq!(u.days(b"db\0D", 0, u32::MAX), vec![(b"doc_reads".to_vec(), today(), 5)]);
        assert_eq!(u.totals(b"db\0D"), vec![(b"doc_reads".to_vec(), 5)]);
        u.forget("db");
        assert!(u.totals(b"db\0").is_empty());
        assert_eq!(u.totals(b"db2\0D"), vec![(b"doc_reads".to_vec(), 5)]);
    }
}
