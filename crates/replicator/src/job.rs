//! One replication run: `couch_replicator_scheduler_job` and its workers, sequentially.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use md5::{Digest, Md5};
use serde_json::{json, Map, Value};

use crate::{doc_path, query_value, Response, Transport};

/// Why a replication stopped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RepError {
    /// A bad replication document or request (400).
    Bad(String),
    /// The source or target database does not exist (404 `db_not_found`).
    NotFound(String),
    /// Refused by an endpoint (401 or 403).
    Unauthorized(String),
    /// A connection or transfer failure.
    Http(String),
    /// An endpoint answered something unexpected.
    Protocol(String),
    /// Stopped on request.
    Cancelled,
}

impl std::fmt::Display for RepError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RepError::Bad(m)
            | RepError::NotFound(m)
            | RepError::Unauthorized(m)
            | RepError::Http(m)
            | RepError::Protocol(m) => f.write_str(m),
            RepError::Cancelled => f.write_str("cancelled"),
        }
    }
}

impl std::error::Error for RepError {}

impl RepError {
    /// CouchDB's `error` and HTTP status for it.
    pub fn error(&self) -> (&'static str, u16) {
        match self {
            RepError::Bad(_) => ("bad_request", 400),
            RepError::NotFound(_) => ("db_not_found", 404),
            RepError::Unauthorized(_) => ("unauthorized", 401),
            RepError::Http(_) | RepError::Protocol(_) => ("replication_failed", 500),
            RepError::Cancelled => ("cancelled", 500),
        }
    }

    /// Worth retrying: the endpoints may come back.
    pub fn transient(&self) -> bool {
        matches!(self, RepError::Http(_) | RepError::Protocol(_) | RepError::NotFound(_))
    }
}

/// What to replicate, from a `_replicate` body or a `_replicator` document (without the
/// endpoints).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Spec {
    pub continuous: bool,
    pub create_target: bool,
    pub doc_ids: Option<Vec<String>>,
    pub selector: Option<Value>,
    /// `ddoc/name`.
    pub filter: Option<String>,
    pub query_params: Map<String, Value>,
    pub since_seq: Option<Value>,
    pub winning_revs_only: bool,
    /// `worker_batch_size`.
    pub batch_size: usize,
    /// How often a continuous replication's feed waits, in milliseconds.
    pub poll_timeout_ms: u64,
}

/// A `doc_ids` entry as couch_replicator_parse reads it (`couch_httpd:unquote/1`, i.e.
/// mochiweb's): `%XX` decoded, `+` a space.
fn unquote(id: &str) -> String {
    let plus = id.replace('+', " ");
    percent_encoding::percent_decode_str(&plus)
        .decode_utf8_lossy()
        .into_owned()
}

impl Spec {
    pub fn from_json(o: &Map<String, Value>) -> Result<Spec, RepError> {
        let flag = |k: &str| matches!(o.get(k), Some(Value::Bool(true)));
        let doc_ids = match o.get("doc_ids") {
            None | Some(Value::Null) => None,
            Some(Value::Array(a)) => Some(
                a.iter()
                    .map(|v| {
                        v.as_str()
                            .map(String::from)
                            .ok_or_else(|| RepError::Bad("`doc_ids` must be a list of strings".into()))
                    })
                    .collect::<Result<Vec<_>, _>>()?
                    .into_iter()
                    .map(|id| unquote(&id))
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect(),
            ),
            _ => return Err(RepError::Bad("`doc_ids` must be an array".into())),
        };
        let selector = match o.get("selector") {
            None | Some(Value::Null) => None,
            Some(s @ Value::Object(_)) => Some(s.clone()),
            _ => return Err(RepError::Bad("`selector` must be a JSON object".into())),
        };
        let filter = match o.get("filter") {
            None | Some(Value::Null) => None,
            Some(Value::String(f)) if f.contains('/') => Some(f.clone()),
            _ => return Err(RepError::Bad("`filter` must be a string ddoc/name".into())),
        };
        let given = [doc_ids.is_some(), selector.is_some(), filter.is_some()];
        if given.iter().filter(|x| **x).count() > 1 {
            return Err(RepError::Bad(
                "`doc_ids`, `selector` and `filter` are mutually exclusive".into(),
            ));
        }
        let query_params = match o.get("query_params") {
            Some(Value::Object(q)) => q.clone(),
            _ => Map::new(),
        };
        let batch_size = match o.get("worker_batch_size").and_then(Value::as_u64) {
            Some(n) if n > 0 => n as usize,
            _ => 500,
        };
        Ok(Spec {
            continuous: flag("continuous"),
            create_target: flag("create_target"),
            doc_ids,
            selector,
            filter,
            query_params,
            since_seq: o.get("since_seq").filter(|v| !v.is_null()).cloned(),
            winning_revs_only: flag("winning_revs_only"),
            batch_size,
            poll_timeout_ms: 10_000,
        })
    }
}

/// The replication id: CouchDB's version-4 inputs (server, endpoints, what is filtered),
/// hashed, then `+continuous` and `+create_target` (`couch_replicator_ids`).
pub fn replication_id(server_uuid: &str, source: &str, target: &str, spec: &Spec) -> String {
    let mut parts = vec![json!(server_uuid), json!(source), json!(target)];
    if let Some(ids) = &spec.doc_ids {
        parts.push(json!(ids));
    }
    if let Some(s) = &spec.selector {
        parts.push(s.clone());
    }
    if let Some(f) = &spec.filter {
        parts.push(json!(f));
        parts.push(Value::Object(spec.query_params.clone()));
    }
    if spec.winning_revs_only {
        parts.push(json!("winning_revs_only"));
    }
    if let Some(s) = &spec.since_seq {
        parts.push(s.clone());
    }
    let digest = Md5::digest(Value::Array(parts).to_string().as_bytes());
    let mut id: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    if spec.continuous {
        id.push_str("+continuous");
    }
    if spec.create_target {
        id.push_str("+create_target");
    }
    id
}

/// The counters of `_active_tasks` and checkpoint histories.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub missing_checked: u64,
    pub missing_found: u64,
    pub docs_read: u64,
    pub docs_written: u64,
    pub doc_write_failures: u64,
    pub changes_pending: Option<u64>,
}

impl Stats {
    pub fn to_json(&self) -> Map<String, Value> {
        let mut m = Map::new();
        m.insert("revisions_checked".into(), json!(self.missing_checked));
        m.insert("missing_revisions_found".into(), json!(self.missing_found));
        m.insert("docs_read".into(), json!(self.docs_read));
        m.insert("docs_written".into(), json!(self.docs_written));
        m.insert("doc_write_failures".into(), json!(self.doc_write_failures));
        m.insert("changes_pending".into(), json!(self.changes_pending));
        m
    }
}

/// A running replication's shared state.
#[derive(Default)]
pub struct Progress {
    pub stats: Mutex<Stats>,
    /// The source sequences read up to and checkpointed.
    pub source_seq: Mutex<Value>,
    pub checkpointed_seq: Mutex<Value>,
    pub cancel: AtomicBool,
    /// Bumped on each batch, so watchers see movement.
    pub batches: AtomicU64,
}

impl Progress {
    fn add(&self, f: impl FnOnce(&mut Stats)) {
        f(&mut self.stats.lock().expect("stats lock"));
    }

    fn check(&self) -> Result<(), RepError> {
        if self.cancel.load(Ordering::Relaxed) {
            Err(RepError::Cancelled)
        } else {
            Ok(())
        }
    }
}

fn now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

/// Year, month, day of a day count since 1970 (Howard Hinnant's `civil_from_days`).
fn civil(days: u64) -> (i64, i64, i64) {
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    (y, m, d)
}

/// An ISO 8601 UTC time, as `_scheduler` shows times.
pub fn iso8601(secs: u64) -> String {
    let (y, m, d) = civil(secs / 86_400);
    let rem = secs % 86_400;
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// An RFC 1123 date, as checkpoint histories record times.
pub fn http_date(secs: u64) -> String {
    const DAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let days = secs / 86_400;
    let rem = secs % 86_400;
    let (y, m, d) = civil(days);
    format!(
        "{}, {:02} {} {} {:02}:{:02}:{:02} GMT",
        DAYS[(days % 7) as usize],
        d,
        MONTHS[(m - 1) as usize],
        y,
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

fn session_id() -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let t = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos());
    let n = N.fetch_add(1, Ordering::Relaxed);
    let d = Md5::digest(format!("{t}:{n}:{:p}", &N).as_bytes());
    d.iter().map(|b| format!("{b:02x}")).collect()
}

fn refused(what: &str, r: &Response) -> RepError {
    let reason = serde_json::from_slice::<Value>(&r.body)
        .ok()
        .and_then(|v| v.get("reason").and_then(Value::as_str).map(String::from))
        .unwrap_or_default();
    match r.status {
        401 | 403 => RepError::Unauthorized(format!("{what}: {reason}")),
        404 => RepError::NotFound(format!("{what}: {reason}")),
        s => RepError::Protocol(format!("{what}: status {s} {reason}")),
    }
}

async fn get_json(t: &dyn Transport, path: &str) -> Result<Option<Value>, RepError> {
    let r = t.request("GET", path, None).await?;
    match r.status {
        200 => Ok(Some(r.json()?)),
        404 => Ok(None),
        _ => Err(refused(path, &r)),
    }
}

async fn post_json(t: &dyn Transport, path: &str, body: &Value) -> Result<Response, RepError> {
    t.request("POST", path, Some(body.to_string().into_bytes())).await
}

fn seq_param(v: &Value) -> String {
    match v {
        Value::String(s) => query_value(s),
        other => query_value(&other.to_string()),
    }
}

/// `compare_replication_logs`: where the two checkpoints agree.
fn start_seq(src: Option<&Value>, tgt: Option<&Value>) -> Value {
    let (Some(s), Some(t)) = (src, tgt) else {
        return json!(0);
    };
    let sid = |v: &Value| v.get("session_id").cloned();
    if sid(s).is_some() && sid(s) == sid(t) {
        return s.get("source_last_seq").cloned().unwrap_or(json!(0));
    }
    let hist = |v: &Value| v.get("history").and_then(Value::as_array).cloned().unwrap_or_default();
    let (sh, th) = (hist(s), hist(t));
    let ids = |h: &[Value]| -> HashSet<String> {
        h.iter()
            .filter_map(|e| e.get("session_id").and_then(Value::as_str).map(String::from))
            .collect()
    };
    let (sids, tids) = (ids(&sh), ids(&th));
    for (h, other) in [(&sh, &tids), (&th, &sids)] {
        for e in h {
            if e.get("session_id")
                .and_then(Value::as_str)
                .is_some_and(|i| other.contains(i))
            {
                return e.get("recorded_seq").cloned().unwrap_or(json!(0));
            }
        }
    }
    json!(0)
}

/// A batch of changes and the sequence after it.
struct Batch {
    rows: Vec<Value>,
    last_seq: Value,
    pending: Option<u64>,
}

async fn changes(src: &dyn Transport, spec: &Spec, since: &Value, wait: bool) -> Result<Batch, RepError> {
    let style = if spec.winning_revs_only {
        "main_only"
    } else {
        "all_docs"
    };
    let mut q = format!(
        "/_changes?style={style}&since={}&limit={}",
        seq_param(since),
        spec.batch_size
    );
    if wait {
        q.push_str(&format!("&feed=longpoll&timeout={}", spec.poll_timeout_ms));
    }
    let body = if let Some(ids) = &spec.doc_ids {
        q.push_str("&filter=_doc_ids");
        Some(json!({ "doc_ids": ids }))
    } else if let Some(s) = &spec.selector {
        q.push_str("&filter=_selector");
        Some(json!({ "selector": s }))
    } else {
        if let Some(f) = &spec.filter {
            q.push_str(&format!("&filter={}", query_value(f)));
            for (k, v) in &spec.query_params {
                let v = v.as_str().map_or_else(|| v.to_string(), String::from);
                q.push_str(&format!("&{}={}", query_value(k), query_value(&v)));
            }
        }
        None
    };
    let r = match body {
        Some(b) => post_json(src, &q, &b).await?,
        None => src.request("GET", &q, None).await?,
    };
    if r.status != 200 {
        return Err(refused("source _changes", &r));
    }
    let v = r.json()?;
    let rows = v.get("results").and_then(Value::as_array).cloned().unwrap_or_default();
    let last_seq = v.get("last_seq").cloned().unwrap_or_else(|| since.clone());
    let pending = v.get("pending").and_then(Value::as_u64);
    Ok(Batch {
        rows,
        last_seq,
        pending,
    })
}

/// Fetches revisions with their history and attachments: `_bulk_get`, else `open_revs`.
async fn fetch(
    src: &dyn Transport,
    wanted: &[(String, Vec<String>, Vec<String>)],
    times: bool,
) -> Result<Vec<Value>, RepError> {
    // LoungeDB to LoungeDB: each revision's `_times` too
    let extra = if times { "&times=true" } else { "" };
    let mut list = Vec::new();
    for (id, revs, ancestors) in wanted {
        for rev in revs {
            let mut d = json!({ "id": id, "rev": rev });
            if !ancestors.is_empty() {
                d["atts_since"] = json!(ancestors);
            }
            list.push(d);
        }
    }
    let r = post_json(
        src,
        &format!("/_bulk_get?revs=true&attachments=true&att_encoding_info=true&latest=true{extra}"),
        &json!({ "docs": list }),
    )
    .await?;
    let mut out = Vec::new();
    if r.status == 200 {
        let v = r.json()?;
        for res in v.get("results").and_then(Value::as_array).into_iter().flatten() {
            for d in res.get("docs").and_then(Value::as_array).into_iter().flatten() {
                if let Some(ok) = d.get("ok") {
                    out.push(ok.clone());
                }
            }
        }
        return Ok(out);
    }
    if !matches!(r.status, 400 | 404 | 405 | 501) {
        return Err(refused("source _bulk_get", &r));
    }
    for (id, revs, ancestors) in wanted {
        let mut q = format!(
            "{}?revs=true&latest=true&attachments=true&att_encoding_info=true{extra}&open_revs={}",
            doc_path(id),
            query_value(&json!(revs).to_string())
        );
        if !ancestors.is_empty() {
            q.push_str(&format!("&atts_since={}", query_value(&json!(ancestors).to_string())));
        }
        let r = src.request("GET", &q, None).await?;
        if r.status != 200 {
            return Err(refused("source open_revs", &r));
        }
        for d in r.json()?.as_array().into_iter().flatten() {
            if let Some(ok) = d.get("ok") {
                out.push(ok.clone());
            }
        }
    }
    Ok(out)
}

/// Whether a fetched revision has inline attachments the source stores gzip-encoded.
fn has_encoded_atts(doc: &Value) -> bool {
    doc.get("_attachments").and_then(Value::as_object).is_some_and(|m| {
        m.values()
            .any(|a| a.get("data").is_some() && a.get("encoding").is_some())
    })
}

/// Pushes a revision whose attachments the source stores gzip-encoded as they are stored, as
/// CouchDB's replicator does: their bytes are read encoded and sent as `multipart/related`
/// parts marked `"encoding": "gzip"`, keeping digest and encoding. `Ok(None)` when the source
/// does not give the encoded bytes (the caller then sends the decoded data).
async fn push_encoded(src: &dyn Transport, tgt: &dyn Transport, mut doc: Value) -> Result<Option<bool>, RepError> {
    let id = doc.get("_id").and_then(Value::as_str).unwrap_or_default().to_string();
    let rev = doc.get("_rev").and_then(Value::as_str).unwrap_or_default().to_string();
    let mut parts: Vec<(String, String, Vec<u8>)> = Vec::new();
    if let Some(Value::Object(atts)) = doc.get_mut("_attachments") {
        for (name, a) in atts.iter_mut() {
            let Value::Object(a) = a else { continue };
            if a.get("encoding").is_none() {
                continue;
            }
            let Some(data) = a.remove("data") else { continue };
            let plain_len = data.as_str().map_or(0, |d| {
                base64::Engine::decode(&base64::engine::general_purpose::STANDARD, d).map_or(0, |b| b.len())
            });
            let path = format!("{}?rev={}", crate::att_path(&id, name), query_value(&rev));
            let r = src
                .request_with("GET", &path, vec![("accept-encoding".into(), "gzip".into())], None)
                .await?;
            if r.status != 200 || !r.body.starts_with(&[0x1f, 0x8b]) {
                return Ok(None);
            }
            a.insert("follows".into(), json!(true));
            a.insert("length".into(), json!(plain_len));
            a.insert("encoded_length".into(), json!(r.body.len()));
            let ct = a
                .get("content_type")
                .and_then(Value::as_str)
                .unwrap_or("application/octet-stream")
                .to_string();
            parts.push((name.clone(), ct, r.body));
        }
    }
    // a boundary the encoded data cannot be expected to hold
    let boundary: String = Md5::digest(doc.to_string().as_bytes())
        .iter()
        .chain(Md5::digest(parts.iter().map(|p| p.2.len() as u8).collect::<Vec<u8>>()).iter())
        .map(|b| format!("{b:02x}"))
        .collect();
    let mut body = Vec::new();
    body.extend_from_slice(format!("--{boundary}\r\nContent-Type: application/json\r\n\r\n").as_bytes());
    body.extend_from_slice(doc.to_string().as_bytes());
    for (name, ct, data) in &parts {
        body.extend_from_slice(
            format!(
                "\r\n--{boundary}\r\nContent-Disposition: attachment; filename=\"{}\"\r\nContent-Type: {ct}\r\nContent-Length: {}\r\n\r\n",
                name.replace('"', "\\\""),
                data.len()
            )
            .as_bytes(),
        );
        body.extend_from_slice(data);
    }
    body.extend_from_slice(format!("\r\n--{boundary}--").as_bytes());
    let r = tgt
        .request_with(
            "PUT",
            &format!("{}?new_edits=false", crate::doc_path(&id)),
            vec![(
                "content-type".into(),
                format!("multipart/related; boundary=\"{boundary}\""),
            )],
            Some(body),
        )
        .await?;
    Ok(Some(r.ok()))
}

/// A fetched revision whose inline attachments are decoded data: those the source stores
/// gzip-encoded lose their digest (the encoded bytes'), which the target makes again, and
/// a target that checks digests against the data (CouchDB) accepts them.
fn decoded_atts(mut doc: Value) -> Value {
    if let Some(Value::Object(atts)) = doc.get_mut("_attachments") {
        for a in atts.values_mut() {
            if let Value::Object(a) = a {
                if a.contains_key("data") && a.remove("encoding").is_some() {
                    a.remove("encoded_length");
                    a.remove("digest");
                }
            }
        }
    }
    doc
}

struct Checkpointer {
    path: String,
    session: String,
    start_time: String,
    start_seq: Value,
    src_rev: Option<String>,
    tgt_rev: Option<String>,
    history: Vec<Value>,
    by_doc_ids: bool,
}

impl Checkpointer {
    fn entry(&self, seq: &Value, s: &Stats) -> Value {
        json!({
            "session_id": self.session,
            "start_time": self.start_time,
            "end_time": http_date(now_secs()),
            "start_last_seq": self.start_seq,
            "end_last_seq": seq,
            "recorded_seq": seq,
            "missing_checked": s.missing_checked,
            "missing_found": s.missing_found,
            "docs_read": s.docs_read,
            "docs_written": s.docs_written,
            "doc_write_failures": s.doc_write_failures,
        })
    }

    fn record(&self, seq: &Value, s: &Stats) -> Value {
        let mut history = vec![self.entry(seq, s)];
        history.extend(self.history.iter().take(49).cloned());
        let mut rec = json!({
            "session_id": self.session,
            "source_last_seq": seq,
            "replication_id_version": 4,
        });
        if self.by_doc_ids {
            // as a replication by doc ids answered in CouchDB 0.11 and 1.0
            if let Value::Object(o) = &mut rec {
                o.insert("start_time".into(), json!(self.start_time));
                o.insert("end_time".into(), json!(http_date(now_secs())));
                o.insert("docs_read".into(), json!(s.docs_read));
                o.insert("docs_written".into(), json!(s.docs_written));
                o.insert("doc_write_failures".into(), json!(s.doc_write_failures));
            }
        }
        if let Value::Object(o) = &mut rec {
            o.insert("history".into(), Value::Array(history));
        }
        rec
    }

    async fn save(
        &mut self,
        src: &dyn Transport,
        tgt: &dyn Transport,
        seq: &Value,
        s: &Stats,
    ) -> Result<Value, RepError> {
        let rec = self.record(seq, s);
        for (i, (t, rev)) in [(src, &mut self.src_rev), (tgt, &mut self.tgt_rev)]
            .into_iter()
            .enumerate()
        {
            let mut doc = rec.clone();
            if let Some(r) = rev.as_ref() {
                doc["_rev"] = json!(r);
            }
            let r = t.request("PUT", &self.path, Some(doc.to_string().into_bytes())).await?;
            if !r.ok() {
                // a source the user may not write to keeps no checkpoint (CouchDB carries on)
                if i == 0 && matches!(r.status, 401 | 403) {
                    continue;
                }
                return Err(refused("checkpoint", &r));
            }
            *rev = r.json()?.get("rev").and_then(Value::as_str).map(String::from);
        }
        Ok(rec)
    }
}

/// Runs a replication until it is caught up (or, when continuous, until cancelled).
/// Returns the final checkpoint record (`_replicate`'s answer, with `ok`).
pub async fn run(
    src: &dyn Transport,
    tgt: &dyn Transport,
    rep_id: &str,
    spec: &Spec,
    progress: &Progress,
) -> Result<Value, RepError> {
    let src_info = get_json(src, "")
        .await?
        .ok_or_else(|| RepError::NotFound(format!("Database {} does not exist.", src.display())))?;
    let mut tgt_info = get_json(tgt, "").await?;
    if tgt_info.is_none() {
        if !spec.create_target {
            return Err(RepError::NotFound(format!(
                "Database {} does not exist.",
                tgt.display()
            )));
        }
        let r = tgt.request("PUT", "", None).await?;
        if !r.ok() && r.status != 412 {
            return Err(refused("create_target", &r));
        }
        tgt_info = get_json(tgt, "").await?;
    }
    // both LoungeDB: revisions keep the times they were written with
    let has_times = |info: &Value| {
        info.pointer("/loungedb/features")
            .and_then(Value::as_array)
            .is_some_and(|f| f.iter().any(|x| x == "times"))
    };
    let times = has_times(&src_info) && tgt_info.as_ref().is_some_and(has_times);
    // the checkpoints of a filtered replication are the filter code's: a changed filter
    // starts over (couch_replicator_ids:maybe_append_filters/2 hashes the code in)
    let rep_id = match &spec.filter {
        Some(f) => with_filter_code(src, rep_id, f).await?,
        None => rep_id.to_string(),
    };
    let path = format!("/_local/{}", query_value(&rep_id));
    let src_log = get_json(src, &path).await?;
    let tgt_log = get_json(tgt, &path).await?;
    let mut since = match &spec.since_seq {
        Some(s) => s.clone(),
        None => start_seq(src_log.as_ref(), tgt_log.as_ref()),
    };
    let history = src_log
        .as_ref()
        .and_then(|l| l.get("history"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    // the counts go on from the last session's (couch_replicator_stats:max_stats/2)
    if let Some(h) = history.first() {
        let n = |k: &str| h.get(k).and_then(Value::as_u64).unwrap_or(0);
        progress.add(|s| {
            s.missing_checked = s.missing_checked.max(n("missing_checked"));
            s.missing_found = s.missing_found.max(n("missing_found"));
            s.docs_read = s.docs_read.max(n("docs_read"));
            s.docs_written = s.docs_written.max(n("docs_written"));
            s.doc_write_failures = s.doc_write_failures.max(n("doc_write_failures"));
        });
    }
    let rev_of = |l: &Option<Value>| {
        l.as_ref()
            .and_then(|l| l.get("_rev"))
            .and_then(Value::as_str)
            .map(String::from)
    };
    let mut cp = Checkpointer {
        path,
        session: session_id(),
        start_time: http_date(now_secs()),
        start_seq: since.clone(),
        src_rev: rev_of(&src_log),
        tgt_rev: rev_of(&tgt_log),
        history,
        by_doc_ids: spec.doc_ids.is_some(),
    };
    let _ = src_info;
    *progress.source_seq.lock().expect("lock") = since.clone();
    let mut last = None;
    loop {
        progress.check()?;
        let batch = changes(src, spec, &since, false).await?;
        let batch = if batch.rows.is_empty() && spec.continuous {
            // caught up: checkpoint, then wait for more
            if last.is_none() || *progress.checkpointed_seq.lock().expect("lock") != since {
                let s = progress.stats.lock().expect("lock").clone();
                last = Some(cp.save(src, tgt, &since, &s).await?);
                *progress.checkpointed_seq.lock().expect("lock") = since.clone();
            }
            changes(src, spec, &since, true).await?
        } else {
            batch
        };
        progress.add(|s| s.changes_pending = batch.pending);
        if batch.rows.is_empty() {
            if spec.continuous {
                since = batch.last_seq;
                *progress.source_seq.lock().expect("lock") = since.clone();
                continue;
            }
            break;
        }
        replicate_batch(src, tgt, &batch.rows, spec, progress, times).await?;
        since = batch.last_seq;
        *progress.source_seq.lock().expect("lock") = since.clone();
        progress.batches.fetch_add(1, Ordering::Relaxed);
        let s = progress.stats.lock().expect("lock").clone();
        last = Some(cp.save(src, tgt, &since, &s).await?);
        *progress.checkpointed_seq.lock().expect("lock") = since.clone();
        if batch.pending == Some(0) && !spec.continuous {
            break;
        }
    }
    let s = progress.stats.lock().expect("lock").clone();
    // nothing new since the last checkpoint: its record, marked (couch_replicator_scheduler_job)
    // nothing came through since the start (do_last_checkpoint: committed == current
    // through seq): the source's checkpoint, if any, marked no_changes, and none written
    if last.is_none() && !spec.continuous && since == cp.start_seq {
        let mut out = Map::new();
        out.insert("ok".into(), json!(true));
        out.insert("no_changes".into(), json!(true));
        if let Some(Value::Object(log)) = &src_log {
            for (k, v) in log {
                if !k.starts_with('_') {
                    out.insert(k.clone(), v.clone());
                }
            }
        }
        return Ok(Value::Object(out));
    }
    let rec = match last {
        Some(r) if *progress.checkpointed_seq.lock().expect("lock") == since => r,
        _ => cp.save(src, tgt, &since, &s).await?,
    };
    let mut out = json!({"ok": true});
    if let (Value::Object(o), Value::Object(r)) = (&mut out, rec) {
        o.extend(r);
    }
    Ok(out)
}

/// A replication id with a filter function's source in it.
async fn with_filter_code(src: &dyn Transport, rep_id: &str, filter: &str) -> Result<String, RepError> {
    let (ddoc, name) = filter
        .split_once('/')
        .ok_or_else(|| RepError::Bad(format!("Invalid filter. Must match `ddocname/filtername`: {filter}")))?;
    let path = format!("/_design/{}", query_value(ddoc));
    let code = get_json(src, &path)
        .await?
        .and_then(|d| {
            d.get("filters")
                .and_then(|f| f.get(name))
                .and_then(Value::as_str)
                .map(String::from)
        })
        .ok_or_else(|| {
            RepError::NotFound(format!(
                "Couldn't find filter `{name}` in design document `_design/{ddoc}`"
            ))
        })?;
    let (base, suffix) = match rep_id.find('+') {
        Some(i) => rep_id.split_at(i),
        None => (rep_id, ""),
    };
    let digest = Md5::digest(format!("{base}\n{code}").as_bytes());
    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    Ok(format!("{hex}{suffix}"))
}

/// One batch of changes: `_revs_diff`, fetch, `_bulk_docs`.
async fn replicate_batch(
    src: &dyn Transport,
    tgt: &dyn Transport,
    rows: &[Value],
    spec: &Spec,
    progress: &Progress,
    times: bool,
) -> Result<(), RepError> {
    let mut revs = Map::new();
    let mut checked = 0;
    for row in rows {
        let Some(id) = row.get("id").and_then(Value::as_str) else {
            continue;
        };
        let list: Vec<Value> = row
            .get("changes")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|c| c.get("rev").cloned())
            .collect();
        checked += list.len() as u64;
        let entry = revs.entry(id.to_string()).or_insert_with(|| json!([]));
        if let Value::Array(a) = entry {
            a.extend(list);
        }
    }
    let _ = spec;
    progress.add(|s| s.missing_checked += checked);
    let r = post_json(tgt, "/_revs_diff", &Value::Object(revs)).await?;
    if r.status != 200 {
        return Err(refused("target _revs_diff", &r));
    }
    let diff = r.json()?;
    let mut wanted = Vec::new();
    let mut found = 0;
    for (id, d) in diff.as_object().into_iter().flatten() {
        let strs = |k: &str| -> Vec<String> {
            d.get(k)
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        };
        let missing = strs("missing");
        if missing.is_empty() {
            continue;
        }
        found += missing.len() as u64;
        wanted.push((id.clone(), missing, strs("possible_ancestors")));
    }
    progress.add(|s| s.missing_found += found);
    if wanted.is_empty() {
        return Ok(());
    }
    // fetch in slices, so one request stays a reasonable size
    for chunk in wanted.chunks(100) {
        progress.check()?;
        let docs = fetch(src, chunk, times).await?;
        let n = docs.len() as u64;
        progress.add(|s| s.docs_read += n);
        if docs.is_empty() {
            continue;
        }
        // revisions with gzip-encoded attachments go as they are stored, one by one; the rest
        // (and those whose encoded bytes cannot be had) in one _bulk_docs
        let mut plain = Vec::with_capacity(docs.len());
        let (mut written, mut failed) = (0u64, 0u64);
        for d in docs {
            if has_encoded_atts(&d) {
                match push_encoded(src, tgt, d.clone()).await? {
                    Some(true) => written += 1,
                    Some(false) => failed += 1,
                    None => plain.push(decoded_atts(d)),
                }
            } else {
                plain.push(d);
            }
        }
        if !plain.is_empty() {
            let m = plain.len() as u64;
            let r = post_json(tgt, "/_bulk_docs", &json!({"docs": plain, "new_edits": false})).await?;
            if !r.ok() {
                return Err(refused("target _bulk_docs", &r));
            }
            let failures = r
                .json()?
                .as_array()
                .map_or(0, |a| a.iter().filter(|e| e.get("error").is_some()).count() as u64);
            written += m - failures.min(m);
            failed += failures;
        }
        let _ = n;
        progress.add(|s| {
            s.docs_written += written;
            s.doc_write_failures += failed;
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encoded_attachments_lose_their_digest() {
        let d = decoded_atts(json!({"_id": "a", "_attachments": {
            "t.txt": {"data": "aGk=", "digest": "md5-x", "encoding": "gzip", "encoded_length": 22},
            "b.bin": {"data": "aGk=", "digest": "md5-y"},
            "s": {"stub": true, "digest": "md5-z", "encoding": "gzip"}
        }}));
        assert_eq!(d["_attachments"]["t.txt"], json!({"data": "aGk="}));
        assert_eq!(d["_attachments"]["b.bin"]["digest"], "md5-y");
        assert_eq!(d["_attachments"]["s"]["digest"], "md5-z");
        assert_eq!(decoded_atts(json!(1)), json!(1));
    }

    #[test]
    fn dates() {
        assert_eq!(http_date(0), "Thu, 01 Jan 1970 00:00:00 GMT");
        assert_eq!(http_date(1_700_000_000), "Tue, 14 Nov 2023 22:13:20 GMT");
        assert_eq!(http_date(951_782_400), "Tue, 29 Feb 2000 00:00:00 GMT");
        assert_eq!(iso8601(1_700_000_000), "2023-11-14T22:13:20Z");
    }

    #[test]
    fn specs_and_ids() {
        let o = |v: Value| v.as_object().unwrap().clone();
        // ids decoded as CouchDB decodes them, sorted, once each
        let s = Spec::from_json(&o(json!({"doc_ids": ["b", "_design%2Ffoo", "a+b", "b"]}))).unwrap();
        assert_eq!(s.doc_ids.unwrap(), ["_design/foo", "a b", "b"]);
        let s = Spec::from_json(&o(json!({"continuous": true, "doc_ids": ["a"]}))).unwrap();
        assert!(s.continuous && !s.create_target);
        assert_eq!(s.batch_size, 500);
        let id = replication_id("u", "a", "b", &s);
        assert!(id.ends_with("+continuous"));
        assert_eq!(id.len(), 32 + "+continuous".len());
        let plain = Spec::from_json(&o(json!({}))).unwrap();
        assert_ne!(
            replication_id("u", "a", "b", &plain),
            replication_id("u", "a", "c", &plain)
        );
        assert_eq!(
            replication_id("u", "a", "b", &plain),
            replication_id("u", "a", "b", &plain)
        );
        let f = Spec::from_json(&o(
            json!({"filter": "d/f", "query_params": {"k": "v"}, "create_target": true,
                                          "worker_batch_size": 7, "since_seq": 3, "winning_revs_only": true}),
        ))
        .unwrap();
        assert_eq!((f.batch_size, f.since_seq.clone()), (7, Some(json!(3))));
        assert!(replication_id("u", "a", "b", &f).ends_with("+create_target"));
        let sel = Spec::from_json(&o(json!({"selector": {"a": 1}}))).unwrap();
        assert_ne!(
            replication_id("u", "a", "b", &sel),
            replication_id("u", "a", "b", &plain)
        );
        for bad in [
            json!({"doc_ids": "a"}),
            json!({"doc_ids": [1]}),
            json!({"selector": 1}),
            json!({"filter": "nofslash"}),
            json!({"doc_ids": ["a"], "selector": {}}),
        ] {
            assert_eq!(Spec::from_json(&o(bad)).unwrap_err().error().1, 400);
        }
    }

    #[test]
    fn checkpoint_agreement() {
        let a = json!({"session_id": "s2", "source_last_seq": 9,
                       "history": [{"session_id": "s2", "recorded_seq": 9}, {"session_id": "s1", "recorded_seq": 4}]});
        assert_eq!(start_seq(Some(&a), Some(&a)), json!(9));
        let b = json!({"session_id": "s3", "history": [{"session_id": "s3", "recorded_seq": 12},
                                                        {"session_id": "s1", "recorded_seq": 4}]});
        assert_eq!(start_seq(Some(&a), Some(&b)), json!(4));
        assert_eq!(start_seq(Some(&b), Some(&a)), json!(4));
        let c = json!({"session_id": "x", "history": []});
        assert_eq!(start_seq(Some(&a), Some(&c)), json!(0));
        assert_eq!(start_seq(None, Some(&a)), json!(0));
    }

    #[test]
    fn errors() {
        assert_eq!(RepError::NotFound("x".into()).error(), ("db_not_found", 404));
        assert!(RepError::Http("x".into()).transient());
        assert!(!RepError::Bad("x".into()).transient());
        assert_eq!(RepError::Cancelled.to_string(), "cancelled");
        assert_eq!(RepError::Unauthorized("u".into()).error().1, 401);
        let r = Response {
            status: 403,
            body: br#"{"reason":"no"}"#.to_vec(),
        };
        assert_eq!(refused("x", &r), RepError::Unauthorized("x: no".into()));
        let r = Response {
            status: 500,
            body: vec![],
        };
        assert!(matches!(refused("x", &r), RepError::Protocol(_)));
        let s = Stats {
            docs_read: 2,
            ..Default::default()
        };
        assert_eq!(s.to_json()["docs_read"], 2);
    }
}
