//! Change hooks (LoungeDB; a light form of Couchbase's Eventing): a design document's
//! `hooks` send a database's changes to a URL as they happen.
//!
//! ```json
//! "hooks": {"released": {
//!   "url": "https://pipeline.example.org/hook",
//!   "selector": {"status": "released"},
//!   "transform": "function (doc) { return {id: doc._id, name: doc.name}; }",
//!   "include_docs": true, "deleted": false, "batch_size": 100, "since": "now",
//!   "headers": {"X-Source": "openneuro"}, "secret": "pipeline"
//! }}
//! ```
//!
//! - **What is sent**: `POST url` with `{"db", "hook", "last_seq", "results": [{"seq", "id",
//!   "rev", "deleted"?, "doc"? | "value"?}]}`: changes of documents (not design documents)
//!   that match the selector (deletions only with `"deleted": true`), with the document
//!   (`include_docs`, default true) or what `transform` makes of it (`null`: the change is
//!   left out). `secret` names `[hooks] secret.<name>` in the configuration: the body's
//!   HMAC-SHA256 with it goes in `X-LoungeDB-Signature: sha256=<hex>`.
//! - **When**: shortly after each write, in batches of `batch_size`. Where a hook is is kept
//!   in `_local/_hooks/<ddoc>/<name>` (`since`: `"now"`, the default, starts at the database's
//!   state when the hook is first seen; `0` sends every change from the start), so delivery
//!   resumes after a restart: each change is sent at least once. A failed delivery (an error
//!   status, a timeout) is tried again later, waiting longer each time (1 s, doubling, at most
//!   10 min), and the changes after it wait.
//! - **Seen**: `GET /{db}/_hooks` (database admins): each hook, where it is, what it sent,
//!   its last error. `POST /{db}/_hooks/{ddoc}/{name}?since=now|0` moves it.
//!
//! `[hooks] enabled = false` turns them off; `[hooks] allowed_hosts` (host names, `*.domain`,
//! or `*`, the default) limits where they may send; `[hooks] timeout` (seconds, 30).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use axum::http::Method;
use hmac::{Hmac, Mac};
use lounge_changes::{parse_since_vec, SeqVec, SinceVec};
use lounge_db::{ChangesStyle, OpenOptions};
use lounge_jvalue::{JValue, Object};
use lounge_mango::Selector;
use sha2::Sha256;

use crate::couch::{Couch, DbHandle};
use crate::util::{json, obj, ok_with, s, ApiError, ApiResult, Req};

/// Batches a hook sends per round before letting the others go.
const ROUNDS: usize = 10;

/// A hook of a design document.
#[derive(Clone, Debug)]
struct Hook {
    ddoc: String,
    name: String,
    url: String,
    selector: Option<Selector>,
    transform: Option<String>,
    include_docs: bool,
    deleted: bool,
    batch: usize,
    since_now: bool,
    headers: Vec<(String, String)>,
    secret: Option<String>,
    ddoc_json: String,
}

impl Hook {
    fn key(&self) -> String {
        format!("{}/{}", self.ddoc, self.name)
    }

    fn checkpoint_id(&self) -> String {
        format!(
            "_local/_hooks/{}/{}",
            self.ddoc.trim_start_matches("_design/"),
            self.name
        )
    }
}

fn hooks_of(id: &str, d: &Object) -> Vec<Result<Hook, (String, String)>> {
    let Some(JValue::Object(all)) = d.get("hooks") else {
        return Vec::new();
    };
    all.iter()
        .map(|(name, v)| {
            let bad = |m: &str| (name.to_string(), m.to_string());
            let JValue::Object(o) = v else {
                return Err(bad("a hook is an object"));
            };
            let url = o
                .get("url")
                .and_then(JValue::as_str)
                .ok_or_else(|| bad("a hook needs a url"))?;
            if !(url.starts_with("http://") || url.starts_with("https://")) {
                return Err(bad("the url must be http or https"));
            }
            let selector = match o.get("selector") {
                None | Some(JValue::Null) => None,
                Some(sel) => Some(Selector::parse(sel).map_err(|e| bad(&e.0))?),
            };
            let flag = |k: &str, d: bool| match o.get(k) {
                Some(JValue::Bool(b)) => *b,
                _ => d,
            };
            let batch = match o.get("batch_size") {
                Some(JValue::Int(n)) if *n > 0 => (*n as usize).min(10_000),
                Some(JValue::UInt(n)) if *n > 0 => (*n as usize).min(10_000),
                _ => 100,
            };
            let since_now = !matches!(o.get("since"), Some(JValue::Int(0)) | Some(JValue::UInt(0)));
            let headers = match o.get("headers") {
                Some(JValue::Object(hs)) => hs
                    .iter()
                    .filter_map(|(k, v)| v.as_str().map(|v| (k.to_string(), v.to_string())))
                    .collect(),
                _ => Vec::new(),
            };
            Ok(Hook {
                ddoc: id.to_string(),
                name: name.to_string(),
                url: url.to_string(),
                selector,
                transform: o.get("transform").and_then(JValue::as_str).map(String::from),
                include_docs: flag("include_docs", true),
                deleted: flag("deleted", false),
                batch,
                since_now,
                headers,
                secret: o.get("secret").and_then(JValue::as_str).map(String::from),
                ddoc_json: JValue::Object(d.clone()).to_json_string(),
            })
        })
        .collect()
}

/// The hooks of a database's design documents (and the ones that cannot be used, with why).
fn read_hooks(h: &DbHandle) -> Result<Vec<Result<Hook, (String, String)>>, ApiError> {
    let q = lounge_db::AllDocsQuery {
        start: Some("_design/".into()),
        end: Some("_design0".into()),
        inclusive_end: false,
        include_docs: true,
        ..Default::default()
    };
    let mut out = Vec::new();
    for row in h.db.all_docs(&q)?.rows {
        if let Some(d) = row.doc {
            out.extend(
                hooks_of(&row.id, &d)
                    .into_iter()
                    .map(|r| r.map_err(|(n, e)| (format!("{}/{n}", row.id), e))),
            );
        }
    }
    Ok(out)
}

fn hooks(h: &DbHandle) -> Result<Arc<Vec<Result<Hook, (String, String)>>>, ApiError> {
    h.design_read("change hooks", || read_hooks(h))
}

/// What a hook did.
#[derive(Clone, Debug, Default)]
struct State {
    delivered: u64,
    batches: u64,
    failures: u32,
    last_error: Option<String>,
    last_delivery: Option<SystemTime>,
    retry_at: Option<Instant>,
}

/// The hooks' runner.
#[derive(Default)]
pub(crate) struct Hooks {
    /// Databases written since they were last looked at.
    touched: Mutex<HashSet<String>>,
    /// Databases known to have hooks (looked at again while any waits to be retried).
    with_hooks: Mutex<HashSet<String>>,
    state: Mutex<HashMap<(String, String), State>>,
    /// Whether the databases on disk were looked at since the start.
    scanned: std::sync::atomic::AtomicBool,
}

impl Hooks {
    pub fn touch(&self, db: &str) {
        self.touched
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(db.to_string());
    }

    fn state(&self, db: &str, key: &str) -> State {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(db.to_string(), key.to_string()))
            .cloned()
            .unwrap_or_default()
    }

    fn set_state(&self, db: &str, key: &str, f: impl FnOnce(&mut State)) {
        let mut m = self.state.lock().unwrap_or_else(|e| e.into_inner());
        f(m.entry((db.to_string(), key.to_string())).or_default());
    }
}

fn setting(c: &Couch, key: &str) -> Option<String> {
    crate::node::setting(c, "hooks", key)
}

fn enabled(c: &Couch) -> bool {
    setting(c, "enabled").is_none_or(|v| v.trim() != "false")
}

/// Whether `[hooks] allowed_hosts` lets a hook send to this URL.
fn allowed(c: &Couch, url: &str) -> bool {
    let list = setting(c, "allowed_hosts").unwrap_or_else(|| "*".into());
    let host = url
        .split_once("://")
        .map(|(_, r)| r.split(['/', '?', '#']).next().unwrap_or(""))
        .unwrap_or("");
    let host = host.rsplit_once('@').map_or(host, |(_, h)| h);
    let host = if host.starts_with('[') {
        host.split(']').next().unwrap_or("").trim_start_matches('[')
    } else {
        host.split(':').next().unwrap_or("")
    }
    .to_ascii_lowercase();
    list.split(',')
        .map(|p| p.trim().to_ascii_lowercase())
        .any(|p| p == "*" || p == host || p.strip_prefix("*.").is_some_and(|d| host.ends_with(&format!(".{d}"))))
}

/// Where a hook is: its checkpoint document's `since`, or (first seen) where it starts.
fn checkpoint(h: &DbHandle, hook: &Hook) -> Result<SeqVec, ApiError> {
    let q = h.db.q();
    match h.db.get_local(&hook.checkpoint_id()) {
        Ok(d) => {
            let since = d.get("since").and_then(JValue::as_str).unwrap_or("0");
            Ok(match parse_since_vec(since, q) {
                SinceVec::Seq(v) => v,
                SinceVec::Now => h.db.seq()?,
            })
        }
        Err(_) => {
            let start = if hook.since_now { h.db.seq()? } else { SeqVec::zero(q) };
            save(h, hook, &start, 0)?;
            Ok(start)
        }
    }
}

fn save(h: &DbHandle, hook: &Hook, since: &SeqVec, delivered: u64) -> Result<(), ApiError> {
    let id = hook.checkpoint_id();
    let mut d = Object::new();
    d.insert("_id".into(), s(&id));
    if let Ok(old) = h.db.get_local(&id) {
        if let Some(r) = old.get("_rev") {
            d.insert("_rev".into(), r.clone());
        }
    }
    d.insert("since".into(), s(since.format()));
    d.insert("delivered".into(), JValue::UInt(delivered));
    d.insert("hook".into(), s(hook.key()));
    let doc = lounge_db::Doc::from_json(JValue::Object(d))?;
    h.db.put_local(&doc)?;
    Ok(())
}

fn as_u64(v: &JValue) -> Option<u64> {
    match v {
        JValue::Int(i) if *i >= 0 => Some(*i as u64),
        JValue::UInt(u) => Some(*u),
        _ => None,
    }
}

fn delivered_so_far(h: &DbHandle, hook: &Hook) -> u64 {
    h.db.get_local(&hook.checkpoint_id())
        .ok()
        .and_then(|d| d.get("delivered").and_then(as_u64))
        .unwrap_or(0)
}

fn client(c: &Couch) -> reqwest::blocking::Client {
    let secs = setting(c, "timeout")
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(30u64);
    reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(secs))
        .build()
        .unwrap_or_else(|_| reqwest::blocking::Client::new())
}

/// One batch: the matching changes after `since` (up to the hook's batch size), and where
/// the batch ends.
fn collect(h: &DbHandle, hook: &Hook, since: &SeqVec) -> Result<(Vec<JValue>, SeqVec, bool), ApiError> {
    let js = match &hook.transform {
        Some(src) => {
            let js =
                lounge_js::Js::with_defaults().map_err(|e| ApiError::new(500, "os_process_error", e.to_string()))?;
            js.set_ddoc(&hook.ddoc_json)
                .map_err(|e| ApiError::new(500, "os_process_error", e.to_string()))?;
            let f = js
                .compile(src)
                .map_err(|e| ApiError::new(400, "compilation_error", e.to_string()))?;
            Some((js, f))
        }
        None => None,
    };
    let mut results = Vec::new();
    let mut progress = since.clone();
    let mut more = false;
    let mut failed: Option<ApiError> = None;
    let mut seen = 0usize;
    h.db.changes(since, false, ChangesStyle::MainOnly, &mut |shard, c| {
        if results.len() >= hook.batch || seen >= hook.batch * 20 {
            more = true;
            return false;
        }
        seen += 1;
        progress.0[shard] = c.seq;
        if c.id.starts_with("_design/") || (c.deleted && !hook.deleted) {
            return true;
        }
        let rev = c.revs.first().map(|r| r.to_string()).unwrap_or_default();
        let doc = if c.deleted {
            let mut o = Object::new();
            o.insert("_id".into(), s(&c.id));
            o.insert("_rev".into(), s(&rev));
            o.insert("_deleted".into(), JValue::Bool(true));
            Some(JValue::Object(o))
        } else if hook.selector.is_some() || hook.include_docs || js.is_some() {
            match h.db.open_doc(&c.id, &OpenOptions::default()) {
                Ok(d) => Some(JValue::Object(d)),
                Err(_) => return true,
            }
        } else {
            None
        };
        if let (Some(sel), Some(d), false) = (&hook.selector, &doc, c.deleted) {
            if !sel.matches(d) {
                return true;
            }
        }
        let mut row = Object::new();
        row.insert("seq".into(), s(progress.format()));
        row.insert("id".into(), s(&c.id));
        row.insert("rev".into(), s(&rev));
        if c.deleted {
            row.insert("deleted".into(), JValue::Bool(true));
        }
        if let Some((js, f)) = &js {
            let arg = doc.as_ref().map_or("null".to_string(), |d| d.to_json_string());
            match js.call1(*f, &arg) {
                Ok(Ok(serde_json::Value::Null)) => return true,
                Ok(Ok(v)) => {
                    row.insert("value".into(), JValue::from(v));
                }
                // a transform that throws leaves the change out, as a filter does
                Ok(Err(_)) => return true,
                Err(e) => {
                    failed = Some(ApiError::new(500, "os_process_error", e.to_string()));
                    return false;
                }
            }
        } else if hook.include_docs {
            if let Some(d) = doc {
                row.insert("doc".into(), d);
            }
        }
        results.push(JValue::Object(row));
        true
    })?;
    if let Some(e) = failed {
        return Err(e);
    }
    Ok((results, progress, more))
}

fn post(c: &Couch, client: &reqwest::blocking::Client, hook: &Hook, body: &str) -> Result<(), String> {
    let mut r = client
        .post(&hook.url)
        .header("Content-Type", "application/json")
        .header("User-Agent", concat!("LoungeDB/", env!("CARGO_PKG_VERSION")));
    for (k, v) in &hook.headers {
        r = r.header(k.as_str(), v.as_str());
    }
    if let Some(name) = &hook.secret {
        let key = setting(c, &format!("secret.{name}")).ok_or_else(|| format!("no [hooks] secret.{name}"))?;
        let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).map_err(|e| e.to_string())?;
        mac.update(body.as_bytes());
        let sig: String = mac.finalize().into_bytes().iter().map(|b| format!("{b:02x}")).collect();
        r = r.header("X-LoungeDB-Signature", format!("sha256={sig}"));
    }
    match r.body(body.to_string()).send() {
        Ok(resp) if resp.status().is_success() => Ok(()),
        Ok(resp) => Err(format!("{} answered {}", hook.url, resp.status())),
        Err(e) => Err(format!("{}: {e}", hook.url)),
    }
}

/// Sends what a hook has to send; true when it is done for now.
fn run_hook(c: &Couch, db: &str, h: &DbHandle, hook: &Hook, client: &reqwest::blocking::Client) -> bool {
    let key = hook.key();
    if c.hooks.state(db, &key).retry_at.is_some_and(|t| Instant::now() < t) {
        return false;
    }
    let fail = |e: String| {
        c.hooks.set_state(db, &key, |s| {
            s.failures += 1;
            let wait = Duration::from_secs((1u64 << s.failures.min(10).saturating_sub(1)).min(600));
            s.retry_at = Some(Instant::now() + wait);
            s.last_error = Some(e);
        });
        false
    };
    if !allowed(c, &hook.url) {
        return fail(format!("{} is not in [hooks] allowed_hosts", hook.url));
    }
    let mut since = match checkpoint(h, hook) {
        Ok(s) => s,
        Err(e) => return fail(e.reason),
    };
    for _ in 0..ROUNDS {
        let (results, next, more) = match collect(h, hook, &since) {
            Ok(x) => x,
            Err(e) => return fail(e.reason),
        };
        if !results.is_empty() {
            let n = results.len() as u64;
            let body = obj(vec![
                ("db", s(db)),
                ("hook", s(&key)),
                ("last_seq", s(next.format())),
                ("results", JValue::Array(results)),
            ])
            .to_json_string();
            if let Err(e) = post(c, client, hook, &body) {
                return fail(e);
            }
            let total = delivered_so_far(h, hook) + n;
            if let Err(e) = save(h, hook, &next, total) {
                return fail(e.reason);
            }
            c.hooks.set_state(db, &key, |s| {
                s.delivered += n;
                s.batches += 1;
                s.failures = 0;
                s.retry_at = None;
                s.last_error = None;
                s.last_delivery = Some(SystemTime::now());
            });
        } else if next != since {
            let total = delivered_so_far(h, hook);
            if let Err(e) = save(h, hook, &next, total) {
                return fail(e.reason);
            }
        }
        since = next;
        if !more {
            return true;
        }
    }
    false
}

/// A round: the databases written since the last one, and those whose hooks wait to be
/// tried again or have more to send.
fn tick(c: &Arc<Couch>) {
    if !enabled(c) {
        c.hooks.touched.lock().unwrap_or_else(|e| e.into_inner()).clear();
        return;
    }
    // at the start, every database on disk (hooks may have changes waiting from before)
    if !c.hooks.scanned.swap(true, std::sync::atomic::Ordering::Relaxed) {
        let names = c.all_dbs();
        let mut t = c.hooks.touched.lock().unwrap_or_else(|e| e.into_inner());
        t.extend(names.into_iter().filter(|n| !n.starts_with('_')));
    }
    let mut dbs: HashSet<String> = std::mem::take(&mut *c.hooks.touched.lock().unwrap_or_else(|e| e.into_inner()));
    dbs.extend(
        c.hooks
            .with_hooks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned(),
    );
    if dbs.is_empty() {
        return;
    }
    let client = client(c);
    for db in dbs {
        let Ok(h) = c.get_db(&db) else {
            c.hooks.with_hooks.lock().unwrap_or_else(|e| e.into_inner()).remove(&db);
            continue;
        };
        let Ok(list) = hooks(&h) else { continue };
        let usable: Vec<&Hook> = list.iter().filter_map(|r| r.as_ref().ok()).collect();
        let mut pending = false;
        for hook in &usable {
            if !run_hook(c, &db, &h, hook, &client) {
                pending = true;
            }
        }
        let mut w = c.hooks.with_hooks.lock().unwrap_or_else(|e| e.into_inner());
        if pending {
            w.insert(db);
        } else {
            w.remove(&db);
        }
    }
}

/// Starts the runner: a round every 0.2 s while the server runs.
pub fn start(couch: &Arc<Couch>) {
    let me = Arc::downgrade(couch);
    let _ = std::thread::Builder::new().name("hooks".into()).spawn(move || loop {
        match me.upgrade() {
            Some(c) => tick(&c),
            None => return,
        }
        std::thread::sleep(Duration::from_millis(200));
    });
}

fn unix(t: SystemTime) -> JValue {
    JValue::UInt(t.duration_since(SystemTime::UNIX_EPOCH).map_or(0, |d| d.as_secs()))
}

/// `GET /{db}/_hooks` and `POST /{db}/_hooks/{ddoc}/{name}?since=`.
pub fn hooks_req(couch: &Couch, h: &DbHandle, db: &str, rest: &[&str], req: &Req) -> ApiResult {
    crate::access::check_db_admin(h, req)?;
    match (req.method.clone(), rest) {
        (Method::GET, []) => {
            let mut list = Vec::new();
            for r in hooks(h)?.iter() {
                match r {
                    Ok(hook) => {
                        let st = couch.hooks.state(db, &hook.key());
                        let since = h.db.get_local(&hook.checkpoint_id()).ok();
                        let pending = since
                            .as_ref()
                            .and_then(|d| d.get("since").and_then(JValue::as_str).map(String::from))
                            .and_then(|t| match parse_since_vec(&t, h.db.q()) {
                                SinceVec::Seq(v) => h.db.pending_changes(&v).ok(),
                                SinceVec::Now => Some(0),
                            });
                        list.push(obj(vec![
                            ("ddoc", s(&hook.ddoc)),
                            ("name", s(&hook.name)),
                            ("url", s(&hook.url)),
                            (
                                "since",
                                since
                                    .as_ref()
                                    .and_then(|d| d.get("since").cloned())
                                    .unwrap_or(JValue::Null),
                            ),
                            (
                                "delivered",
                                JValue::UInt(
                                    since
                                        .as_ref()
                                        .and_then(|d| d.get("delivered").and_then(as_u64))
                                        .unwrap_or(0),
                                ),
                            ),
                            ("pending_changes", pending.map_or(JValue::Null, JValue::UInt)),
                            ("failures", JValue::UInt(st.failures as u64)),
                            ("last_error", st.last_error.map_or(JValue::Null, s)),
                            ("last_delivery", st.last_delivery.map_or(JValue::Null, unix)),
                            (
                                "state",
                                s(if !enabled(couch) {
                                    "disabled"
                                } else if st.failures > 0 {
                                    "retrying"
                                } else {
                                    "running"
                                }),
                            ),
                        ]));
                    }
                    Err((name, why)) => list.push(obj(vec![
                        ("name", s(name)),
                        ("state", s("invalid")),
                        ("last_error", s(why)),
                    ])),
                }
            }
            Ok(json(200, &obj(vec![("hooks", JValue::Array(list))])))
        }
        (Method::POST, [ddoc, name]) => {
            let id = format!("_design/{}", ddoc.trim_start_matches("_design/"));
            let hook = hooks(h)?
                .iter()
                .filter_map(|r| r.as_ref().ok())
                .find(|k| k.ddoc == id && k.name == *name)
                .cloned()
                .ok_or_else(|| ApiError::not_found("no such hook"))?;
            let since = match req.param("since").unwrap_or("now") {
                "now" => h.db.seq()?,
                "0" => SeqVec::zero(h.db.q()),
                other => match parse_since_vec(other, h.db.q()) {
                    SinceVec::Seq(v) => v,
                    SinceVec::Now => h.db.seq()?,
                },
            };
            save(h, &hook, &since, delivered_so_far(h, &hook))?;
            couch.hooks.set_state(db, &hook.key(), |st| {
                st.failures = 0;
                st.retry_at = None;
                st.last_error = None;
            });
            couch.hooks.touch(db);
            Ok(json(200, &ok_with(vec![("since", s(since.format()))])))
        }
        (_, []) => Err(ApiError::method_not_allowed("GET")),
        _ => Err(ApiError::not_found("missing")),
    }
}
