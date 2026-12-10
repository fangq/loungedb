//! Automatic compaction, after CouchDB's smoosh (`src/smoosh`): databases and view indexes
//! are compacted when enough of their files is no longer in use, without an admin asking.
//!
//! - **What is looked at**: a database updated since it was last looked at, at most once per
//!   `[smoosh] staleness` minutes (5): each of its shard files on this node, and each of
//!   their view index files. Sizes are those of `GET /{db}`: `file` (on disk, value log
//!   included) and `active` (in use).
//! - **Channels**: `[smoosh] db_channels` and `view_channels` (CouchDB's built-in
//!   `upgrade_*`, `ratio_*` and `slack_*` always among them), tried in name order; a file
//!   goes to the first whose priority for it is above 0, as `smoosh_server:get_priority/4`
//!   computes it from `[smoosh.<channel>]`: `priority` (`ratio`: file / active, `slack`:
//!   file - active, `upgrade`: 1 for a file of an older layout), `min_priority` (2.0, or
//!   512 MiB for slack), `max_priority`, `min_size` (1 MiB), `max_size`, `min_changes`.
//!   `index_cleanup` removes the index files no design document uses any more.
//! - **Running**: each channel runs `concurrency` (1) compactions at a time, the highest
//!   priority first, between `from` and `to` (UTC, `HH:MM`; all day by default). A
//!   compaction runs alongside reads and writes (`Database::compact_with`). Databases named
//!   under `[smoosh.ignore]` (`name = true`) are left alone.
//! - **Seen from outside**: compactions, these and those of `POST /{db}/_compact`, are in
//!   `/_active_tasks`; `GET /_node/_local/_smoosh/status` gives each channel's queue.
//!
//! `[smoosh] enabled = false` (loungedb's own setting) turns it off. Not done: smoosh's
//! persisted queues, and `strict_window` (a compaction under way finishes after `to`).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::couch::{Couch, DbHandle};

const DB_CHANNELS: [&str; 3] = ["ratio_dbs", "slack_dbs", "upgrade_dbs"];
const VIEW_CHANNELS: [&str; 3] = ["ratio_views", "slack_views", "upgrade_views"];
const CLEANUP: &str = "index_cleanup";

/// What a channel compacts.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Object {
    /// A database's shard file on this node (by its open instance).
    Db { db: String, instance: u64 },
    /// A view index file of a shard file.
    View { db: String, instance: u64, sig: [u8; 16] },
    /// The index files of a database's shard file that no design document uses.
    Cleanup { db: String, instance: u64 },
}

impl Object {
    fn db(&self) -> &str {
        match self {
            Object::Db { db, .. } | Object::View { db, .. } | Object::Cleanup { db, .. } => db,
        }
    }

    fn instance(&self) -> u64 {
        match self {
            Object::Db { instance, .. } | Object::View { instance, .. } | Object::Cleanup { instance, .. } => *instance,
        }
    }
}

/// A compaction under way, for `/_active_tasks`.
pub(crate) struct Task {
    kind: &'static str,
    database: String,
    design_document: Option<String>,
    started_on: u64,
    updated_on: AtomicU64,
    phase: Mutex<String>,
    /// Out of 100.
    progress: AtomicU64,
    pid: u64,
    /// The channel that started it (none for `POST /{db}/_compact`).
    channel: Option<String>,
    object: Option<Object>,
}

impl Task {
    fn new(kind: &'static str, database: String, design_document: Option<String>) -> Task {
        static PIDS: AtomicU64 = AtomicU64::new(1);
        let now = unix_now();
        Task {
            kind,
            database,
            design_document,
            started_on: now,
            updated_on: AtomicU64::new(now),
            phase: Mutex::new(String::new()),
            progress: AtomicU64::new(0),
            pid: PIDS.fetch_add(1, Ordering::Relaxed),
            channel: None,
            object: None,
        }
    }

    /// The database compaction phases (`Database::compact_with`) as one progress.
    fn report(&self, phase: &str, done: u64, total: u64) {
        let (lo, hi) = match phase {
            "revisions" => (0, 10),
            "attachments" => (10, 25),
            "log" => (25, 95),
            _ => (95, 100),
        };
        let p = lo
            + if total == 0 {
                0
            } else {
                (hi - lo) * done.min(total) / total
            };
        self.progress.store(p, Ordering::Relaxed);
        *self.phase.lock().unwrap_or_else(|e| e.into_inner()) = phase.to_string();
        self.updated_on.store(unix_now(), Ordering::Relaxed);
    }

    fn json(&self, node: &str) -> Value {
        let mut v = json!({
            "type": self.kind,
            "database": self.database,
            "node": node,
            "pid": format!("<0.{}.0>", self.pid),
            "phase": *self.phase.lock().unwrap_or_else(|e| e.into_inner()),
            "progress": self.progress.load(Ordering::Relaxed),
            "started_on": self.started_on,
            "updated_on": self.updated_on.load(Ordering::Relaxed),
        });
        if let Some(d) = &self.design_document {
            v["design_document"] = json!(d);
        }
        v
    }
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The scheduler's state, one per server.
#[derive(Default)]
pub(crate) struct Smoosh {
    /// Databases updated since they were last looked at.
    touched: Mutex<HashSet<String>>,
    /// When each database was last looked at.
    seen: Mutex<HashMap<String, Instant>>,
    /// Waiting, by channel: object and priority.
    queues: Mutex<HashMap<String, HashMap<Object, f64>>>,
    /// Compactions under way.
    tasks: Mutex<Vec<Arc<Task>>>,
    /// Each object's update sequence when its last compaction ended (`min_changes`).
    compacted_seq: Mutex<HashMap<Object, u64>>,
}

fn setting(c: &Couch, section: &str, key: &str) -> Option<String> {
    crate::node::setting(c, section, key).map(|v| v.trim().to_string())
}

fn number(c: &Couch, channel: &str, key: &str, default: f64) -> f64 {
    match setting(c, &format!("smoosh.{channel}"), key) {
        Some(v) if v == "infinity" => f64::INFINITY,
        Some(v) => v.parse().unwrap_or(default),
        None => default,
    }
}

/// `smoosh_utils:db_channels/0` and `view_channels/0`: the configured ones and the
/// built-in ones, in name order.
fn channels(c: &Couch, key: &str, built_in: &[&str]) -> Vec<String> {
    let mut out: Vec<String> = setting(c, "smoosh", key)
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect();
    out.extend(built_in.iter().map(|s| s.to_string()));
    out.sort();
    out.dedup();
    out
}

/// A channel's kind of priority: `[smoosh.<channel>] priority`, else `upgrade` for the
/// built-in upgrade channels and `ratio` for the others.
fn kind(c: &Couch, channel: &str) -> String {
    setting(c, &format!("smoosh.{channel}"), "priority").unwrap_or_else(|| {
        if channel.starts_with("upgrade_") {
            "upgrade".into()
        } else {
            "ratio".into()
        }
    })
}

/// `smoosh_server:get_priority/4`.
fn priority(c: &Couch, channel: &str, file: u64, active: u64, upgrade: bool) -> f64 {
    let kind = kind(c, channel);
    let min_size = number(c, channel, "min_size", 1_048_576.0);
    let max_size = number(c, channel, "max_size", f64::INFINITY);
    let min_priority = number(
        c,
        channel,
        "min_priority",
        if kind == "slack" { 536_870_912.0 } else { 2.0 },
    );
    let max_priority = number(c, channel, "max_priority", f64::INFINITY);
    let (file, active) = (file as f64, active as f64);
    if kind == "upgrade" {
        return if upgrade { 1.0 } else { 0.0 };
    }
    if file <= min_size || file > max_size {
        return 0.0;
    }
    if active == 0.0 {
        return min_priority;
    }
    let p = match kind.as_str() {
        "ratio" => file / active,
        "slack" => file - active,
        _ => return 0.0,
    };
    if p <= min_priority || p > max_priority {
        0.0
    } else {
        p
    }
}

/// `smoosh_utils:in_allowed_window/1`: between `from` and `to`, UTC.
fn in_window(c: &Couch, channel: &str) -> bool {
    let parse = |key: &str, default: u32| -> u32 {
        setting(c, &format!("smoosh.{channel}"), key)
            .and_then(|v| {
                let (h, m) = v.split_once(':')?;
                Some(h.trim().parse::<u32>().ok()? * 60 + m.trim().parse::<u32>().ok()?)
            })
            .unwrap_or(default)
    };
    let (from, to) = (parse("from", 0), parse("to", 24 * 60));
    let now = ((unix_now() % 86_400) / 60) as u32;
    if from < to {
        now >= from && now < to
    } else {
        now >= from || now < to
    }
}

fn enabled(c: &Couch) -> bool {
    setting(c, "smoosh", "enabled").is_none_or(|v| v != "false")
}

/// The local shard files of a database, with their handles' order.
fn local_shards(h: &DbHandle) -> Vec<Arc<lounge_db::Database>> {
    h.db.shards()
        .iter()
        .flat_map(|r| r.copies().iter().filter_map(|s| s.local_arc().cloned()))
        .collect()
}

/// The signatures of the indexes a database's design documents define.
fn live_signatures(h: &DbHandle) -> HashSet<[u8; 16]> {
    let q = lounge_db::AllDocsQuery {
        start: Some("_design/".into()),
        end: Some("_design0".into()),
        inclusive_end: false,
        include_docs: true,
        ..Default::default()
    };
    let mut live = HashSet::new();
    if let Ok(res) = h.db.all_docs(&q) {
        for row in res.rows {
            if let Some(doc) = row.doc {
                if let Ok(Some(ix)) = lounge_views::ViewIndex::from_ddoc(&row.id, &doc) {
                    live.insert(ix.sig);
                }
            }
        }
    }
    live
}

impl Smoosh {
    /// A database was updated.
    pub fn touch(&self, db: &str) {
        let mut t = self.touched.lock().unwrap_or_else(|e| e.into_inner());
        if !t.contains(db) {
            t.insert(db.to_string());
        }
    }

    /// Running compactions, for `/_active_tasks`.
    pub fn tasks_json(&self, node: &str) -> Vec<Value> {
        self.tasks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|t| t.json(node))
            .collect()
    }

    /// `GET /_node/_local/_smoosh/status`.
    pub fn status(&self, c: &Couch) -> Value {
        let queues = self.queues.lock().unwrap_or_else(|e| e.into_inner());
        let tasks = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = serde_json::Map::new();
        let mut all = channels(c, "db_channels", &DB_CHANNELS);
        all.extend(channels(c, "view_channels", &VIEW_CHANNELS));
        all.push(CLEANUP.into());
        for ch in all {
            let q = queues.get(&ch);
            let ps: Vec<f64> = q.map(|q| q.values().copied().collect()).unwrap_or_default();
            let active = tasks.iter().filter(|t| t.channel.as_deref() == Some(&ch)).count();
            let min = ps.iter().copied().reduce(f64::min).unwrap_or(0.0);
            let max = ps.iter().copied().reduce(f64::max).unwrap_or(0.0);
            out.insert(
                ch,
                json!({
                    "active": active,
                    "starting": 0,
                    "waiting": {"size": ps.len(), "min": min, "max": max},
                }),
            );
        }
        json!({ "channels": out })
    }

    fn running(&self, o: &Object) -> bool {
        self.tasks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .any(|t| t.object.as_ref() == Some(o))
    }

    fn enqueue(&self, channel: &str, o: Object, p: f64) {
        self.queues
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(channel.to_string())
            .or_default()
            .insert(o, p);
    }

    /// One round: the databases updated since are looked at, and the channels start what
    /// they may.
    fn tick(&self, c: &Arc<Couch>) {
        if !enabled(c) {
            self.touched.lock().unwrap_or_else(|e| e.into_inner()).clear();
            return;
        }
        let staleness = Duration::from_secs(
            setting(c, "smoosh", "staleness")
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(5)
                * 60,
        );
        let touched: Vec<String> = {
            let mut t = self.touched.lock().unwrap_or_else(|e| e.into_inner());
            let mut seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
            let due: Vec<String> = t
                .iter()
                .filter(|db| seen.get(*db).is_none_or(|at| at.elapsed() >= staleness))
                .cloned()
                .collect();
            for db in &due {
                t.remove(db);
                seen.insert(db.clone(), Instant::now());
            }
            due
        };
        for db in touched {
            if setting(c, "smoosh.ignore", &db).is_some_and(|v| v == "true") {
                continue;
            }
            if let Ok(h) = c.get_db(&db) {
                self.look_at(c, &db, &h);
            }
        }
        self.start(c);
    }

    /// Puts a database's files in the channels they belong to, if any.
    fn look_at(&self, c: &Couch, db: &str, h: &DbHandle) {
        let db_channels = channels(c, "db_channels", &DB_CHANNELS);
        let view_channels = channels(c, "view_channels", &VIEW_CHANNELS);
        let mut live: Option<HashSet<[u8; 16]>> = None;
        for d in local_shards(h) {
            let instance = d.instance();
            let o = Object::Db {
                db: db.into(),
                instance,
            };
            if !self.running(&o) {
                if let Ok((file, active)) = d.sizes() {
                    let seq = d.info().map_or(0, |i| i.update_seq);
                    let upgrade = d.needs_upgrade();
                    for ch in &db_channels {
                        let min_changes = number(c, ch, "min_changes", 0.0) as u64;
                        let since = self
                            .compacted_seq
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .get(&o)
                            .copied();
                        if since.is_some_and(|s| seq.saturating_sub(s) < min_changes) {
                            continue;
                        }
                        let p = priority(c, ch, file, active, upgrade);
                        if p > 0.0 {
                            self.enqueue(ch, o.clone(), p);
                            break;
                        }
                    }
                }
            }
            let sigs = lounge_views::files::signatures(&d);
            if sigs.is_empty() {
                continue;
            }
            let live = live.get_or_insert_with(|| live_signatures(h));
            if sigs.iter().any(|s| !live.contains(s)) {
                self.enqueue(
                    CLEANUP,
                    Object::Cleanup {
                        db: db.into(),
                        instance,
                    },
                    1.0,
                );
            }
            for sig in sigs.into_iter().filter(|s| live.contains(s)) {
                let o = Object::View {
                    db: db.into(),
                    instance,
                    sig,
                };
                if self.running(&o) {
                    continue;
                }
                let Ok(f) = lounge_views::files::file(&d, &sig) else {
                    continue;
                };
                let Ok((file, active)) = f.sizes() else { continue };
                for ch in &view_channels {
                    let p = priority(c, ch, file, active, false);
                    if p > 0.0 {
                        self.enqueue(ch, o.clone(), p);
                        break;
                    }
                }
            }
        }
    }

    /// Starts, in each channel within its window, the highest priorities while fewer than
    /// `concurrency` run there.
    fn start(&self, c: &Arc<Couch>) {
        let mut all = channels(c, "db_channels", &DB_CHANNELS);
        all.extend(channels(c, "view_channels", &VIEW_CHANNELS));
        all.push(CLEANUP.into());
        for ch in all {
            if !in_window(c, &ch) {
                continue;
            }
            let concurrency = number(c, &ch, "concurrency", 1.0).max(0.0) as usize;
            loop {
                let active = self
                    .tasks
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .iter()
                    .filter(|t| t.channel.as_deref() == Some(&ch))
                    .count();
                if active >= concurrency {
                    break;
                }
                let next = {
                    let mut queues = self.queues.lock().unwrap_or_else(|e| e.into_inner());
                    let Some(q) = queues.get_mut(&ch) else { break };
                    let best = q
                        .iter()
                        .filter(|(o, _)| !self.running(o))
                        .max_by(|a, b| a.1.total_cmp(b.1))
                        .map(|(o, _)| o.clone());
                    best.inspect(|o| {
                        q.remove(o);
                    })
                };
                let Some(o) = next else { break };
                if run(c, Some(&ch), o).is_none() {
                    // gone (deleted, closed): try the next
                    continue;
                }
            }
        }
    }
}

/// Starts compacting `o` in a thread of its own, registered as a task; `None` when its
/// database or file is no longer there.
pub(crate) fn run(c: &Arc<Couch>, channel: Option<&str>, o: Object) -> Option<Arc<Task>> {
    let h = c.get_db(o.db()).ok()?;
    let d = local_shards(&h).into_iter().find(|d| d.instance() == o.instance())?;
    let name = d.path().and_then(|p| p.file_name()).map_or_else(
        || o.db().to_string(),
        |f| f.to_string_lossy().trim_end_matches(".redb").to_string(),
    );
    let mut task = match &o {
        Object::Db { .. } => Task::new("database_compaction", name, None),
        Object::View { sig, .. } => Task::new("view_compaction", name, Some(lounge_revtree::rev::hex(sig))),
        Object::Cleanup { .. } => Task::new("index_cleanup", name, None),
    };
    task.channel = channel.map(String::from);
    task.object = Some(o.clone());
    let task = Arc::new(task);
    c.smoosh
        .tasks
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(task.clone());
    if matches!(o, Object::Db { .. }) {
        // `compact_running` until the last of the database's compactions ends
        h.compacting.store(true, Ordering::Release);
    }
    let (c2, t2) = (Arc::downgrade(c), task.clone());
    let spawned = std::thread::Builder::new().name("compaction".into()).spawn(move || {
        let r = match &o {
            Object::Db { .. } => {
                let r = d.compact_with(&mut |phase, done, total| t2.report(phase, done, total));
                if let (Some(c), Ok(info)) = (c2.upgrade(), d.info()) {
                    c.smoosh
                        .compacted_seq
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(o.clone(), info.update_seq);
                }
                r.map_err(|e| e.to_string())
            }
            Object::View { sig, .. } => {
                t2.report("file", 0, 1);
                lounge_views::files::file(&d, sig)
                    .and_then(|f| f.compact())
                    .map_err(|e| e.to_string())
            }
            Object::Cleanup { .. } => {
                let live = live_signatures(&h);
                lounge_views::cleanup_with(&d, &live)
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            }
        };
        if let Err(e) = r {
            eprintln!("[warning] compaction of {}: {e}", t2.database);
        }
        if let Some(c) = c2.upgrade() {
            let mut tasks = c.smoosh.tasks.lock().unwrap_or_else(|e| e.into_inner());
            tasks.retain(|t| !Arc::ptr_eq(t, &t2));
            let db = o.db();
            if !tasks
                .iter()
                .any(|t| t.kind == "database_compaction" && t.object.as_ref().is_some_and(|x| x.db() == db))
            {
                h.compacting.store(false, Ordering::Release);
            }
        }
    });
    if spawned.is_err() {
        c.smoosh
            .tasks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|t| !Arc::ptr_eq(t, &task));
        return None;
    }
    Some(task)
}

/// `POST /{db}/_compact`: each shard file of the database on this node, as tasks.
pub(crate) fn compact_now(c: &Arc<Couch>, h: &DbHandle, name: &str) {
    for d in local_shards(h) {
        let o = Object::Db {
            db: name.into(),
            instance: d.instance(),
        };
        if !c.smoosh.running(&o) {
            run(c, None, o);
        }
    }
}

/// `POST /{db}/_compact/{ddoc}`: the design document's index files of the database's shard
/// files on this node, as tasks.
pub(crate) fn compact_view_now(c: &Arc<Couch>, h: &DbHandle, name: &str, sig: [u8; 16]) {
    for d in local_shards(h) {
        let o = Object::View {
            db: name.into(),
            instance: d.instance(),
            sig,
        };
        if !c.smoosh.running(&o) {
            run(c, None, o);
        }
    }
}

/// Starts the scheduler: a round every second while the server runs.
pub fn start(couch: &Arc<Couch>) {
    let me = Arc::downgrade(couch);
    let _ = std::thread::Builder::new().name("smoosh".into()).spawn(move || loop {
        match me.upgrade() {
            Some(c) => c.smoosh.tick(&c),
            None => return,
        }
        std::thread::sleep(Duration::from_secs(1));
    });
}
