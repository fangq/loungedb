//! `/_reshard`: splitting shards (docs/clustering.md, step 4), with CouchDB's API
//! (`mem3_reshard_httpd`) and the steps of its split jobs (`mem3_reshard_job`).
//!
//! A job splits one range of a database into two halves, on every node that holds a copy
//! of it, while the database stays open for reads and writes:
//!
//! 1. `initial_copy`: each node copies its copy of the range into two new shard files, the
//!    documents whose id hashes into each half (`lounge_fabric::sync::sync_range`);
//! 2. `topoff1`: the same again from where it got to, until a pass finds nothing new;
//! 3. `copy_local_docs`: `_local` documents (replication checkpoints...) go to their half;
//! 4. `update_shardmap`: a last pass, then the shard map has the two halves (on the same
//!    nodes) where the range was; each node opens the database again with them;
//! 5. `source_delete`: the range's old file, let go by the map, is drained into the halves
//!    (writes that reached it before a node saw the new map) and removed
//!    ([`crate::couch::Couch::reconcile_shards`]); then the job is `completed`.
//!
//! A database of one file (not sharded) is split the same way: its file is the range
//! `00000000-ffffffff` on this node. Jobs are kept in memory: one cut short by a restart
//! leaves half files that no map names, which are drained back and removed.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use lounge_fabric::wire;
use lounge_jvalue::{JValue, Object};

use crate::couch::Couch;
use crate::shardmap::ShardMap;
use crate::util::{obj, s, ApiError};

/// How long a half file stays kept for a split that has not finished (a node's own record).
const PROTECT_FOR: Duration = Duration::from_secs(3600);

/// Top-off passes at most before the map is changed anyway (the last pass is under it).
const TOPOFF_PASSES: usize = 5;

#[derive(Default)]
pub struct Reshard {
    state: Mutex<State>,
    /// Half files of splits in progress on this node, kept from the cleanup of files no
    /// map names, until the map names them (or a while has passed).
    protected: Mutex<HashMap<PathBuf, Instant>>,
}

#[derive(Default)]
struct State {
    /// Stopped, with the reason given (`PUT /_reshard/state`).
    stopped: Option<Option<String>>,
    jobs: Vec<Job>,
    next: u64,
}

#[derive(Clone, Debug)]
struct Job {
    id: String,
    db: String,
    range: (u32, u32),
    node: String,
    source: String,
    targets: [String; 2],
    /// new, running, stopped, completed, failed
    job_state: &'static str,
    split_state: &'static str,
    /// Stopped by its own `PUT .../state` (with a reason).
    stop: Option<Option<String>>,
    start: u64,
    update: u64,
    history: Vec<(u64, String, Option<String>)>,
    error: Option<String>,
    /// `DELETE`d: its thread ends.
    removed: bool,
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The two halves of a range (`mem3_util:split_range/2` with 2).
pub fn halves((lo, hi): (u32, u32)) -> [(u32, u32); 2] {
    let mid = lo + (hi - lo) / 2;
    [(lo, mid), (mid + 1, hi)]
}

/// A shard's name as CouchDB gives it: `shards/<lo>-<hi>/<db>.<suffix>`.
fn shard_name(db: &str, r: (u32, u32), suffix: &str) -> String {
    format!("shards/{}/{db}{suffix}", lounge_fabric::range_name(r))
}

impl Reshard {
    /// Whether a job is under way (a node of its own then looks after let-go files).
    pub fn busy(&self) -> bool {
        self.lock()
            .jobs
            .iter()
            .any(|j| matches!(j.job_state, "new" | "running" | "stopped"))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Keeps a half file from the cleanup while its split runs.
    pub(crate) fn protect(&self, p: PathBuf) {
        self.protected
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(p, Instant::now());
    }

    /// The half files kept now.
    pub(crate) fn protected(&self) -> Vec<PathBuf> {
        let mut m = self.protected.lock().unwrap_or_else(|e| e.into_inner());
        m.retain(|_, t| t.elapsed() < PROTECT_FOR);
        m.keys().cloned().collect()
    }

    fn unprotect(&self, paths: &[PathBuf]) {
        let mut m = self.protected.lock().unwrap_or_else(|e| e.into_inner());
        for p in paths {
            m.remove(p);
        }
    }

    fn update(&self, id: &str, f: impl FnOnce(&mut Job)) {
        let mut st = self.lock();
        if let Some(j) = st.jobs.iter_mut().find(|j| j.id == id) {
            f(j);
            j.update = now();
        }
    }

    fn get(&self, id: &str) -> Option<Job> {
        self.lock().jobs.iter().find(|j| j.id == id).cloned()
    }

    /// Whether the job may go on now; waits while it (or resharding) is stopped. False when
    /// it was removed.
    fn may_go_on(&self, id: &str) -> bool {
        loop {
            let (removed, paused) = {
                let st = self.lock();
                match st.jobs.iter().find(|j| j.id == id) {
                    None => (true, false),
                    Some(j) => (j.removed, j.stop.is_some() || st.stopped.is_some()),
                }
            };
            if removed {
                return false;
            }
            if !paused {
                self.update(id, |j| {
                    if j.job_state != "running" {
                        j.job_state = "running";
                        j.history.push((now(), "running".into(), None));
                    }
                });
                return true;
            }
            self.update(id, |j| {
                if j.job_state != "stopped" {
                    j.job_state = "stopped";
                    let why = j.stop.clone().flatten();
                    j.history.push((now(), "stopped".into(), why));
                }
            });
            std::thread::sleep(Duration::from_millis(200));
        }
    }
}

fn job_json(j: &Job) -> JValue {
    let mut o = Object::new();
    o.insert("id".into(), s(&j.id));
    o.insert("type".into(), s("split"));
    o.insert("job_state".into(), s(j.job_state));
    o.insert("split_state".into(), s(j.split_state));
    let mut info = Object::new();
    if let Some(e) = &j.error {
        info.insert("reason".into(), s(e));
    }
    o.insert("state_info".into(), JValue::Object(info));
    o.insert("node".into(), s(&j.node));
    o.insert("source".into(), s(&j.source));
    o.insert("target".into(), JValue::Array(j.targets.iter().map(s).collect()));
    o.insert("start_time".into(), s(lounge_replicator::iso8601(j.start)));
    o.insert("update_time".into(), s(lounge_replicator::iso8601(j.update)));
    o.insert(
        "history".into(),
        JValue::Array(
            j.history
                .iter()
                .map(|(t, kind, detail)| {
                    obj(vec![
                        ("timestamp", s(lounge_replicator::iso8601(*t))),
                        ("type", s(kind)),
                        ("detail", detail.as_deref().map_or(JValue::Null, s)),
                    ])
                })
                .collect(),
        ),
    );
    JValue::Object(o)
}

fn reason_of(body: &JValue) -> Result<(String, Option<String>), ApiError> {
    let state = body
        .get("state")
        .and_then(JValue::as_str)
        .ok_or_else(|| ApiError::bad_request("`state` field missing"))?;
    if state != "running" && state != "stopped" {
        return Err(ApiError::bad_request(format!("Invalid state `{state}`")));
    }
    let reason = match body.get("reason") {
        None | Some(JValue::Null) => None,
        Some(JValue::Str(r)) => Some(r.to_string()),
        Some(_) => return Err(ApiError::bad_request("`reason` must be a string")),
    };
    Ok((state.to_string(), reason))
}

impl Couch {
    /// `GET /_reshard`: the jobs counted by state, and resharding's own state.
    pub(crate) fn reshard_summary(&self) -> JValue {
        let st = self.reshard.lock();
        let count = |k: &str| JValue::UInt(st.jobs.iter().filter(|j| j.job_state == k).count() as u64);
        obj(vec![
            ("completed", count("completed")),
            ("failed", count("failed")),
            ("running", count("running")),
            ("stopped", count("stopped")),
            ("total", JValue::UInt(st.jobs.len() as u64)),
            ("state", s(if st.stopped.is_some() { "stopped" } else { "running" })),
            (
                "state_reason",
                st.stopped.clone().flatten().as_deref().map_or(JValue::Null, s),
            ),
        ])
    }

    /// `GET /_reshard/state`.
    pub(crate) fn reshard_state(&self) -> JValue {
        let st = self.reshard.lock();
        obj(vec![
            ("state", s(if st.stopped.is_some() { "stopped" } else { "running" })),
            (
                "reason",
                st.stopped.clone().flatten().as_deref().map_or(JValue::Null, s),
            ),
        ])
    }

    /// `PUT /_reshard/state`: stops or starts every job.
    pub(crate) fn set_reshard_state(&self, body: &JValue) -> Result<(), ApiError> {
        let (state, reason) = reason_of(body)?;
        self.reshard.lock().stopped = (state == "stopped").then_some(reason);
        Ok(())
    }

    /// `GET /_reshard/jobs`.
    pub(crate) fn reshard_jobs(&self) -> JValue {
        let st = self.reshard.lock();
        let jobs: Vec<JValue> = st.jobs.iter().filter(|j| !j.removed).map(job_json).collect();
        obj(vec![
            ("total_rows", JValue::UInt(jobs.len() as u64)),
            ("offset", JValue::UInt(0)),
            ("jobs", JValue::Array(jobs)),
        ])
    }

    /// `GET /_reshard/jobs/{id}`.
    pub(crate) fn reshard_job(&self, id: &str) -> Result<JValue, ApiError> {
        self.reshard
            .get(id)
            .filter(|j| !j.removed)
            .map(|j| job_json(&j))
            .ok_or_else(|| ApiError::not_found(format!("Job `{id}` not found")))
    }

    /// `GET /_reshard/jobs/{id}/state`.
    pub(crate) fn reshard_job_state(&self, id: &str) -> Result<JValue, ApiError> {
        let j = self
            .reshard
            .get(id)
            .filter(|j| !j.removed)
            .ok_or_else(|| ApiError::not_found(format!("Job `{id}` not found")))?;
        Ok(obj(vec![
            ("state", s(j.job_state)),
            ("reason", j.stop.clone().flatten().as_deref().map_or(JValue::Null, s)),
        ]))
    }

    /// `PUT /_reshard/jobs/{id}/state`: stops or resumes one job.
    pub(crate) fn set_reshard_job_state(&self, id: &str, body: &JValue) -> Result<(), ApiError> {
        let (state, reason) = reason_of(body)?;
        let mut st = self.reshard.lock();
        let j = st
            .jobs
            .iter_mut()
            .find(|j| j.id == id && !j.removed)
            .ok_or_else(|| ApiError::not_found(format!("Job `{id}` not found")))?;
        j.stop = (state == "stopped").then_some(reason);
        Ok(())
    }

    /// `DELETE /_reshard/jobs/{id}`: forgets a job (one under way stops where it is; files it
    /// made that no map names are drained back and removed).
    pub(crate) fn remove_reshard_job(&self, id: &str) -> Result<(), ApiError> {
        let mut st = self.reshard.lock();
        let j = st
            .jobs
            .iter_mut()
            .find(|j| j.id == id && !j.removed)
            .ok_or_else(|| ApiError::not_found(format!("Job `{id}` not found")))?;
        j.removed = true;
        Ok(())
    }

    /// `POST /_reshard/jobs`: `{"type": "split", "db": ...}`, with `range` (or `shard`) to split
    /// one range, else every range. One job per range, started at once (unless resharding is
    /// stopped); answers `[{ok, id, node, shard}]`.
    pub(crate) fn create_reshard_jobs(&self, body: &JValue) -> Result<Vec<JValue>, ApiError> {
        let get = |k: &str| body.get(k).and_then(JValue::as_str);
        match get("type") {
            Some("split") => {}
            Some(t) => return Err(ApiError::bad_request(format!("`{t}` is not a supported job type"))),
            None => return Err(ApiError::bad_request("`type` field missing")),
        }
        if let Some(n) = get("node") {
            if n != self.config.node_name && !self.cluster_nodes().iter().any(|(x, _)| x == n) {
                return Err(ApiError::bad_request(format!("Unknown node `{n}`")));
            }
        }
        let db = match (get("db"), get("shard")) {
            (Some(d), _) => d.to_string(),
            // shards/<lo>-<hi>/<db>.<suffix>
            (None, Some(sh)) => {
                let rest = sh
                    .strip_prefix("shards/")
                    .and_then(|r| r.split_once('/'))
                    .map(|(_, f)| f);
                match rest.and_then(|f| f.rsplit_once('.')) {
                    Some((d, _)) => d.to_string(),
                    None => return Err(ApiError::bad_request(format!("Invalid shard `{sh}`"))),
                }
            }
            (None, None) => return Err(ApiError::bad_request("`db` or `shard` field missing")),
        };
        if self.config.data_dir.is_none() {
            return Err(ApiError::bad_request("Splitting shards needs a data directory"));
        }
        if db.starts_with('_') {
            return Err(ApiError::bad_request("System databases are not split"));
        }
        // the database's ranges now (one file: the whole range)
        let h = self.get_db(&db)?;
        let (ranges, suffix) = match &h.map {
            Some(m) => (m.ranges.clone(), m.suffix.clone()),
            None => (vec![(0, u32::MAX)], String::new()),
        };
        let wanted: Vec<(u32, u32)> = match (get("range"), get("shard")) {
            (Some(r), _) => {
                let r = lounge_fabric::parse_range(r)
                    .ok_or_else(|| ApiError::bad_request(format!("Invalid range `{r}`")))?;
                if !ranges.contains(&r) {
                    return Err(ApiError::bad_request(format!(
                        "Range `{}` is not a shard of `{db}`",
                        lounge_fabric::range_name(r)
                    )));
                }
                vec![r]
            }
            (None, Some(sh)) => {
                let r = sh
                    .strip_prefix("shards/")
                    .and_then(|x| x.split_once('/'))
                    .and_then(|(r, _)| lounge_fabric::parse_range(r))
                    .filter(|r| ranges.contains(r))
                    .ok_or_else(|| ApiError::bad_request(format!("Shard `{sh}` not found")))?;
                vec![r]
            }
            (None, None) => ranges,
        };
        let mut out = Vec::new();
        for r in wanted {
            if r.1 - r.0 < 1 {
                return Err(ApiError::bad_request("A range of one hash cannot be split"));
            }
            let id = {
                let mut st = self.reshard.lock();
                if st.jobs.iter().any(|j| {
                    j.db == db && j.range == r && !j.removed && matches!(j.job_state, "new" | "running" | "stopped")
                }) {
                    return Err(ApiError::new(409, "conflict", "A job already splits that range"));
                }
                st.next += 1;
                let id = format!("{:03}-{}", st.next, &self.new_uuid()[..16]);
                let [a, b] = halves(r);
                let t = now();
                st.jobs.push(Job {
                    id: id.clone(),
                    db: db.clone(),
                    range: r,
                    node: self.config.node_name.clone(),
                    source: shard_name(&db, r, &suffix),
                    targets: [shard_name(&db, a, &suffix), shard_name(&db, b, &suffix)],
                    job_state: "new",
                    split_state: "new",
                    stop: None,
                    start: t,
                    update: t,
                    history: vec![(t, "new".into(), None)],
                    error: None,
                    removed: false,
                });
                id
            };
            out.push(obj(vec![
                ("ok", JValue::Bool(true)),
                ("id", s(&id)),
                ("node", s(&self.config.node_name)),
                ("shard", s(shard_name(&db, r, &suffix))),
            ]));
            let me = self.me.clone();
            let _ = std::thread::Builder::new().name("reshard".into()).spawn(move || {
                if let Some(c) = me.upgrade() {
                    c.run_split(&id);
                }
            });
        }
        Ok(out)
    }

    /// Runs a split job to its end (see the module's notes).
    fn run_split(self: Arc<Self>, id: &str) {
        let Some(job) = self.reshard.get(id) else { return };
        let mut made: Vec<PathBuf> = Vec::new();
        let r = self.split_steps(&job, &mut made);
        self.reshard.unprotect(&made);
        match r {
            Ok(true) => self.reshard.update(id, |j| {
                j.job_state = "completed";
                j.split_state = "completed";
                j.history.push((now(), "completed".into(), None));
            }),
            Ok(false) => {}
            Err(e) => self.reshard.update(id, |j| {
                j.job_state = "failed";
                j.error = Some(e.reason.clone());
                j.history.push((now(), "failed".into(), Some(e.reason)));
            }),
        }
    }

    fn step(&self, job: &Job, name: &'static str) -> bool {
        if !self.reshard.may_go_on(&job.id) {
            return false;
        }
        self.reshard.update(&job.id, |j| {
            j.split_state = name;
            j.history.push((now(), name.into(), None));
        });
        true
    }

    /// The steps; false when the job was removed on the way.
    fn split_steps(&self, job: &Job, made: &mut Vec<PathBuf>) -> Result<bool, ApiError> {
        let db = &job.db;
        // the range's nodes, and the suffix of the database's shard files
        let (nodes, suffix, single) = {
            let h = self.get_db(db)?;
            match &h.map {
                Some(m) => {
                    let i = m
                        .ranges
                        .iter()
                        .position(|r| *r == job.range)
                        .ok_or_else(|| ApiError::new(409, "conflict", "The range is no longer a shard"))?;
                    (m.nodes_of(i, &self.config.node_name), m.suffix.clone(), false)
                }
                None => (vec![self.config.node_name.clone()], format!(".{}", now()), true),
            }
        };
        let halves = halves(job.range);
        let mut since: HashMap<String, [u64; 2]> = nodes.iter().map(|n| (n.clone(), [0, 0])).collect();
        let pass =
            |locals: bool, since: &mut HashMap<String, [u64; 2]>, made: &mut Vec<PathBuf>| -> Result<u64, ApiError> {
                let mut sent = 0;
                for n in &nodes {
                    let from = since[n];
                    let (to, k, paths) = self.split_copy_on(n, db, job.range, &suffix, from, locals)?;
                    made.extend(paths);
                    since.insert(n.clone(), to);
                    sent += k;
                }
                Ok(sent)
            };
        if !self.step(job, "initial_copy") {
            return Ok(false);
        }
        pass(false, &mut since, made)?;
        if !self.step(job, "topoff1") {
            return Ok(false);
        }
        for _ in 0..TOPOFF_PASSES {
            if pass(false, &mut since, made)? == 0 {
                break;
            }
        }
        if !self.step(job, "copy_local_docs") {
            return Ok(false);
        }
        pass(true, &mut since, made)?;
        if !self.step(job, "update_shardmap") {
            return Ok(false);
        }
        {
            // the map as it is now must still have the range, on the same nodes
            let mut map = match self.shard_map(db)? {
                Some(m) => m,
                None if single => ShardMap {
                    ranges: vec![(0, u32::MAX)],
                    suffix: suffix.clone(),
                    placement: vec![vec![self.config.node_name.clone()]],
                },
                None => return Err(ApiError::new(409, "conflict", "The database is gone")),
            };
            let i = map
                .ranges
                .iter()
                .position(|r| *r == job.range)
                .ok_or_else(|| ApiError::new(409, "conflict", "The range is no longer a shard"))?;
            if map.nodes_of(i, &self.config.node_name) != nodes {
                return Err(ApiError::new(409, "conflict", "The range's copies moved"));
            }
            pass(false, &mut since, made)?;
            map.ranges.splice(i..=i, halves);
            let copies = map.nodes_of(i, &self.config.node_name);
            map.placement.splice(i..=i, [copies.clone(), copies]);
            self.put_shard_map(db, &map)?;
            if single {
                // the database's one file is let go, to be drained into its shards
                if let Some(p) = self.path_of_db(db) {
                    self.retired
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(p, (db.clone(), Instant::now()));
                }
            }
            // the database opens again with its new map
            self.reconcile_shards();
        }
        if !self.step(job, "source_delete") {
            return Ok(false);
        }
        // the old file here drained and gone (other nodes drain theirs when they see the map)
        let source_here = if single {
            self.path_of_db(db)
        } else {
            self.config.data_dir.as_ref().map(|d| {
                let file = crate::couch::file_name(db);
                let stem = file.strip_suffix(".redb").unwrap_or(&file).to_string();
                crate::shardmap::shard_file(d, &stem, job.range, &suffix)
            })
        };
        let deadline = Instant::now() + Duration::from_secs(60);
        while let Some(p) = &source_here {
            if !p.exists() || Instant::now() > deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(300));
            self.reconcile_shards();
        }
        Ok(true)
    }

    /// One copying pass of a split on a node (here, or through its RPC): the range's copy
    /// there into the two half files from `since`; answers where it got to, the revisions
    /// sent, and (here) the half files.
    fn split_copy_on(
        &self,
        node: &str,
        db: &str,
        range: (u32, u32),
        suffix: &str,
        since: [u64; 2],
        locals: bool,
    ) -> Result<([u64; 2], u64, Vec<PathBuf>), ApiError> {
        if node == self.config.node_name {
            return self.split_copy_here(db, range, suffix, since, locals);
        }
        let a = wire::obj(vec![
            ("db", wire::s(db)),
            ("range", wire::s(&lounge_fabric::range_name(range))),
            ("suffix", wire::s(suffix)),
            ("since", JValue::Array(since.iter().map(|n| wire::u(*n)).collect())),
            ("locals", JValue::Bool(locals)),
        ]);
        let v = self.rpc_for(node)?.call("reshard_copy", a)?;
        let to = wire::get_list(&v, "since")?;
        let to = [
            to.first().and_then(lounge_fabric::wire::as_u64).unwrap_or(0),
            to.get(1).and_then(lounge_fabric::wire::as_u64).unwrap_or(0),
        ];
        Ok((to, wire::get_u64(&v, "sent")?, Vec::new()))
    }

    /// [`Couch::split_copy_on`] here (also what another node's `reshard_copy` call runs).
    pub(crate) fn split_copy_here(
        &self,
        db: &str,
        range: (u32, u32),
        suffix: &str,
        since: [u64; 2],
        locals: bool,
    ) -> Result<([u64; 2], u64, Vec<PathBuf>), ApiError> {
        let dir = self
            .config
            .data_dir
            .clone()
            .ok_or_else(|| ApiError::bad_request("Splitting shards needs a data directory"))?;
        let h = self.get_db(db)?;
        let i =
            h.db.shard_ranges()
                .iter()
                .position(|r| *r == range)
                .ok_or_else(|| ApiError::new(409, "conflict", "The range is not a shard here"))?;
        let source = h.db.shards()[i]
            .copies()
            .iter()
            .find(|c| c.local().is_some())
            .ok_or_else(|| ApiError::new(409, "conflict", "No copy of the range here"))?;
        let file = crate::couch::file_name(db);
        let stem = file.strip_suffix(".redb").unwrap_or(&file).to_string();
        let mut to = since;
        let mut sent = 0;
        let mut paths = Vec::new();
        for (k, half) in halves(range).into_iter().enumerate() {
            let p = crate::shardmap::shard_file(&dir, &stem, half, suffix);
            self.reshard.protect(p.clone());
            if let Some(d) = p.parent() {
                std::fs::create_dir_all(d).map_err(|e| ApiError::new(500, "internal_server_error", e.to_string()))?;
            }
            let target = lounge_fabric::Shard::from(lounge_db::Database::open(db, &p)?);
            let done = lounge_fabric::sync::sync_range(source, &target, since[k], Some(half))?;
            if locals {
                lounge_fabric::sync::copy_locals(source, &target, Some(half))?;
            }
            // the security object, as the range's
            if let (Ok(Some(sec)), Ok(None)) = (source.security(), target.security()) {
                target.set_security(&sec)?;
            }
            to[k] = done.seq;
            sent += done.sent;
            paths.push(p);
        }
        Ok((to, sent, paths))
    }
}
