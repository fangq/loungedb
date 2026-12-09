//! Running replications: `couch_replicator_scheduler`, simplified to one task per job, with
//! retries and backoff for jobs that should keep going.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

use crate::job::{run, Progress, RepError, Spec};
use crate::Transport;

/// `_scheduler/docs` states.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobState {
    Running,
    Crashing,
    Completed,
    Failed,
}

impl JobState {
    pub fn name(self) -> &'static str {
        match self {
            JobState::Running => "running",
            JobState::Crashing => "crashing",
            JobState::Completed => "completed",
            JobState::Failed => "failed",
        }
    }
}

/// A job as the scheduler endpoints show it.
#[derive(Clone)]
pub struct JobInfo {
    pub id: String,
    /// For `_replicator` documents: the database and the document.
    pub doc: Option<(String, String)>,
    pub source: String,
    pub target: String,
    pub continuous: bool,
    pub user: Option<String>,
    pub state: JobState,
    pub error: Option<String>,
    pub error_count: u64,
    pub started_on: u64,
    pub updated_on: u64,
    pub progress: Arc<Progress>,
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

impl JobInfo {
    /// An `_active_tasks` entry.
    pub fn task_json(&self, pid: &str) -> Value {
        let mut m = self.progress.stats.lock().expect("lock").to_json();
        m.insert("type".into(), json!("replication"));
        m.insert("replication_id".into(), json!(self.id));
        m.insert("doc_id".into(), json!(self.doc.as_ref().map(|d| d.1.clone())));
        m.insert("database".into(), json!(self.doc.as_ref().map(|d| d.0.clone())));
        m.insert("node".into(), json!("loungedb@localhost"));
        m.insert("pid".into(), json!(pid));
        m.insert("source".into(), json!(self.source));
        m.insert("target".into(), json!(self.target));
        m.insert("continuous".into(), json!(self.continuous));
        m.insert("user".into(), json!(self.user));
        m.insert("started_on".into(), json!(self.started_on));
        m.insert("updated_on".into(), json!(self.updated_on));
        let seq = self.progress.source_seq.lock().expect("lock").clone();
        // the source sequence everything before is replicated (couch_replicator's through_seq)
        m.insert("through_seq".into(), seq.clone());
        m.insert("source_seq".into(), seq);
        m.insert(
            "checkpointed_source_seq".into(),
            self.progress.checkpointed_seq.lock().expect("lock").clone(),
        );
        Value::Object(m)
    }
}

struct Entry {
    info: JobInfo,
    task: Option<tokio::task::AbortHandle>,
}

/// The replications of a server.
#[derive(Default)]
pub struct Scheduler {
    jobs: Arc<Mutex<HashMap<String, Entry>>>,
}

/// Called once with a job's outcome (not when it is cancelled).
pub type Done = Box<dyn FnOnce(Result<Value, RepError>) + Send>;

/// How a job is started.
pub struct Start {
    pub id: String,
    pub doc: Option<(String, String)>,
    pub source: Arc<dyn Transport>,
    pub target: Arc<dyn Transport>,
    pub spec: Spec,
    pub user: Option<String>,
    /// Retry failures that may pass (continuous and document jobs), with backoff.
    pub retry: bool,
    pub done: Done,
}

impl Scheduler {
    pub fn new() -> Scheduler {
        Scheduler::default()
    }

    /// Whether a job of this id is running.
    pub fn running(&self, id: &str) -> bool {
        self.jobs
            .lock()
            .expect("lock")
            .get(id)
            .is_some_and(|e| matches!(e.info.state, JobState::Running | JobState::Crashing))
    }

    /// Starts a job; `false` (and nothing started) when one of this id is already running.
    pub fn start(&self, s: Start) -> bool {
        let mut jobs = self.jobs.lock().expect("lock");
        if jobs
            .get(&s.id)
            .is_some_and(|e| matches!(e.info.state, JobState::Running | JobState::Crashing))
        {
            return false;
        }
        let progress = Arc::new(Progress::default());
        let info = JobInfo {
            id: s.id.clone(),
            doc: s.doc.clone(),
            source: s.source.display(),
            target: s.target.display(),
            continuous: s.spec.continuous,
            user: s.user.clone(),
            state: JobState::Running,
            error: None,
            error_count: 0,
            started_on: now(),
            updated_on: now(),
            progress: progress.clone(),
        };
        let table = self.jobs.clone();
        let id = s.id.clone();
        let Start {
            source,
            target,
            spec,
            retry,
            done,
            ..
        } = s;
        let task = tokio::spawn(async move {
            let mut failures = 0u32;
            let outcome = loop {
                let r = run(&*source, &*target, &id, &spec, &progress).await;
                match r {
                    Err(RepError::Cancelled) => return,
                    Err(e) if retry && e.transient() => {
                        failures += 1;
                        if let Some(en) = table.lock().expect("lock").get_mut(&id) {
                            en.info.state = JobState::Crashing;
                            en.info.error = Some(e.to_string());
                            en.info.error_count = failures as u64;
                            en.info.updated_on = now();
                        }
                        let wait = Duration::from_millis(500u64 << failures.min(7)).min(Duration::from_secs(60));
                        tokio::time::sleep(wait).await;
                        if progress.cancel.load(Ordering::Relaxed) {
                            return;
                        }
                        if let Some(en) = table.lock().expect("lock").get_mut(&id) {
                            en.info.state = JobState::Running;
                        }
                    }
                    r => break r,
                }
            };
            if let Some(en) = table.lock().expect("lock").get_mut(&id) {
                en.info.state = if outcome.is_ok() {
                    JobState::Completed
                } else {
                    JobState::Failed
                };
                en.info.error = outcome.as_ref().err().map(ToString::to_string);
                en.info.updated_on = now();
                en.task = None;
            }
            done(outcome);
        });
        jobs.insert(
            s.id,
            Entry {
                info,
                task: Some(task.abort_handle()),
            },
        );
        true
    }

    /// Stops a job and forgets it; `false` when there is none.
    pub fn cancel(&self, id: &str) -> bool {
        match self.jobs.lock().expect("lock").remove(id) {
            Some(e) => {
                e.info.progress.cancel.store(true, Ordering::Relaxed);
                if let Some(t) = e.task {
                    t.abort();
                }
                true
            }
            None => false,
        }
    }

    /// Forgets a finished job.
    pub fn forget(&self, id: &str) {
        let mut jobs = self.jobs.lock().expect("lock");
        if jobs.get(id).is_some_and(|e| e.task.is_none()) {
            jobs.remove(id);
        }
    }

    /// The jobs, by id.
    pub fn jobs(&self) -> Vec<JobInfo> {
        let mut v: Vec<JobInfo> = self
            .jobs
            .lock()
            .expect("lock")
            .values()
            .map(|e| e.info.clone())
            .collect();
        v.sort_by(|a, b| a.id.cmp(&b.id));
        v
    }

    /// The job of a `_replicator` document.
    pub fn by_doc(&self, db: &str, doc: &str) -> Option<JobInfo> {
        self.jobs
            .lock()
            .expect("lock")
            .values()
            .find(|e| e.info.doc.as_ref().is_some_and(|(d, i)| d == db && i == doc))
            .map(|e| e.info.clone())
    }
}

impl Drop for Scheduler {
    fn drop(&mut self) {
        if let Ok(jobs) = self.jobs.lock() {
            for e in jobs.values() {
                if let Some(t) = &e.task {
                    t.abort();
                }
            }
        }
    }
}
