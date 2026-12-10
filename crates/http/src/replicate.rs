//! Replication endpoints: `POST /_replicate`, the `_replicator` database's documents,
//! `/_scheduler/jobs`, `/_scheduler/docs` and `/_active_tasks` (`couch_replicator_httpd`,
//! `couch_replicator_doc_processor`).
//!
//! A database of this server is an endpoint by its name; it is reached in-process, as the
//! user who asked (`_replicate`), or as an admin (`_replicator` documents, which only admins
//! may write by default). Anything with a scheme is a remote endpoint.

use std::sync::{Arc, OnceLock};

use axum::body::Body;
use axum::http::Method;
use axum::response::Response;
use http_body_util::BodyExt;
use lounge_auth::UserCtx;
use lounge_db::{Doc, UpdateOptions};
use lounge_jvalue::JValue;
use lounge_replicator::{replication_id, BoxFuture, JobInfo, Remote, RepError, Spec, Start, Transport};
use serde_json::{json, Value};

use crate::access;
use crate::couch::Couch;
use crate::util::{json, ApiError, Req};

/// The `_replicator` database.
pub const REPLICATOR_DB: &str = "_replicator";

/// A database of this server, reached through its own router.
struct Local {
    couch: Arc<Couch>,
    db: String,
    user: UserCtx,
}

fn encode_db(name: &str) -> String {
    percent_encoding::utf8_percent_encode(name, percent_encoding::NON_ALPHANUMERIC).to_string()
}

impl Transport for Local {
    fn request<'a>(
        &'a self,
        method: &'a str,
        path: &'a str,
        body: Option<Vec<u8>>,
    ) -> BoxFuture<'a, Result<lounge_replicator::Response, RepError>> {
        self.request_with(method, path, Vec::new(), body)
    }

    fn request_with<'a>(
        &'a self,
        method: &'a str,
        path: &'a str,
        extra: Vec<(String, String)>,
        body: Option<Vec<u8>>,
    ) -> BoxFuture<'a, Result<lounge_replicator::Response, RepError>> {
        Box::pin(async move {
            let uri = format!("/{}{path}", encode_db(&self.db));
            let has = |n: &str| extra.iter().any(|(k, _)| k.eq_ignore_ascii_case(n));
            let mut b = axum::http::Request::builder().method(method).uri(uri);
            if !has("accept") {
                b = b.header("accept", "application/json");
            }
            if body.is_some() && !has("content-type") {
                b = b.header("content-type", "application/json");
            }
            for (k, v) in &extra {
                b = b.header(k.as_str(), v.as_str());
            }
            let req = b
                .body(Body::from(body.unwrap_or_default()))
                .map_err(|e| RepError::Bad(e.to_string()))?;
            let resp = crate::handle_as(self.couch.clone(), req, self.user.clone()).await;
            let status = resp.status().as_u16();
            let body = resp
                .into_body()
                .collect()
                .await
                .map_err(|e| RepError::Http(e.to_string()))?
                .to_bytes()
                .to_vec();
            Ok(lounge_replicator::Response { status, body })
        })
    }

    fn display(&self) -> String {
        self.db.clone()
    }
}

fn client() -> reqwest::Client {
    static C: OnceLock<reqwest::Client> = OnceLock::new();
    C.get_or_init(Remote::client).clone()
}

/// An endpoint from a `source` or `target` member.
fn endpoint(couch: &Arc<Couch>, v: &Value, user: &UserCtx) -> Result<Arc<dyn Transport>, ApiError> {
    let url = match v {
        Value::String(s) => Some(s.as_str()),
        Value::Object(o) => o.get("url").and_then(Value::as_str),
        _ => None,
    };
    match url {
        Some(name) if !name.contains("://") => Ok(Arc::new(Local {
            couch: couch.clone(),
            db: name.trim_end_matches('/').to_string(),
            user: user.clone(),
        })),
        _ => Ok(Arc::new(Remote::from_json(client(), v).map_err(rep_error)?)),
    }
}

fn rep_error(e: RepError) -> ApiError {
    let (error, status) = e.error();
    ApiError::new(status, error, e.to_string())
}

/// A parsed replication request.
struct Plan {
    id: String,
    spec: Spec,
    source: Arc<dyn Transport>,
    target: Arc<dyn Transport>,
}

fn plan(couch: &Arc<Couch>, body: &serde_json::Map<String, Value>, user: &UserCtx) -> Result<Plan, ApiError> {
    let get = |k: &str| {
        body.get(k)
            .filter(|v| !v.is_null())
            .ok_or_else(|| ApiError::bad_request(format!("Replication document must have a `{k}` field")))
    };
    let spec = Spec::from_json(body).map_err(rep_error)?;
    let source = endpoint(couch, get("source")?, user)?;
    let target = endpoint(couch, get("target")?, user)?;
    let id = replication_id(&couch.uuid, &source.display(), &target.display(), &spec);
    Ok(Plan {
        id,
        spec,
        source,
        target,
    })
}

/// `POST /_replicate`.
pub async fn replicate(couch: Arc<Couch>, req: Req) -> Result<Response, ApiError> {
    if req.method != Method::POST {
        return Err(ApiError::method_not_allowed("POST"));
    }
    if req.user.name.is_none() && !req.user.is_admin() {
        return Err(ApiError::new(
            401,
            "unauthorized",
            "You must be logged in to replicate.",
        ));
    }
    let body: Value = serde_json::Value::from(&req.json_body()?);
    let Value::Object(body) = body else {
        return Err(ApiError::bad_request("Request body must be a JSON object"));
    };
    let cancel = matches!(body.get("cancel"), Some(Value::Bool(true)));
    if cancel {
        let id = match body.get("replication_id").and_then(Value::as_str) {
            Some(id) => id.to_string(),
            None => plan(&couch, &body, &req.user)?.id,
        };
        if !couch.replicator.cancel(&id) {
            return Err(ApiError::not_found(format!("Replication `{id}` not found")));
        }
        return Ok(json(200, &JValue::from(json!({"ok": true, "_local_id": id}))));
    }
    let p = plan(&couch, &body, &req.user)?;
    let id = p.id.clone();
    let continuous = p.spec.continuous;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let started = couch.replicator.start(Start {
        id: p.id,
        doc: None,
        source: p.source,
        target: p.target,
        spec: p.spec,
        user: req.user.name.clone(),
        retry: continuous,
        done: Box::new(move |r| {
            let _ = tx.send(r);
        }),
    });
    if continuous {
        return Ok(json(202, &JValue::from(json!({"ok": true, "_local_id": id}))));
    }
    if !started {
        return Err(ApiError::new(
            409,
            "conflict",
            format!("Replication `{id}` is already running"),
        ));
    }
    let outcome = rx
        .await
        .map_err(|_| ApiError::new(500, "replication_failed", "the replication stopped"))?;
    couch.replicator.forget(&id);
    match outcome {
        Ok(mut v) => {
            v["_local_id"] = json!(id);
            Ok(json(200, &JValue::from(v)))
        }
        Err(e) => Err(rep_error(e)),
    }
}

/// Whether a database holds replication documents.
pub fn is_replicator_db(name: &str) -> bool {
    name == REPLICATOR_DB || name.ends_with("/_replicator")
}

fn iso(secs: u64) -> String {
    lounge_replicator::iso8601(secs)
}

/// Writes a document's outcome into it (`_replication_state` and friends).
fn record_state(couch: &Couch, db: &str, doc_id: &str, state: &str, extra: Vec<(&str, Value)>) {
    let Ok(h) = couch.get_db(db) else {
        return;
    };
    let Ok(mut doc) = h.db.get_doc(doc_id, None) else {
        return;
    };
    let rev = doc.rev();
    doc.body.insert("_replication_state".into(), JValue::Str(state.into()));
    doc.body
        .insert("_replication_state_time".into(), JValue::Str(iso(now()).into()));
    for (k, v) in extra {
        doc.body.insert(k.into(), JValue::from(v));
    }
    if let Some(r) = rev {
        doc.revs = lounge_db::Revs {
            start: r.pos,
            ids: vec![r.id],
        };
    }
    if h.db.update_docs(vec![doc], UpdateOptions::default()).is_ok() {
        if let Ok(i) = h.db.info() {
            h.notify(i.update_seq);
        }
    }
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Brings the job of one `_replicator` document in line with it: started, restarted when
/// it changed, stopped when it is gone, nothing when it has finished.
pub fn sync_doc(couch: &Arc<Couch>, db: &str, doc_id: &str) {
    if doc_id.starts_with("_design/") || doc_id.starts_with("_local/") {
        return;
    }
    let current = couch.replicator.by_doc(db, doc_id);
    let doc = couch.get_db(db).ok().and_then(|h| h.db.get_doc(doc_id, None).ok());
    let Some(doc) = doc.filter(|d: &Doc| !d.deleted) else {
        if let Some(j) = current {
            couch.replicator.cancel(&j.id);
        }
        return;
    };
    if matches!(
        doc.body.get("_replication_state").and_then(JValue::as_str),
        Some("completed" | "failed")
    ) {
        return;
    }
    let body = serde_json::Value::from(&JValue::Object(doc.body.clone()));
    let Value::Object(body) = body else {
        return;
    };
    let admin = UserCtx::admin("");
    let p = match plan(couch, &body, &admin) {
        Ok(p) => p,
        Err(e) => {
            record_state(
                couch,
                db,
                doc_id,
                "failed",
                vec![("_replication_state_reason", json!(e.reason))],
            );
            return;
        }
    };
    if let Some(j) = &current {
        if j.id == p.id
            && matches!(
                j.state,
                lounge_replicator::JobState::Running | lounge_replicator::JobState::Crashing
            )
        {
            return;
        }
        couch.replicator.cancel(&j.id);
    }
    let weak = couch.me.clone();
    let (db_s, id_s) = (db.to_string(), doc_id.to_string());
    let continuous = p.spec.continuous;
    couch.replicator.start(Start {
        id: p.id,
        doc: Some((db.to_string(), doc_id.to_string())),
        source: p.source,
        target: p.target,
        spec: p.spec,
        user: None,
        retry: true,
        done: Box::new(move |r| {
            let Some(couch) = weak.upgrade() else {
                return;
            };
            // the state write is a storage call: off the async threads
            tokio::task::spawn_blocking(move || match r {
                Ok(v) if !continuous => {
                    let stats = json!({
                        "docs_read": v["history"][0]["docs_read"],
                        "docs_written": v["history"][0]["docs_written"],
                        "doc_write_failures": v["history"][0]["doc_write_failures"],
                        "missing_revisions_found": v["history"][0]["missing_found"],
                        "revisions_checked": v["history"][0]["missing_checked"],
                    });
                    record_state(&couch, &db_s, &id_s, "completed", vec![("_replication_stats", stats)]);
                }
                Ok(_) => {}
                Err(e) => record_state(
                    &couch,
                    &db_s,
                    &id_s,
                    "failed",
                    vec![("_replication_state_reason", json!(e.to_string()))],
                ),
            });
        }),
    });
}

/// Starts the jobs of every document in the replicator databases (at server start).
pub fn sync_all(couch: &Arc<Couch>) {
    for db in couch.all_dbs() {
        if !is_replicator_db(&db) {
            continue;
        }
        let Ok(h) = couch.get_db(&db) else { continue };
        let Ok(all) = h.db.all_docs(&Default::default()) else {
            continue;
        };
        for row in all.rows {
            sync_doc(couch, &db, &row.id);
        }
    }
}

fn job_json(j: &JobInfo, docs: bool) -> Value {
    let stats = Value::Object(j.progress.stats.lock().expect("lock").to_json());
    let (database, doc_id) = match &j.doc {
        Some((d, i)) => (json!(d), json!(i)),
        None => (Value::Null, Value::Null),
    };
    if docs {
        let info = match &j.error {
            Some(e) => json!({ "error": e }),
            None => stats,
        };
        json!({
            "database": database, "doc_id": doc_id, "id": j.id, "node": "loungedb@localhost",
            "source": j.source, "target": j.target, "state": j.state.name(), "info": info,
            "error_count": j.error_count, "last_updated": iso(j.updated_on), "start_time": iso(j.started_on),
        })
    } else {
        json!({
            "database": database, "doc_id": doc_id, "id": j.id, "pid": format!("<0.{}.0>", j.started_on % 100000),
            "node": "loungedb@localhost", "source": j.source, "target": j.target, "user": j.user,
            "start_time": iso(j.started_on), "info": stats, "history": [
                {"timestamp": iso(j.started_on), "type": "started"}
            ],
        })
    }
}

/// `/_scheduler/jobs`, `/_scheduler/docs[/{db}[/{doc}]]` and `/_active_tasks`.
pub fn scheduler(couch: &Couch, path: &[&str], req: &Req) -> Result<Response, ApiError> {
    if req.method != Method::GET && req.method != Method::HEAD {
        return Err(ApiError::method_not_allowed("GET"));
    }
    access::check_server_admin(req)?;
    let jobs = couch.replicator.jobs();
    let live = |j: &&JobInfo| {
        matches!(
            j.state,
            lounge_replicator::JobState::Running | lounge_replicator::JobState::Crashing
        )
    };
    let v = match path {
        ["_active_tasks"] => Value::Array(
            jobs.iter()
                .filter(live)
                .map(|j| j.task_json(&format!("<0.{}.0>", j.started_on % 100000)))
                .chain(couch.smoosh.tasks_json(&couch.config.node_name))
                .collect(),
        ),
        ["_scheduler", "jobs"] => {
            let list: Vec<Value> = jobs.iter().filter(live).map(|j| job_json(j, false)).collect();
            json!({"total_rows": list.len(), "offset": 0, "jobs": list})
        }
        ["_scheduler", "jobs", id] => match jobs.iter().filter(live).find(|j| j.id == *id) {
            Some(j) => job_json(j, false),
            None => return Err(ApiError::not_found("unknown_job")),
        },
        ["_scheduler", "docs", rest @ ..] => {
            let (db, doc) = match rest {
                [] => (None, None),
                [db] => (Some(db.to_string()), None),
                [db @ .., doc] if !db.is_empty() && is_replicator_db(&db.join("/")) => {
                    (Some(db.join("/")), Some(doc.to_string()))
                }
                _ => (Some(rest.join("/")), None),
            };
            let list: Vec<Value> = jobs
                .iter()
                .filter(|j| j.doc.is_some())
                .filter(|j| db.as_ref().is_none_or(|d| j.doc.as_ref().is_some_and(|(x, _)| x == d)))
                .filter(|j| doc.as_ref().is_none_or(|d| j.doc.as_ref().is_some_and(|(_, x)| x == d)))
                .map(|j| job_json(j, true))
                .collect();
            if doc.is_some() {
                match list.into_iter().next() {
                    Some(v) => v,
                    None => return Err(ApiError::not_found("unknown_job")),
                }
            } else {
                json!({"total_rows": list.len(), "offset": 0, "docs": list})
            }
        }
        _ => return Err(ApiError::not_found("unknown scheduler endpoint")),
    };
    Ok(json(200, &JValue::from(v)))
}

/// After writes to a replicator database: bring its jobs in line.
pub fn after_update(couch: &Couch, db: &str, ids: &[String]) {
    if !is_replicator_db(db) {
        return;
    }
    let Some(me) = couch.me.upgrade() else {
        return;
    };
    for id in ids {
        sync_doc(&me, db, id);
    }
}
