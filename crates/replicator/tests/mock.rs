//! The replication loop against scripted endpoints: fallbacks, refusals and the scheduler.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use lounge_replicator::{run, BoxFuture, JobState, Progress, RepError, Response, Scheduler, Spec, Start, Transport};
use serde_json::{json, Value};

type Handler = dyn Fn(&str, &str, Option<&Value>) -> (u16, Value) + Send + Sync;

/// An endpoint that answers by a function, recording each request.
struct Mock {
    name: &'static str,
    f: Box<Handler>,
    log: Mutex<Vec<(String, String, Option<Value>)>>,
}

impl Mock {
    fn new(
        name: &'static str,
        f: impl Fn(&str, &str, Option<&Value>) -> (u16, Value) + Send + Sync + 'static,
    ) -> Arc<Mock> {
        Arc::new(Mock {
            name,
            f: Box::new(f),
            log: Mutex::new(Vec::new()),
        })
    }

    fn requests(&self, prefix: &str) -> Vec<(String, String, Option<Value>)> {
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.1.starts_with(prefix))
            .cloned()
            .collect()
    }
}

impl Transport for Mock {
    fn request<'a>(
        &'a self,
        method: &'a str,
        path: &'a str,
        body: Option<Vec<u8>>,
    ) -> BoxFuture<'a, Result<Response, RepError>> {
        Box::pin(async move {
            let body: Option<Value> = body.map(|b| serde_json::from_slice(&b).unwrap());
            self.log
                .lock()
                .unwrap()
                .push((method.to_string(), path.to_string(), body.clone()));
            let (status, v) = (self.f)(method, path, body.as_ref());
            Ok(Response {
                status,
                body: v.to_string().into_bytes(),
            })
        })
    }

    fn display(&self) -> String {
        self.name.into()
    }
}

/// A source with two changes, no _bulk_get, and documents by open_revs.
fn source(local_put: u16) -> Arc<Mock> {
    Mock::new("src", move |m, p, _| match (m, p) {
        ("GET", "") => (200, json!({"db_name": "src"})),
        ("GET", p) if p.starts_with("/_local/") => (404, json!({"error": "not_found"})),
        ("PUT", p) if p.starts_with("/_local/") => (local_put, json!({"ok": true, "rev": "0-1"})),
        (_, p) if p.starts_with("/_changes") => {
            if p.contains("since=0&") || p.contains("since=5&") {
                (
                    200,
                    json!({"results": [
                    {"seq": 6, "id": "a", "changes": [{"rev": "2-b"}]},
                    {"seq": 7, "id": "b", "changes": [{"rev": "1-c"}]},
                    {"seq": 8}
                ], "last_seq": 8, "pending": 0}),
                )
            } else {
                (200, json!({"results": [], "last_seq": 8, "pending": 0}))
            }
        }
        ("POST", p) if p.starts_with("/_bulk_get") => (404, json!({"error": "not_found"})),
        ("GET", p) if p.starts_with("/a?") => (200, json!([{"ok": {"_id": "a", "_rev": "2-b"}}, {"missing": "2-x"}])),
        ("GET", p) if p.starts_with("/b?") => (200, json!([{"ok": {"_id": "b", "_rev": "1-c"}}])),
        _ => (500, json!({"error": "unexpected", "reason": p})),
    })
}

fn target(bulk_docs: u16) -> Arc<Mock> {
    Mock::new("tgt", move |m, p, _| match (m, p) {
        ("GET", "") => (200, json!({"db_name": "tgt"})),
        ("GET", p) if p.starts_with("/_local/") => (404, json!({})),
        ("PUT", p) if p.starts_with("/_local/") => (201, json!({"ok": true, "rev": "0-1"})),
        ("POST", "/_revs_diff") => (
            200,
            json!({
                "a": {"missing": ["2-b"], "possible_ancestors": ["1-a"]},
                "b": {"missing": []}
            }),
        ),
        ("POST", "/_bulk_docs") => (bulk_docs, json!([{"id": "a", "error": "forbidden"}])),
        _ => (500, json!({"reason": p})),
    })
}

fn spec() -> Spec {
    Spec::from_json(json!({"winning_revs_only": true, "since_seq": 5}).as_object().unwrap()).unwrap()
}

#[tokio::test]
async fn open_revs_fallback() {
    let (src, tgt) = (source(403), target(201));
    let p = Progress::default();
    let r = run(&*src, &*tgt, "rid", &spec(), &p).await.unwrap();
    assert_eq!(r["ok"], true);
    // winning revisions only, from since_seq
    assert!(src.requests("/_changes")[0].1.contains("style=main_only&since=5&"));
    // a's revision fetched by open_revs, with its possible ancestors
    let get = src.requests("/a?");
    assert!(get[0].1.contains("atts_since="), "{get:?}");
    let s = p.stats.lock().unwrap().clone();
    assert_eq!((s.missing_checked, s.missing_found, s.docs_read), (2, 1, 1));
    assert_eq!((s.docs_written, s.doc_write_failures), (0, 1));
    // the source refused its checkpoint: only the target has one
    assert_eq!(tgt.requests("/_local/").iter().filter(|r| r.0 == "PUT").count(), 1);
}

fn with(base: Arc<Mock>, method: &'static str, prefix: &'static str, status: u16) -> Arc<Mock> {
    let name = base.name;
    Mock::new(name, move |m, p, b| {
        if m == method && p.starts_with(prefix) {
            return (status, json!({"error": "x", "reason": "scripted"}));
        }
        (base.f)(m, p, b)
    })
}

#[tokio::test]
async fn refusals() {
    let plain = Spec::default();
    let cases: Vec<(Arc<Mock>, Arc<Mock>, Spec, (&str, u16))> = vec![
        (
            with(source(201), "GET", "/_changes", 500),
            target(201),
            plain.clone(),
            ("replication_failed", 500),
        ),
        (
            with(source(201), "POST", "/_bulk_get", 500),
            target(201),
            plain.clone(),
            ("replication_failed", 500),
        ),
        (
            with(source(201), "GET", "/a?", 404),
            target(201),
            plain.clone(),
            ("db_not_found", 404),
        ),
        (
            source(201),
            with(target(201), "POST", "/_revs_diff", 401),
            plain.clone(),
            ("unauthorized", 401),
        ),
        (source(201), target(500), plain.clone(), ("replication_failed", 500)),
        (
            source(201),
            with(target(201), "PUT", "/_local/", 500),
            plain.clone(),
            ("replication_failed", 500),
        ),
        (
            source(201),
            with(target(201), "GET", "", 404),
            Spec {
                create_target: true,
                ..plain.clone()
            },
            ("replication_failed", 500),
        ),
        (
            source(201),
            with(target(201), "GET", "", 404),
            plain.clone(),
            ("db_not_found", 404),
        ),
    ];
    for (i, (src, tgt, spec, want)) in cases.into_iter().enumerate() {
        // make create_target's PUT fail too
        let tgt = if spec.create_target {
            with(tgt, "PUT", "", 500)
        } else {
            tgt
        };
        let e = run(&*src, &*tgt, "rid", &spec, &Progress::default()).await.unwrap_err();
        assert_eq!(e.error(), want, "case {i}: {e}");
    }
    let p = Progress::default();
    p.cancel.store(true, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        run(&*source(201), &*target(201), "rid", &plain, &p).await.unwrap_err(),
        RepError::Cancelled
    );
}

async fn until(mut f: impl FnMut() -> bool) {
    for _ in 0..400 {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out");
}

#[tokio::test]
async fn scheduler_retries_and_finishes() {
    let s = Scheduler::new();
    let done = Arc::new(Mutex::new(Vec::new()));
    let d = done.clone();
    // a source that is down: the job keeps retrying
    let down = Mock::new("down", |_, _, _| (500, json!({})));
    assert!(s.start(Start {
        id: "j1".into(),
        doc: Some(("_replicator".into(), "doc1".into())),
        source: down,
        target: target(201),
        spec: Spec::default(),
        user: Some("u".into()),
        retry: true,
        done: Box::new(move |r| d.lock().unwrap().push(r.is_ok())),
    }));
    until(|| s.jobs().iter().any(|j| j.state == JobState::Crashing)).await;
    let j = s.by_doc("_replicator", "doc1").unwrap();
    assert!(j.error.is_some() && j.error_count >= 1);
    assert_eq!(j.task_json("<0.1.0>")["doc_id"], "doc1");
    assert!(s.running("j1"));
    assert!(s.cancel("j1"));
    assert!(!s.cancel("j1"));
    // one that finishes
    let d = done.clone();
    assert!(s.start(Start {
        id: "j2".into(),
        doc: None,
        source: source(201),
        target: target(201),
        spec: Spec::default(),
        user: None,
        retry: false,
        done: Box::new(move |r| d.lock().unwrap().push(r.is_ok())),
    }));
    until(|| done.lock().unwrap().len() == 1).await;
    until(|| s.jobs().iter().any(|j| j.state == JobState::Completed)).await;
    assert_eq!(JobState::Completed.name(), "completed");
    assert!(!s.running("j2"));
    s.forget("j2");
    assert!(s.jobs().is_empty());
    // one that fails for good
    let d = done.clone();
    s.start(Start {
        id: "j3".into(),
        doc: None,
        source: Mock::new("bad", |_, _, _| (401, json!({}))),
        target: target(201),
        spec: Spec::default(),
        user: None,
        retry: true,
        done: Box::new(move |r| d.lock().unwrap().push(r.is_ok())),
    });
    until(|| done.lock().unwrap().len() == 2).await;
    assert_eq!(*done.lock().unwrap(), vec![true, false]);
    until(|| s.jobs().iter().any(|j| j.state == JobState::Failed)).await;
    for st in [JobState::Running, JobState::Crashing, JobState::Failed] {
        assert!(!st.name().is_empty());
    }
    drop(s);
}
