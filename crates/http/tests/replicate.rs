//! Replication between databases of this server and over HTTP, following CouchDB's
//! replication_test.exs and replicator db tests.

use std::time::Duration;

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use lounge_http::{router, Couch};
use serde_json::{json, Value};
use tower::ServiceExt;

#[derive(Clone)]
struct T {
    app: axum::Router,
}

impl T {
    fn new() -> T {
        T {
            app: router(Couch::in_memory()),
        }
    }

    async fn call(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json")
            .body(body.map_or(Body::empty(), |v| Body::from(v.to_string())))
            .unwrap();
        let resp = self.app.clone().oneshot(req).await.unwrap();
        let status = resp.status().as_u16();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
    }

    async fn ok(&self, method: &str, path: &str, body: Option<Value>) -> Value {
        let (s, v) = self.call(method, path, body).await;
        assert!((200..300).contains(&s), "{method} {path}: {s} {v}");
        v
    }

    /// `_all_docs` with every leaf, as comparable rows.
    async fn snapshot(&self, db: &str) -> Vec<Value> {
        let v = self
            .ok(
                "GET",
                &format!("/{db}/_all_docs?include_docs=true&conflicts=true"),
                None,
            )
            .await;
        v["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                let mut d = r["doc"].clone();
                if let Some(a) = d.get_mut("_attachments").and_then(Value::as_object_mut) {
                    for (_, att) in a.iter_mut() {
                        att.as_object_mut().unwrap().remove("revpos");
                    }
                }
                d
            })
            .collect()
    }
}

async fn seed(t: &T, db: &str) {
    t.ok("PUT", &format!("/{db}"), None).await;
    for i in 0..30 {
        t.ok(
            "PUT",
            &format!("/{db}/doc{i:02}"),
            Some(json!({"n": i, "even": i % 2 == 0})),
        )
        .await;
    }
    // an attachment, a deletion, a design document and a conflict
    t.ok(
        "PUT",
        &format!("/{db}/att"),
        Some(json!({"_attachments": {"a.txt": {"content_type": "text/plain", "data": "aGVsbG8="}}})),
    )
    .await;
    let d = t.ok("GET", &format!("/{db}/doc00"), None).await;
    t.ok(
        "DELETE",
        &format!("/{db}/doc00?rev={}", d["_rev"].as_str().unwrap()),
        None,
    )
    .await;
    t.ok("PUT", &format!("/{db}/_design/d"), Some(json!({"views": {}})))
        .await;
    t.ok(
        "POST",
        &format!("/{db}/_bulk_docs"),
        Some(json!({"new_edits": false, "docs": [{"_id": "doc01", "_rev": "1-ffff", "conflict": true}]})),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_replication_and_checkpoints() {
    let t = T::new();
    seed(&t, "src").await;
    let v = t
        .ok(
            "POST",
            "/_replicate",
            Some(json!({"source": "src", "target": "dst", "create_target": true})),
        )
        .await;
    assert_eq!(v["ok"], true);
    assert_eq!(v["replication_id_version"], 4);
    let h = &v["history"][0];
    assert_eq!(h["docs_written"], 33, "{v}");
    assert_eq!(h["doc_write_failures"], 0);
    assert_eq!(t.snapshot("src").await, t.snapshot("dst").await);
    let (_, c) = t.call("GET", "/dst/doc01?conflicts=true", None).await;
    assert_eq!(c["_conflicts"].as_array().unwrap().len(), 1);
    let (s, _) = t.call("GET", "/dst/doc00", None).await;
    assert_eq!(s, 404);
    // the checkpoints agree: a second run starts where the first stopped (the same options
    // make the same replication id; create_target is one of them, as in CouchDB)
    let again = t
        .ok(
            "POST",
            "/_replicate",
            Some(json!({"source": "src", "target": "dst", "create_target": true})),
        )
        .await;
    // nothing new: the last checkpoint, marked no_changes
    assert_eq!(again["no_changes"], true, "{again}");
    assert_eq!(again["source_last_seq"], v["source_last_seq"]);
    assert_eq!(again["history"].as_array().unwrap().len(), 1);
    // new changes only
    t.ok("PUT", "/src/late", Some(json!({"late": true}))).await;
    let third = t
        .ok(
            "POST",
            "/_replicate",
            Some(json!({"source": "src", "target": "dst", "create_target": true})),
        )
        .await;
    // the counts go on from the last session's, as CouchDB's do
    assert_eq!(third["history"][0]["start_last_seq"], v["source_last_seq"]);
    assert_eq!(third["history"][0]["docs_written"], 34);
    assert_eq!(third["history"].as_array().unwrap().len(), 2);
    // a missing source or target
    let (s, v) = t
        .call("POST", "/_replicate", Some(json!({"source": "nope", "target": "dst"})))
        .await;
    assert_eq!((s, v["error"].as_str()), (404, Some("db_not_found")));
    let (s, _) = t
        .call("POST", "/_replicate", Some(json!({"source": "src", "target": "nope"})))
        .await;
    assert_eq!(s, 404);
    let (s, _) = t.call("POST", "/_replicate", Some(json!({"source": "src"}))).await;
    assert_eq!(s, 400);
    let (s, _) = t.call("GET", "/_replicate", None).await;
    assert_eq!(s, 405);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn filtered_replication() {
    let t = T::new();
    seed(&t, "src").await;
    t.ok(
        "POST",
        "/_replicate",
        Some(json!({"source": "src", "target": "ids", "create_target": true, "doc_ids": ["doc03", "att"]})),
    )
    .await;
    let v = t.ok("GET", "/ids/_all_docs", None).await;
    let ids: Vec<&str> = v["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["att", "doc03"]);
    assert_eq!(t.ok("GET", "/ids/att/a.txt", None).await, Value::Null);
    t.ok(
        "POST",
        "/_replicate",
        Some(json!({"source": "src", "target": "sel", "create_target": true, "selector": {"even": true}})),
    )
    .await;
    let v = t.ok("GET", "/sel/_all_docs", None).await;
    assert_eq!(v["total_rows"], 14, "{v}"); // doc02..doc28, doc00 deleted
                                            // a design-document filter with query parameters
    t.ok(
        "PUT",
        "/src/_design/f",
        Some(json!({"filters": {"big": "function(doc, req) { return doc.n >= Number(req.query.min); }"}})),
    )
    .await;
    t.ok(
        "POST",
        "/_replicate",
        Some(json!({"source": "src", "target": "flt", "create_target": true,
                    "filter": "f/big", "query_params": {"min": "25"}})),
    )
    .await;
    let v = t.ok("GET", "/flt/_all_docs", None).await;
    assert_eq!(v["total_rows"], 5);
}

async fn eventually(mut f: impl AsyncFnMut() -> bool) {
    for _ in 0..200 {
        if f().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn continuous_and_cancel() {
    let t = T::new();
    t.ok("PUT", "/a", None).await;
    t.ok("PUT", "/b", None).await;
    let rep = json!({"source": "a", "target": "b", "continuous": true});
    let v = t.ok("POST", "/_replicate", Some(rep.clone())).await;
    let id = v["_local_id"].as_str().unwrap().to_string();
    assert!(id.ends_with("+continuous"));
    let tasks = t.ok("GET", "/_active_tasks", None).await;
    assert_eq!(tasks[0]["type"], "replication");
    assert_eq!(tasks[0]["replication_id"], id);
    let jobs = t.ok("GET", "/_scheduler/jobs", None).await;
    assert_eq!(jobs["total_rows"], 1);
    assert_eq!(
        t.ok("GET", &format!("/_scheduler/jobs/{}", id.replace('+', "%2B")), None)
            .await["id"],
        id
    );
    t.ok("PUT", "/a/x", Some(json!({"v": 1}))).await;
    let tt = t.clone();
    eventually(async || tt.call("GET", "/b/x", None).await.0 == 200).await;
    t.ok("PUT", "/a/y", Some(json!({"v": 2}))).await;
    eventually(async || tt.call("GET", "/b/y", None).await.0 == 200).await;
    // cancel by the same request, or by id
    let mut cancel = rep.clone();
    cancel["cancel"] = json!(true);
    assert_eq!(t.ok("POST", "/_replicate", Some(cancel.clone())).await["ok"], true);
    let (s, _) = t.call("POST", "/_replicate", Some(cancel)).await;
    assert_eq!(s, 404);
    let tasks = t.ok("GET", "/_active_tasks", None).await;
    assert_eq!(tasks, json!([]));
    let (s, _) = t.call("GET", "/_scheduler/jobs/nope", None).await;
    assert_eq!(s, 404);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicator_documents() {
    let t = T::new();
    seed(&t, "src").await;
    t.ok("PUT", "/_replicator", None).await;
    t.ok(
        "PUT",
        "/_replicator/r1",
        Some(json!({"source": "src", "target": "out", "create_target": true})),
    )
    .await;
    let tt = t.clone();
    eventually(async || tt.call("GET", "/_replicator/r1", None).await.1["_replication_state"] == "completed").await;
    let d = t.ok("GET", "/_replicator/r1", None).await;
    assert_eq!(d["_replication_stats"]["docs_written"], 33, "{d}");
    assert_eq!(t.snapshot("src").await, t.snapshot("out").await);
    let docs = t.ok("GET", "/_scheduler/docs", None).await;
    assert_eq!(docs["docs"][0]["doc_id"], "r1");
    assert_eq!(docs["docs"][0]["state"], "completed");
    let one = t.ok("GET", "/_scheduler/docs/_replicator/r1", None).await;
    assert_eq!(one["database"], "_replicator");
    let (s, _) = t.call("GET", "/_scheduler/docs/_replicator/zz", None).await;
    assert_eq!(s, 404);
    // a bad document fails at once
    t.ok("PUT", "/_replicator/bad", Some(json!({"source": "src"}))).await;
    eventually(async || tt.call("GET", "/_replicator/bad", None).await.1["_replication_state"] == "failed").await;
    // a continuous one runs until its document goes
    let d = t
        .ok(
            "PUT",
            "/_replicator/c",
            Some(json!({"source": "src", "target": "out2", "create_target": true, "continuous": true})),
        )
        .await;
    eventually(async || tt.call("GET", "/out2/doc05", None).await.0 == 200).await;
    assert_eq!(t.ok("GET", "/_active_tasks", None).await.as_array().unwrap().len(), 1);
    t.ok(
        "DELETE",
        &format!("/_replicator/c?rev={}", d["rev"].as_str().unwrap()),
        None,
    )
    .await;
    eventually(async || tt.ok("GET", "/_active_tasks", None).await == json!([])).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn over_http() {
    // a second server on a real socket
    let remote = Couch::new(lounge_http::Config {
        admins: vec![("adm".into(), "pw".into())],
        ..Default::default()
    })
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router(remote)).await.unwrap() });
    let t = T::new();
    seed(&t, "src").await;
    let url = format!("http://adm:pw@{addr}/remote");
    let v = t
        .ok(
            "POST",
            "/_replicate",
            Some(json!({"source": "src", "target": url, "create_target": true})),
        )
        .await;
    assert_eq!(v["history"][0]["docs_written"], 33);
    // and back, with credentials in an object
    let src = json!({"url": format!("http://{addr}/remote"), "auth": {"basic": {"username": "adm", "password": "pw"}}});
    let v = t
        .ok(
            "POST",
            "/_replicate",
            Some(json!({"source": src, "target": "back", "create_target": true})),
        )
        .await;
    assert_eq!(v["history"][0]["docs_written"], 33);
    assert_eq!(t.snapshot("src").await, t.snapshot("back").await);
    // wrong credentials
    let (s, v) = t
        .call(
            "POST",
            "/_replicate",
            Some(json!({"source": format!("http://adm:no@{addr}/remote"), "target": "back"})),
        )
        .await;
    assert_eq!(s, 401, "{v}");
    // nobody listening
    let (s, _) = t
        .call(
            "POST",
            "/_replicate",
            Some(json!({"source": "http://127.0.0.1:1/x", "target": "back"})),
        )
        .await;
    assert_eq!(s, 500);
}
