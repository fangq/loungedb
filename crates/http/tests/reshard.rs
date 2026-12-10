//! `/_reshard` on one node: a database of one file split in two while written to, a half
//! split again, jobs stopped and resumed, and what is refused.

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use lounge_http::{router, Config, Couch};
use serde_json::{json, Value};
use tower::ServiceExt;

async fn call(app: &axum::Router, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .body(body.map_or(Body::empty(), |v| Body::from(v.to_string())))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let s = resp.status().as_u16();
    let b = resp.into_body().collect().await.unwrap().to_bytes();
    (s, serde_json::from_slice(&b).unwrap_or(Value::Null))
}

async fn ok(app: &axum::Router, method: &str, path: &str, body: Option<Value>) -> Value {
    let (s, v) = call(app, method, path, body).await;
    assert!((200..300).contains(&s), "{method} {path}: {s} {v}");
    v
}

/// Waits for a job to end; its last state.
async fn wait(app: &axum::Router, id: &str, also: impl Fn(usize) -> Option<Value>, writes: &mut Vec<String>) -> Value {
    for i in 0..600 {
        if let Some(doc) = also(i) {
            let id = doc["_id"].as_str().unwrap().to_string();
            ok(app, "PUT", &format!("/s/{id}"), Some(doc)).await;
            writes.push(id);
        }
        let j = ok(app, "GET", &format!("/_reshard/jobs/{id}"), None).await;
        if j["job_state"] == "completed" || j["job_state"] == "failed" {
            return j;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("job {id} did not end");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn split_a_database_while_writing() {
    let dir = std::env::temp_dir().join(format!("lounge-reshard-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let app = router(
        Couch::new(Config {
            data_dir: Some(dir.clone()),
            ..Default::default()
        })
        .unwrap(),
    );
    ok(&app, "PUT", "/s", None).await;
    let docs: Vec<Value> = (0..300).map(|i| json!({"_id": format!("d{i:03}"), "n": i})).collect();
    ok(&app, "POST", "/s/_bulk_docs", Some(json!({"docs": docs}))).await;
    ok(
        &app,
        "PUT",
        "/s/_design/v",
        Some(json!({"views": {"n": {"map": "function(d) { if (d.n !== undefined) emit(d.n, null); }", "reduce": "_count"}}})),
    )
    .await;
    ok(&app, "PUT", "/s/_local/ck", Some(json!({"at": 1}))).await;
    // one file: one range
    assert_eq!(
        ok(&app, "GET", "/s/_shards", None).await,
        json!({"shards": {"00000000-ffffffff": ["loungedb@localhost"]}})
    );
    // what is refused
    for bad in [
        json!({"type": "merge", "db": "s"}),
        json!({"db": "s"}),
        json!({"type": "split"}),
        json!({"type": "split", "db": "s", "range": "00000000-7fffffff"}),
        json!({"type": "split", "db": "_users"}),
    ] {
        assert_eq!(
            call(&app, "POST", "/_reshard/jobs", Some(bad.clone())).await.0,
            400,
            "{bad}"
        );
    }
    assert_eq!(
        call(
            &app,
            "POST",
            "/_reshard/jobs",
            Some(json!({"type": "split", "db": "nope"}))
        )
        .await
        .0,
        404
    );

    // stopped resharding holds a new job until started again
    ok(
        &app,
        "PUT",
        "/_reshard/state",
        Some(json!({"state": "stopped", "reason": "a test"})),
    )
    .await;
    assert_eq!(
        ok(&app, "GET", "/_reshard/state", None).await,
        json!({"state": "stopped", "reason": "a test"})
    );
    let created = ok(
        &app,
        "POST",
        "/_reshard/jobs",
        Some(json!({"type": "split", "db": "s"})),
    )
    .await;
    let id = created[0]["id"].as_str().unwrap().to_string();
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    let j = ok(&app, "GET", &format!("/_reshard/jobs/{id}"), None).await;
    assert_eq!(
        (j["job_state"].clone(), j["split_state"].clone()),
        (json!("stopped"), json!("new"))
    );
    assert_eq!(ok(&app, "GET", "/_reshard", None).await["stopped"], 1);
    // a second job for the same range is refused while it waits
    assert_eq!(
        call(
            &app,
            "POST",
            "/_reshard/jobs",
            Some(json!({"type": "split", "db": "s"}))
        )
        .await
        .0,
        409
    );
    ok(&app, "PUT", "/_reshard/state", Some(json!({"state": "running"}))).await;
    let mut writes = Vec::new();
    let j = wait(
        &app,
        &id,
        |i| (i < 100).then(|| json!({"_id": format!("w{i:03}"), "n": 1000 + i})),
        &mut writes,
    )
    .await;
    assert_eq!(j["job_state"], "completed", "{j}");
    let kinds: Vec<&str> = j["history"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["type"].as_str().unwrap())
        .collect();
    for step in [
        "new",
        "stopped",
        "running",
        "initial_copy",
        "topoff1",
        "copy_local_docs",
        "update_shardmap",
        "source_delete",
        "completed",
    ] {
        assert!(kinds.contains(&step), "{step} in {kinds:?}");
    }
    let shards = ok(&app, "GET", "/s/_shards", None).await;
    assert_eq!(shards["shards"].as_object().unwrap().len(), 2);
    let info = ok(&app, "GET", "/s", None).await;
    assert_eq!(info["doc_count"], json!(301 + writes.len()));
    assert_eq!(info["cluster"]["q"], 2);
    // the old file is gone
    assert!(!dir.join("s.redb").exists());
    // documents, views, local documents and the feed see everything
    let v = ok(&app, "GET", "/s/_design/v/_view/n", None).await;
    assert_eq!(v["rows"][0]["value"], json!(300 + writes.len()));
    assert_eq!(ok(&app, "GET", "/s/_local/ck", None).await["at"], 1);
    let ch = ok(&app, "GET", "/s/_changes", None).await;
    assert_eq!(ch["results"].as_array().unwrap().len(), 301 + writes.len());
    let first = ok(&app, "GET", "/s/d007", None).await;
    ok(
        &app,
        "PUT",
        "/s/d007",
        Some(json!({"_rev": first["_rev"], "n": 7, "again": true})),
    )
    .await;

    // a half is split again, given as a shard name
    let r = shards["shards"].as_object().unwrap().keys().next().unwrap().clone();
    let created = ok(
        &app,
        "POST",
        "/_reshard/jobs",
        Some(json!({"type": "split", "shard": format!("shards/{r}/s.x")})),
    )
    .await;
    let id2 = created[0]["id"].as_str().unwrap().to_string();
    // stopped by itself, then resumed
    ok(
        &app,
        "PUT",
        &format!("/_reshard/jobs/{id2}/state"),
        Some(json!({"state": "stopped"})),
    )
    .await;
    assert!(ok(&app, "GET", &format!("/_reshard/jobs/{id2}/state"), None).await["state"].is_string());
    ok(
        &app,
        "PUT",
        &format!("/_reshard/jobs/{id2}/state"),
        Some(json!({"state": "running"})),
    )
    .await;
    let mut more = Vec::new();
    let j = wait(&app, &id2, |_| None, &mut more).await;
    assert_eq!(j["job_state"], "completed", "{j}");
    assert_eq!(ok(&app, "GET", "/s", None).await["cluster"]["q"], 3);
    assert_eq!(
        ok(&app, "GET", "/s/_all_docs", None).await["total_rows"],
        json!(301 + writes.len())
    );
    assert_eq!(ok(&app, "GET", "/s/d007", None).await["again"], true);
    let jobs = ok(&app, "GET", "/_reshard/jobs", None).await;
    assert_eq!(jobs["total_rows"], 2);
    ok(&app, "DELETE", &format!("/_reshard/jobs/{id}"), None).await;
    assert_eq!(call(&app, "GET", &format!("/_reshard/jobs/{id}"), None).await.0, 404);
    assert_eq!(ok(&app, "GET", "/_reshard/jobs", None).await["total_rows"], 1);
    // the database deleted: its shards go
    ok(&app, "DELETE", "/s", None).await;
    assert!(std::fs::read_dir(dir.join("shards"))
        .map(|rd| rd
            .flatten()
            .all(|r| std::fs::read_dir(r.path()).map(|d| d.count() == 0).unwrap_or(true)))
        .unwrap_or(true));
    let _ = std::fs::remove_dir_all(&dir);
}
