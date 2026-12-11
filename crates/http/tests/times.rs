//! LoungeDB's document times: `_times` (created, modified) on request, `time` in `_changes`,
//! `since_time`, and times kept by replication between LoungeDB databases.

use std::time::Duration;

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use lounge_http::{router, Couch};
use serde_json::{json, Value};
use tower::ServiceExt;

struct T {
    app: axum::Router,
}

impl T {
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
}

fn ms(v: &Value) -> u64 {
    lounge_db::time::parse(v.as_str().unwrap_or_else(|| panic!("a time: {v}"))).unwrap()
}

fn now() -> u64 {
    lounge_db::time::now_ms()
}

async fn pause() {
    tokio::time::sleep(Duration::from_millis(15)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn document_and_change_times() {
    let t = T {
        app: router(Couch::in_memory()),
    };
    t.ok("PUT", "/a", None).await;
    let before = now();
    let r1 = t.ok("PUT", "/a/x", Some(json!({"v": 1}))).await["rev"].clone();
    let after = now();
    // not there unless asked for
    assert!(t.ok("GET", "/a/x", None).await.get("_times").is_none());
    let d = t.ok("GET", "/a/x?times=true", None).await;
    let (created, m1) = (ms(&d["_times"]["created"]), ms(&d["_times"]["modified"]));
    assert_eq!(created, m1);
    assert!((before..=after).contains(&created), "{d}");
    assert!(d["_times"]["created"].as_str().unwrap().ends_with('Z'));

    pause().await;
    let mid = now();
    pause().await;
    let r2 = t.ok("PUT", "/a/x", Some(json!({"_rev": r1, "v": 2}))).await["rev"].clone();
    let d = t.ok("GET", "/a/x?times=true", None).await;
    assert_eq!(ms(&d["_times"]["created"]), created);
    let m2 = ms(&d["_times"]["modified"]);
    assert!(m2 > mid, "{d}");
    // an older revision: when it was written
    let old = t
        .ok("GET", &format!("/a/x?rev={}&times=true", r1.as_str().unwrap()), None)
        .await;
    assert_eq!(ms(&old["_times"]["modified"]), m1);
    // `_times` sent with a new edit is passed over: the edit is timed when it is written
    t.ok(
        "PUT",
        "/a/y",
        Some(json!({"_times": {"created": "2001-01-01T00:00:00Z"}, "v": 1})),
    )
    .await;
    let y = t.ok("GET", "/a/y?times=true", None).await;
    assert!(ms(&y["_times"]["created"]) >= mid, "{y}");
    // ... and is not stored in the body
    assert!(t.ok("GET", "/a/y", None).await.get("_times").is_none());

    // a replicated revision keeps the times it brings
    t.ok(
        "POST",
        "/a/_bulk_docs",
        Some(json!({"new_edits": false, "docs": [{
            "_id": "old", "_rev": "1-abc", "v": 0,
            "_times": {"created": "2001-02-03T04:05:06.789Z", "modified": "2002-01-01T00:00:00Z"}
        }]})),
    )
    .await;
    let o = t.ok("GET", "/a/old?times=true", None).await;
    assert_eq!(
        o["_times"],
        json!({"created": "2001-02-03T04:05:06.789Z", "modified": "2002-01-01T00:00:00.000Z"})
    );

    // _changes: when each change was written here; since_time
    let c = t.ok("GET", "/a/_changes?times=true", None).await;
    let rows = c["results"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    for r in rows {
        assert!(ms(&r["time"]) >= before, "{r}");
    }
    assert!(t.ok("GET", "/a/_changes", None).await["results"][0]
        .get("time")
        .is_none());
    let iso = lounge_db::time::iso(mid);
    let c = t
        .ok(
            "GET",
            &format!("/a/_changes?since_time={iso}&include_docs=true&times=true"),
            None,
        )
        .await;
    let ids: Vec<&str> = c["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["x", "y", "old"], "{c}");
    assert_eq!(c["results"][0]["doc"]["_rev"], r2);
    assert!(c["results"][0]["doc"]["_times"]["created"].is_string());
    let c = t.ok("GET", "/a/_changes?since_time=2999-01-01", None).await;
    assert_eq!(c["results"].as_array().unwrap().len(), 0);
    assert!(c["last_seq"].is_string());
    assert_eq!(t.call("GET", "/a/_changes?since_time=yesterday", None).await.0, 400);
    // spans back from now
    let c = t.ok("GET", "/a/_changes?since_time=-1h", None).await;
    assert_eq!(c["results"].as_array().unwrap().len(), 3);
    assert_eq!(t.call("GET", "/a/_changes?since_time=2x", None).await.0, 400);

    // listings and _bulk_get
    let all = t.ok("GET", "/a/_all_docs?include_docs=true&times=true", None).await;
    assert!(all["rows"][0]["doc"]["_times"]["modified"].is_string(), "{all}");
    let bg = t
        .ok("POST", "/a/_bulk_get?times=true", Some(json!({"docs": [{"id": "x"}]})))
        .await;
    assert_eq!(ms(&bg["results"][0]["docs"][0]["ok"]["_times"]["modified"]), m2);
    let bg = t.ok("POST", "/a/_bulk_get", Some(json!({"docs": [{"id": "x"}]}))).await;
    assert!(bg["results"][0]["docs"][0]["ok"].get("_times").is_none());

    // a document deleted and written again is created again
    let d = t.ok("GET", "/a/old", None).await;
    t.ok("DELETE", &format!("/a/old?rev={}", d["_rev"].as_str().unwrap()), None)
        .await;
    let back = now();
    t.ok("PUT", "/a/old", Some(json!({"v": 9}))).await;
    let o = t.ok("GET", "/a/old?times=true", None).await;
    assert!(ms(&o["_times"]["created"]) >= back, "{o}");

    // replication between LoungeDB databases keeps the times
    pause().await;
    let v = t
        .ok(
            "POST",
            "/_replicate",
            Some(json!({"source": "a", "target": "b", "create_target": true})),
        )
        .await;
    assert_eq!(v["ok"], true);
    for id in ["x", "y"] {
        let a = t.ok("GET", &format!("/a/{id}?times=true"), None).await;
        let b = t.ok("GET", &format!("/b/{id}?times=true"), None).await;
        assert_eq!(a["_times"], b["_times"], "{id}");
    }
    // the database info says so
    let info = t.ok("GET", "/b", None).await;
    assert_eq!(info["loungedb"]["features"], json!(["times"]));
}
