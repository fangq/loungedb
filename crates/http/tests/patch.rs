//! Writing part of a document: `PATCH` (JSON Patch, JSON Merge Patch) and `_jpath` writes.

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use lounge_http::{router, Couch};
use serde_json::{json, Value};
use tower::ServiceExt;

async fn send(app: &axum::Router, method: &str, path: &str, ct: &str, body: Option<Value>) -> (u16, Value) {
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", ct)
        .body(body.map_or(Body::empty(), |v| Body::from(v.to_string())))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let s = resp.status().as_u16();
    let b = resp.into_body().collect().await.unwrap().to_bytes();
    (s, serde_json::from_slice(&b).unwrap_or(Value::Null))
}

async fn call(app: &axum::Router, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
    send(app, method, path, "application/json", body).await
}

async fn setup() -> axum::Router {
    let app = router(Couch::in_memory());
    call(&app, "PUT", "/db", None).await;
    let (s, _) = call(
        &app,
        "PUT",
        "/db/ds1",
        Some(json!({
            "meta": {"name": "BART", "subjects": 16},
            "tags": ["mri", "risk"],
            "_attachments": {"README": {"content_type": "text/plain", "data": "aGVsbG8="}}
        })),
    )
    .await;
    assert_eq!(s, 201);
    app
}

#[tokio::test]
async fn json_patch_and_merge_patch() {
    let app = setup().await;
    let (_, d) = call(&app, "GET", "/db/ds1", None).await;
    let rev = d["_rev"].as_str().unwrap().to_string();
    let (s, v) = send(
        &app,
        "PATCH",
        &format!("/db/ds1?rev={rev}"),
        "application/json-patch+json",
        Some(json!([
            {"op": "test", "path": "/meta/subjects", "value": 16},
            {"op": "replace", "path": "/meta/subjects", "value": 17},
            {"op": "add", "path": "/tags/-", "value": "bold"},
            {"op": "incr", "path": "/views", "value": 1}
        ])),
    )
    .await;
    assert_eq!(s, 201, "{v}");
    assert!(v["rev"].as_str().unwrap().starts_with("2-"));
    let (_, d) = call(&app, "GET", "/db/ds1", None).await;
    assert_eq!(d["meta"], json!({"name": "BART", "subjects": 17}));
    assert_eq!(d["tags"], json!(["mri", "risk", "bold"]));
    assert_eq!(d["views"], 1);
    // the attachment stays
    assert_eq!(d["_attachments"]["README"]["length"], 5);
    // the old revision again: a conflict
    let (s, _) = send(
        &app,
        "PATCH",
        &format!("/db/ds1?rev={rev}"),
        "application/json-patch+json",
        Some(json!([{"op": "remove", "path": "/tags"}])),
    )
    .await;
    assert_eq!(s, 409);
    // a failed test changes nothing
    let (s, v) = send(
        &app,
        "PATCH",
        "/db/ds1",
        "application/json-patch+json",
        Some(json!([{"op": "remove", "path": "/tags"}, {"op": "test", "path": "/meta/name", "value": "x"}])),
    )
    .await;
    assert_eq!((s, v["error"].as_str()), (412, Some("test_failed")));
    let (_, d) = call(&app, "GET", "/db/ds1", None).await;
    assert!(d["_rev"].as_str().unwrap().starts_with("2-"));
    // a merge patch, without a revision: applied to the current one
    let (s, _) = send(
        &app,
        "PATCH",
        "/db/ds1",
        "application/merge-patch+json",
        Some(json!({"meta": {"subjects": null, "site": "Stanford"}, "tags": ["a"]})),
    )
    .await;
    assert_eq!(s, 201);
    let (_, d) = call(&app, "GET", "/db/ds1", None).await;
    assert_eq!(d["meta"], json!({"name": "BART", "site": "Stanford"}));
    assert_eq!(d["tags"], json!(["a"]));
    // the document's own members are not patched
    let (s, v) = call(&app, "PATCH", "/db/ds1", Some(json!({"_deleted": true}))).await;
    assert_eq!((s, v["error"].as_str()), (400, Some("doc_validation")));
    let (s, _) = call(&app, "PATCH", "/db/missing", Some(json!({"a": 1}))).await;
    assert_eq!(s, 404);
}

#[tokio::test]
async fn jpath_writes() {
    let app = setup().await;
    let (s, _) = call(&app, "PUT", "/db/ds1/_jpath/$.meta.subjects", Some(json!(20))).await;
    assert_eq!(s, 201);
    let (s, _) = call(&app, "PUT", "/db/ds1/_jpath/$.tags[1]", Some(json!("gamble"))).await;
    assert_eq!(s, 201);
    let (s, _) = call(&app, "PUT", "/db/ds1/_jpath/$.a.b.c", Some(json!(true))).await;
    assert_eq!(s, 409);
    let (s, _) = call(&app, "PUT", "/db/ds1/_jpath/$.a.b.c?create=true", Some(json!(true))).await;
    assert_eq!(s, 201);
    let (s, _) = call(&app, "DELETE", "/db/ds1/_jpath/$.meta.name", None).await;
    assert_eq!(s, 201);
    let (_, d) = call(&app, "GET", "/db/ds1", None).await;
    assert_eq!(d["meta"], json!({"subjects": 20}));
    assert_eq!(d["tags"], json!(["mri", "gamble"]));
    assert_eq!(d["a"], json!({"b": {"c": true}}));
    let (_, v) = call(&app, "GET", "/db/ds1/_jpath/$.meta.subjects", None).await;
    assert_eq!(v, json!(20));
}

#[tokio::test]
async fn validation_and_races() {
    let app = setup().await;
    let (s, _) = call(
        &app,
        "PUT",
        "/db/_design/v",
        Some(json!({"validate_doc_update": "function(n, o) { if (n.meta && typeof n.meta.subjects !== 'number') throw({forbidden: 'subjects must be a number'}); }"})),
    )
    .await;
    assert_eq!(s, 201);
    let (s, v) = call(&app, "PATCH", "/db/ds1", Some(json!({"meta": {"subjects": "many"}}))).await;
    assert_eq!((s, v["error"].as_str()), (403, Some("forbidden")));
    // increments without a revision, all at once: none lost
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let app = app.clone();
        tasks.push(tokio::spawn(async move {
            for _ in 0..5 {
                let (s, v) = send(
                    &app,
                    "PATCH",
                    "/db/ds1",
                    "application/json-patch+json",
                    Some(json!([{"op": "incr", "path": "/count", "value": 1}])),
                )
                .await;
                assert_eq!(s, 201, "{v}");
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let (_, d) = call(&app, "GET", "/db/ds1", None).await;
    assert_eq!(d["count"], 40);
}
