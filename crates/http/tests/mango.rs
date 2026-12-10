//! Mango (_index, _find, _explain) and _changes filters, after CouchDB's src/mango/test.

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use lounge_http::{router, Couch};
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

async fn setup() -> axum::Router {
    let app = router(Couch::in_memory());
    call(&app, "PUT", "/db", None).await;
    let users = [
        ("alice", 31, "boston", true),
        ("bob", 25, "austin", false),
        ("carol", 42, "boston", true),
        ("dave", 25, "denver", true),
        ("erin", 37, "austin", false),
        ("frank", 50, "boston", false),
    ];
    let docs: Vec<Value> = users
        .iter()
        .map(|(n, a, c, m)| json!({"_id": n, "name": n, "age": a, "city": c, "manager": m, "tags": [c, if *m { "lead" } else { "ic" }]}))
        .collect();
    call(&app, "POST", "/db/_bulk_docs", Some(json!({"docs": docs}))).await;
    app
}

fn names(v: &Value) -> Vec<String> {
    v["docs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["_id"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn indexes_and_find() {
    let app = setup().await;
    let (s, v) = call(
        &app,
        "POST",
        "/db/_index",
        Some(json!({"index": {"fields": ["age"]}, "name": "age-idx", "ddoc": "ages"})),
    )
    .await;
    assert_eq!(
        (s, v["result"].as_str(), v["id"].as_str()),
        (200, Some("created"), Some("_design/ages"))
    );
    let (_, v) = call(
        &app,
        "POST",
        "/db/_index",
        Some(json!({"index": {"fields": ["age"]}, "name": "age-idx", "ddoc": "ages"})),
    )
    .await;
    assert_eq!(v["result"], "exists");
    call(
        &app,
        "POST",
        "/db/_index",
        Some(json!({"index": {"fields": ["city", "age"]}, "name": "city-age"})),
    )
    .await;
    let (_, v) = call(&app, "GET", "/db/_index", None).await;
    assert_eq!(v["total_rows"], 3);
    assert_eq!(v["indexes"][0]["name"], "_all_docs");

    // a range on the indexed field, in index order
    let (s, v) = call(
        &app,
        "POST",
        "/db/_find",
        Some(json!({"selector": {"age": {"$gt": 30}}, "execution_stats": true})),
    )
    .await;
    assert_eq!(s, 200);
    assert_eq!(names(&v), ["alice", "erin", "carol", "frank"]);
    assert!(v.get("warning").is_none());
    assert_eq!(v["execution_stats"]["results_returned"], 4);
    assert_eq!(
        v["execution_stats"]["total_docs_examined"], 4,
        "only the range was read"
    );
    // equality on the first field, range on the second, sorted descending, fields projected
    let (_, v) = call(&app, "POST", "/db/_find", Some(json!({
        "selector": {"city": "boston", "age": {"$gte": 31}}, "sort": [{"city": "desc"}, {"age": "desc"}], "fields": ["name", "age"]}))).await;
    assert_eq!(
        v["docs"],
        json!([{"name": "frank", "age": 50}, {"name": "carol", "age": 42}, {"name": "alice", "age": 31}])
    );
    // more conditions than the index covers are still applied
    let (_, v) = call(
        &app,
        "POST",
        "/db/_find",
        Some(json!({"selector": {"age": {"$lt": 40}, "manager": true, "tags": {"$elemMatch": {"$eq": "lead"}}}})),
    )
    .await;
    assert_eq!(names(&v), ["dave", "alice"]);
    // limit, skip, bookmark
    let (_, p1) = call(
        &app,
        "POST",
        "/db/_find",
        Some(json!({"selector": {"age": {"$gte": 0}}, "limit": 2})),
    )
    .await;
    assert_eq!(names(&p1), ["bob", "dave"]);
    let bm = p1["bookmark"].as_str().unwrap().to_string();
    let (_, p2) = call(
        &app,
        "POST",
        "/db/_find",
        Some(json!({"selector": {"age": {"$gte": 0}}, "limit": 2, "bookmark": bm})),
    )
    .await;
    assert_eq!(names(&p2), ["alice", "erin"]);
    let (_, v) = call(
        &app,
        "POST",
        "/db/_find",
        Some(json!({"selector": {"age": {"$gte": 0}}, "limit": 2, "skip": 3})),
    )
    .await;
    assert_eq!(names(&v), ["erin", "carol"]);
    // explain
    let (_, v) = call(
        &app,
        "POST",
        "/db/_explain",
        Some(json!({"selector": {"city": "austin", "age": {"$lt": 30}}})),
    )
    .await;
    assert_eq!(v["index"]["name"], "city-age");
    assert_eq!(v["mrargs"]["start_key"], json!(["austin"]));
    assert_eq!(v["mrargs"]["end_key"], json!(["austin", 30]));
}

#[tokio::test]
async fn without_an_index() {
    let app = setup().await;
    let (s, v) = call(
        &app,
        "POST",
        "/db/_find",
        Some(json!({"selector": {"name": {"$regex": "^[a-c]"}}})),
    )
    .await;
    assert_eq!(s, 200);
    assert_eq!(names(&v), ["alice", "bob", "carol"]);
    assert!(v["warning"].as_str().unwrap().contains("No matching index"));
    // _id ranges go through _all_docs; sorting by _id needs no index
    let (_, v) = call(
        &app,
        "POST",
        "/db/_find",
        Some(json!({"selector": {"_id": {"$gt": "c"}}, "sort": [{"_id": "desc"}], "limit": 2})),
    )
    .await;
    assert_eq!(names(&v), ["frank", "erin"]);
    let (_, p1) = call(
        &app,
        "POST",
        "/db/_find",
        Some(json!({"selector": {"manager": false}, "limit": 1})),
    )
    .await;
    let (_, p2) = call(
        &app,
        "POST",
        "/db/_find",
        Some(json!({"selector": {"manager": false}, "limit": 5, "bookmark": p1["bookmark"]})),
    )
    .await;
    assert_eq!(
        (names(&p1), names(&p2)),
        (vec!["bob".to_string()], vec!["erin".to_string(), "frank".to_string()])
    );
    // errors
    let (s, v) = call(
        &app,
        "POST",
        "/db/_find",
        Some(json!({"selector": {"age": {"$gt": 1}}, "sort": ["age"]})),
    )
    .await;
    assert_eq!((s, v["error"].as_str()), (400, Some("no_usable_index")));
    assert_eq!(call(&app, "POST", "/db/_find", Some(json!({}))).await.0, 400);
    assert_eq!(
        call(
            &app,
            "POST",
            "/db/_find",
            Some(json!({"selector": {"a": {"$nope": 1}}}))
        )
        .await
        .0,
        400
    );
    assert_eq!(
        call(&app, "POST", "/db/_find", Some(json!({"selector": {}, "limit": -1})))
            .await
            .0,
        400
    );
    assert_eq!(
        call(
            &app,
            "POST",
            "/db/_find",
            Some(json!({"selector": {}, "sort": [{"a": "asc"}, {"b": "desc"}]}))
        )
        .await
        .0,
        400
    );
    assert_eq!(
        call(&app, "POST", "/db/_index", Some(json!({"index": {"fields": []}})))
            .await
            .0,
        400
    );
    assert_eq!(
        call(
            &app,
            "POST",
            "/db/_index",
            Some(json!({"index": {"fields": ["a"]}, "type": "text"}))
        )
        .await
        .0,
        400
    );
}

#[tokio::test]
async fn partial_indexes_and_deletion() {
    let app = setup().await;
    call(&app, "POST", "/db/_index", Some(json!({"index": {"fields": ["age"], "partial_filter_selector": {"manager": true}}, "ddoc": "p", "name": "mgr"}))).await;
    // not chosen without use_index (it may miss documents)
    let (_, v) = call(
        &app,
        "POST",
        "/db/_find",
        Some(json!({"selector": {"age": {"$gt": 0}}})),
    )
    .await;
    assert!(v["warning"].is_string());
    assert_eq!(names(&v).len(), 6);
    let (_, v) = call(
        &app,
        "POST",
        "/db/_find",
        Some(json!({"selector": {"age": {"$gt": 0}}, "use_index": ["p", "mgr"]})),
    )
    .await;
    assert_eq!(names(&v), ["dave", "alice", "carol"]);
    // a use_index that cannot serve the query falls back, with a warning
    let (_, v) = call(
        &app,
        "POST",
        "/db/_find",
        Some(json!({"selector": {"city": "x"}, "use_index": "p"})),
    )
    .await;
    assert!(v["warning"].as_str().unwrap().contains("was not used"));
    assert_eq!(call(&app, "DELETE", "/db/_index/p/json/mgr", None).await.0, 200);
    assert_eq!(call(&app, "DELETE", "/db/_index/p/json/mgr", None).await.0, 404);
    let (_, v) = call(&app, "GET", "/db/_index", None).await;
    assert_eq!(v["total_rows"], 1);
}

#[tokio::test]
async fn changes_filters() {
    let app = setup().await;
    let ids = |v: &Value| {
        v["results"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["id"].as_str().unwrap().to_string())
            .collect::<Vec<_>>()
    };
    let (_, v) = call(
        &app,
        "POST",
        "/db/_changes?filter=_selector",
        Some(json!({"selector": {"city": "austin"}})),
    )
    .await;
    // (a feed of several shards lists them shard by shard)
    let mut got = ids(&v);
    got.sort();
    assert_eq!(got, ["bob", "erin"]);
    call(
        &app,
        "PUT",
        "/db/_design/f",
        Some(json!({
            "filters": {"older": "function(doc, req) { return doc.age > Number(req.query.min); }"},
            "views": {"boston": {"map": "function(doc) { if (doc.city == 'boston') emit(doc._id); }"}}
        })),
    )
    .await;
    let (_, v) = call(&app, "GET", "/db/_changes?filter=f/older&min=40", None).await;
    assert_eq!(ids(&v), ["carol", "frank"]);
    let (_, v) = call(&app, "GET", "/db/_changes?filter=_view&view=f/boston", None).await;
    assert_eq!(ids(&v), ["alice", "carol", "frank"]);
    assert_eq!(call(&app, "GET", "/db/_changes?filter=f/nope", None).await.0, 404);
    assert_eq!(call(&app, "GET", "/db/_changes?filter=nope", None).await.0, 400);
    assert_eq!(call(&app, "GET", "/db/_changes?filter=_selector", None).await.0, 400);
}
