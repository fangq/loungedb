//! `/{db}/_aggregate`: MongoDB's aggregation pipeline over a database.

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
    let docs = json!({"docs": [
        {"_id": "ds1", "dataset_description.json": {"Name": "Balloon task", "License": "CC0"}, "modalities": ["MRI"], "subjects": 16, "status": "released"},
        {"_id": "ds2", "dataset_description.json": {"Name": "Working memory", "License": "CC0"}, "modalities": ["MRI", "EEG"], "subjects": 30, "status": "released"},
        {"_id": "ds3", "dataset_description.json": {"Name": "Rhyme judgment", "License": "PDDL"}, "modalities": ["EEG"], "subjects": 13, "status": "draft"},
        {"_id": "ds4", "dataset_description.json": {"Name": "Memory and reward", "License": "CC0"}, "modalities": [], "subjects": 52, "status": "released"}
    ]});
    call(&app, "POST", "/db/_bulk_docs", Some(docs)).await;
    app
}

#[tokio::test]
async fn pipelines() {
    let app = setup().await;
    let agg = |pipeline: Value| {
        let app = app.clone();
        async move {
            call(
                &app,
                "POST",
                "/db/_aggregate",
                Some(json!({"pipeline": pipeline, "execution_stats": true})),
            )
            .await
        }
    };
    // datasets and subjects per modality, of the released ones
    let (s, v) = agg(json!([
        {"$match": {"status": "released"}},
        {"$unwind": "$modalities"},
        {"$group": {"_id": "$modalities", "datasets": {"$count": {}}, "subjects": {"$sum": "$subjects"}}},
        {"$sort": {"subjects": -1}}
    ]))
    .await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(
        v["docs"],
        json!([{"_id": "MRI", "datasets": 2, "subjects": 46}, {"_id": "EEG", "datasets": 1, "subjects": 30}])
    );
    // only the fields the later stages name are read (the leading $match is _find's, on the stored bytes)
    assert_eq!(
        v["execution_stats"]["fields_read"],
        json!(["_id", "modalities", "subjects"])
    );
    // a name with a dot: escaped as in Mango, or MongoDB's $getField
    let (_, v) = agg(json!([
        {"$group": {"_id": "$dataset_description\\.json.License", "n": {"$count": {}}}},
        {"$sort": {"n": -1}}
    ]))
    .await;
    assert_eq!(v["docs"], json!([{"_id": "CC0", "n": 3}, {"_id": "PDDL", "n": 1}]));
    let (_, v) = agg(json!([
        {"$project": {"lic": {"$getField": {"field": "License", "input": {"$getField": "dataset_description.json"}}}}},
        {"$sortByCount": "$lic"}
    ]))
    .await;
    assert_eq!(v["docs"][0], json!({"_id": "CC0", "count": 3}));
    // several summaries at once
    let (_, v) = agg(json!([
        {"$facet": {
            "total": [{"$count": "datasets"}],
            "big": [{"$match": {"subjects": {"$gte": 30}}}, {"$project": {"_id": 1}}],
            "stats": [{"$group": {"_id": null, "avg": {"$avg": "$subjects"}, "max": {"$max": "$subjects"}}}]
        }}
    ]))
    .await;
    assert_eq!(
        v["docs"][0],
        json!({"total": [{"datasets": 4}], "big": [{"_id": "ds2"}, {"_id": "ds4"}], "stats": [{"_id": null, "avg": 27.75, "max": 52}]})
    );
    // whole documents out: every field is read
    let (_, v) = agg(json!([{"$match": {"subjects": {"$lt": 15}}}])).await;
    assert_eq!(v["docs"][0]["_id"], "ds3");
    assert_eq!(v["execution_stats"]["fields_read"], "all");
    // errors
    let (s, v) = agg(json!([{"$out": "copy"}])).await;
    assert_eq!((s, v["error"].as_str()), (400, Some("invalid_pipeline")));
    let (s, _) = call(&app, "POST", "/db/_aggregate", Some(json!({"pipeline": {}}))).await;
    assert_eq!(s, 400);
}

#[tokio::test]
async fn indexes_and_get() {
    let app = setup().await;
    // a json index answers the leading $match (no warning)
    call(
        &app,
        "POST",
        "/db/_index",
        Some(json!({"index": {"fields": ["status"]}})),
    )
    .await;
    let body = json!({"pipeline": [{"$match": {"status": "released"}}, {"$count": "n"}]});
    let (_, v) = call(&app, "POST", "/db/_aggregate", Some(body)).await;
    assert_eq!(v["docs"], json!([{"n": 3}]));
    assert!(v.get("warning").is_none(), "{v}");
    // MongoDB's $text form, on a text index
    call(&app, "POST", "/db/_index", Some(json!({"type": "text", "index": {}}))).await;
    let body = json!({"pipeline": [{"$match": {"$text": {"$search": "memory"}}}, {"$project": {"_id": 1}}, {"$sort": {"_id": 1}}]});
    let (s, v) = call(&app, "POST", "/db/_aggregate", Some(body)).await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(v["docs"], json!([{"_id": "ds2"}, {"_id": "ds4"}]));
    // GET, for a link
    let p = percent_encoding::utf8_percent_encode(
        &json!([{"$group": {"_id": null, "s": {"$sum": "$subjects"}}}]).to_string(),
        percent_encoding::NON_ALPHANUMERIC,
    )
    .to_string();
    let (_, v) = call(&app, "GET", &format!("/db/_aggregate?pipeline={p}"), None).await;
    assert_eq!(v["docs"], json!([{"_id": null, "s": 111}]));
}
