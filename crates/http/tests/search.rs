//! Full-text search over HTTP: `_search` (dreyfus) and `_nouveau` (CouchDB's Elixir suite
//! covers the basics; these cover the query syntax, sharded databases and updates).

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

fn enc(s: &str) -> String {
    percent_encoding::utf8_percent_encode(s, percent_encoding::NON_ALPHANUMERIC).to_string()
}

async fn setup(db: &str) -> axum::Router {
    setup_q(db, "").await
}

async fn setup_q(db: &str, q: &str) -> axum::Router {
    let app = router(Couch::in_memory());
    let (s, _) = call(&app, "PUT", &format!("{db}{q}"), None).await;
    assert_eq!(s, 201);
    let docs = json!([
        {"_id": "ds001", "name": "Balloon Analog Risk Task", "subjects": 16, "modality": "MRI",
         "desc": "Subjects inflated virtual balloons. The task measures risk taking."},
        {"_id": "ds002", "name": "Classification learning", "subjects": 17, "modality": "MRI",
         "desc": "Probabilistic classification learning with weather prediction."},
        {"_id": "ds003", "name": "Rhyme judgment", "subjects": 13, "modality": "EEG",
         "desc": "Subjects judged whether two words rhyme."},
        {"_id": "ds004", "name": "Mixed-gambles task", "subjects": 16, "modality": "MEG",
         "desc": "Gambles with risk: a balloon of money."},
    ]);
    call(&app, "POST", &format!("{db}/_bulk_docs"), Some(json!({"docs": docs}))).await;
    let (s, _) = call(
        &app,
        "PUT",
        &format!("{db}/_design/s"),
        Some(json!({
            "indexes": {"ds": {
                "analyzer": {"name": "perfield", "default": "standard", "fields": {"modality": "keyword"}},
                "index": "function(doc) {
                    index('default', doc.name + ' ' + doc.desc);
                    index('name', doc.name, {store: true});
                    index('desc', doc.desc, {store: true});
                    index('modality', doc.modality, {facet: true, store: true});
                    index('subjects', doc.subjects, {store: true});
                }"
            }},
            "nouveau": {"ds": {
                "index": "function(doc) {
                    index('text', 'desc', doc.desc);
                    index('string', 'modality', doc.modality, {store: true});
                    index('double', 'subjects', doc.subjects);
                }"
            }}
        })),
    )
    .await;
    assert_eq!(s, 201);
    app
}

fn ids(v: &Value, rows: &str) -> Vec<String> {
    v[rows]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap().to_string())
        .collect()
}

async fn search(app: &axum::Router, db: &str, q: &str, extra: &str) -> (u16, Value) {
    call(
        app,
        "GET",
        &format!("{db}/_design/s/_search/ds?q={}{extra}", enc(q)),
        None,
    )
    .await
}

#[tokio::test]
async fn query_syntax() {
    let app = setup("/db").await;
    let found = |q: &'static str| {
        let app = app.clone();
        async move {
            let (s, v) = search(&app, "/db", q, "").await;
            assert_eq!(s, 200, "{q}: {v}");
            let mut i = ids(&v, "rows");
            i.sort();
            i
        }
    };
    // the default field, analyzed (stop words and case left out)
    assert_eq!(found("balloon").await, ["ds001", "ds004"]);
    assert_eq!(found("desc:RISK AND desc:balloon").await, ["ds004"]);
    assert_eq!(found("desc:RISK AND desc:balloon*").await, ["ds001", "ds004"]);
    assert_eq!(found("desc:risk -name:task").await, Vec::<String>::new());
    assert_eq!(found("desc:\"risk taking\"").await, ["ds001"]);
    assert_eq!(found("desc:\"taking risk\"~2").await, ["ds001"]);
    assert_eq!(found("desc:balloo*").await, ["ds001", "ds004"]);
    assert_eq!(found("desc:rh?me").await, ["ds003"]);
    assert_eq!(found("desc:rhime~1").await, ["ds003"]);
    assert_eq!(found("desc:/clas+ification/").await, ["ds002"]);
    // keyword analyzer: whole and case-sensitive
    assert_eq!(found("modality:MRI").await, ["ds001", "ds002"]);
    assert_eq!(found("modality:mri").await, Vec::<String>::new());
    // numbers: exact, ranges, open and exclusive ends
    assert_eq!(found("subjects:16").await, ["ds001", "ds004"]);
    assert_eq!(found("subjects:[14 TO 17}").await, ["ds001", "ds004"]);
    assert_eq!(found("subjects:{16 TO *]").await, ["ds002"]);
    assert_eq!(found("*:*").await, ["ds001", "ds002", "ds003", "ds004"]);
    // a field nothing indexed
    assert_eq!(found("missing:x").await, Vec::<String>::new());
    let (s, v) = search(&app, "/db", "desc:(", "").await;
    assert_eq!((s, v["error"].as_str()), (400, Some("bad_request")));
}

#[tokio::test]
async fn sorting_paging_facets() {
    let app = setup("/db").await;
    let (_, v) = search(
        &app,
        "/db",
        "*:*",
        &format!("&sort={}", enc("[\"-subjects<number>\",\"name<string>\"]")),
    )
    .await;
    assert_eq!(ids(&v, "rows"), ["ds002", "ds001", "ds004", "ds003"]);
    // page by page with bookmarks: every document once
    let mut seen = Vec::new();
    let mut bookmark = String::new();
    loop {
        let (_, v) = search(
            &app,
            "/db",
            "*:*",
            &format!("&limit=1&sort=%22subjects%22&bookmark={bookmark}"),
        )
        .await;
        let page = ids(&v, "rows");
        if page.is_empty() {
            break;
        }
        seen.extend(page);
        bookmark = v["bookmark"].as_str().unwrap().to_string();
    }
    assert_eq!(seen, ["ds003", "ds001", "ds004", "ds002"]);
    let (_, v) = search(
        &app,
        "/db",
        "*:*",
        &format!(
            "&limit=0&counts={}&ranges={}",
            enc("[\"modality\"]"),
            enc(r#"{"subjects": {"small": "[0 TO 15]", "large": "{15 TO Infinity]"}}"#)
        ),
    )
    .await;
    assert_eq!(v["counts"], json!({"modality": {"MRI": 2, "EEG": 1, "MEG": 1}}));
    assert_eq!(v["ranges"], json!({"subjects": {"small": 1, "large": 3}}));
    assert_eq!(v["total_rows"], 4);
    // stored fields, some of them; highlights
    let (_, v) = search(
        &app,
        "/db",
        "desc:rhyme",
        &format!(
            "&include_fields={}&highlight_fields={}",
            enc("[\"name\"]"),
            enc("[\"desc\"]")
        ),
    )
    .await;
    let row = &v["rows"][0];
    assert_eq!(row["fields"], json!({"name": "Rhyme judgment"}));
    assert_eq!(
        row["highlights"]["desc"][0],
        "Subjects judged whether two words <em>rhyme</em>."
    );
}

#[tokio::test]
async fn follows_the_database() {
    let app = setup("/db").await;
    let (_, v) = search(&app, "/db", "desc:weather", "").await;
    assert_eq!(ids(&v, "rows"), ["ds002"]);
    let (_, doc) = call(&app, "GET", "/db/ds002", None).await;
    let mut doc = doc;
    doc["desc"] = json!("Probabilistic learning, no forecast.");
    call(&app, "PUT", "/db/ds002", Some(doc)).await;
    let (_, v) = search(&app, "/db", "desc:weather", "").await;
    assert_eq!(ids(&v, "rows"), Vec::<String>::new());
    let (_, v) = search(&app, "/db", "desc:forecast", "").await;
    assert_eq!(ids(&v, "rows"), ["ds002"]);
    // stale=ok answers from the index as it is
    call(
        &app,
        "PUT",
        "/db/ds005",
        Some(json!({"name": "n", "desc": "forecast again", "modality": "MRI", "subjects": 1})),
    )
    .await;
    let (_, v) = search(&app, "/db", "desc:forecast", "&stale=ok").await;
    assert_eq!(v["total_rows"], 1);
    let (_, v) = search(&app, "/db", "desc:forecast", "").await;
    assert_eq!(v["total_rows"], 2);
    let (_, info) = call(&app, "GET", "/db/_design/s/_search_info/ds", None).await;
    assert_eq!(info["search_index"]["doc_count"], 5);
    assert_eq!(info["search_index"]["updates_pending"]["total"], 0);
    // a deleted design document's index goes with a cleanup
    let (_, d) = call(&app, "GET", "/db/_design/s", None).await;
    call(
        &app,
        "DELETE",
        &format!("/db/_design/s?rev={}", d["_rev"].as_str().unwrap()),
        None,
    )
    .await;
    let (s, _) = call(&app, "POST", "/db/_search_cleanup", Some(json!({}))).await;
    assert_eq!(s, 202);
    let (s, _) = search(&app, "/db", "*:*", "").await;
    assert_eq!(s, 404);
}

#[tokio::test]
async fn sharded_databases_merge() {
    let app = setup_q("/sharded", "?q=3").await;
    let db = "/sharded";
    let (s, v) = search(&app, db, "*:*", &format!("&limit=2&sort={}", enc("\"-subjects\""))).await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(v["total_rows"], 4);
    assert_eq!(ids(&v, "rows"), ["ds002", "ds001"]);
    let (_, v2) = search(
        &app,
        db,
        "*:*",
        &format!(
            "&limit=2&sort={}&bookmark={}",
            enc("\"-subjects\""),
            v["bookmark"].as_str().unwrap()
        ),
    )
    .await;
    assert_eq!(ids(&v2, "rows"), ["ds004", "ds003"]);
    let (_, v) = search(&app, db, "*:*", &format!("&limit=0&counts={}", enc("[\"modality\"]"))).await;
    assert_eq!(v["counts"]["modality"]["MRI"], 2);
}

#[tokio::test]
async fn nouveau_and_analyzers() {
    let app = setup("/db").await;
    let (s, v) = call(
        &app,
        "POST",
        "/db/_design/s/_nouveau/ds",
        Some(json!({"q": "desc:risk AND subjects:[10 TO 16]", "sort": "-modality", "include_docs": true})),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    let hits: Vec<&str> = v["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["id"].as_str().unwrap())
        .collect();
    assert_eq!(hits, ["ds001", "ds004"]);
    assert_eq!(v["hits"][0]["fields"], json!({"modality": "MRI"}));
    assert_eq!(v["hits"][0]["doc"]["name"], "Balloon Analog Risk Task");
    assert_eq!(v["total_hits_relation"], "EQUAL_TO");
    let (_, v) = call(
        &app,
        "POST",
        "/_search_analyze",
        Some(json!({"analyzer": "english", "text": "The Running Dogs"})),
    )
    .await;
    assert_eq!(v["tokens"], json!(["run", "dog"]));
    let (s, _) = call(
        &app,
        "POST",
        "/_nouveau_analyze",
        Some(json!({"analyzer": "nonesuch", "text": "x"})),
    )
    .await;
    assert_eq!(s, 400);
    let (_, v) = call(&app, "GET", "/db/_index_info?type=nouveau", None).await;
    assert_eq!(v["nouveau_indexes"][0]["name"], "ds");
    assert_eq!(v["search_indexes"], json!([]));
}

#[tokio::test]
async fn mango_text_and_nouveau_indexes() {
    let app = setup("/db").await;
    let (s, v) = call(
        &app,
        "POST",
        "/db/_index",
        Some(json!({"type": "text", "name": "t", "ddoc": "mt", "index": {}})),
    )
    .await;
    assert_eq!((s, v["result"].as_str()), (200, Some("created")), "{v}");
    let (_, v) = call(&app, "GET", "/db/_index", None).await;
    let kinds: Vec<&str> = v["indexes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["type"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, ["special", "text"]);
    let find = |body: Value| {
        let app = app.clone();
        async move { call(&app, "POST", "/db/_find", Some(body)).await }
    };
    // a range and a sort: answered by the text index, checked against the selector
    let (s, v) =
        find(json!({"selector": {"subjects": {"$gte": 16}}, "sort": [{"subjects:number": "desc"}], "fields": ["_id"]}))
            .await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(v["docs"], json!([{"_id": "ds002"}, {"_id": "ds001"}, {"_id": "ds004"}]));
    // $text searches the strings of the whole document
    let (_, v) = find(json!({"selector": {"$text": "rhyme"}, "fields": ["_id"]})).await;
    assert_eq!(v["docs"], json!([{"_id": "ds003"}]));
    // pages by bookmark
    let (_, p1) = find(json!({"selector": {"modality": {"$in": ["MRI", "MEG"]}}, "limit": 2, "fields": ["_id"]})).await;
    let (_, p2) = find(json!({"selector": {"modality": {"$in": ["MRI", "MEG"]}}, "limit": 2, "fields": ["_id"], "bookmark": p1["bookmark"]})).await;
    let mut all: Vec<Value> = p1["docs"].as_array().unwrap().clone();
    all.extend(p2["docs"].as_array().unwrap().iter().cloned());
    all.sort_by_key(|d| d["_id"].as_str().unwrap().to_string());
    assert_eq!(
        all,
        [
            json!({"_id": "ds001"}),
            json!({"_id": "ds002"}),
            json!({"_id": "ds004"})
        ]
    );
    let (_, e) = call(
        &app,
        "POST",
        "/db/_explain",
        Some(json!({"selector": {"name": {"$beginsWith": "Rhy"}}})),
    )
    .await;
    assert_eq!(e["index"]["type"], "text");
    assert_eq!(e["query"], "(name_3astring:Rhy*)");
    // a nouveau index, after the text index is gone
    let (s, _) = call(&app, "DELETE", "/db/_index/mt/text/t", None).await;
    assert_eq!(s, 200);
    let (s, _) = call(
        &app,
        "POST",
        "/db/_index",
        Some(json!({"type": "nouveau", "index": {"fields": [{"name": "modality", "type": "string"}, {"name": "subjects", "type": "number"}]}})),
    )
    .await;
    assert_eq!(s, 200);
    let (_, v) = find(json!({"selector": {"modality": "EEG", "subjects": {"$lt": 20}}, "fields": ["_id"]})).await;
    assert_eq!(v["docs"], json!([{"_id": "ds003"}]));
    let (_, e) = call(
        &app,
        "POST",
        "/db/_explain",
        Some(json!({"selector": {"modality": "EEG"}})),
    )
    .await;
    assert_eq!(e["index"]["type"], "nouveau");
}
