//! Views over HTTP (after CouchDB's view tests in test/elixir).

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

fn enc(v: &Value) -> String {
    percent_encoding::utf8_percent_encode(&v.to_string(), percent_encoding::NON_ALPHANUMERIC).to_string()
}

async fn setup() -> axum::Router {
    let app = router(Couch::in_memory());
    call(&app, "PUT", "/db", None).await;
    let docs: Vec<Value> = (0..20)
        .map(|i| json!({"_id": format!("{i:02}"), "n": i, "g": i % 4}))
        .collect();
    call(&app, "POST", "/db/_bulk_docs", Some(json!({"docs": docs}))).await;
    let (s, _) = call(
        &app,
        "PUT",
        "/db/_design/app",
        Some(json!({"views": {
            "by_n": {"map": "function(doc) { emit(doc.n, doc.g); }"},
            "by_g": {"map": "function(doc) { emit(doc.g, doc.n); }", "reduce": "_sum"}
        }})),
    )
    .await;
    assert_eq!(s, 201);
    app
}

#[tokio::test]
async fn view_queries() {
    let app = setup().await;
    let (s, v) = call(&app, "GET", "/db/_design/app/_view/by_n", None).await;
    assert_eq!(s, 200);
    assert_eq!(
        (
            v["total_rows"].as_i64(),
            v["offset"].as_i64(),
            v["rows"].as_array().unwrap().len()
        ),
        (Some(20), Some(0), 20)
    );
    assert_eq!(v["rows"][0], json!({"id": "00", "key": 0, "value": 0}));
    let (_, v) = call(
        &app,
        "GET",
        &format!(
            "/db/_design/app/_view/by_n?startkey={}&endkey={}&descending=false&limit=3&skip=1",
            enc(&json!(5)),
            enc(&json!(10))
        ),
        None,
    )
    .await;
    assert_eq!(
        v["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["key"].clone())
            .collect::<Vec<_>>(),
        [json!(6), json!(7), json!(8)]
    );
    assert_eq!(v["offset"], 6);
    let (_, v) = call(
        &app,
        "POST",
        "/db/_design/app/_view/by_n?include_docs=true",
        Some(json!({"keys": [3, 1]})),
    )
    .await;
    assert_eq!(v["rows"][0]["doc"]["n"], 3);
    assert_eq!(v["rows"][1]["key"], 1);
    let (_, v) = call(&app, "GET", "/db/_design/app/_view/by_g?group=true", None).await;
    assert_eq!(
        v["rows"],
        json!([{"key":0,"value":40},{"key":1,"value":45},{"key":2,"value":50},{"key":3,"value":55}])
    );
    let (_, v) = call(&app, "GET", "/db/_design/app/_view/by_g", None).await;
    assert_eq!(v["rows"][0]["value"], 190);
    let (_, v) = call(
        &app,
        "GET",
        "/db/_design/app/_view/by_g?reduce=false&key=2&update_seq=true",
        None,
    )
    .await;
    assert_eq!(v["rows"].as_array().unwrap().len(), 5);
    assert!(v["update_seq"].as_str().unwrap().starts_with("21-"));
    let (_, v) = call(
        &app,
        "POST",
        "/db/_design/app/_view/by_n/queries",
        Some(json!({"queries": [{"key": 4}, {"startkey": 18, "limit": 5}]})),
    )
    .await;
    assert_eq!(v["results"][0]["rows"].as_array().unwrap().len(), 1);
    assert_eq!(v["results"][1]["rows"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn staleness_info_and_errors() {
    let app = setup().await;
    call(&app, "GET", "/db/_design/app/_view/by_n", None).await;
    call(&app, "PUT", "/db/late", Some(json!({"n": 100, "g": 0}))).await;
    let (_, v) = call(&app, "GET", "/db/_design/app/_view/by_n?stale=ok", None).await;
    assert_eq!(v["total_rows"], 20);
    let (_, v) = call(&app, "GET", "/db/_design/app/_view/by_n?update=false", None).await;
    assert_eq!(v["total_rows"], 20);
    let (_, v) = call(&app, "GET", "/db/_design/app/_view/by_n", None).await;
    assert_eq!(v["total_rows"], 21);
    let (s, v) = call(&app, "GET", "/db/_design/app/_info", None).await;
    assert_eq!((s, v["name"].as_str()), (200, Some("app")));
    assert_eq!(v["view_index"]["update_seq"], 22);
    assert_eq!(call(&app, "GET", "/db/_design/app/_view/nope", None).await.0, 404);
    assert_eq!(call(&app, "GET", "/db/_design/none/_view/x", None).await.0, 404);
    let (s, v) = call(&app, "GET", "/db/_design/app/_view/by_n?limit=-1", None).await;
    assert_eq!((s, v["error"].as_str()), (400, Some("query_parse_error")));
    assert_eq!(
        call(&app, "GET", "/db/_design/app/_view/by_n?reduce=true", None)
            .await
            .0,
        400
    );
    assert_eq!(
        call(&app, "GET", "/db/_design/app/_view/by_n?update=sometimes", None)
            .await
            .0,
        400
    );
    // a changed design document: the old index can be cleaned up
    let (_, d) = call(&app, "GET", "/db/_design/app", None).await;
    let mut d2 = d.clone();
    d2["views"]["by_n"]["map"] = json!("function(doc) { emit(-doc.n, null); }");
    call(&app, "PUT", "/db/_design/app", Some(d2)).await;
    let (_, v) = call(&app, "GET", "/db/_design/app/_view/by_n?limit=1", None).await;
    assert_eq!(v["rows"][0]["key"], -100);
    assert_eq!(call(&app, "POST", "/db/_view_cleanup", Some(json!({}))).await.0, 202);
}

/// A map function that runs out of time on a document fails the query (500), as in
/// CouchDB; one that throws leaves the document out; the next query, after the document is
/// gone, builds the view in a new context.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn map_failures() {
    let app = router(Couch::in_memory());
    call(&app, "PUT", "/db", None).await;
    let docs =
        json!({"docs": [{"_id": "a", "n": 1}, {"_id": "b", "n": 2, "spin": true}, {"_id": "c", "n": 3, "bad": true}]});
    call(&app, "POST", "/db/_bulk_docs", Some(docs)).await;
    let map = "function(doc){ if (doc.spin) { while (true) {} } if (doc.bad) { throw 'no'; } emit(doc.n, null); }";
    call(
        &app,
        "PUT",
        "/db/_design/d",
        Some(json!({"views": {"v": {"map": map}}})),
    )
    .await;
    let (st, v) = call(&app, "GET", "/db/_design/d/_view/v", None).await;
    assert_eq!(st, 500, "{v}");
    let (_, b) = call(&app, "GET", "/db/b", None).await;
    call(
        &app,
        "DELETE",
        &format!("/db/b?rev={}", b["_rev"].as_str().unwrap()),
        None,
    )
    .await;
    let (st, v) = call(&app, "GET", "/db/_design/d/_view/v", None).await;
    assert_eq!(st, 200, "{v}");
    let ids: Vec<&str> = v["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["a"]);
}

/// The built-in `_datalinks` map, and NeuroJSON's `view_links.js` recognized by its source,
/// emit what that JavaScript emits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn datalinks_builtin_matches_the_javascript() {
    let app = router(Couch::in_memory());
    call(&app, "PUT", "/db", None).await;
    let l = |f: &str, extra: &str| {
        format!(
            "https://neurojson.io/io/cas.cgi?action=get&db=d&doc=x&hash=sha256:{}{extra}&size=123&file={f}",
            "ab".repeat(32)
        )
    };
    let mut deep = json!({"_DataLink_": l("deep/a.nii.gz", "")});
    for i in 0..12 {
        deep = json!({ format!("l{i}"): deep });
    }
    let docs = json!({"docs": [
        {"_id": "ds1",
         "sub-01": {"anat": {"sub-01_T1w.nii.gz": {
             "NIFTIData": {"_DataLink_": format!("{}:$.NIFTIData", l("sub-01/anat/sub-01_T1w.nii.gz", "&enc=_zlib.bnii"))},
             "NIFTIExtension": {"_DataLink_": format!("{}:$.NIFTIExtension", l("sub-01/anat/sub-01_T1w.nii.gz", "&enc=_zlib.bnii"))}}}},
         "10": {"_DataLink_": l("ten.tsv", "")},
         "2": {"_DataLink_": l("two.tsv", "")},
         "a.b": [{"_DataLink_": l("in/array.json", "")}, {"x": {"_DataLink_": l("in/array2.edf", "")}}],
         "nolink": {"_DataLink_": "couch:other/ds1"},
         "nosuffix": {"_DataLink_": "https://x.org/f?file=README"},
         "plain": {"_DataLink_": "https://x.org/data/sub.mat"},
         "deep": deep},
        {"_id": "ds2", "x": {"_DataLink_": l("x.snirf", "")}, "y": [1, 2, {"z": {"_DataLink_": l("y.tsv.gz", "")}}]}
    ]});
    call(&app, "POST", "/db/_bulk_docs", Some(docs)).await;
    let src = include_str!("../../views/src/view_links.js");
    let ddoc = json!({"views": {
        "builtin": {"map": "_datalinks"},
        "recognized": {"map": src},
        "javascript": {"map": format!("{src}\n// changed, so it runs as JavaScript")}
    }});
    let (st, v) = call(&app, "PUT", "/db/_design/q", Some(ddoc)).await;
    assert_eq!(st, 201, "{v}");
    let rows = |name: &'static str| {
        let app = app.clone();
        async move {
            let (st, v) = call(&app, "GET", &format!("/db/_design/q/_view/{name}"), None).await;
            assert_eq!(st, 200, "{v}");
            v["rows"].clone()
        }
    };
    let js = rows("javascript").await;
    assert!(js.as_array().unwrap().len() >= 7, "{js}");
    assert_eq!(rows("builtin").await, js);
    assert_eq!(rows("recognized").await, js);
}
