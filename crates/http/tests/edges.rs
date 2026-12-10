//! Error paths and less common requests of `_index`, `_find`, `_explain` and views.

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

    async fn status(&self, method: &str, path: &str, body: Option<Value>) -> u16 {
        self.call(method, path, body).await.0
    }

    async fn ok(&self, method: &str, path: &str, body: Option<Value>) -> Value {
        let (s, v) = self.call(method, path, body).await;
        assert!((200..300).contains(&s), "{method} {path}: {s} {v}");
        v
    }
}

async fn many(t: &T, n: usize) {
    t.ok("PUT", "/db", None).await;
    let docs: Vec<Value> = (0..n)
        .map(|i| json!({"_id": format!("d{i:05}"), "n": i, "g": i % 10, "s": format!("s{:03}", i % 1000), "nest": {"x": i}}))
        .collect();
    t.ok("POST", "/db/_bulk_docs", Some(json!({"docs": docs}))).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn index_errors() {
    let t = T::new();
    many(&t, 3).await;
    for bad in [
        json!({}),
        json!({"index": {"fields": 3}}),
        json!({"index": {"fields": [3]}}),
        json!({"index": {"fields": [{"a": "sideways"}]}}),
        json!({"index": {"fields": [{"a": "asc", "b": "asc"}]}}),
    ] {
        assert_eq!(t.status("POST", "/db/_index", Some(bad.clone())).await, 400, "{bad}");
    }
    // into a design document given with its prefix, and one that is not a query one
    t.ok(
        "POST",
        "/db/_index",
        Some(json!({"index": {"fields": ["n"]}, "ddoc": "_design/q", "name": "byn"})),
    )
    .await;
    t.ok(
        "PUT",
        "/db/_design/js",
        Some(json!({"views": {"v": {"map": "function(d){}"}}})),
    )
    .await;
    let (s, v) = t
        .call(
            "POST",
            "/db/_index",
            Some(json!({"index": {"fields": ["n"]}, "ddoc": "js"})),
        )
        .await;
    assert_eq!((s, v["error"].as_str()), (400, Some("invalid_design_doc")));
    // a views member that is not an object is refused; a query design document without one
    // gets one
    assert_eq!(
        t.status("PUT", "/db/_design/odd", Some(json!({"language": "query", "views": 3})))
            .await,
        400
    );
    t.ok("PUT", "/db/_design/odd", Some(json!({"language": "query"}))).await;
    t.ok(
        "POST",
        "/db/_index",
        Some(json!({"index": {"fields": ["g"]}, "ddoc": "odd", "name": "byg"})),
    )
    .await;
    // the listing skips what is not an index
    t.ok(
        "PUT",
        "/db/_design/junk",
        Some(json!({"language": "query", "views": {"a": {"map": {}}, "b": {"map": {}, "options": {"def": {"fields": 3}}}}})),
    )
    .await;
    let list = t.ok("GET", "/db/_index", None).await;
    let names: Vec<&str> = list["indexes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["_all_docs", "byg", "byn"]);
    // deleting: without the prefix, unknown ones, wrong methods
    assert_eq!(t.status("DELETE", "/db/_index/q/json/byn", None).await, 200);
    assert_eq!(t.status("DELETE", "/db/_index/_design/q/json/byn", None).await, 404);
    assert_eq!(t.status("DELETE", "/db/_index/nope/json/x", None).await, 404);
    assert_eq!(t.status("DELETE", "/db/_index/odd/json/nope", None).await, 404);
    assert_eq!(t.status("PUT", "/db/_index", None).await, 405);
    assert_eq!(t.status("GET", "/db/_find", None).await, 405);
    assert_eq!(t.status("GET", "/db/_explain", None).await, 405);
}

#[tokio::test(flavor = "multi_thread")]
async fn find_parameters() {
    let t = T::new();
    many(&t, 20).await;
    for bad in [
        json!({"selector": {}, "execution_stats": "yes"}),
        json!({"selector": {}, "fields": "n"}),
        json!({"selector": {}, "fields": [1]}),
        json!({"selector": {}, "use_index": 3}),
        json!({"selector": {}, "use_index": ["a", "b", "c"]}),
        json!({"selector": {}, "sort": 3}),
        json!({"selector": {"$and": 3}}),
        json!({"selector": {"a": {"$foo": 1}}}),
        json!({"selector": {"a": {"$regex": 1}}}),
        json!({"selector": {"a": {"$beginsWith": 1}}}),
    ] {
        assert_eq!(t.status("POST", "/db/_find", Some(bad.clone())).await, 400, "{bad}");
    }
    // use_index as a one-element list
    t.ok(
        "POST",
        "/db/_index",
        Some(json!({"index": {"fields": ["n"]}, "ddoc": "q", "name": "byn"})),
    )
    .await;
    let v = t
        .ok(
            "POST",
            "/db/_find",
            Some(json!({"selector": {"n": {"$gt": 15}}, "use_index": ["q"]})),
        )
        .await;
    assert_eq!(v["docs"].as_array().unwrap().len(), 4);
    // nested fields in a projection
    let v = t
        .ok(
            "POST",
            "/db/_find",
            Some(json!({"selector": {"n": 3}, "fields": ["nest.x", "nest.y", "n"]})),
        )
        .await;
    assert_eq!(v["docs"][0], json!({"nest": {"x": 3}, "n": 3}));
    // _id ranges go to _all_docs
    for (sel, n) in [
        (json!({"_id": "d00003"}), 1),
        (json!({"_id": {"$lt": "d00003"}}), 3),
        (json!({"_id": {"$lte": "d00003"}}), 4),
        (json!({"_id": {"$gt": "d00017"}}), 2),
        (json!({"_id": {"$gte": "d00017", "$lte": "d00018"}}), 2),
    ] {
        let v = t.ok("POST", "/db/_find", Some(json!({"selector": sel}))).await;
        assert_eq!(v["docs"].as_array().unwrap().len(), n, "{sel}");
        let e = t.ok("POST", "/db/_explain", Some(json!({"selector": sel}))).await;
        assert_eq!(e["index"]["name"], "_all_docs", "{sel}");
    }
    // an inclusive upper bound on an index
    let e = t
        .ok("POST", "/db/_explain", Some(json!({"selector": {"n": {"$lte": 5}}})))
        .await;
    assert_eq!(e["index"]["name"], "byn");
    let v = t
        .ok("POST", "/db/_find", Some(json!({"selector": {"n": {"$lte": 5}}})))
        .await;
    assert_eq!(v["docs"].as_array().unwrap().len(), 6);
}

#[tokio::test(flavor = "multi_thread")]
async fn find_pages_through_large_results() {
    let t = T::new();
    many(&t, 1200).await;
    // a full scan in pages: few match
    let v = t
        .ok(
            "POST",
            "/db/_find",
            Some(json!({"selector": {"g": 7, "n": {"$gt": 1100}}, "execution_stats": true})),
        )
        .await;
    assert_eq!(v["docs"].as_array().unwrap().len(), 10);
    assert_eq!(v["execution_stats"]["total_docs_examined"], 1200);
    // an index in pages, both ways, with a bookmark
    t.ok(
        "POST",
        "/db/_index",
        Some(json!({"index": {"fields": ["s"]}, "ddoc": "q", "name": "bys"})),
    )
    .await;
    for order in ["asc", "desc"] {
        let q = json!({"selector": {"s": {"$gt": "s000"}, "g": 3}, "sort": [{"s": order}], "limit": 50});
        let v = t.ok("POST", "/db/_find", Some(q.clone())).await;
        assert_eq!(v["docs"].as_array().unwrap().len(), 50, "{order}");
        let mut q2 = q.clone();
        q2["bookmark"] = v["bookmark"].clone();
        let v2 = t.ok("POST", "/db/_find", Some(q2)).await;
        assert_eq!(v2["docs"].as_array().unwrap().len(), 50, "{order}");
        assert_ne!(v["docs"][0], v2["docs"][0]);
    }
    let v = t
        .ok(
            "POST",
            "/db/_find",
            Some(json!({"selector": {"s": {"$gt": "s000"}, "n": {"$gte": 1195}}})),
        )
        .await;
    assert_eq!(v["docs"].as_array().unwrap().len(), 5);
}

#[tokio::test(flavor = "multi_thread")]
async fn view_parameters() {
    let t = T::new();
    many(&t, 5).await;
    t.ok(
        "PUT",
        "/db/_design/v",
        Some(json!({"views": {"byn": {"map": "function(d){ emit(d.n, 1); }", "reduce": "_count"}}})),
    )
    .await;
    for path in [
        "/db/_design/v/_view/byn?descending=maybe",
        "/db/_design/v/_view/byn?reduce=maybe",
        "/db/_design/v/_view/byn?stale=bogus",
    ] {
        let (s, v) = t.call("GET", path, None).await;
        assert_eq!((s, v["error"].as_str()), (400, Some("query_parse_error")), "{path}");
    }
    for body in [
        json!({"startkey_docid": 1}),
        json!({"keys": 3}),
        json!({"descending": "x"}),
    ] {
        assert_eq!(
            t.status("POST", "/db/_design/v/_view/byn", Some(body.clone())).await,
            400,
            "{body}"
        );
    }
    assert_eq!(t.status("PUT", "/db/_design/v/_view/byn", None).await, 405);
    assert_eq!(t.status("GET", "/db/_design/v/_view/byn/queries", None).await, 405);
    assert_eq!(
        t.status("POST", "/db/_design/v/_view/byn/queries", Some(json!({"queries": 3})))
            .await,
        400
    );
    assert_eq!(
        t.status("POST", "/db/_design/v/_view/byn/queries", Some(json!({"queries": [3]})))
            .await,
        400
    );
    assert_eq!(t.status("POST", "/db/_design/v/_info", None).await, 405);
    assert_eq!(t.status("GET", "/db/_view_cleanup", None).await, 405);
    // stale=ok reads the index as it is: not built yet, then built
    let v = t.ok("GET", "/db/_design/v/_view/byn?stale=ok", None).await;
    assert_eq!(v["rows"], json!([]));
    t.ok("GET", "/db/_design/v/_view/byn", None).await;
    t.ok("PUT", "/db/late", Some(json!({"n": 9}))).await;
    let v = t.ok("GET", "/db/_design/v/_view/byn?stale=ok", None).await;
    assert_eq!(v["rows"][0]["value"], 5);
    let v = t
        .ok("GET", "/db/_design/v/_view/byn?stale=update_after&reduce=false", None)
        .await;
    assert_eq!(v["rows"].as_array().unwrap().len(), 5);
}

#[tokio::test(flavor = "multi_thread")]
async fn view_definitions_and_reduces() {
    let t = T::new();
    t.ok("PUT", "/db", None).await;
    // refused when written, as couch_mrview:validate/2 refuses them
    for (name, ddoc, reason) in [
        ("a", json!({"views": {"v": 3}}), "`views.v` field must have object type"),
        (
            "b",
            json!({"views": {"v": {"map": 3}}}),
            "`views.v.map` field must have string type",
        ),
        (
            "c",
            json!({"views": {"v": {"map": "function(d){}", "reduce": 3}}}),
            "`views.v.reduce` field must have string type",
        ),
        (
            "e",
            json!({"views": {"v": {"map": "function(d){}", "reduce": "_median"}}}),
            "`_median` is not a supported reduce function.",
        ),
    ] {
        let (s, v) = t.call("PUT", &format!("/db/_design/{name}"), Some(ddoc)).await;
        assert_eq!(
            (s, v),
            (400, json!({"error": "invalid_design_doc", "reason": reason})),
            "{name}"
        );
    }
    // stored, but no index can be made of it
    t.ok(
        "PUT",
        "/db/_design/d",
        Some(json!({"language": "query", "views": {"v": {"map": {}}}})),
    )
    .await;
    let (s, v) = t.call("GET", "/db/_design/d/_view/v", None).await;
    assert!(s >= 400, "d: {s} {v}");
    t.ok(
        "POST",
        "/db/_bulk_docs",
        Some(json!({"docs": [
            {"_id": "1", "v": [1, 2], "s": {"sum": 3, "count": 2, "min": 1, "max": 2, "sumsqr": 5}, "a.b": 1, "big": 18446744073709551615u64},
            {"_id": "2", "v": 3, "s": 7, "a.b": 2, "big": 1, "arr": [1, 2]},
            {"_id": "3", "v": [], "s": 6, "a.b": 3, "big": 1, "arr": [3, 4]},
        ]})),
    )
    .await;
    t.ok(
        "PUT",
        "/db/_design/r",
        Some(json!({"views": {
            "sum": {"map": "function(d){ emit(null, d.v); }", "reduce": "_sum"},
            "stats": {"map": "function(d){ emit(null, d.s); }", "reduce": "_stats"},
            "astats": {"map": "function(d){ if (d.arr) emit(null, d.arr); }", "reduce": "_stats"},
            "mixed": {"map": "function(d){ emit(null, d.arr || 1); }", "reduce": "_stats"},
            "bad": {"map": "function(d){ emit(null, 'x'); }", "reduce": "_sum"},
            "ubig": {"map": "function(d){ emit(null, d.big); }", "reduce": "_sum"}
        }})),
    )
    .await;
    let v = t.ok("GET", "/db/_design/r/_view/sum", None).await;
    // a number adds to an array's first element (couch_query_servers sum)
    assert_eq!(v["rows"][0]["value"], json!([4, 2]));
    let v = t.ok("GET", "/db/_design/r/_view/stats", None).await;
    assert_eq!(v["rows"][0]["value"]["count"], 4);
    assert_eq!(v["rows"][0]["value"]["sum"], 16);
    // arrays of numbers: stats per position; arrays with numbers: an error, as in CouchDB
    let v = t.ok("GET", "/db/_design/r/_view/astats", None).await;
    assert_eq!(
        v["rows"][0]["value"],
        json!([
            {"sum": 4, "count": 2, "min": 1, "max": 3, "sumsqr": 10},
            {"sum": 6, "count": 2, "min": 2, "max": 4, "sumsqr": 20}
        ])
    );
    assert_eq!(t.call("GET", "/db/_design/r/_view/mixed", None).await.0, 500);
    let (s, _) = t.call("GET", "/db/_design/r/_view/bad", None).await;
    assert!(s >= 400);
    t.ok("GET", "/db/_design/r/_view/ubig", None).await;
    // a query index over a field whose name has a dot, escaped
    t.ok(
        "POST",
        "/db/_index",
        Some(json!({"index": {"fields": ["a\\.b"]}, "name": "ab"})),
    )
    .await;
    let v = t
        .ok("POST", "/db/_find", Some(json!({"selector": {"a\\.b": {"$gt": 1}}})))
        .await;
    assert_eq!(v["docs"].as_array().unwrap().len(), 2, "{v}");
}

#[tokio::test(flavor = "multi_thread")]
async fn view_offsets_from_count_blocks() {
    let t = T::new();
    t.ok("PUT", "/db", None).await;
    let n = 3000;
    let key = |i: usize| (i * 37) % 500;
    let docs: Vec<Value> = (0..n)
        .map(|i| json!({"_id": format!("d{i:05}"), "k": key(i)}))
        .collect();
    t.ok("POST", "/db/_bulk_docs", Some(json!({"docs": docs}))).await;
    t.ok(
        "PUT",
        "/db/_design/v",
        Some(json!({"views": {"k": {"map": "function(d){ if (d.k !== undefined) emit(d.k, null); }"}}})),
    )
    .await;
    let mut live: Vec<usize> = (0..n).collect();
    for round in 0..2 {
        let keys: Vec<usize> = live.iter().map(|&i| key(i)).collect();
        for sk in [0usize, 1, 7, 250, 333, 499, 500] {
            let below = keys.iter().filter(|&&k| k < sk).count();
            let above = keys.iter().filter(|&&k| k > sk).count();
            let v = t
                .ok("GET", &format!("/db/_design/v/_view/k?startkey={sk}&limit=1"), None)
                .await;
            assert_eq!(v["offset"], below, "round {round} asc {sk}");
            assert_eq!(v["total_rows"], keys.len());
            let v = t
                .ok(
                    "GET",
                    &format!("/db/_design/v/_view/k?startkey={sk}&descending=true&limit=1"),
                    None,
                )
                .await;
            assert_eq!(v["offset"], above, "round {round} desc {sk}");
            // a start doc id inside a key
            let v = t
                .ok(
                    "GET",
                    &format!("/db/_design/v/_view/k?startkey={sk}&startkey_docid=d01500&limit=1"),
                    None,
                )
                .await;
            let within = live.iter().filter(|&&i| key(i) == sk && i < 1500).count();
            assert_eq!(v["offset"], below + within, "round {round} docid {sk}");
        }
        // delete two thirds, so blocks empty out and vanish
        let gone: Vec<usize> = live.iter().copied().filter(|i| i % 3 != 0).collect();
        let all = t
            .ok(
                "POST",
                "/db/_all_docs",
                Some(json!({"keys": gone.iter().map(|i| format!("d{i:05}")).collect::<Vec<_>>()})),
            )
            .await;
        let dels: Vec<Value> = all["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| json!({"_id": r["id"], "_rev": r["value"]["rev"], "_deleted": true}))
            .collect();
        t.ok("POST", "/db/_bulk_docs", Some(json!({"docs": dels}))).await;
        live.retain(|i| i % 3 == 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn jpath_reads_members_alone() {
    let t = T::new();
    t.ok("PUT", "/db", None).await;
    let r = t
        .ok(
            "PUT",
            "/db/d",
            Some(json!({"a": {"b": [10, 20, {"c": "x"}]}, "m": [[1, 2], [3, 4]]})),
        )
        .await;
    for (p, want) in [
        ("$.a.b[1]", json!(20)),
        ("$.a.b[2].c", json!("x")),
        ("$.m[1][0]", json!(3)),
        ("$._id", json!("d")),
        ("$._rev", r["rev"].clone()),
    ] {
        assert_eq!(t.ok("GET", &format!("/db/d/_jpath/{p}"), None).await, want, "{p}");
    }
    assert_eq!(t.ok("GET", "/db/d/_jpath/$", None).await["_id"], "d");
    assert_eq!(t.status("GET", "/db/d/_jpath/$.a.zz", None).await, 404);
    assert_eq!(t.status("GET", "/db/d/_jpath/$.a.b[9]", None).await, 404);
    assert_eq!(t.status("GET", "/db/nope/_jpath/$.a", None).await, 404);
    // an older revision
    let rev = r["rev"].as_str().unwrap();
    t.ok("PUT", &format!("/db/d?rev={rev}"), Some(json!({"a": 2}))).await;
    assert_eq!(t.ok("GET", "/db/d/_jpath/$.a", None).await, json!(2));
    assert_eq!(
        t.ok("GET", &format!("/db/d/_jpath/$.a.b[0]?rev={rev}"), None).await,
        json!(10)
    );
}
