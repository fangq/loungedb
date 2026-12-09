//! Mango as CouchDB's mango tests in the Elixir suite expect it: index choice, use_index and
//! allow_fallback, `_explain`'s shape, covering indexes, execution stats, `_index` paging,
//! bulk deletes and validation, bookmarks, `$beginsWith` and `_id` comparisons.

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use lounge_http::{router, Couch};
use serde_json::{json, Value};
use tower::ServiceExt;

struct T(axum::Router);

impl T {
    async fn new() -> T {
        let t = T(router(Couch::in_memory()));
        t.ok("PUT", "/db", None).await;
        let docs: Vec<Value> = [
            ("a1", "Alice", 30, "Acme", true),
            ("b9", "Bob", 25, "Beta", false),
            ("m5", "Eddie", 12, "Acme", true),
            ("zed", "Eddie", 40, "Dreamia", false),
            ("Z1", "Zoe", 35, "Zeta", true),
        ]
        .iter()
        .map(|(id, name, age, company, manager)| {
            json!({"_id": id, "name": name, "age": age, "company": company, "manager": manager,
                   "nested": {"_id": id}})
        })
        .collect();
        t.ok("POST", "/db/_bulk_docs", Some(json!({ "docs": docs }))).await;
        t
    }

    async fn call(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json")
            .header("accept", "application/json")
            .body(body.map_or(Body::empty(), |v| Body::from(v.to_string())))
            .unwrap();
        let resp = self.0.clone().oneshot(req).await.unwrap();
        let s = resp.status().as_u16();
        let b = resp.into_body().collect().await.unwrap().to_bytes();
        (s, serde_json::from_slice(&b).unwrap_or(Value::Null))
    }

    async fn ok(&self, method: &str, path: &str, body: Option<Value>) -> Value {
        let (s, v) = self.call(method, path, body).await;
        assert!((200..300).contains(&s), "{method} {path}: {s} {v}");
        v
    }

    async fn index(&self, fields: Value, ddoc: &str) {
        self.ok(
            "POST",
            "/db/_index",
            Some(json!({"index": {"fields": fields}, "ddoc": ddoc, "name": ddoc})),
        )
        .await;
    }

    async fn explain(&self, q: Value) -> Value {
        self.ok("POST", "/db/_explain", Some(q)).await
    }

    async fn find(&self, q: Value) -> (u16, Value) {
        self.call("POST", "/db/_find", Some(q)).await
    }
}

fn ids(v: &Value) -> Vec<String> {
    v["docs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["_id"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn choosing_indexes() {
    let t = T::new().await;
    t.index(json!(["name", "age", "company"]), "aaa").await;
    t.index(json!(["name", "age"]), "bbb").await;
    t.index(json!(["name"]), "zzz").await;
    // the fewest selector ranges left out, then the fewest columns
    let e = t.explain(json!({"selector": {"name": "Eddie"}})).await;
    assert_eq!(e["index"]["ddoc"], "_design/zzz");
    let e = t
        .explain(json!({"selector": {"name": "Eddie", "age": {"$gte": 12}}}))
        .await;
    assert_eq!(e["index"]["ddoc"], "_design/bbb");
    // $exists counts as a range
    t.index(json!(["company", "manager"]), "company_and_manager").await;
    t.index(json!(["manager"]), "manager").await;
    let e = t
        .explain(json!({"selector": {"company": {"$exists": true}, "manager": true}, "fields": ["company"]}))
        .await;
    assert_eq!(e["index"]["name"], "company_and_manager");
    assert_eq!(
        (e["covering"].clone(), e["mrargs"]["include_docs"].clone()),
        (json!(true), json!(false))
    );
    // a sort needs no condition on its field, but the columns before it held constant
    let e = t
        .explain(json!({"selector": {"company": "Acme"}, "sort": [{"company": "desc"}, {"manager": "desc"}]}))
        .await;
    assert_eq!(e["index"]["name"], "company_and_manager");
    assert_eq!(e["mrargs"]["direction"], "rev");
    let (s, v) = t
        .find(json!({"selector": {"name": {"$gt": null}}, "sort": [{"age": "asc"}]}))
        .await;
    assert_eq!((s, v["error"].as_str()), (400, Some("no_usable_index")));
}

#[tokio::test]
async fn use_index_and_fallback() {
    let t = T::new().await;
    t.index(json!(["manager"]), "manager").await;
    t.index(json!(["company", "manager"]), "cm").await;
    // the forms of use_index
    for ui in [
        json!("manager"),
        json!("_design/manager"),
        json!(["manager"]),
        json!(["manager", "manager"]),
        json!("manager/manager"),
    ] {
        let e = t.explain(json!({"selector": {"manager": true}, "use_index": ui})).await;
        assert_eq!(e["index"]["ddoc"], "_design/manager", "{ui}");
    }
    for bad in [json!("a/b/c"), json!(["a", "b", "c"]), json!(3), json!([1])] {
        let (s, _) = t.find(json!({"selector": {"manager": true}, "use_index": bad})).await;
        assert_eq!(s, 400);
    }
    // an index that cannot be used: a warning, or with allow_fallback=false an error
    let (_, v) = t.find(json!({"selector": {"manager": true}, "use_index": "cm"})).await;
    assert_eq!(
        v["warning"],
        "_design/cm was not used because it does not contain a valid index for this query."
    );
    let (_, v) = t
        .find(json!({"selector": {"manager": true}, "use_index": ["cm", "cm"]}))
        .await;
    assert!(v["warning"]
        .as_str()
        .unwrap()
        .starts_with("_design/cm, cm was not used because it is not a valid index"));
    let (s, _) = t
        .find(json!({"selector": {"manager": true}, "use_index": "nope", "allow_fallback": false}))
        .await;
    assert_eq!(s, 400);
    let (s, v) = t
        .find(json!({"selector": {"manager": true}, "use_index": [], "allow_fallback": false}))
        .await;
    assert_eq!((s, ids(&v).len()), (200, 3));
    let (s, _) = t
        .find(json!({"selector": {"name": "x"}, "allow_fallback": false}))
        .await;
    assert_eq!(s, 400);
    let (s, _) = t
        .find(json!({"selector": {"_id": "a1"}, "allow_fallback": false}))
        .await;
    assert_eq!(s, 200);
}

#[tokio::test]
async fn explain_shape_and_stats() {
    let t = T::new().await;
    t.index(json!(["age"]), "age").await;
    let e = t
        .explain(json!({"selector": {"age": {"$gt": 0}}, "fields": ["name"], "r": 2, "bookmark": "nil"}))
        .await;
    assert_eq!(e["mrargs"]["start_key"], json!([0]));
    assert_eq!(e["mrargs"]["end_key"], json!(["<MAX>"]));
    assert_eq!(e["mrargs"]["update"], true);
    assert_eq!(e["mrargs"]["view_type"], "map");
    let o = &e["opts"];
    assert_eq!(
        (o["r"].clone(), o["limit"].clone(), o["skip"].clone()),
        (json!(2), json!(25), json!(0))
    );
    assert_eq!(
        (o["fields"].clone(), o["sort"].clone(), o["use_index"].clone()),
        (json!(["name"]), json!({}), json!([]))
    );
    assert_eq!(
        (
            o["bookmark"].clone(),
            o["partition"].clone(),
            o["allow_fallback"].clone()
        ),
        (json!("nil"), json!(""), json!(true))
    );
    let e = t.explain(json!({"selector": {"age": {"$lte": 30}}})).await;
    assert_eq!(e["mrargs"]["end_key"], json!([30, "<MAX>"]));
    assert_eq!(e["covering"], false);
    let e = t.explain(json!({"selector": {"_id": {"$gt": "b"}}})).await;
    assert_eq!(
        (e["index"]["type"].clone(), e["mrargs"]["start_key"].clone()),
        (json!("special"), json!("b"))
    );
    // stats: a covering index reads no documents; r > 1 counts quorum reads
    let (_, v) = t
        .find(json!({"selector": {"age": {"$lt": 35}}, "fields": ["_id", "age"], "execution_stats": true}))
        .await;
    let st = &v["execution_stats"];
    assert_eq!(
        (st["total_keys_examined"].clone(), st["total_docs_examined"].clone()),
        (json!(3), json!(0))
    );
    assert_eq!(v["docs"][0].as_object().unwrap().len(), 2);
    let (_, v) = t
        .find(json!({"selector": {"age": {"$lt": 35}}, "r": 3, "execution_stats": true}))
        .await;
    assert_eq!(v["execution_stats"]["total_quorum_docs_examined"], 3);
    assert_eq!(v["execution_stats"]["total_docs_examined"], 0);
    // a limit reads one key more
    let (_, v) = t
        .find(json!({"selector": {"age": {"$gt": 0}}, "limit": 2, "execution_stats": true}))
        .await;
    assert_eq!(v["execution_stats"]["total_keys_examined"], 3);
    // _all_docs scans count design documents
    let (_, v) = t.find(json!({"selector": {"x": 1}, "execution_stats": true})).await;
    assert_eq!(v["execution_stats"]["total_keys_examined"], 6);
    // limit 0, bad r, bad selectors
    assert_eq!(
        ids(&t.find(json!({"selector": {"age": {"$gt": 0}}, "limit": 0})).await.1).len(),
        0
    );
    for r in [json!(0), json!(true), json!("1")] {
        assert_eq!(t.find(json!({"selector": {}, "r": r})).await.0, 400);
    }
    for sel in [
        json!({"$gt": 2}),
        json!({"_id": {"": null}}),
        json!({"a": {"$beginsWith": true}}),
    ] {
        let (s, v) = t.find(json!({ "selector": sel })).await;
        assert_eq!(s, 400, "{sel}: {v}");
    }
    let (_, v) = t.find(json!({"selector": {"a": {"$beginsWith": 1}}})).await;
    assert_eq!(v["error"], "invalid_operator");
    // bookmarks: a bad one names itself
    let (s, v) = t.find(json!({"selector": {}, "bookmark": "bad-bookmark"})).await;
    assert_eq!(
        (s, v["reason"].as_str()),
        (400, Some("Invalid bookmark value: \"bad-bookmark\""))
    );
}

#[tokio::test]
async fn begins_with_and_ids() {
    let t = T::new().await;
    t.index(json!(["name"]), "name").await;
    let e = t.explain(json!({"selector": {"name": {"$beginsWith": "E"}}})).await;
    assert_eq!(e["mrargs"]["start_key"], json!(["E"]));
    assert_eq!(e["mrargs"]["end_key"], json!(["E\u{ffff}", "<MAX>"]));
    let (_, v) = t.find(json!({"selector": {"name": {"$beginsWith": "E"}}})).await;
    assert_eq!(ids(&v).len(), 2);
    let e = t.explain(json!({"selector": {"_id": {"$beginsWith": "a"}}})).await;
    assert_eq!(e["mrargs"]["start_key"], "a");
    // a document's own _id compares by bytes, a nested one by collation
    let (_, v) = t.find(json!({"selector": {"_id": {"$gte": "Z"}}})).await;
    assert_eq!(ids(&v), ["Z1", "a1", "b9", "m5", "zed"]);
    let (_, v) = t.find(json!({"selector": {"nested._id": {"$gte": "Z"}}})).await;
    assert_eq!(ids(&v), ["Z1", "zed"]);
    // a descending sort shows the high end first
    let e = t
        .explain(json!({"selector": {"name": {"$beginsWith": "E"}}, "sort": [{"name": "desc"}]}))
        .await;
    assert_eq!(e["mrargs"]["start_key"], json!(["E\u{ffff}", "<MAX>"]));
}

#[tokio::test]
async fn index_listing_deleting_and_checks() {
    let t = T::new().await;
    for f in ["f1", "f2", "f3"] {
        t.index(json!([f]), f).await;
    }
    let list = |v: Value| v["indexes"].as_array().unwrap().len();
    assert_eq!(list(t.ok("GET", "/db/_index?limit=2", None).await), 2);
    assert_eq!(list(t.ok("GET", "/db/_index?skip=3", None).await), 1);
    assert_eq!(list(t.ok("GET", "/db/_index?skip=100", None).await), 0);
    assert_eq!(t.ok("GET", "/db/_index?limit=2", None).await["total_rows"], 4);
    for bad in ["limit=0", "skip=-1", "limit=x"] {
        assert_eq!(t.call("GET", &format!("/db/_index?{bad}"), None).await.0, 500);
    }
    // deletes: a type that is not json, a name that is not there, bulk
    assert_eq!(t.call("DELETE", "/db/_index/f1/text/f1", None).await.0, 404);
    assert_eq!(t.call("DELETE", "/db/_index/f1/json/nope", None).await.0, 404);
    assert_eq!(t.call("DELETE", "/db/_index/nope/json/x", None).await.0, 404);
    assert_eq!(t.call("GET", "/db/_index/f1/json/f1", None).await.0, 405);
    let v = t
        .ok(
            "POST",
            "/db/_index/_bulk_delete",
            Some(json!({"docids": ["f1", "_design/f2", "_design/nope"]})),
        )
        .await;
    assert_eq!(v["success"].as_array().unwrap().len(), 2);
    assert_eq!(v["fail"][0]["id"], "_design/nope");
    assert_eq!(
        t.call("POST", "/db/_index/_bulk_delete", Some(json!({"docids": [1]})))
            .await
            .0,
        400
    );
    assert_eq!(t.call("POST", "/db/_index/_bulk_delete", Some(json!({}))).await.0, 400);
    assert_eq!(t.call("GET", "/db/_index/_bulk_delete", None).await.0, 405);
    assert_eq!(t.call("PUT", "/db/_index", None).await.0, 405);
    assert_eq!(t.call("GET", "/db/_index/a/b", None).await.0, 404);
    // what an index may be
    for (body, what) in [
        (json!({"index": {"fields": ["x"]}, "type": 3}), "type"),
        (json!({"index": {"fields": ["x"]}, "type": "geo"}), "type"),
        (json!({"index": {"fields": ["x"]}, "ddoc": ""}), "ddoc"),
        (json!({"index": {"fields": ["x"]}, "ddoc": "_design/"}), "ddoc"),
        (json!({"index": {"fields": ["x"]}, "name": true}), "name"),
        (json!({"index": {"fields": [""]}}), "empty field"),
        (json!({"index": {"fields": [{"a": "asc"}, {"b": "desc"}]}}), "mixed"),
    ] {
        assert_eq!(t.call("POST", "/db/_index", Some(body)).await.0, 400, "{what}");
    }
}
