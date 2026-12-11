//! LoungeDB's `_find` on a view: Mango selectors over view rows, with named key items, a
//! key range from the leading conditions, bookmarks, fields and sort; checked against the
//! same filter done by hand, on one shard and on four.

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

/// The subjects: age 20..=39, sex F/M, visits 0..10, a name.
fn subject(i: u64) -> Value {
    json!({
        "_id": format!("s{i:03}"),
        "age": 20 + (i * 7) % 20,
        "sex": if i.is_multiple_of(3) { "M" } else { "F" },
        "visits": (i * 5) % 11,
        "name": format!("p{i}"),
    })
}

/// The rows the view has, as (key, id, value), in view order: [age, sex, visits] -> name,
/// emitted twice for visits divisible by 4 (values "a" then "b").
fn rows() -> Vec<(Value, String, Value)> {
    let mut out = Vec::new();
    for i in 0..120 {
        let d = subject(i);
        let key = json!([d["age"], d["sex"], d["visits"]]);
        let id = d["_id"].as_str().unwrap().to_string();
        if d["visits"].as_u64().unwrap().is_multiple_of(4) {
            out.push((key.clone(), id.clone(), json!("a")));
            out.push((key, id, json!("b")));
        } else {
            out.push((key, id, d["name"].clone()));
        }
    }
    let cmp = |a: &Value, b: &Value| -> std::cmp::Ordering {
        let (a, b) = (a.as_array().unwrap(), b.as_array().unwrap());
        a[0].as_u64()
            .cmp(&b[0].as_u64())
            .then(a[1].as_str().cmp(&b[1].as_str()))
            .then(a[2].as_u64().cmp(&b[2].as_u64()))
    };
    out.sort_by(|a, b| {
        cmp(&a.0, &b.0)
            .then(a.1.cmp(&b.1))
            .then(a.2.as_str().cmp(&b.2.as_str()))
    });
    out
}

async fn setup(t: &T, create: &str) {
    t.ok("PUT", create, None).await;
    let db = create.split('?').next().unwrap();
    let docs: Vec<Value> = (0..120).map(subject).collect();
    t.ok("POST", &format!("{db}/_bulk_docs"), Some(json!({ "docs": docs })))
        .await;
    let map = "function(d) { var k = [d.age, d.sex, d.visits]; \
               if (d.visits % 4 == 0) { emit(k, 'a'); emit(k, 'b'); } else { emit(k, d.name); } }";
    t.ok(
        "PUT",
        &format!("{db}/_design/s"),
        Some(json!({"views": {"by": {"map": map, "key_names": ["age", "sex", "visits"]}}})),
    )
    .await;
}

fn ids(v: &Value) -> Vec<(String, Value)> {
    v["rows"]
        .as_array()
        .unwrap_or_else(|| panic!("rows: {v}"))
        .iter()
        .map(|r| (r["id"].as_str().unwrap().to_string(), r["value"].clone()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn find_on_a_view() {
    let t = T {
        app: router(Couch::in_memory()),
    };
    for db in ["/one", "/four?q=4"] {
        setup(&t, db).await;
        let db = db.split('?').next().unwrap();
        let find = |body: Value| {
            let t = &t;
            let path = format!("{db}/_design/s/_view/by/_find");
            async move { t.ok("POST", &path, Some(body)).await }
        };
        let all = rows();
        let want = |f: &dyn Fn(&Value) -> bool| -> Vec<(String, Value)> {
            all.iter()
                .filter(|(k, _, _)| f(k))
                .map(|(_, id, v)| (id.clone(), v.clone()))
                .collect()
        };

        // equality on two leading items and a range on the third: one key range
        let r =
            find(json!({"selector": {"age": 27, "sex": "F", "visits": {"$gte": 3, "$lt": 9}}, "limit": 1000})).await;
        let w = want(&|k| k[0] == 27 && k[1] == "F" && (3..9).contains(&k[2].as_u64().unwrap()));
        assert!(!w.is_empty());
        assert_eq!(ids(&r), w, "{db}");
        assert_eq!(r["range"]["start_key"], json!([27, "F", 3]));
        assert!(r.get("warning").is_none());
        assert!(r["bookmark"].is_null());

        // conditions on later items only: every row read, with a warning
        let sel = json!({"sex": "M", "visits": {"$gt": 5}, "age": {"$nin": [21, 22]}});
        let r = find(json!({"selector": sel, "limit": 1000})).await;
        let w = want(&|k| k[1] == "M" && k[2].as_u64().unwrap() > 5 && ![21, 22].contains(&k[0].as_u64().unwrap()));
        assert_eq!(ids(&r), w);
        assert!(r["warning"].is_string());

        // pages by bookmark (rows emitted twice for one document split across pages too)
        let sel = json!({"age": {"$gte": 25, "$lte": 34}, "visits": {"$in": [0, 4, 8, 1]}});
        let w =
            want(&|k| (25..=34).contains(&k[0].as_u64().unwrap()) && [0, 4, 8, 1].contains(&k[2].as_u64().unwrap()));
        assert!(w.len() > 12, "{}", w.len());
        let mut got = Vec::new();
        let mut bookmark = Value::Null;
        for _ in 0..100 {
            let r = find(json!({"selector": sel, "limit": 3, "bookmark": bookmark})).await;
            got.extend(ids(&r));
            bookmark = r["bookmark"].clone();
            if bookmark.is_null() {
                break;
            }
        }
        assert_eq!(got, w, "{db}");
        // skip and descending
        let r = find(json!({"selector": sel, "skip": 2, "limit": 4, "descending": true})).await;
        let mut rev = w.clone();
        rev.reverse();
        assert_eq!(ids(&r), rev[2..6].to_vec());

        // on the document, with fields
        let r = find(json!({
            "selector": {"age": 30, "doc.name": {"$regex": "^p1"}},
            "fields": ["id", "sex", "doc.name"], "limit": 1000
        }))
        .await;
        let names: Vec<String> = (0..120)
            .map(subject)
            .filter(|d| d["age"] == 30 && d["name"].as_str().unwrap().starts_with("p1"))
            .map(|d| d["name"].as_str().unwrap().to_string())
            .collect();
        let mut got: Vec<String> = r["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| {
                assert!(x["sex"].is_string() && x.get("key").is_none(), "{x}");
                x["doc"]["name"].as_str().unwrap().to_string()
            })
            .collect();
        got.dedup();
        let mut names_sorted = names.clone();
        names_sorted.sort();
        got.sort();
        assert_eq!(got, names_sorted);

        // sorted by another field, most visits first
        let r = find(json!({"selector": {"sex": "F"}, "sort": [{"visits": "desc"}, "id"], "limit": 5})).await;
        let v: Vec<u64> = r["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| x["key"][2].as_u64().unwrap())
            .collect();
        assert_eq!(v, [10, 10, 10, 10, 10]);
        assert!(r["bookmark"].is_null());

        // include_docs
        let r = find(json!({"selector": {"age": 20}, "include_docs": true, "limit": 1})).await;
        assert_eq!(r["rows"][0]["doc"]["age"], 20);

        // errors
        let path = format!("{db}/_design/s/_view/by/_find");
        assert_eq!(t.call("POST", &path, Some(json!({}))).await.0, 400);
        assert_eq!(
            t.call("POST", &path, Some(json!({"selector": {"age": {"$bad": 1}}})))
                .await
                .0,
            400
        );
        assert_eq!(
            t.call("POST", &path, Some(json!({"selector": {}, "bookmark": "zzz"})))
                .await
                .0,
            400
        );
        assert_eq!(t.call("GET", &path, None).await.0, 405);
        let missing = format!("{db}/_design/s/_view/nope/_find");
        assert_eq!(t.call("POST", &missing, Some(json!({"selector": {}}))).await.0, 404);
    }
}
