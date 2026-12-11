//! LoungeDB's `POST /_find` over many databases: patterns, who may read what, pages by
//! bookmark, merged sorts, and a view's `_find` in each database.

use axum::body::Body;
use axum::http::Request;
use base64::Engine;
use http_body_util::BodyExt;
use lounge_http::{router, Config, Couch};
use serde_json::{json, Value};
use tower::ServiceExt;

struct T {
    app: axum::Router,
}

fn basic(name: &str, pass: &str) -> Option<String> {
    Some(format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("{name}:{pass}"))
    ))
}

impl T {
    async fn call(&self, method: &str, path: &str, body: Option<Value>, who: &Option<String>) -> (u16, Value) {
        let mut b = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json");
        if let Some(h) = who {
            b = b.header("authorization", h);
        }
        let req = b
            .body(body.map_or(Body::empty(), |v| Body::from(v.to_string())))
            .unwrap();
        let resp = self.app.clone().oneshot(req).await.unwrap();
        let status = resp.status().as_u16();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
    }

    async fn ok(&self, method: &str, path: &str, body: Option<Value>, who: &Option<String>) -> Value {
        let (s, v) = self.call(method, path, body, who).await;
        assert!((200..300).contains(&s), "{method} {path}: {s} {v}");
        v
    }
}

/// (db, doc id) of each row.
fn found(v: &Value) -> Vec<(String, String)> {
    v["rows"]
        .as_array()
        .unwrap_or_else(|| panic!("{v}"))
        .iter()
        .map(|r| {
            let id = r["doc"]["_id"].as_str().or(r["id"].as_str()).unwrap();
            (r["db"].as_str().unwrap().to_string(), id.to_string())
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn find_across_databases() {
    let t = T {
        app: router(
            Couch::new(Config {
                admins: vec![("adm".into(), "pass".into())],
                iterations: 10,
                ..Default::default()
            })
            .unwrap(),
        ),
    };
    let (adm, ann, anon) = (basic("adm", "pass"), basic("ann", "a"), None);
    t.ok("PUT", "/_users", None, &adm).await;
    t.ok(
        "PUT",
        "/_users/org.couchdb.user:ann",
        Some(json!({"name": "ann", "password": "a", "type": "user", "roles": []})),
        &anon,
    )
    .await;
    // study1: public; study2: ann reads; study3: admins only (two shards); notes: other
    for (db, create) in [
        ("study1", "/study1"),
        ("study2", "/study2"),
        ("study3", "/study3?q=2"),
        ("notes", "/notes"),
    ] {
        t.ok("PUT", create, None, &adm).await;
        let docs: Vec<Value> = (0..10)
            .map(|n| json!({"_id": format!("{db}-{n:02}"), "n": n, "site": if n % 2 == 0 { "bos" } else { "nyc" }}))
            .collect();
        t.ok(
            "POST",
            &format!("/{db}/_bulk_docs"),
            Some(json!({ "docs": docs })),
            &adm,
        )
        .await;
    }
    t.ok("PUT", "/study1/_access", Some(json!({"level": "public"})), &adm)
        .await;
    t.ok(
        "PUT",
        "/study2/_access",
        Some(json!({"level": "readers", "read": {"names": ["ann"]}})),
        &adm,
    )
    .await;
    let want = |dbs: &[&str], ns: &[u32]| -> Vec<(String, String)> {
        let mut v = Vec::new();
        for db in dbs {
            for n in ns {
                v.push((db.to_string(), format!("{db}-{n:02}")));
            }
        }
        v
    };

    // an admin: every study, in database order
    let q = json!({"dbs": ["study*"], "selector": {"n": {"$gte": 5}}, "limit": 100});
    let r = t.ok("POST", "/_find", Some(q.clone()), &adm).await;
    assert_eq!(found(&r), want(&["study1", "study2", "study3"], &[5, 6, 7, 8, 9]));
    assert_eq!(r["dbs"], json!(["study1", "study2", "study3"]));
    assert_eq!(r["rows"][0]["doc"]["n"], 5);
    assert!(r["bookmark"].is_null());
    // ann: what she may read; anonymous: the public one
    let r = t.ok("POST", "/_find", Some(q.clone()), &ann).await;
    assert_eq!(r["dbs"], json!(["study1", "study2"]));
    let r = t.ok("POST", "/_find", Some(q.clone()), &anon).await;
    assert_eq!(found(&r), want(&["study1"], &[5, 6, 7, 8, 9]));
    // named outright, it is refused
    let named = json!({"dbs": ["study1", "study3"], "selector": {}});
    assert_eq!(t.call("POST", "/_find", Some(named), &ann).await.0, 403);
    let missing = json!({"dbs": ["nope"], "selector": {}});
    assert_eq!(t.call("POST", "/_find", Some(missing), &adm).await.0, 404);
    // no dbs: all of them but the system ones
    let r = t.ok("POST", "/_find", Some(json!({"selector": {"n": 0}})), &adm).await;
    assert_eq!(r["dbs"], json!(["notes", "study1", "study2", "study3"]));

    // pages by bookmark, across database boundaries
    let sel = json!({"site": "bos"});
    let mut got = Vec::new();
    let mut bookmark = Value::Null;
    for _ in 0..50 {
        let r = t
            .ok(
                "POST",
                "/_find",
                Some(json!({"dbs": ["study*"], "selector": sel, "limit": 4, "bookmark": bookmark})),
                &adm,
            )
            .await;
        got.extend(found(&r));
        bookmark = r["bookmark"].clone();
        if bookmark.is_null() {
            break;
        }
    }
    assert_eq!(got, want(&["study1", "study2", "study3"], &[0, 2, 4, 6, 8]));

    // sorted across databases, paged by skip
    let r = t
        .ok(
            "POST",
            "/_find",
            Some(json!({"dbs": ["study*"], "selector": {"n": {"$lt": 3}}, "sort": [{"_id": "desc"}], "limit": 4, "skip": 1})),
            &adm,
        )
        .await;
    let ids: Vec<String> = found(&r).into_iter().map(|(_, id)| id).collect();
    assert_eq!(ids, ["study3-01", "study3-00", "study2-02", "study2-01"]);
    let bad = json!({"selector": {}, "sort": ["_id"], "bookmark": "x"});
    assert_eq!(t.call("POST", "/_find", Some(bad), &adm).await.0, 400);

    // a view's _find in each database that has the view
    let map = "function(d) { emit([d.site, d.n], null); }";
    for db in ["study1", "study3"] {
        t.ok(
            "PUT",
            &format!("/{db}/_design/s"),
            Some(json!({"views": {"by": {"map": map, "key_names": ["site", "n"]}}})),
            &adm,
        )
        .await;
    }
    let r = t
        .ok(
            "POST",
            "/_find",
            Some(json!({"dbs": ["study*"], "view": "s/by", "selector": {"site": "nyc", "n": {"$gt": 4}}})),
            &adm,
        )
        .await;
    assert_eq!(found(&r), want(&["study1", "study3"], &[5, 7, 9]));
    assert_eq!(r["rows"][0]["key"], json!(["nyc", 5]));
    assert_eq!(r["dbs"], json!(["study1", "study3"]));
    // named, a database without the view is an error
    let r = json!({"dbs": ["study2"], "view": "s/by", "selector": {}});
    assert_eq!(t.call("POST", "/_find", Some(r), &adm).await.0, 404);
    assert_eq!(t.call("GET", "/_find", None, &adm).await.0, 405);
}
