//! Requests CouchDB refuses, and less common parameters of the document and database
//! endpoints.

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
    async fn raw(&self, method: &str, path: &str, body: Option<&str>, headers: &[(&str, &str)]) -> (u16, Value) {
        let mut b = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json");
        for (k, v) in headers {
            b = b.header(*k, *v);
        }
        let req = b
            .body(body.map_or(Body::empty(), |s| Body::from(s.to_string())))
            .unwrap();
        let resp = self.app.clone().oneshot(req).await.unwrap();
        let status = resp.status().as_u16();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
    }

    async fn call(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
        let text = body.map(|v| v.to_string());
        self.raw(method, path, text.as_deref(), &[]).await
    }

    async fn status(&self, method: &str, path: &str, body: Option<Value>) -> u16 {
        self.call(method, path, body).await.0
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn refusals() {
    let t = T {
        app: router(Couch::in_memory()),
    };
    assert_eq!(t.status("PUT", "/db", None).await, 201);
    let rev = t.call("PUT", "/db/a", Some(json!({"v": 1}))).await.1["rev"]
        .as_str()
        .unwrap()
        .to_string();
    let cases: Vec<(&str, String, Option<Value>, u16)> = vec![
        ("GET", "/_bogus".into(), None, 400),
        ("GET", "/db/_design/x/_show/y".into(), None, 404),
        ("GET", "/_uuids?count=5000".into(), None, 400),
        ("DELETE", "/db?rev=1-a".into(), None, 400),
        ("PATCH", "/db".into(), None, 405),
        ("POST", "/db/_security".into(), Some(json!({})), 405),
        ("POST", "/db/_revs_limit".into(), Some(json!(1)), 405),
        ("PUT", "/db/_revs_limit".into(), Some(json!("x")), 400),
        // LoungeDB patches documents (JSON Patch, merge patch): no body is a bad request
        ("PATCH", "/db/a".into(), None, 400),
        ("GET", "/db/a?open_revs=3".into(), None, 400),
        ("GET", "/db/a?atts_since=3".into(), None, 400),
        ("PATCH", "/db/a/att".into(), None, 405),
        (
            "PUT",
            "/db/a?rev=1-abc".into(),
            Some(json!({"_rev": rev.to_string()})),
            400,
        ),
        (
            "POST",
            "/db/_bulk_docs".into(),
            Some(json!({"docs": [], "new_edits": "x"})),
            400,
        ),
        (
            "POST",
            "/db/_bulk_docs".into(),
            Some(json!({"docs": [{}], "new_edits": false})),
            400,
        ),
        ("POST", "/db/_bulk_get".into(), Some(json!({})), 400),
        ("POST", "/db/_all_docs".into(), Some(json!({"keys": 3})), 400),
        ("POST", "/db/_all_docs".into(), Some(json!({"startkey": 1})), 400),
        ("PUT", "/db/_all_docs".into(), None, 405),
        ("GET", "/db/_all_docs?descending=x".into(), None, 400),
        ("GET", "/db/_all_docs?limit=-1".into(), None, 400),
        ("POST", "/db/_purge".into(), Some(json!({"a": 3})), 400),
        ("POST", "/db/_revs_diff".into(), Some(json!({"a": 3})), 400),
    ];
    for (m, p, b, want) in cases {
        let (s, v) = t.call(m, &p, b.clone()).await;
        assert_eq!(s, want, "{m} {p} {b:?}: {v}");
    }
    // a rev in the query and an etag that differ
    let (s, _) = t
        .raw(
            "DELETE",
            &format!("/db/a?rev={rev}"),
            None,
            &[("if-match", "\"1-abc\"")],
        )
        .await;
    assert_eq!(s, 400);
    // batch=ok
    let (s, v) = t.call("PUT", "/db/b?batch=ok", Some(json!({}))).await;
    assert_eq!((s, v["id"].as_str()), (202, Some("b")));
    // attachment PUT over an existing one, and onto a document that is gone
    let r = t
        .call("PUT", &format!("/db/a/f.txt?rev={rev}"), Some(json!("x")))
        .await
        .1["rev"]
        .as_str()
        .unwrap()
        .to_string();
    let r = t.call("PUT", &format!("/db/a/f.txt?rev={r}"), Some(json!("y"))).await.1["rev"]
        .as_str()
        .unwrap()
        .to_string();
    t.call("DELETE", &format!("/db/a?rev={r}"), None).await;
    assert_eq!(
        t.status("PUT", &format!("/db/a/g.txt?rev={r}"), Some(json!("z"))).await,
        409
    );
    // _bulk_docs: ids made up, _local documents, all_or_nothing refusals
    let (_, v) = t
        .call(
            "POST",
            "/db/_bulk_docs",
            Some(json!({"docs": [{"v": 1}, {"_id": "_local/l"}, {"_id": "_local/bad", "_rev": "0-x"}]})),
        )
        .await;
    assert_eq!(v[0]["id"].as_str().unwrap().len(), 32);
    assert_eq!(v[1]["rev"], "0-1");
    assert!(v[2]["error"].is_string(), "{v}");
    let (s, v) = t
        .call("POST", "/db/_bulk_docs", Some(json!({"all_or_nothing": true, "docs": [{"_id": "n1"}, {"_id": "n2", "_attachments": {"x": {"stub": true}}}]})))
        .await;
    // refused as CouchDB 3 refuses it
    assert_eq!(s, 417, "{v}");
    assert_eq!(
        v[0],
        json!({"id":"n1","error":"not_implemented","reason":"all_or_nothing is not supported"})
    );
    assert_eq!(v[1]["id"], "n2");
    // _bulk_get without an id, or with a bad rev
    let (_, v) = t
        .call(
            "POST",
            "/db/_bulk_get",
            Some(json!({"docs": [{"rev": "1-a"}, {"id": "b", "rev": "zz"}]})),
        )
        .await;
    assert_eq!(v["results"][0]["docs"][0]["error"]["error"], "bad_request");
    assert_eq!(v["results"][1]["docs"][0]["error"]["reason"], "Invalid rev format");
    // _all_docs: keys with deleted documents, update_seq, descending design docs
    let (_, v) = t
        .call(
            "POST",
            "/db/_all_docs?update_seq=true",
            Some(json!({"keys": ["a", "zz"]})),
        )
        .await;
    assert_eq!(v["rows"][0]["value"]["deleted"], true, "{v}");
    assert!(v["update_seq"].is_string());
    t.call("PUT", "/db/_design/a", Some(json!({}))).await;
    t.call("PUT", "/db/_design/b", Some(json!({}))).await;
    let (_, v) = t.call("GET", "/db/_design_docs?descending=true", None).await;
    let ids: Vec<&str> = v["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["_design/b", "_design/a"]);
    let (_, v) = t
        .call("GET", "/db/_all_docs?include_docs=true&conflicts=true&limit=1", None)
        .await;
    assert_eq!(v["rows"].as_array().unwrap().len(), 1);
}
