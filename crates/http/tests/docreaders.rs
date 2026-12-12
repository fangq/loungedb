//! Per-document readers (`doc_readers` in `_security`): a document whose readers field lists
//! names (or `{"names", "roles"}`) is for those users and the database's admins only.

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
        let s = resp.status().as_u16();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        (s, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
    }
}

fn ids(v: &Value, rows: &str, key: &str) -> Vec<String> {
    let mut out: Vec<String> = v[rows]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r[key].as_str().map(String::from))
        .collect();
    out.sort();
    out
}

#[tokio::test]
async fn documents_for_their_readers_only() {
    let couch = Couch::new(Config {
        admins: vec![("adm".into(), "pass".into())],
        iterations: 10,
        ..Default::default()
    })
    .unwrap();
    let t = T { app: router(couch) };
    let adm = basic("adm", "pass");
    t.call("PUT", "/_users", None, &adm).await;
    for (name, roles) in [("ann", json!([])), ("bob", json!(["embargo"])), ("eve", json!([]))] {
        let doc = json!({"_id": format!("org.couchdb.user:{name}"), "name": name, "password": "pw",
                         "type": "user", "roles": roles});
        assert_eq!(
            t.call("PUT", &format!("/_users/org.couchdb.user:{name}"), Some(doc), &adm)
                .await
                .0,
            201
        );
    }
    let (ann, bob, eve) = (basic("ann", "pw"), basic("bob", "pw"), basic("eve", "pw"));
    t.call("PUT", "/db", None, &adm).await;
    // readers: three users; writers: admins
    let (s, v) = t
        .call(
            "PUT",
            "/db/_security",
            Some(json!({"readers": {"names": ["ann", "bob", "eve"]}, "doc_readers": "readers"})),
            &adm,
        )
        .await;
    assert_eq!(s, 200, "{v}");
    let docs = json!({"docs": [
        {"_id": "open", "title": "public dataset", "n": 1},
        {"_id": "ann-only", "title": "embargoed for ann", "n": 2, "readers": ["ann"]},
        {"_id": "team", "title": "embargoed for the team", "n": 3, "readers": {"roles": ["embargo"]}},
        {"_id": "admins", "title": "admins only", "n": 4, "readers": []}
    ]});
    assert_eq!(t.call("POST", "/db/_bulk_docs", Some(docs), &adm).await.0, 201);
    t.call(
        "PUT",
        "/db/_design/v",
        Some(json!({"views": {"by_n": {"map": "function(d) { emit(d.n, null); }", "reduce": "_count"}}})),
        &adm,
    )
    .await;

    // single documents: not there for those not listed
    assert_eq!(t.call("GET", "/db/open", None, &eve).await.0, 200);
    assert_eq!(
        t.call("GET", "/db/ann-only", None, &eve).await,
        (404, json!({"error": "not_found", "reason": "missing"}))
    );
    assert_eq!(t.call("GET", "/db/ann-only", None, &ann).await.0, 200);
    assert_eq!(t.call("GET", "/db/team", None, &bob).await.0, 200);
    assert_eq!(t.call("GET", "/db/team", None, &ann).await.0, 404);
    assert_eq!(t.call("GET", "/db/admins", None, &ann).await.0, 404);
    assert_eq!(t.call("GET", "/db/admins", None, &adm).await.0, 200);
    assert_eq!(t.call("GET", "/db/ann-only/_jpath/$.title", None, &eve).await.0, 404);
    assert_eq!(t.call("GET", "/db/_tree/ann-only", None, &eve).await.0, 404);

    // listings leave them out
    let (_, v) = t.call("GET", "/db/_all_docs", None, &eve).await;
    assert_eq!(ids(&v, "rows", "id"), ["_design/v", "open"]);
    let (_, v) = t.call("GET", "/db/_all_docs?include_docs=true", None, &ann).await;
    assert_eq!(ids(&v, "rows", "id"), ["_design/v", "ann-only", "open"]);
    let (_, v) = t
        .call("POST", "/db/_all_docs", Some(json!({"keys": ["team", "open"]})), &eve)
        .await;
    assert_eq!(v["rows"][0]["error"], "not_found");
    assert_eq!(v["rows"][1]["id"], "open");
    let (_, v) = t.call("GET", "/db/_changes", None, &bob).await;
    assert_eq!(ids(&v, "results", "id"), ["_design/v", "open", "team"]);
    let (_, v) = t
        .call("POST", "/db/_find", Some(json!({"selector": {"n": {"$gt": 0}}})), &ann)
        .await;
    assert_eq!(ids(&v, "docs", "_id"), ["ann-only", "open"]);
    let (_, v) = t.call("GET", "/db/_design/v/_view/by_n?reduce=false", None, &bob).await;
    assert_eq!(ids(&v, "rows", "id"), ["open", "team"]);
    // a reduction would count them: for admins
    assert_eq!(t.call("GET", "/db/_design/v/_view/by_n", None, &bob).await.0, 403);
    let (_, v) = t.call("GET", "/db/_design/v/_view/by_n", None, &adm).await;
    assert_eq!(v["rows"][0]["value"], 4);
    let (_, v) = t
        .call(
            "POST",
            "/db/_bulk_get",
            Some(json!({"docs": [{"id": "ann-only"}, {"id": "open"}]})),
            &eve,
        )
        .await;
    assert_eq!(v["results"][0]["docs"][0]["error"]["error"], "not_found");
    assert!(v["results"][1]["docs"][0]["ok"].is_object());
    // a patch could probe values with `test`: refused as for a read
    let (s, _) = t
        .call(
            "PATCH",
            "/db/ann-only",
            Some(json!([{"op": "test", "path": "/n", "value": 2}])),
            &eve,
        )
        .await;
    assert_eq!(s, 404);
    // without doc_readers, the field is an ordinary one
    t.call(
        "PUT",
        "/db/_security",
        Some(json!({"readers": {"names": ["ann", "bob", "eve"]}})),
        &adm,
    )
    .await;
    assert_eq!(t.call("GET", "/db/ann-only", None, &eve).await.0, 200);
}
