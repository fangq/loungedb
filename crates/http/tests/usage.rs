//! LoungeDB's usage counts: what is counted, replication apart, daily series, the most read,
//! who may see them, and turning them off.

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
    fn new(ini: Vec<(String, String, String)>) -> T {
        T {
            app: router(
                Couch::new(Config {
                    admins: vec![("adm".into(), "pass".into())],
                    iterations: 10,
                    ini,
                    ..Default::default()
                })
                .unwrap(),
            ),
        }
    }

    async fn raw(&self, method: &str, path: &str, body: Vec<u8>, ctype: &str, who: &Option<String>) -> (u16, Vec<u8>) {
        let mut b = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", ctype);
        if let Some(h) = who {
            b = b.header("authorization", h);
        }
        let resp = self
            .app
            .clone()
            .oneshot(b.body(Body::from(body)).unwrap())
            .await
            .unwrap();
        let status = resp.status().as_u16();
        (status, resp.into_body().collect().await.unwrap().to_bytes().to_vec())
    }

    async fn call(&self, method: &str, path: &str, body: Option<Value>, who: &Option<String>) -> (u16, Value) {
        let body = body.map_or(Vec::new(), |v| v.to_string().into_bytes());
        let (s, b) = self.raw(method, path, body, "application/json", who).await;
        (s, serde_json::from_slice(&b).unwrap_or(Value::Null))
    }

    async fn ok(&self, method: &str, path: &str, body: Option<Value>, who: &Option<String>) -> Value {
        let (s, v) = self.call(method, path, body, who).await;
        assert!((200..300).contains(&s), "{method} {path}: {s} {v}");
        v
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn usage_counts() {
    let t = T::new(vec![]);
    let (adm, anon) = (basic("adm", "pass"), None);
    t.ok("PUT", "/_users", None, &adm).await;
    t.ok(
        "PUT",
        "/_users/org.couchdb.user:ann",
        Some(json!({"name": "ann", "password": "a", "type": "user", "roles": []})),
        &anon,
    )
    .await;
    let ann = basic("ann", "a");
    t.ok("PUT", "/db", None, &adm).await;
    let r = t.ok("PUT", "/db/x", Some(json!({"v": 1})), &adm).await;
    t.ok("PUT", "/db/y", Some(json!({"v": 2})), &adm).await;
    let (s, _) = t
        .raw(
            "PUT",
            &format!("/db/x/pic.png?rev={}", r["rev"].as_str().unwrap()),
            b"12345".to_vec(),
            "image/png",
            &adm,
        )
        .await;
    assert_eq!(s, 201);
    for _ in 0..3 {
        t.ok("GET", "/db/x", None, &adm).await;
    }
    t.ok("GET", "/db/y", None, &adm).await;
    assert_eq!(t.raw("HEAD", "/db/x", vec![], "", &adm).await.0, 200);
    for _ in 0..2 {
        let (s, b) = t.raw("GET", "/db/x/pic.png", vec![], "", &adm).await;
        assert_eq!((s, b.as_slice()), (200, &b"12345"[..]));
    }
    t.ok("GET", "/db/_all_docs", None, &adm).await;
    t.ok("POST", "/db/_find", Some(json!({"selector": {"v": 1}})), &adm)
        .await;
    t.ok(
        "PUT",
        "/db/_design/d",
        Some(json!({"views": {"v": {"map": "function(d){ if (d.v) emit(d.v, null); }"}}})),
        &adm,
    )
    .await;
    t.ok("GET", "/db/_design/d/_view/v", None, &adm).await;
    t.ok(
        "POST",
        "/db/_design/d/_view/v/_find",
        Some(json!({"selector": {"key": 1}})),
        &adm,
    )
    .await;
    t.ok("GET", "/db/_changes", None, &adm).await;
    t.ok(
        "POST",
        "/db/_bulk_get",
        Some(json!({"docs": [{"id": "x"}, {"id": "y"}]})),
        &adm,
    )
    .await;
    // as replicators read
    t.ok(
        "POST",
        "/db/_bulk_get?revs=true",
        Some(json!({"docs": [{"id": "x"}]})),
        &adm,
    )
    .await;
    t.ok("GET", "/db/y?open_revs=all", None, &adm).await;
    let y = t.ok("GET", "/db/y", None, &adm).await;
    t.ok(
        "DELETE",
        &format!("/db/y?rev={}", y["_rev"].as_str().unwrap()),
        None,
        &adm,
    )
    .await;
    // a missing document is not a read
    assert_eq!(t.call("GET", "/db/nope", None, &adm).await.0, 404);

    let st = t.ok("GET", "/db/_stats", None, &adm).await;
    let tot = &st["totals"];
    assert_eq!(tot["doc_reads"], 3 + 1 + 1 + 2, "{st}");
    assert_eq!(tot["replicated_doc_reads"], 2);
    assert_eq!(
        tot["doc_writes"], 4,
        "x, y, x again with its attachment, the design doc: {st}"
    );
    assert_eq!(tot["doc_deletes"], 1);
    assert_eq!(tot["att_writes"], 1);
    assert_eq!(tot["att_write_bytes"], 5);
    assert_eq!(tot["att_reads"], 2);
    assert_eq!(tot["att_read_bytes"], 10);
    for q in [
        "all_docs_queries",
        "find_queries",
        "view_queries",
        "view_find_queries",
        "changes_requests",
    ] {
        assert_eq!(tot[q], 1, "{q}: {st}");
    }
    assert_eq!(st["visibility"], "readers");
    // one document
    let x = t.ok("GET", "/db/x/_stats", None, &adm).await;
    assert_eq!(x["totals"]["reads"], 3 + 1);
    assert_eq!(x["totals"]["replicated_reads"], 1);
    assert_eq!(x["totals"]["writes"], 2);
    assert_eq!(
        x["attachments"]["pic.png"],
        json!({"read_bytes": 10, "reads": 2, "write_bytes": 5, "writes": 1})
    );
    // daily: today, and days without counts
    let st = t.ok("GET", "/db/_stats?days=3", None, &adm).await;
    let days = st["daily"].as_array().unwrap();
    assert_eq!(days.len(), 3);
    assert_eq!(days[2]["doc_reads"], 7);
    assert_eq!(days[0].as_object().unwrap().len(), 1, "only the day: {}", days[0]);
    let x = t.ok("GET", "/db/x/_stats?from=2000-01-01", None, &adm).await;
    assert_eq!(x["daily"].as_array().unwrap().last().unwrap()["reads"], 4);
    // the most read
    let st = t.ok("GET", "/db/_stats?top=1", None, &adm).await;
    assert_eq!(
        st["top_docs"],
        json!([{"id": "x", "reads": 4, "replicated_reads": 1, "writes": 2}])
    );
    assert_eq!(st["top_attachments"][0]["name"], "pic.png");
    let st = t.ok("GET", "/db/_stats?top=5&metric=deletes", None, &adm).await;
    assert_eq!(st["top_docs"][0]["id"], "y");
    assert_eq!(t.call("GET", "/db/_stats?top=0", None, &adm).await.0, 400);

    // who may see them: readers by default (an admin-only database: admins)
    assert_eq!(t.call("GET", "/db/_stats", None, &anon).await.0, 401);
    assert_eq!(t.call("GET", "/db/x/_stats", None, &ann).await.0, 403);
    t.ok("PUT", "/db/_access", Some(json!({"stats": "public"})), &adm).await;
    let st = t.ok("GET", "/db/_stats", None, &anon).await;
    assert_eq!(st["visibility"], "public");
    t.ok("GET", "/db/x/_stats", None, &anon).await;
    // ... the database itself still closed
    assert_eq!(t.call("GET", "/db/x", None, &anon).await.0, 401);
    let a = t.ok("GET", "/db/_access", None, &adm).await;
    assert_eq!(
        (a["level"].as_str(), a["stats"].as_str()),
        (Some("admin_only"), Some("public"))
    );
    t.ok(
        "PUT",
        "/db/_access",
        Some(json!({"level": "public", "stats": "admins"})),
        &adm,
    )
    .await;
    assert_eq!(t.call("GET", "/db/_stats", None, &ann).await.0, 403);
    t.ok("GET", "/db/x", None, &ann).await;
    assert_eq!(
        t.call("PUT", "/db/_access", Some(json!({"stats": "all"})), &adm)
            .await
            .0,
        400
    );

    // replication: reads on the source and writes on the target count as replication
    t.ok(
        "POST",
        "/_replicate",
        Some(json!({"source": "db", "target": "copy", "create_target": true})),
        &adm,
    )
    .await;
    let c = t.ok("GET", "/copy/_stats", None, &adm).await;
    assert!(c["totals"]["replicated_doc_writes"].as_u64().unwrap() >= 2, "{c}");
    assert!(c["totals"].get("doc_writes").is_none(), "{c}");
    let st = t.ok("GET", "/db/_stats", None, &adm).await;
    assert!(st["totals"]["replicated_doc_reads"].as_u64().unwrap() > 2, "{st}");
    assert_eq!(
        st["totals"]["doc_reads"],
        7 + 1,
        "the GET of y before deleting it: {st}"
    );

    // in Prometheus' text
    let (_, p) = t.raw("GET", "/_node/_local/_prometheus", vec![], "", &adm).await;
    let p = String::from_utf8(p).unwrap();
    assert!(
        p.contains("loungedb_db_usage_total{db=\"db\",metric=\"att_reads\"} 2"),
        "{p}"
    );

    // a database deleted, and made again, starts afresh
    t.ok("DELETE", "/db", None, &adm).await;
    t.ok("PUT", "/db", None, &adm).await;
    let st = t.ok("GET", "/db/_stats", None, &adm).await;
    assert_eq!(st["totals"], json!({}));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn usage_counts_turned_off() {
    let t = T::new(vec![("loungedb".into(), "usage_stats".into(), "false".into())]);
    let adm = basic("adm", "pass");
    t.ok("PUT", "/db", None, &adm).await;
    t.ok("PUT", "/db/x", Some(json!({})), &adm).await;
    t.ok("GET", "/db/x", None, &adm).await;
    let st = t.ok("GET", "/db/_stats", None, &adm).await;
    assert_eq!(st["totals"], json!({}));
}
