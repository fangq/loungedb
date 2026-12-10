//! One request in a loop, for profiling (valgrind --tool=callgrind, or timing):
//!
//!   cargo run --release -p lounge-http --example hot -- <op> [docs] [iterations]
//!
//! ops: get, all_docs, all_docs_docs, view, reduce, find, find_scan, changes, bulk, put, jpath,
//! bulk_get, bulk_get_rev, revs_diff

use std::time::Instant;

// the server's allocator
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use lounge_http::{router, Config, Couch};
use serde_json::{json, Value};
use tower::ServiceExt;

async fn call(app: &axum::Router, method: &str, path: &str, body: Option<Value>) -> Vec<u8> {
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .body(body.map_or(Body::empty(), |b| Body::from(b.to_string())))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let s = resp.status();
    let b = resp.into_body().collect().await.unwrap().to_bytes().to_vec();
    assert!(s.is_success(), "{method} {path}: {s} {}", String::from_utf8_lossy(&b));
    b
}

fn doc(i: usize) -> Value {
    json!({
        "_id": format!("doc{i:08}"),
        "type": (["subject", "scan", "session"])[i % 3],
        "age": (i * 7) % 90,
        "name": format!("name {}", i % 1000),
        "tags": ["a", "b", "c"],
        "meta": {"site": i % 17, "ok": i.is_multiple_of(2), "score": (i as f64) * 0.5},
    })
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let op = args.first().map_or("get", String::as_str).to_string();
    let n: usize = args.get(1).and_then(|v| v.parse().ok()).unwrap_or(10000);
    let iters: usize = args.get(2).and_then(|v| v.parse().ok()).unwrap_or(2000);
    let dir = std::env::temp_dir().join(format!("lounge-hot-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let app = router(
        Couch::new(Config {
            data_dir: Some(dir.clone()),
            ..Default::default()
        })
        .unwrap(),
    );
    call(&app, "PUT", "/db", None).await;
    let bodies: Vec<Value> = (0..n)
        .collect::<Vec<_>>()
        .chunks(1000)
        .map(|chunk| json!({ "docs": chunk.iter().map(|&i| doc(i)).collect::<Vec<_>>() }))
        .collect();
    let t = Instant::now();
    for body in bodies {
        call(&app, "POST", "/db/_bulk_docs", Some(body)).await;
    }
    let s = t.elapsed().as_secs_f64();
    eprintln!("load: {n} docs in {s:.3}s = {:.0} docs/s", n as f64 / s);
    call(
        &app,
        "PUT",
        "/db/_design/v",
        Some(json!({"views": {
            "by_age": {"map": "function(d) { if (d.age !== undefined) emit(d.age, d.name); }"},
            "count": {"map": "function(d) { if (d.type) emit(d.type, 1); }", "reduce": "_count"}
        }})),
    )
    .await;
    call(
        &app,
        "POST",
        "/db/_index",
        Some(json!({"index": {"fields": ["type", "age"]}, "name": "ta"})),
    )
    .await;
    // warm: indexes built
    call(&app, "GET", "/db/_design/v/_view/by_age?limit=1", None).await;
    call(&app, "GET", "/db/_design/v/_view/count", None).await;
    call(
        &app,
        "POST",
        "/db/_find",
        Some(json!({"selector": {"type": "scan", "age": 7}})),
    )
    .await;
    // the revisions, for the ops that name them
    let revs: Vec<String> = if op == "bulk_get_rev" {
        let b = call(&app, "GET", "/db/_all_docs?limit=1000000", None).await;
        let v: Value = serde_json::from_slice(&b).unwrap();
        v["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["id"].as_str().unwrap().starts_with("doc"))
            .map(|r| r["value"]["rev"].as_str().unwrap().to_string())
            .collect()
    } else {
        Vec::new()
    };
    let t = Instant::now();
    for i in 0..iters {
        let k = (i * 7919) % n;
        match op.as_str() {
            "get" => drop(call(&app, "GET", &format!("/db/doc{k:08}"), None).await),
            "jpath" => drop(call(&app, "GET", &format!("/db/doc{k:08}/_jpath/$.meta.site"), None).await),
            "all_docs" => drop(
                call(
                    &app,
                    "GET",
                    &format!("/db/_all_docs?startkey=%22doc{k:08}%22&limit=100"),
                    None,
                )
                .await,
            ),
            "all_docs_docs" => drop(
                call(
                    &app,
                    "GET",
                    &format!("/db/_all_docs?startkey=%22doc{k:08}%22&limit=100&include_docs=true"),
                    None,
                )
                .await,
            ),
            "view" => drop(
                call(
                    &app,
                    "GET",
                    &format!("/db/_design/v/_view/by_age?key={}&limit=20", k % 90),
                    None,
                )
                .await,
            ),
            "reduce" => drop(call(&app, "GET", "/db/_design/v/_view/count?group=true", None).await),
            "find" => drop(
                call(
                    &app,
                    "POST",
                    "/db/_find",
                    Some(json!({"selector": {"type": "scan", "age": k % 90}, "limit": 20})),
                )
                .await,
            ),
            "find_scan" => drop(
                call(
                    &app,
                    "POST",
                    "/db/_find",
                    Some(json!({"selector": {"name": format!("name {}", k % 1000)}})),
                )
                .await,
            ),
            "changes" => drop(
                call(
                    &app,
                    "GET",
                    &format!("/db/_changes?since={k}&limit=100&include_docs=true"),
                    None,
                )
                .await,
            ),
            "put" => drop(call(&app, "PUT", &format!("/db/new{i:08}"), Some(json!({"v": i}))).await),
            "bulk" => {
                let docs: Vec<Value> = (0..100)
                    .map(|j| json!({"_id": format!("b{i:06}-{j:03}"), "v": j}))
                    .collect();
                drop(call(&app, "POST", "/db/_bulk_docs", Some(json!({ "docs": docs }))).await)
            }
            "bulk_get" => {
                let docs: Vec<Value> = (0..100)
                    .map(|j| json!({"id": format!("doc{:08}", (k + j) % n)}))
                    .collect();
                drop(call(&app, "POST", "/db/_bulk_get?revs=true", Some(json!({ "docs": docs }))).await)
            }
            "bulk_get_rev" => {
                let docs: Vec<Value> = (0..100)
                    .map(|j| json!({"id": format!("doc{:08}", (k + j) % n), "rev": revs[(k + j) % n]}))
                    .collect();
                let b = call(&app, "POST", "/db/_bulk_get?revs=true", Some(json!({ "docs": docs }))).await;
                if i == 0 {
                    assert!(!String::from_utf8_lossy(&b).contains("not_found"));
                }
            }
            "revs_diff" => {
                let mut body = serde_json::Map::new();
                for j in 0..100 {
                    body.insert(
                        format!("doc{:08}", (k + j) % n),
                        json!(["1-0123456789abcdef0123456789abcdef"]),
                    );
                }
                drop(call(&app, "POST", "/db/_revs_diff", Some(Value::Object(body))).await)
            }
            other => panic!("unknown op {other}"),
        }
    }
    let secs = t.elapsed().as_secs_f64();
    println!(
        "{op}: {iters} in {secs:.3}s = {:.0}/s ({:.1} µs each)",
        iters as f64 / secs,
        secs * 1e6 / iters as f64
    );
    let _ = std::fs::remove_dir_all(&dir);
}
