//! Throughput of the main paths, in-process (no sockets), on a database file.
//!
//!   cargo run --release -p lounge-http --example bench [N]
//!
//! N documents (default 20000) of a few fields each; prints one line per measurement.

use std::time::Instant;

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use lounge_http::{router, Config, Couch};
use serde_json::{json, Value};
use tower::ServiceExt;

struct B {
    app: axum::Router,
}

impl B {
    async fn call(&self, method: &str, path: &str, body: Option<Vec<u8>>, ct: &str) -> (u16, Vec<u8>) {
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", ct)
            .header("accept", ct)
            .body(body.map_or(Body::empty(), Body::from))
            .unwrap();
        let resp = self.app.clone().oneshot(req).await.unwrap();
        let s = resp.status().as_u16();
        (s, resp.into_body().collect().await.unwrap().to_bytes().to_vec())
    }

    async fn json(&self, method: &str, path: &str, body: Option<Value>) -> Value {
        let (s, b) = self
            .call(
                method,
                path,
                body.map(|v| v.to_string().into_bytes()),
                "application/json",
            )
            .await;
        assert!(s < 300, "{method} {path}: {s} {}", String::from_utf8_lossy(&b));
        serde_json::from_slice(&b).unwrap_or(Value::Null)
    }
}

fn report(what: &str, n: usize, t: Instant) {
    let secs = t.elapsed().as_secs_f64();
    println!("{what:<44} {n:>8} in {:>8.3}s  {:>10.0}/s", secs, n as f64 / secs);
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

#[tokio::main]
async fn main() {
    let n: usize = std::env::args().nth(1).and_then(|a| a.parse().ok()).unwrap_or(20_000);
    let dir = std::env::temp_dir().join(format!("lounge-bench-{}", std::process::id()));
    let couch = Couch::new(Config {
        data_dir: Some(dir.clone()),
        ..Default::default()
    })
    .unwrap();
    let b = B { app: router(couch) };
    b.json("PUT", "/db", None).await;

    let t = Instant::now();
    for chunk in (0..n).collect::<Vec<_>>().chunks(1000) {
        let docs: Vec<Value> = chunk.iter().map(|&i| doc(i)).collect();
        b.json("POST", "/db/_bulk_docs", Some(json!({"docs": docs}))).await;
    }
    report("_bulk_docs (1000 per request)", n, t);

    let m = n.min(2000);
    let t = Instant::now();
    for i in 0..m {
        b.json("PUT", &format!("/db/single{i}"), Some(doc(i))).await;
    }
    report("PUT one document", m, t);

    let t = Instant::now();
    for i in 0..m {
        b.json("GET", &format!("/db/doc{:08}", (i * 7919) % n), None).await;
    }
    report("GET one document", m, t);

    let t = Instant::now();
    for i in 0..m {
        b.json(
            "GET",
            &format!("/db/doc{:08}/_jpath/$.meta.score", (i * 7919) % n),
            None,
        )
        .await;
    }
    report("GET _jpath (one member)", m, t);

    let t = Instant::now();
    let v = b.json("GET", "/db/_all_docs?include_docs=true", None).await;
    report("_all_docs?include_docs (rows)", v["rows"].as_array().unwrap().len(), t);

    let t = Instant::now();
    for i in 0..200 {
        b.json(
            "GET",
            &format!("/db/_all_docs?startkey=%22doc{:08}%22&limit=100", i * 13),
            None,
        )
        .await;
    }
    report("_all_docs ranges of 100", 200, t);

    b.json(
        "PUT",
        "/db/_design/v",
        Some(json!({"views": {
            "by_age": {"map": "function(d){ if (d.age !== undefined) emit(d.age, null); }"},
            "by_type": {"map": "function(d){ emit(d.type, 1); }", "reduce": "_count"},
        }})),
    )
    .await;
    let t = Instant::now();
    b.json("GET", "/db/_design/v/_view/by_age?limit=1", None).await;
    report("view build (JS map, 2 views)", n + m, t);

    let t = Instant::now();
    for i in 0..500 {
        b.json(
            "GET",
            &format!("/db/_design/v/_view/by_age?key={}&limit=20", i % 90),
            None,
        )
        .await;
    }
    report("view query key=..&limit=20", 500, t);

    let t = Instant::now();
    for _ in 0..200 {
        b.json("GET", "/db/_design/v/_view/by_type?group=true", None).await;
    }
    report("view reduce group=true", 200, t);

    let t = Instant::now();
    for _ in 0..20 {
        b.json("GET", "/db/_design/v/_view/by_age?skip=10000&limit=10", None)
            .await;
    }
    report("view query skip=10000", 20, t);

    let t = Instant::now();
    for i in 0..50 {
        b.json(
            "POST",
            "/db/_find",
            Some(json!({"selector": {"type": "scan", "age": i % 90}, "limit": 25})),
        )
        .await;
    }
    report("_find without index (full scan)", 50, t);

    b.json(
        "POST",
        "/db/_index",
        Some(json!({"index": {"fields": ["type", "age"]}, "name": "ta"})),
    )
    .await;
    let t = Instant::now();
    b.json(
        "POST",
        "/db/_find",
        Some(json!({"selector": {"type": "scan", "age": 3}})),
    )
    .await;
    report("_index build (json, 2 fields)", n + m, t);
    let t = Instant::now();
    for i in 0..500 {
        b.json(
            "POST",
            "/db/_find",
            Some(json!({"selector": {"type": "scan", "age": i % 90}, "limit": 25})),
        )
        .await;
    }
    report("_find with index", 500, t);

    let t = Instant::now();
    let v = b.json("GET", "/db/_changes?include_docs=true", None).await;
    report(
        "_changes?include_docs (rows)",
        v["results"].as_array().unwrap().len(),
        t,
    );

    // a large N-D array document, read whole and by region
    let tiles: Vec<String> = (0..16)
        .map(|k| {
            use base64::Engine;
            let raw: Vec<u8> = (0..65536u32).map(|x| ((x * 31 + k) % 251) as u8).collect();
            let mut z = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
            std::io::Write::write_all(&mut z, &raw).unwrap();
            base64::engine::general_purpose::STANDARD.encode(z.finish().unwrap())
        })
        .collect();
    let vol = json!({"vol": {"_ArrayType_": "uint8", "_ArraySize_": [128, 128, 64], "_ArrayZipType_": "zlib",
                    "_ArrayChunks_": [8, 128, 64], "_ArrayZipData_": tiles}, "subject": "s1"});
    b.json("PUT", "/db/volume", Some(vol)).await;
    let t = Instant::now();
    for _ in 0..50 {
        b.json("GET", "/db/volume", None).await;
    }
    report("GET 1 MiB N-D array document", 50, t);
    let t = Instant::now();
    for _ in 0..200 {
        b.json("GET", "/db/volume/_jpath/$.subject", None).await;
    }
    report("GET _jpath beside the N-D array", 200, t);
    let t = Instant::now();
    for _ in 0..200 {
        b.json("GET", "/db/volume/_region/$.vol?r=0:8,0:8,0:8", None).await;
    }
    report("GET _region 8^3 (one tile decoded)", 200, t);

    let _ = std::fs::remove_dir_all(dir);
}
