//! Requests from anywhere through the whole router: a method, a path (with its query), headers
//! and a body, one per line until an empty line. No handler may panic (a panic in a blocking
//! handler comes back as a 500 that says so). One in-memory server serves every input, so
//! documents, design documents and indexes made by earlier inputs are there for later ones.
#![no_main]

use std::sync::{Arc, OnceLock};

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use libfuzzer_sys::fuzz_target;
use tower::ServiceExt;

const METHODS: [&str; 8] = ["GET", "PUT", "POST", "DELETE", "HEAD", "COPY", "PATCH", "OPTIONS"];

fn server() -> &'static (tokio::runtime::Runtime, axum::Router) {
    static S: OnceLock<(tokio::runtime::Runtime, axum::Router)> = OnceLock::new();
    S.get_or_init(|| {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let couch: Arc<lounge_http::Couch> = lounge_http::Couch::in_memory();
        let app = lounge_http::router(couch);
        // something to work on
        rt.block_on(async {
            for (m, p, b) in [
                ("PUT", "/db", ""),
                ("PUT", "/db/doc", r#"{"a":1,"b":[1,2],"c":{"d":"e"}}"#),
                ("PUT", "/db/_design/d", r#"{"views":{"v":{"map":"function(d){emit(d.a,d.b)}","reduce":"_sum"}}}"#),
                ("POST", "/db/_index", r#"{"index":{"fields":["a"]}}"#),
            ] {
                let req = Request::builder()
                    .method(m)
                    .uri(p)
                    .header("content-type", "application/json")
                    .body(Body::from(b))
                    .unwrap();
                let _ = app.clone().oneshot(req).await;
            }
        });
        (rt, app)
    })
}

fuzz_target!(|data: &[u8]| {
    let Some((&m, rest)) = data.split_first() else { return };
    let text = String::from_utf8_lossy(rest);
    let mut lines = text.split('\n');
    let path = lines.next().unwrap_or("/");
    let path = if path.starts_with('/') { path.to_string() } else { format!("/db/{path}") };
    let mut b = Request::builder().method(METHODS[m as usize % METHODS.len()]).uri(path.as_str());
    let mut body = String::new();
    let mut in_body = false;
    for l in lines {
        if in_body {
            body.push_str(l);
            body.push('\n');
        } else if l.is_empty() {
            in_body = true;
        } else if let Some((k, v)) = l.split_once(':') {
            b = b.header(k.trim(), v.trim());
        }
    }
    let Ok(req) = b.body(Body::from(body)) else { return };
    let (rt, app) = server();
    rt.block_on(async {
        let resp = match tokio::time::timeout(std::time::Duration::from_secs(5), app.clone().oneshot(req)).await {
            Ok(r) => r.unwrap(),
            // a feed that waits (continuous, longpoll) is not a failure
            Err(_) => return,
        };
        let status = resp.status().as_u16();
        let bytes = match tokio::time::timeout(std::time::Duration::from_secs(5), resp.into_body().collect()).await {
            Ok(Ok(b)) => b.to_bytes(),
            _ => return,
        };
        if status == 500 {
            let text = String::from_utf8_lossy(&bytes);
            assert!(!text.contains("panicked"), "a handler panicked: {text}");
        }
    });
});
