//! Change hooks: a design document's `hooks` POST matching changes to a URL.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use lounge_http::{router, Couch};
use serde_json::{json, Value};
use tower::ServiceExt;

async fn call(app: &axum::Router, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .body(body.map_or(Body::empty(), |v| Body::from(v.to_string())))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let s = resp.status().as_u16();
    let b = resp.into_body().collect().await.unwrap().to_bytes();
    (s, serde_json::from_slice(&b).unwrap_or(Value::Null))
}

/// A receiver: what it was sent, and whether it answers 500.
struct Receiver {
    port: u16,
    got: Arc<Mutex<Vec<Value>>>,
    failing: Arc<AtomicBool>,
}

fn receiver() -> Receiver {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let got = Arc::new(Mutex::new(Vec::new()));
    let failing = Arc::new(AtomicBool::new(false));
    let (g, f) = (got.clone(), failing.clone());
    std::thread::spawn(move || {
        for stream in l.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut r = BufReader::new(stream.try_clone().unwrap());
            let mut len = 0usize;
            loop {
                let mut line = String::new();
                if r.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    len = v.trim().parse().unwrap_or(0);
                }
            }
            let mut body = vec![0; len];
            let _ = r.read_exact(&mut body);
            let status = if f.load(Ordering::SeqCst) {
                "500 Internal Server Error"
            } else {
                g.lock()
                    .unwrap()
                    .push(serde_json::from_slice(&body).unwrap_or(Value::Null));
                "200 OK"
            };
            let _ = write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
        }
    });
    Receiver { port, got, failing }
}

/// Waits for the receiver to have `n` deliveries.
async fn wait_for(rx: &Receiver, n: usize, secs: u64) -> Vec<Value> {
    let t0 = Instant::now();
    loop {
        let got = rx.got.lock().unwrap().clone();
        if got.len() >= n || t0.elapsed() > Duration::from_secs(secs) {
            return got;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn hooks_deliver_matching_changes() {
    let rx = receiver();
    let couch = Couch::in_memory();
    lounge_http::start_hooks(&couch);
    let app = router(couch);
    call(&app, "PUT", "/db", None).await;
    call(&app, "PUT", "/db/a", Some(json!({"status": "draft", "name": "A"}))).await;
    call(&app, "PUT", "/db/b", Some(json!({"status": "released", "name": "B"}))).await;
    let (s, _) = call(
        &app,
        "PUT",
        "/db/_design/h",
        Some(json!({"hooks": {"released": {
            "url": format!("http://127.0.0.1:{}/hook", rx.port),
            "selector": {"status": "released"},
            "transform": "function (doc) { return {name: doc.name}; }",
            "since": 0
        }}})),
    )
    .await;
    assert_eq!(s, 201);
    // the change from before the hook was made, since it starts at 0
    let got = wait_for(&rx, 1, 5).await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0]["db"], "db");
    assert_eq!(got[0]["hook"], "_design/h/released");
    assert_eq!(got[0]["results"][0]["id"], "b");
    assert_eq!(got[0]["results"][0]["value"], json!({"name": "B"}));
    // a draft released later
    let (_, a) = call(&app, "GET", "/db/a", None).await;
    let mut a2 = a.clone();
    a2["status"] = json!("released");
    call(&app, "PUT", "/db/a", Some(a2)).await;
    let got = wait_for(&rx, 2, 5).await;
    assert_eq!(got.len(), 2);
    assert_eq!(got[1]["results"][0]["id"], "a");
    // deletions are not sent unless asked
    let (_, b) = call(&app, "GET", "/db/b", None).await;
    call(
        &app,
        "DELETE",
        &format!("/db/b?rev={}", b["_rev"].as_str().unwrap()),
        None,
    )
    .await;
    // the receiver fails: the change waits, the error shows, then it goes through
    rx.failing.store(true, Ordering::SeqCst);
    call(&app, "PUT", "/db/c", Some(json!({"status": "released", "name": "C"}))).await;
    let t0 = Instant::now();
    loop {
        let (_, v) = call(&app, "GET", "/db/_hooks", None).await;
        if v["hooks"][0]["failures"].as_u64().unwrap_or(0) > 0 {
            assert!(v["hooks"][0]["last_error"].as_str().unwrap().contains("500"));
            assert_eq!(v["hooks"][0]["state"], "retrying");
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(5), "{v}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    rx.failing.store(false, Ordering::SeqCst);
    let got = wait_for(&rx, 3, 10).await;
    assert_eq!(got.len(), 3, "{got:?}");
    assert_eq!(got[2]["results"][0]["id"], "c");
    let (_, v) = call(&app, "GET", "/db/_hooks", None).await;
    assert_eq!(v["hooks"][0]["delivered"], 3);
    assert_eq!(v["hooks"][0]["pending_changes"], 0);
    assert_eq!(v["hooks"][0]["state"], "running");
    // an unusable hook is listed as such
    call(
        &app,
        "PUT",
        "/db/_design/bad",
        Some(json!({"hooks": {"x": {"url": "ftp://nowhere"}}})),
    )
    .await;
    let (_, v) = call(&app, "GET", "/db/_hooks", None).await;
    assert!(v["hooks"].as_array().unwrap().iter().any(|x| x["state"] == "invalid"));
}
