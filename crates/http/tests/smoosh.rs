//! Automatic compaction (`[smoosh]`, after CouchDB's smoosh): a database whose file is mostly
//! no longer in use is compacted without a `POST /{db}/_compact`.

use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::Request;
use base64::Engine;
use http_body_util::BodyExt;
use lounge_http::{router, Config, Couch};
use serde_json::{json, Value};
use tower::ServiceExt;

async fn call(app: &axum::Router, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .header("accept", "application/json")
        .body(body.map_or(Body::empty(), |b| Body::from(b.to_string())))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let s = resp.status().as_u16();
    let b = resp.into_body().collect().await.unwrap().to_bytes();
    (s, serde_json::from_slice(&b).unwrap_or(Value::Null))
}

fn noise(seed: u64, n: usize) -> String {
    let mut x = seed | 1;
    let bytes: Vec<u8> = (0..n)
        .map(|_| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (x >> 56) as u8
        })
        .collect();
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

/// A server on a data directory of its own, with automatic compaction running.
fn server(name: &str, ini: &[(&str, &str, &str)]) -> axum::Router {
    let dir = std::env::temp_dir().join(format!("lounge-smoosh-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let couch = Couch::new(Config {
        data_dir: Some(dir),
        ini: ini
            .iter()
            .map(|(s, k, v)| (s.to_string(), k.to_string(), v.to_string()))
            .collect(),
        ..Default::default()
    })
    .unwrap();
    lounge_http::start_compaction(&couch);
    router(couch)
}

/// An attachment replaced 30 times: 30 copies of 200 KB, one of them in use.
async fn churn(app: &axum::Router) -> (u64, u64) {
    assert_eq!(call(app, "PUT", "/db", None).await.0, 201);
    let mut rev: Option<String> = None;
    for i in 0..30 {
        let mut doc =
            json!({"_attachments": {"a": {"content_type": "application/octet-stream", "data": noise(i, 200_000)}}});
        if let Some(r) = &rev {
            doc["_rev"] = json!(r);
        }
        let (s, b) = call(app, "PUT", "/db/d", Some(doc)).await;
        assert_eq!(s, 201, "{b}");
        rev = b["rev"].as_str().map(String::from);
    }
    sizes(app).await
}

async fn sizes(app: &axum::Router) -> (u64, u64) {
    let (_, info) = call(app, "GET", "/db", None).await;
    (
        info["sizes"]["file"].as_u64().unwrap(),
        info["sizes"]["active"].as_u64().unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_database_mostly_unused_is_compacted() {
    let app = server(
        "on",
        &[("smoosh", "staleness", "0"), ("smoosh.ratio_dbs", "min_size", "0")],
    );
    // smoosh may begin while the attachment is still being replaced (staleness 0): the file
    // need not be large here, but 6 MB were written, and it ends below twice what is in use
    let (_, active) = churn(&app).await;
    // in use: the last revision and its attachment (200 KB as stored), as CouchDB counts it
    assert!((190_000..400_000).contains(&active), "active {active}");
    // the channels, as smoosh's status gives them
    let (s, st) = call(&app, "GET", "/_node/_local/_smoosh/status", None).await;
    assert_eq!(s, 200);
    for ch in [
        "ratio_dbs",
        "slack_dbs",
        "upgrade_dbs",
        "ratio_views",
        "slack_views",
        "upgrade_views",
        "index_cleanup",
    ] {
        assert!(st["channels"][ch]["waiting"].is_object(), "{ch}: {st}");
    }
    let t0 = Instant::now();
    let mut seen_task = false;
    loop {
        let (_, tasks) = call(&app, "GET", "/_active_tasks", None).await;
        seen_task |= tasks
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["type"] == "database_compaction");
        let (file, active) = sizes(&app).await;
        let (_, info) = call(&app, "GET", "/db", None).await;
        if file < 2 * active && info["compact_running"] == json!(false) {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "not compacted: {file} for {active}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // the document reads as before
    let (s, d) = call(&app, "GET", "/db/d?attachments=true", None).await;
    assert_eq!(s, 200);
    assert_eq!(d["_attachments"]["a"]["data"], json!(noise(29, 200_000)));
    let _ = seen_task;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_starts_outside_the_window_or_when_turned_off() {
    // a window that starts in two hours (UTC) and ends an hour later
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let hm = |s: u64| format!("{:02}:{:02}", (s % 86_400) / 3600, (s % 3600) / 60);
    let (from, to) = (hm(now + 7200), hm(now + 10_800));
    for (name, ini) in [
        (
            "window",
            vec![
                ("smoosh", "staleness", "0"),
                ("smoosh.ratio_dbs", "min_size", "0"),
                ("smoosh.ratio_dbs", "from", from.as_str()),
                ("smoosh.ratio_dbs", "to", to.as_str()),
                ("smoosh.slack_dbs", "from", from.as_str()),
                ("smoosh.slack_dbs", "to", to.as_str()),
            ],
        ),
        (
            "off",
            vec![
                ("smoosh", "staleness", "0"),
                ("smoosh", "enabled", "false"),
                ("smoosh.ratio_dbs", "min_size", "0"),
            ],
        ),
    ] {
        let app = server(name, &ini);
        let before = churn(&app).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        let after = sizes(&app).await;
        assert!(after.0 >= before.0, "{name}: compacted: {before:?} -> {after:?}");
        if name == "window" {
            let (_, st) = call(&app, "GET", "/_node/_local/_smoosh/status", None).await;
            assert_eq!(st["channels"]["ratio_dbs"]["waiting"]["size"], json!(1), "{st}");
        }
    }
}
