//! `/_utils`: Fauxton's files from a directory (`[chttpd] docroot`), as CouchDB serves them.

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use lounge_http::{router, Config, Couch};
use tower::ServiceExt;

async fn get(
    app: &axum::Router,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
) -> (u16, axum::http::HeaderMap, Vec<u8>) {
    let mut b = Request::builder().method(method).uri(path);
    for (k, v) in headers {
        b = b.header(*k, *v);
    }
    let resp = app.clone().oneshot(b.body(Body::empty()).unwrap()).await.unwrap();
    let s = resp.status().as_u16();
    let h = resp.headers().clone();
    (s, h, resp.into_body().collect().await.unwrap().to_bytes().to_vec())
}

#[tokio::test]
async fn fauxton_files() {
    let dir = std::env::temp_dir().join(format!("lounge-utils-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("dashboard.assets/js")).unwrap();
    std::fs::write(dir.join("index.html"), "<html>fauxton</html>").unwrap();
    std::fs::write(dir.join("dashboard.assets/js/bundle.js"), "var x = 1;").unwrap();
    std::fs::write(dir.join("favicon.ico"), [0u8, 1, 2]).unwrap();
    let secret = dir.parent().unwrap().join("lounge-utils-secret");
    std::fs::write(&secret, "no").unwrap();
    let app = router(
        Couch::new(Config {
            admins: vec![("adm".into(), "pass".into())],
            ini: vec![("chttpd".into(), "docroot".into(), dir.to_string_lossy().into_owned())],
            ..Default::default()
        })
        .unwrap(),
    );
    // /_utils → /_utils/ (no credentials needed: the page asks for a login)
    let (s, h, _) = get(&app, "GET", "/_utils", &[]).await;
    assert_eq!((s, h["location"].to_str().unwrap()), (301, "/_utils/"));
    let (s, h, b) = get(&app, "GET", "/_utils/", &[]).await;
    assert_eq!((s, b.as_slice()), (200, &b"<html>fauxton</html>"[..]));
    assert_eq!(h["content-type"], "text/html");
    assert!(h["content-security-policy"]
        .to_str()
        .unwrap()
        .contains("default-src 'self'"));
    assert_eq!(h["cache-control"], "private, must-revalidate");
    let (s, h, b) = get(&app, "GET", "/_utils/dashboard.assets/js/bundle.js", &[]).await;
    assert_eq!((s, b.as_slice()), (200, &b"var x = 1;"[..]));
    assert_eq!(h["content-type"], "application/javascript");
    // unchanged since: 304
    let modified = h["last-modified"].to_str().unwrap().to_string();
    let (s, _, b) = get(
        &app,
        "GET",
        "/_utils/dashboard.assets/js/bundle.js",
        &[("if-modified-since", &modified)],
    )
    .await;
    assert_eq!((s, b.len()), (304, 0));
    // HEAD: the headers only
    let (s, _, b) = get(&app, "HEAD", "/_utils/index.html", &[]).await;
    assert_eq!((s, b.len()), (200, 0));
    // nothing outside the directory, nothing missing, no other methods
    for p in [
        "/_utils/../lounge-utils-secret",
        "/_utils/%2e%2e/lounge-utils-secret",
        "/_utils/nope.js",
    ] {
        assert_eq!(get(&app, "GET", p, &[]).await.0, 404, "{p}");
    }
    assert_eq!(get(&app, "POST", "/_utils/", &[]).await.0, 405);
    let (s, h, b) = get(&app, "GET", "/favicon.ico", &[]).await;
    assert_eq!((s, b.as_slice()), (200, &[0u8, 1, 2][..]));
    assert_eq!(h["cache-control"], "public, max-age=31536000");
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_file(&secret);
}

#[tokio::test]
async fn cluster_setup_on_one_node() {
    let app = router(
        Couch::new(Config {
            admins: vec![("adm".into(), "pass".into())],
            ..Default::default()
        })
        .unwrap(),
    );
    let call = |method: &'static str, body: Option<&'static str>, auth: bool| {
        let app = app.clone();
        async move {
            let mut b = Request::builder()
                .method(method)
                .uri("/_cluster_setup")
                .header("content-type", "application/json");
            if auth {
                b = b.header("authorization", "Basic YWRtOnBhc3M=");
            }
            let resp = app
                .oneshot(b.body(body.map_or(Body::empty(), Body::from)).unwrap())
                .await
                .unwrap();
            let s = resp.status().as_u16();
            let v: serde_json::Value =
                serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap_or_default();
            (s, v)
        }
    };
    assert_eq!(call("GET", None, false).await.0, 401);
    let (s, v) = call("GET", None, true).await;
    assert_eq!(s, 200);
    assert!(v["state"].as_str().unwrap().starts_with("single_node_"), "{v}");
    let (s, _) = call(
        "POST",
        Some(r#"{"action":"enable_single_node","username":"adm","password":"pass"}"#),
        true,
    )
    .await;
    assert_eq!(s, 201);
    assert_eq!(call("GET", None, true).await.1["state"], "single_node_enabled");
    assert_eq!(
        call("POST", Some(r#"{"action":"add_node","host":"x"}"#), true).await.0,
        400
    );
    assert_eq!(call("POST", Some(r#"{"action":"nonsense"}"#), true).await.0, 400);
    assert_eq!(call("DELETE", None, true).await.0, 405);
}
