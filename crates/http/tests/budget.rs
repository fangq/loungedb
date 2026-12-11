//! LoungeDB's response budget: a document that would carry more attachment or array data
//! than `[loungedb] max_inline_bytes` is refused (413) unless asked for with `large=true`;
//! replicators are not held to it; zips of bundles have `max_bundle_bytes`.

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

impl T {
    async fn call(&self, method: &str, path: &str, body: Option<Value>, accept: &str) -> (u16, Value, usize) {
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json")
            .header("accept", accept)
            .body(body.map_or(Body::empty(), |v| Body::from(v.to_string())))
            .unwrap();
        let resp = self.app.clone().oneshot(req).await.unwrap();
        let s = resp.status().as_u16();
        let b = resp.into_body().collect().await.unwrap().to_bytes();
        (s, serde_json::from_slice(&b).unwrap_or(Value::Null), b.len())
    }

    async fn status(&self, method: &str, path: &str, body: Option<Value>) -> u16 {
        self.call(method, path, body, "application/json").await.0
    }
}

fn app(ini: Vec<(&str, &str)>) -> T {
    T {
        app: router(
            Couch::new(Config {
                ini: ini
                    .into_iter()
                    .map(|(k, v)| ("loungedb".to_string(), k.to_string(), v.to_string()))
                    .collect(),
                ..Default::default()
            })
            .unwrap(),
        ),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn response_budget() {
    let t = app(vec![("max_inline_bytes", "4000")]);
    let b64 = |n: usize| base64::engine::general_purpose::STANDARD.encode(vec![7u8; n]);
    t.status("PUT", "/db", None).await;
    // a document with a big attachment and a small one; another with array data stored apart
    let atts = json!({"_attachments": {
        "big/scan.nii.gz": {"content_type": "application/octet-stream", "data": b64(10_000)},
        "small/readme.txt": {"content_type": "application/octet-stream", "data": b64(100)}
    }});
    assert_eq!(t.status("PUT", "/db/a", Some(atts)).await, 201);
    let arr =
        json!({"name": "vol", "vol": {"_ArrayType_": "uint8", "_ArraySize_": [6000], "_ArrayZipData_": b64(6000)}});
    assert_eq!(t.status("PUT", "/db/v", Some(arr)).await, 201);
    t.status("PUT", "/db/small", Some(json!({"x": 1}))).await;

    // stubs are fine; the data is not, unless asked for
    assert_eq!(t.status("GET", "/db/a", None).await, 200);
    let (st, v, _) = t.call("GET", "/db/a?attachments=true", None, "application/json").await;
    assert_eq!((st, v["error"].as_str()), (413, Some("response_too_large")), "{v}");
    assert!(v["reason"].as_str().unwrap().contains("large=true"));
    assert_eq!(
        t.call("GET", "/db/a?attachments=true", None, "multipart/related")
            .await
            .0,
        413
    );
    let (st, v, _) = t
        .call("GET", "/db/a?attachments=true&large=true", None, "application/json")
        .await;
    assert_eq!(
        (st, v["_attachments"]["big/scan.nii.gz"]["data"].as_str().map(str::len)),
        (200, Some(13_336))
    );
    // one folder of them, within the budget
    let (st, v, _) = t
        .call(
            "GET",
            "/db/a?attachments=true&atts_under=small/",
            None,
            "application/json",
        )
        .await;
    assert_eq!((st, v["_attachments"].as_object().map(|o| o.len())), (200, Some(1)));
    // one attachment by itself: as large as it is
    let (st, _, len) = t.call("GET", "/db/a/big/scan.nii.gz", None, "*/*").await;
    assert_eq!((st, len), (200, 10_000));

    // array data: refused whole, readable in part
    assert_eq!(t.status("GET", "/db/v", None).await, 413);
    assert_eq!(t.status("GET", "/db/v?large=true", None).await, 200);
    assert_eq!(t.status("GET", "/db/v/_jpath/%24.name", None).await, 200);
    // listings that would carry it
    assert_eq!(t.status("GET", "/db/_all_docs?include_docs=true", None).await, 413);
    assert_eq!(
        t.status("GET", "/db/_all_docs?include_docs=true&large=true", None)
            .await,
        200
    );
    assert_eq!(t.status("GET", "/db/_all_docs", None).await, 200);
    assert_eq!(t.status("GET", "/db/_changes?include_docs=true", None).await, 413);
    let (st, v, _) = t
        .call(
            "POST",
            "/db/_find",
            Some(json!({"selector": {"name": "vol"}})),
            "application/json",
        )
        .await;
    assert_eq!(st, 413, "{v}");
    assert_eq!(
        t.status("POST", "/db/_find", Some(json!({"selector": {"x": 1}}))).await,
        200
    );
    t.status(
        "PUT",
        "/db/_design/d",
        Some(json!({"views": {"all": {"map": "function(d){ emit(d._id, null); }"}}})),
    )
    .await;
    assert_eq!(
        t.status("GET", "/db/_design/d/_view/all?include_docs=true", None).await,
        413
    );
    assert_eq!(t.status("GET", "/db/_design/d/_view/all", None).await, 200);
    let (st, v, _) = t
        .call(
            "POST",
            "/db/_bulk_get",
            Some(json!({"docs": [{"id": "v"}, {"id": "small"}]})),
            "application/json",
        )
        .await;
    assert_eq!(st, 200, "{v}");
    assert_eq!(
        v["results"][0]["docs"][0]["error"]["error"], "response_too_large",
        "{v}"
    );
    assert!(v["results"][1]["docs"][0]["ok"].is_object());
    // replicators get it all
    let (st, v, _) = t
        .call(
            "POST",
            "/db/_bulk_get?revs=true&attachments=true",
            Some(json!({"docs": [{"id": "a"}]})),
            "application/json",
        )
        .await;
    assert_eq!(st, 200);
    assert!(
        v["results"][0]["docs"][0]["ok"]["_attachments"]["big/scan.nii.gz"]["data"].is_string(),
        "{v}"
    );
    let (st, _) = {
        let (s, v, _) = t
            .call(
                "POST",
                "/_replicate",
                Some(json!({"source": "db", "target": "copy", "create_target": true})),
                "application/json",
            )
            .await;
        (s, v)
    };
    assert_eq!(st, 200);
    assert_eq!(t.status("GET", "/copy/v?large=true", None).await, 200);

    // off
    let t = app(vec![("max_inline_bytes", "0")]);
    t.status("PUT", "/db", None).await;
    let big = json!({"_attachments": {"x": {"content_type": "text/plain", "data": b64(100_000)}}});
    t.status("PUT", "/db/a", Some(big)).await;
    assert_eq!(t.status("GET", "/db/a?attachments=true", None).await, 200);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bundle_size_limit() {
    let base = std::env::temp_dir().join(format!("lounge-budget-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let root = base.join("md5");
    let mut manifest = String::new();
    for (i, n) in [3000usize, 3000].iter().enumerate() {
        let data = vec![i as u8; *n];
        let h: String = hashing::md5_hex(&data);
        let dir = root.join(&h[..2]).join(&h[2..4]);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(&h), &data).unwrap();
        manifest.push_str(&format!("md5:{h}\t{n}\tf{i}.bin\n"));
    }
    let t = T {
        app: router(
            Couch::new(Config {
                ini: vec![
                    ("loungedb".into(), "cas".into(), format!("md5:{}", root.display())),
                    ("loungedb".into(), "max_bundle_bytes".into(), "5000".into()),
                ],
                ..Default::default()
            })
            .unwrap(),
        ),
    };
    t.status("PUT", "/ds", None).await;
    let doc = json!({"_attachments": {"manifest.tsv": {"content_type": "text/plain",
        "data": base64::engine::general_purpose::STANDARD.encode(&manifest)}}});
    t.status("PUT", "/ds/d", Some(doc)).await;
    let (st, v, _) = t.call("GET", "/ds/d/_bundle", None, "*/*").await;
    assert_eq!((st, v["error"].as_str()), (413, Some("response_too_large")));
    assert_eq!(t.call("GET", "/ds/d/_bundle?paths=f0.bin", None, "*/*").await.0, 200);
    assert_eq!(t.call("GET", "/ds/d/_bundle?large=true", None, "*/*").await.0, 200);
    assert_eq!(t.call("GET", "/ds/d/_bundle?format=manifest", None, "*/*").await.0, 200);
    let _ = std::fs::remove_dir_all(&base);
}

mod hashing {
    use md5::Digest;

    pub fn md5_hex(b: &[u8]) -> String {
        md5::Md5::digest(b).iter().map(|x| format!("{x:02x}")).collect()
    }
}
