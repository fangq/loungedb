//! LoungeDB's document sizes: `/{db}/{doc}/_size`, `sizes=true` on listings, the largest
//! documents; on one shard and on four.

use axum::body::Body;
use axum::http::Request;
use base64::Engine;
use http_body_util::BodyExt;
use lounge_http::{router, Couch};
use serde_json::{json, Value};
use tower::ServiceExt;

struct T {
    app: axum::Router,
}

impl T {
    async fn call(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value, usize) {
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json")
            .header("accept", "application/json")
            .body(body.map_or(Body::empty(), |v| Body::from(v.to_string())))
            .unwrap();
        let resp = self.app.clone().oneshot(req).await.unwrap();
        let s = resp.status().as_u16();
        let b = resp.into_body().collect().await.unwrap().to_bytes();
        (s, serde_json::from_slice(&b).unwrap_or(Value::Null), b.len())
    }

    async fn ok(&self, method: &str, path: &str, body: Option<Value>) -> Value {
        let (s, v, _) = self.call(method, path, body).await;
        assert!((200..300).contains(&s), "{method} {path}: {s} {v}");
        v
    }
}

fn n(v: &Value) -> u64 {
    v.as_u64().unwrap_or_else(|| panic!("a number: {v}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn document_sizes() {
    let t = T {
        app: router(Couch::in_memory()),
    };
    let b64 = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
    // bytes that do not compress
    let mut x = 0x2545_f491_4f6c_dd1du64;
    let noise: Vec<u8> = (0..20_000)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 32) as u8
        })
        .collect();
    for create in ["/one", "/four?q=4"] {
        t.ok("PUT", create, None).await;
        let db = create.split('?').next().unwrap();
        // a small one
        let r = t.ok("PUT", &format!("{db}/small"), Some(json!({"a": 1}))).await;
        let s = t.ok("GET", &format!("{db}/small/_size"), None).await;
        assert_eq!(s["rev"], r["rev"]);
        assert!(n(&s["body"]["stored"]) > 0 && n(&s["body"]["bytes"]) > 0, "{s}");
        assert_eq!(s["attachments"]["count"], 0);
        assert_eq!(s["arrays"]["tiles"], 0);
        assert_eq!(s["total"]["stored"], s["body"]["stored"]);
        assert_eq!(s["revisions"]["leaves"], 1);
        // a body that compresses
        let text = "subject scanned at site boston, protocol T1w; ".repeat(400);
        t.ok("PUT", &format!("{db}/notes"), Some(json!({"text": text}))).await;
        let s = t.ok("GET", &format!("{db}/notes/_size"), None).await;
        assert!(n(&s["body"]["bytes"]) > 18_000, "{s}");
        assert!(n(&s["body"]["stored"]) * 4 < n(&s["body"]["bytes"]), "compressed: {s}");
        // attachments: compressible text, and bytes that do not compress
        t.ok(
            "PUT",
            &format!("{db}/scan"),
            Some(json!({"_attachments": {
                "log.txt": {"content_type": "text/plain", "data": b64(text.as_bytes())},
                "img.png": {"content_type": "image/png", "data": b64(&noise)},
            }})),
        )
        .await;
        let s = t.ok("GET", &format!("{db}/scan/_size"), None).await;
        assert_eq!(s["attachments"]["count"], 2);
        assert_eq!(n(&s["attachments"]["bytes"]), text.len() as u64 + 20_000);
        let st = n(&s["attachments"]["stored"]);
        assert!(st > 20_000 && st < 22_000, "the text compressed, the noise not: {s}");
        assert_eq!(
            n(&s["total"]["stored"]),
            n(&s["body"]["stored"]) + st + n(&s["arrays"]["stored"])
        );
        // N-D array data stored apart (a JData payload), and an array kept in the body
        t.ok(
            "PUT",
            &format!("{db}/vol"),
            Some(json!({
                "vol": {"_ArrayType_": "uint8", "_ArraySize_": [100, 200], "_ArrayZipData_": b64(&noise)},
                "small": {"_ArrayType_": "double", "_ArraySize_": [3], "_ArrayData_": [1.0, 2.0, 3.0]}
            })),
        )
        .await;
        let s = t.ok("GET", &format!("{db}/vol/_size"), None).await;
        assert_eq!(s["arrays"]["tiles"], 1, "{s}");
        assert_eq!(s["arrays"]["bytes"], 20_000);
        assert!(n(&s["arrays"]["stored"]) >= 20_000, "noise does not compress: {s}");
        assert!(n(&s["body"]["stored"]) < 1_000, "the payload is not in the body: {s}");
        // the size of the JSON answer, on request
        let (_, _, len) = t.call("GET", &format!("{db}/notes"), None).await;
        let s = t.ok("GET", &format!("{db}/notes/_size?json=true"), None).await;
        assert_eq!(n(&s["json"]), len as u64);
        // an older revision, and conflicts
        let old = t.ok("GET", &format!("{db}/small"), None).await["_rev"].clone();
        t.ok(
            "PUT",
            &format!("{db}/small"),
            Some(json!({"_rev": old, "a": 2, "more": "x".repeat(500)})),
        )
        .await;
        t.ok(
            "POST",
            &format!("{db}/_bulk_docs"),
            Some(json!({"new_edits": false, "docs": [{"_id": "small", "_rev": "2-aaaa", "b": 1}]})),
        )
        .await;
        let s = t.ok("GET", &format!("{db}/small/_size"), None).await;
        assert_eq!(s["revisions"]["leaves"], 2);
        assert!(n(&s["revisions"]["bytes"]) > n(&s["body"]["bytes"]));
        let s_old = t
            .ok("GET", &format!("{db}/small/_size?rev={}", old.as_str().unwrap()), None)
            .await;
        assert_eq!(s_old["rev"], old);
        // gone, or never there
        assert_eq!(t.call("GET", &format!("{db}/nope/_size"), None).await.0, 404);

        // listings
        let a = t.ok("GET", &format!("{db}/_all_docs?sizes=true"), None).await;
        for row in a["rows"].as_array().unwrap() {
            assert!(n(&row["size"]["stored"]) > 0, "{row}");
        }
        let f = t
            .ok(
                "POST",
                &format!("{db}/_find"),
                Some(json!({"selector": {"a": {"$gt": 0}}, "sizes": true})),
            )
            .await;
        assert_eq!(
            f["sizes"].as_array().unwrap().len(),
            f["docs"].as_array().unwrap().len()
        );
        t.ok(
            "PUT",
            &format!("{db}/_tree/p/one"),
            Some(json!({"x": "y".repeat(3000)})),
        )
        .await;
        t.ok("PUT", &format!("{db}/_tree/p/q/two"), Some(json!({"x": 1}))).await;
        let l = t.ok("GET", &format!("{db}/_tree/p/?sizes=true"), None).await;
        assert!(n(&l["docs"][0]["size"]["stored"]) > 0, "{l}");
        assert_eq!(l["folders"][0]["size"]["docs"], 1);
        assert_eq!(l["size"]["docs"], 2);
        assert_eq!(
            n(&l["size"]["stored"]),
            n(&l["docs"][0]["size"]["stored"]) + n(&l["folders"][0]["size"]["stored"])
        );

        // the largest
        let top = t.ok("GET", &format!("{db}/_sizes?top=2"), None).await;
        let ids: Vec<&str> = top["docs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["id"].as_str().unwrap())
            .collect();
        // scan: 20,104 bytes of attachments stored; vol: 20,001 of array data
        assert_eq!(ids, ["scan", "vol"], "{top}");
        let top = t.ok("GET", &format!("{db}/_sizes?folder=p"), None).await;
        let ids: Vec<&str> = top["docs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["p/one", "p/q/two"]);
        assert_eq!(t.call("GET", &format!("{db}/_sizes?top=0"), None).await.0, 400);
    }
}
