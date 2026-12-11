//! LoungeDB's folders: ids as paths, `/{db}/_tree/...` URLs, listings with counts, folder
//! filters on `_all_docs`, `_find`, `_changes` and view `_find`, usage per folder, moving
//! and deleting folders; on one shard and on four.

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use lounge_http::{router, Couch};
use serde_json::{json, Value};
use tower::ServiceExt;

struct T {
    app: axum::Router,
}

impl T {
    async fn raw(&self, method: &str, path: &str, body: Vec<u8>, ctype: &str) -> (u16, Vec<u8>) {
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", ctype)
            .body(Body::from(body))
            .unwrap();
        let resp = self.app.clone().oneshot(req).await.unwrap();
        let s = resp.status().as_u16();
        (s, resp.into_body().collect().await.unwrap().to_bytes().to_vec())
    }

    async fn call(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
        let (s, b) = self
            .raw(
                method,
                path,
                body.map_or(vec![], |v| v.to_string().into_bytes()),
                "application/json",
            )
            .await;
        (s, serde_json::from_slice(&b).unwrap_or(Value::Null))
    }

    async fn ok(&self, method: &str, path: &str, body: Option<Value>) -> Value {
        let (s, v) = self.call(method, path, body).await;
        assert!((200..300).contains(&s), "{method} {path}: {s} {v}");
        v
    }
}

fn names(v: &Value, list: &str) -> Vec<String> {
    v[list]
        .as_array()
        .unwrap_or_else(|| panic!("{list}: {v}"))
        .iter()
        .map(|x| x["name"].as_str().unwrap().to_string())
        .collect()
}

fn ids(v: &Value, list: &str, field: &str) -> Vec<String> {
    v[list]
        .as_array()
        .unwrap_or_else(|| panic!("{list}: {v}"))
        .iter()
        .map(|x| x[field].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn folders() {
    let t = T {
        app: router(Couch::in_memory()),
    };
    for create in ["/one", "/four?q=4"] {
        t.ok("PUT", create, None).await;
        let db = create.split('?').next().unwrap();
        let all = [
            "study1/readme",
            "study1/sub-01/T1w",
            "study1/sub-01/T2w",
            "study1/sub-01/anat/x",
            "study1/sub-02/T1w",
            "study2/sub-01/T1w",
            "top",
            "a--b--c",
        ];
        let docs: Vec<Value> = all.iter().map(|id| json!({"_id": id, "v": 1})).collect();
        t.ok("POST", &format!("{db}/_bulk_docs"), Some(json!({ "docs": docs })))
            .await;
        t.ok("PUT", &format!("{db}/_design/d"), Some(json!({"views": {}})))
            .await;

        // documents by path
        let r = t
            .ok("PUT", &format!("{db}/_tree/study1/sub-03/T1w"), Some(json!({"v": 3})))
            .await;
        assert_eq!(r["id"], "study1/sub-03/T1w");
        let d = t.ok("GET", &format!("{db}/_tree/study1/sub-03/T1w"), None).await;
        assert_eq!(
            (d["_id"].as_str(), d["v"].as_i64()),
            (Some("study1/sub-03/T1w"), Some(3))
        );
        let d2 = t.ok("GET", &format!("{db}/study1%2Fsub-03%2FT1w"), None).await;
        assert_eq!(d, d2);
        assert_eq!(t.call("GET", &format!("{db}/_tree/study1/nope"), None).await.0, 404);

        // the root: folders with counts, documents, no design documents
        let root = t.ok("GET", &format!("{db}/_tree/"), None).await;
        assert_eq!(names(&root, "folders"), ["study1", "study2"]);
        assert_eq!(root["folders"][0]["docs"], 6);
        assert_eq!(root["folders"][1]["docs"], 1);
        assert_eq!(names(&root, "docs"), ["a--b--c", "top"]);
        // a folder
        let s1 = t.ok("GET", &format!("{db}/_tree/study1/"), None).await;
        assert_eq!(names(&s1, "folders"), ["sub-01", "sub-02", "sub-03"]);
        let counts: Vec<u64> = s1["folders"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["docs"].as_u64().unwrap())
            .collect();
        assert_eq!(counts, [3, 1, 1]);
        assert_eq!(ids(&s1, "docs", "id"), ["study1/readme"]);
        assert_eq!(s1["total_docs"], 6);
        assert!(s1["docs"][0]["rev"].is_string());
        // two levels down
        let s2 = t.ok("GET", &format!("{db}/_tree/study1/?depth=2"), None).await;
        assert_eq!(names(&s2, "folders"), ["sub-01/anat"]);
        assert_eq!(
            names(&s2, "docs"),
            ["readme", "sub-01/T1w", "sub-01/T2w", "sub-02/T1w", "sub-03/T1w"]
        );
        // another delimiter
        let a = t.ok("GET", &format!("{db}/_tree/a/?delimiter=--"), None).await;
        assert_eq!(names(&a, "folders"), ["b"]);
        let c = t.ok("GET", &format!("{db}/_tree/a/b/c?delimiter=--"), None).await;
        assert_eq!(c["_id"], "a--b--c");
        // pages
        let mut got = Vec::new();
        let mut bm = String::new();
        for _ in 0..20 {
            let p = t
                .ok(
                    "GET",
                    &format!("{db}/_tree/study1/?limit=2&counts=false&bookmark={bm}"),
                    None,
                )
                .await;
            assert!(p["folders"].as_array().unwrap().iter().all(|f| f.get("docs").is_none()));
            got.extend(ids(&p, "folders", "path"));
            got.extend(ids(&p, "docs", "id"));
            match p["bookmark"].as_str() {
                Some(b) => bm = b.to_string(),
                None => break,
            }
        }
        got.sort();
        assert_eq!(
            got,
            ["study1/readme", "study1/sub-01/", "study1/sub-02/", "study1/sub-03/"]
        );
        // include_docs
        let p = t
            .ok("GET", &format!("{db}/_tree/study1/?include_docs=true"), None)
            .await;
        assert_eq!(p["docs"][0]["doc"]["v"], 1);

        // folder filters
        let r = t.ok("GET", &format!("{db}/_all_docs?folder=study1/sub-01"), None).await;
        assert_eq!(
            ids(&r, "rows", "id"),
            ["study1/sub-01/T1w", "study1/sub-01/T2w", "study1/sub-01/anat/x"]
        );
        let r = t
            .ok(
                "GET",
                &format!("{db}/_all_docs?folder=study1/sub-01&descending=true&limit=2"),
                None,
            )
            .await;
        assert_eq!(ids(&r, "rows", "id"), ["study1/sub-01/anat/x", "study1/sub-01/T2w"]);
        let find = |body: Value| {
            let t = &t;
            let path = format!("{db}/_find");
            async move { t.ok("POST", &path, Some(body)).await }
        };
        let r = find(json!({"selector": {}, "folder": "study1", "depth": 1})).await;
        assert_eq!(ids(&r, "docs", "_id"), ["study1/readme"]);
        let r = find(json!({"selector": {"v": 1}, "folder": "study1", "depth": 2})).await;
        assert_eq!(
            ids(&r, "docs", "_id"),
            [
                "study1/readme",
                "study1/sub-01/T1w",
                "study1/sub-01/T2w",
                "study1/sub-02/T1w"
            ]
        );
        let r = find(json!({"selector": {}, "folder": "study1/"})).await;
        assert_eq!(r["docs"].as_array().unwrap().len(), 6);
        let (s, _) = t
            .call(
                "POST",
                &format!("{db}/_find"),
                Some(json!({"selector": {}, "folder": "a", "delimiter": "--", "depth": 1})),
            )
            .await;
        assert_eq!(s, 400, "depth with a two-character delimiter");
        let r = t.ok("GET", &format!("{db}/_changes?folder=study2"), None).await;
        assert_eq!(ids(&r, "results", "id"), ["study2/sub-01/T1w"]);
        t.ok(
            "PUT",
            &format!("{db}/_design/v"),
            Some(json!({"views": {"all": {"map": "function(d){ emit(d.v, null); }"}}})),
        )
        .await;
        let r = t
            .ok(
                "POST",
                &format!("{db}/_design/v/_view/all/_find"),
                Some(json!({"selector": {"key": 1}, "folder": "study1/sub-01"})),
            )
            .await;
        assert_eq!(r["rows"].as_array().unwrap().len(), 3);

        // usage per folder
        t.ok("GET", &format!("{db}/_tree/study1/sub-01/T1w"), None).await;
        t.ok("GET", &format!("{db}/_tree/study1/sub-02/T1w"), None).await;
        let st = t.ok("GET", &format!("{db}/_tree/study1/?stats=true"), None).await;
        // sub-03/T1w by path and by %2F, then sub-01/T1w and sub-02/T1w
        assert_eq!(st["totals"]["reads"], 4, "{st}");
        assert_eq!(st["docs"], 6);

        // move a folder, its attachments too
        let rev = t.ok("GET", &format!("{db}/_tree/study1/sub-01/T1w"), None).await["_rev"].clone();
        let (s, _) = t
            .raw(
                "PUT",
                &format!("{db}/study1%2Fsub-01%2FT1w/img.png?rev={}", rev.as_str().unwrap()),
                b"PNGDATA".to_vec(),
                "image/png",
            )
            .await;
        assert_eq!(s, 201);
        let m = t
            .ok(
                "POST",
                &format!("{db}/_tree/study1/sub-01/"),
                Some(json!({"move_to": "study3/s1"})),
            )
            .await;
        assert_eq!((m["moved"].as_u64(), m["ok"].as_bool()), (Some(3), Some(true)), "{m}");
        let s3 = t.ok("GET", &format!("{db}/_tree/study3/s1/"), None).await;
        assert_eq!(names(&s3, "docs"), ["T1w", "T2w"]);
        assert_eq!(names(&s3, "folders"), ["anat"]);
        assert_eq!(t.ok("GET", &format!("{db}/_tree/study1/"), None).await["total_docs"], 3);
        let (s, b) = t
            .raw("GET", &format!("{db}/study3%2Fs1%2FT1w/img.png"), vec![], "")
            .await;
        assert_eq!((s, b.as_slice()), (200, &b"PNGDATA"[..]));
        // into itself, or onto ids taken
        let (s, _) = t
            .call(
                "POST",
                &format!("{db}/_tree/study3/"),
                Some(json!({"move_to": "study3/inner"})),
            )
            .await;
        assert_eq!(s, 400);
        t.ok("PUT", &format!("{db}/_tree/p/x"), Some(json!({}))).await;
        t.ok("PUT", &format!("{db}/_tree/p/y"), Some(json!({}))).await;
        t.ok("PUT", &format!("{db}/_tree/q/x"), Some(json!({}))).await;
        let m = t
            .ok("POST", &format!("{db}/_tree/p/"), Some(json!({"move_to": "q/"})))
            .await;
        assert_eq!((m["moved"].as_u64(), m["ok"].as_bool()), (Some(1), Some(false)), "{m}");
        assert_eq!(m["errors"][0]["error"], "conflict");
        assert_eq!(t.call("GET", &format!("{db}/_tree/p/x"), None).await.0, 200);

        // delete a folder
        assert_eq!(t.call("DELETE", &format!("{db}/_tree/study3/"), None).await.0, 400);
        assert_eq!(
            t.call("DELETE", &format!("{db}/_tree/?recursive=true"), None).await.0,
            400
        );
        let d = t
            .ok("DELETE", &format!("{db}/_tree/study3/?recursive=true"), None)
            .await;
        assert_eq!(d["deleted"], 3);
        let root = t.ok("GET", &format!("{db}/_tree/"), None).await;
        assert!(!names(&root, "folders").contains(&"study3".to_string()));
        // a document by path, deleted by path
        let r = t.ok("GET", &format!("{db}/_tree/top"), None).await;
        t.ok(
            "DELETE",
            &format!("{db}/_tree/top?rev={}", r["_rev"].as_str().unwrap()),
            None,
        )
        .await;
        assert_eq!(t.call("GET", &format!("{db}/top"), None).await.0, 404);
    }
}
