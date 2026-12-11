//! LoungeDB's folders of attachments: listings in one document, a document with one folder's
//! attachments, folders renamed and deleted in one revision (and replicated after), and
//! usage per folder; on one shard and on four.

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
    async fn raw(&self, method: &str, path: &str, accept: &str) -> (u16, Vec<u8>, String) {
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header("accept", accept)
            .body(Body::empty())
            .unwrap();
        let resp = self.app.clone().oneshot(req).await.unwrap();
        let s = resp.status().as_u16();
        let ct = resp
            .headers()
            .get("content-type")
            .map(|v| v.to_str().unwrap().to_string())
            .unwrap_or_default();
        (s, resp.into_body().collect().await.unwrap().to_bytes().to_vec(), ct)
    }

    async fn call(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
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
        (s, serde_json::from_slice(&b).unwrap_or(Value::Null))
    }

    async fn ok(&self, method: &str, path: &str, body: Option<Value>) -> Value {
        let (s, v) = self.call(method, path, body).await;
        assert!((200..300).contains(&s), "{method} {path}: {s} {v}");
        v
    }
}

fn b64(t: &str) -> String {
    base64::engine::general_purpose::STANDARD.encode(t)
}

fn names(v: &Value, list: &str) -> Vec<String> {
    v[list]
        .as_array()
        .unwrap_or_else(|| panic!("{list}: {v}"))
        .iter()
        .map(|x| x["name"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn folders_of_files() {
    let t = T {
        app: router(Couch::in_memory()),
    };
    for create in ["/one", "/four?q=4"] {
        t.ok("PUT", create, None).await;
        let db = create.split('?').next().unwrap();
        let files = [
            ("anat/T1w.nii", "t1 data"),
            ("anat/T2w.nii", "t2"),
            ("func/run-1/bold.nii", "bold one"),
            ("func/run-1/events.tsv", "onset\tdur"),
            ("func/run-2/bold.nii", "bold two"),
            ("readme.txt", "hello"),
        ];
        let mut atts = serde_json::Map::new();
        for (n, d) in files {
            atts.insert(
                n.into(),
                json!({"content_type": "application/octet-stream", "data": b64(d)}),
            );
        }
        t.ok(
            "PUT",
            &format!("{db}/scan"),
            Some(json!({"v": 1, "_attachments": atts})),
        )
        .await;

        // listings
        let root = t.ok("GET", &format!("{db}/scan/_files/"), None).await;
        assert_eq!(names(&root, "folders"), ["anat", "func"]);
        assert_eq!(root["folders"][0]["files"], 2);
        assert_eq!(root["folders"][0]["bytes"], 9);
        assert_eq!(root["folders"][1]["files"], 3);
        assert_eq!(names(&root, "files"), ["readme.txt"]);
        assert_eq!(root["files"][0]["length"], 5);
        assert!(root["files"][0]["digest"].as_str().unwrap().starts_with("md5-"));
        assert_eq!(root["total_files"], 6);
        let func = t.ok("GET", &format!("{db}/scan/_files/func/"), None).await;
        assert_eq!(names(&func, "folders"), ["run-1", "run-2"]);
        assert_eq!(func["folders"][0]["path"], "func/run-1/");
        assert_eq!(func["total_files"], 3);
        let deep = t.ok("GET", &format!("{db}/scan/_files/?depth=2"), None).await;
        assert_eq!(names(&deep, "folders"), ["func/run-1", "func/run-2"]);
        assert_eq!(names(&deep, "files"), ["anat/T1w.nii", "anat/T2w.nii", "readme.txt"]);
        assert_eq!(t.call("GET", &format!("{db}/scan/_files/nope/"), None).await.0, 404);
        assert_eq!(t.call("GET", &format!("{db}/none/_files/"), None).await.0, 404);

        // the document with one folder's attachments
        let d = t.ok("GET", &format!("{db}/scan?atts_under=func/run-1/"), None).await;
        let keys: Vec<&String> = d["_attachments"].as_object().unwrap().keys().collect();
        assert_eq!(keys, ["func/run-1/bold.nii", "func/run-1/events.tsv"]);
        let d = t
            .ok("GET", &format!("{db}/scan?atts_under=anat/&attachments=true"), None)
            .await;
        assert_eq!(d["_attachments"]["anat/T2w.nii"]["data"], b64("t2"), "{d}");
        assert_eq!(d["_attachments"].as_object().unwrap().len(), 2);
        let d = t.ok("GET", &format!("{db}/scan?atts_under=zzz/"), None).await;
        assert!(d.get("_attachments").is_none(), "{d}");
        let (s, body, ct) = t
            .raw(
                "GET",
                &format!("{db}/scan?atts_under=anat/&attachments=true"),
                "multipart/related",
            )
            .await;
        assert_eq!(s, 200);
        assert!(ct.starts_with("multipart/related"), "{ct}");
        let body = String::from_utf8_lossy(&body);
        assert!(body.contains("t1 data") && !body.contains("bold one"), "{body}");

        // a copy elsewhere, before the files move
        let copy = format!("{}-copy", &db[1..]);
        t.ok(
            "POST",
            "/_replicate",
            Some(json!({"source": &db[1..], "target": copy, "create_target": true})),
        )
        .await;

        // renamed in one revision, the data not copied
        let rev = t.ok("GET", &format!("{db}/scan"), None).await["_rev"].clone();
        assert_eq!(
            t.call(
                "POST",
                &format!("{db}/scan/_files/func/"),
                Some(json!({"move_to": "old/func"}))
            )
            .await
            .0,
            409,
            "a rev is needed"
        );
        let m = t
            .ok(
                "POST",
                &format!("{db}/scan/_files/func/"),
                Some(json!({"move_to": "old/func", "rev": rev})),
            )
            .await;
        assert_eq!(m["moved"], 3);
        let new_rev = m["rev"].as_str().unwrap().to_string();
        assert!(new_rev.starts_with("2-"), "{m}");
        let (s, b, _) = t.raw("GET", &format!("{db}/scan/old/func/run-2/bold.nii"), "*/*").await;
        assert_eq!((s, b.as_slice()), (200, &b"bold two"[..]));
        assert_eq!(
            t.raw("GET", &format!("{db}/scan/func/run-2/bold.nii"), "*/*").await.0,
            404
        );
        let d = t.ok("GET", &format!("{db}/scan"), None).await;
        assert_eq!(d["_attachments"]["old/func/run-1/bold.nii"]["revpos"], 2);
        assert_eq!(d["_attachments"]["anat/T1w.nii"]["revpos"], 1);
        // replicated after the move: the copy gets the renamed files with their data
        t.ok("POST", "/_replicate", Some(json!({"source": &db[1..], "target": copy})))
            .await;
        let (s, b, _) = t
            .raw("GET", &format!("/{copy}/scan/old/func/run-1/events.tsv"), "*/*")
            .await;
        assert_eq!((s, b.as_slice()), (200, &b"onset\tdur"[..]));
        // into itself, onto files there, or nothing to move
        let bad = |to: &str| json!({"move_to": to, "rev": new_rev});
        assert_eq!(
            t.call("POST", &format!("{db}/scan/_files/old/"), Some(bad("old/inner")))
                .await
                .0,
            400
        );
        assert_eq!(
            t.call("POST", &format!("{db}/scan/_files/old/"), Some(bad("_x")))
                .await
                .0,
            400
        );
        assert_eq!(
            t.call("POST", &format!("{db}/scan/_files/nope/"), Some(bad("x")))
                .await
                .0,
            404
        );
        let r = t
            .ok(
                "PUT",
                &format!("{db}/scan?rev={new_rev}"),
                Some({
                    let mut d = t.ok("GET", &format!("{db}/scan"), None).await;
                    d["_attachments"]["x/anat/T2w.nii"] = json!({"content_type": "text/plain", "data": b64("other")});
                    d
                }),
            )
            .await;
        let rev3 = r["rev"].as_str().unwrap().to_string();
        let (s, v) = t
            .call(
                "POST",
                &format!("{db}/scan/_files/anat/"),
                Some(json!({"move_to": "x/anat", "rev": rev3})),
            )
            .await;
        assert_eq!((s, v["error"].as_str()), (409, Some("file_exists")), "{v}");

        // usage per folder of files
        t.raw("GET", &format!("{db}/scan/old/func/run-1/bold.nii"), "*/*").await;
        let st = t.ok("GET", &format!("{db}/scan/_files/old/?stats=true"), None).await;
        assert_eq!(st["totals"]["reads"], 2, "{st}");
        assert_eq!(st["files_counted"], 2);

        // a folder deleted in one revision
        assert_eq!(t.call("DELETE", &format!("{db}/scan/_files/anat/"), None).await.0, 409);
        let d = t
            .ok("DELETE", &format!("{db}/scan/_files/anat/?rev={rev3}"), None)
            .await;
        assert_eq!(d["deleted"], 2);
        assert_eq!(t.call("GET", &format!("{db}/scan/_files/anat/"), None).await.0, 404);
        let root = t.ok("GET", &format!("{db}/scan/_files/"), None).await;
        assert_eq!(names(&root, "folders"), ["old", "x"]);
        assert_eq!(t.ok("GET", &format!("{db}/scan"), None).await["v"], 1);
        assert_eq!(
            t.call(
                "DELETE",
                &format!("{db}/scan/_files/?rev={}", d["rev"].as_str().unwrap()),
                None
            )
            .await
            .0,
            400
        );
    }
}
