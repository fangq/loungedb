//! LoungeDB's selective downloads: files of a digest picked by path, pattern or metadata,
//! as a zip (checked with Python's zipfile), a JSON manifest or an aria2 input file; from
//! the document as it is and from a snapshot.

use axum::body::Body;
use axum::http::Request;
use base64::Engine;
use http_body_util::BodyExt;
use lounge_http::{router, Config, Couch};
use md5::Digest as _;
use serde_json::{json, Value};
use tower::ServiceExt;

struct T {
    app: axum::Router,
}

fn basic(name: &str, pass: &str) -> Option<String> {
    Some(format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("{name}:{pass}"))
    ))
}

impl T {
    async fn raw(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        who: &Option<String>,
    ) -> (u16, Vec<u8>, axum::http::HeaderMap) {
        let mut b = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json")
            .header("host", "data.example.org");
        if let Some(h) = who {
            b = b.header("authorization", h);
        }
        let resp = self
            .app
            .clone()
            .oneshot(
                b.body(body.map_or(Body::empty(), |v| Body::from(v.to_string())))
                    .unwrap(),
            )
            .await
            .unwrap();
        let s = resp.status().as_u16();
        let h = resp.headers().clone();
        (s, resp.into_body().collect().await.unwrap().to_bytes().to_vec(), h)
    }

    async fn json(&self, method: &str, path: &str, body: Option<Value>, who: &Option<String>) -> (u16, Value) {
        let (s, b, _) = self.raw(method, path, body, who).await;
        (s, serde_json::from_slice(&b).unwrap_or(Value::Null))
    }
}

fn hexs(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn put(root: &std::path::Path, hex: &str, data: &[u8]) {
    let dir = root.join(&hex[..2]).join(&hex[2..4]);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(hex), data).unwrap();
}

/// The names and the contents of some members of a zip, read by Python's zipfile (None
/// where there is no python3).
fn unzip(bytes: &[u8], members: &[&str]) -> Option<Value> {
    let f = std::env::temp_dir().join(format!("lounge-bundle-{}-{}.zip", std::process::id(), bytes.len()));
    std::fs::write(&f, bytes).unwrap();
    let script = format!(
        "import zipfile,sys,json\nz=zipfile.ZipFile(sys.argv[1])\nassert z.testzip() is None\n\
         print(json.dumps({{'names': z.namelist(), 'data': {{m: z.read(m).decode() for m in {members:?} if m in z.namelist()}}}}))"
    );
    let out = std::process::Command::new("python3")
        .arg("-c")
        .arg(script)
        .arg(&f)
        .output()
        .ok();
    let _ = std::fs::remove_file(&f);
    let out = out?;
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    Some(serde_json::from_slice(&out.stdout).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bundles() {
    let base = std::env::temp_dir().join(format!("lounge-bundle-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let root = base.join("md5");
    let files: Vec<(&str, Vec<u8>)> = vec![
        ("participants.tsv", b"participant_id\nsub-01\nsub-02\n".to_vec()),
        ("sub-01/anat/sub-01_T1w.nii.gz", b"T1 of sub-01".to_vec()),
        (
            "sub-01/func/sub-01_task-rest_bold.nii.gz",
            b"BOLD of sub-01, longer".to_vec(),
        ),
        ("sub-01/func/sub-01_task-rest_events.tsv", b"onset\n1\n".to_vec()),
        ("sub-02/anat/sub-02_T1w.nii.gz", b"T1 of sub-02".to_vec()),
    ];
    let mut manifest = String::new();
    for (p, data) in &files {
        let h = hexs(&md5::Md5::digest(data));
        // sub-02's image is not in the store
        if !p.starts_with("sub-02") {
            put(&root, &h, data);
        }
        manifest.push_str(&format!("md5:{h}\t{}\t{p}\n", data.len()));
    }
    let t = T {
        app: router(
            Couch::new(Config {
                admins: vec![("adm".into(), "pass".into())],
                iterations: 10,
                ini: vec![
                    ("loungedb".into(), "cas".into(), format!("md5:{}", root.display())),
                    (
                        "loungedb".into(),
                        "raw_fallback".into(),
                        "https://s3.example.org/{doc}/{file}".into(),
                    ),
                ],
                ..Default::default()
            })
            .unwrap(),
        ),
    };
    let (adm, anon) = (basic("adm", "pass"), None);
    t.json("PUT", "/ds", None, &adm).await;
    t.json("PUT", "/ds/_access", Some(json!({"level": "public"})), &adm)
        .await;
    let b64 = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
    let digest = json!({
        "README": "v1",
        "sub-01": {"anat": {"sub-01_T1w.nii.gz": {"NIFTIHeader": {"Dim": [3, 64, 64, 40]}}},
                   "func": {"sub-01_task-rest_bold.nii.gz": {"NIFTIHeader": {"Dim": [4, 64, 64, 30, 200]}}}},
        "sub-02": {"anat": {"sub-02_T1w.nii.gz": {"NIFTIHeader": {"Dim": [3, 64, 64, 40]}}}},
        "_attachments": {"manifest.tsv": {"content_type": "text/plain", "data": b64(manifest.as_bytes())}}
    });
    assert_eq!(t.json("PUT", "/ds/ds001", Some(digest), &adm).await.0, 201);
    let pick = |body: Value| {
        let t = &t;
        async move {
            let (st, v) = t.json("POST", "/ds/ds001/_bundle", Some(body), &None).await;
            assert_eq!(st, 200, "{v}");
            v["list"]
                .as_array()
                .unwrap()
                .iter()
                .map(|f| f["path"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        }
    };
    let m = json!("manifest");
    // by folder, by pattern, by what the digest says of each file
    assert_eq!(
        pick(json!({"format": m, "paths": ["sub-01/"]})).await,
        [
            "sub-01/anat/sub-01_T1w.nii.gz",
            "sub-01/func/sub-01_task-rest_bold.nii.gz",
            "sub-01/func/sub-01_task-rest_events.tsv"
        ]
    );
    assert_eq!(
        pick(json!({"format": m, "include": ["**/*.tsv"]})).await,
        ["participants.tsv", "sub-01/func/sub-01_task-rest_events.tsv"]
    );
    assert_eq!(
        pick(json!({"format": m, "include": ["sub-*/anat/*T1w*"], "exclude": ["sub-02/**"]})).await,
        ["sub-01/anat/sub-01_T1w.nii.gz"]
    );
    assert_eq!(
        pick(json!({"format": m, "selector": {"NIFTIHeader.Dim.0": 4}})).await,
        ["sub-01/func/sub-01_task-rest_bold.nii.gz"]
    );
    // the manifest itself
    let (_, v) = t
        .json("GET", "/ds/ds001/_bundle?format=manifest&paths=sub-02/", None, &anon)
        .await;
    let f = &v["list"][0];
    assert_eq!(
        f["url"],
        "http://data.example.org/ds/ds001/_raw/sub-02/anat/sub-02_T1w.nii.gz"
    );
    assert_eq!((f["local"].as_bool(), f["size"].as_u64()), (Some(false), Some(12)));
    assert!(f["hashes"][0].as_str().unwrap().starts_with("md5:"));
    // an input file for aria2c
    let (st, a, _) = t
        .raw("GET", "/ds/ds001/_bundle?format=aria2&include=**/*T1w*", None, &anon)
        .await;
    let a = String::from_utf8(a).unwrap();
    assert_eq!(st, 200);
    assert!(a.contains("http://data.example.org/ds/ds001/_raw/sub-01/anat/sub-01_T1w.nii.gz\n  out=sub-01/anat/sub-01_T1w.nii.gz\n  checksum=md5="), "{a}");
    assert_eq!(a.matches("out=").count(), 2);

    // a zip: the files the store holds, the digest, what it holds and what it lacks
    let (st, z, h) = t
        .raw(
            "POST",
            "/ds/ds001/_bundle",
            Some(json!({"include": ["**/anat/*"]})),
            &anon,
        )
        .await;
    assert_eq!((st, h["content-type"].to_str().unwrap()), (200, "application/zip"));
    assert!(h["content-disposition"].to_str().unwrap().contains("ds001.zip"));
    if let Some(u) = unzip(
        &z,
        &[
            "sub-01/anat/sub-01_T1w.nii.gz",
            "MANIFEST.tsv",
            "MISSING.tsv",
            "ds001.json",
        ],
    ) {
        assert_eq!(
            u["names"],
            json!([
                "sub-01/anat/sub-01_T1w.nii.gz",
                "ds001.json",
                "MANIFEST.tsv",
                "MISSING.tsv"
            ])
        );
        assert_eq!(u["data"]["sub-01/anat/sub-01_T1w.nii.gz"], "T1 of sub-01");
        assert!(u["data"]["MANIFEST.tsv"]
            .as_str()
            .unwrap()
            .starts_with("sub-01/anat/sub-01_T1w.nii.gz\t12\tmd5:"));
        let missing = u["data"]["MISSING.tsv"].as_str().unwrap();
        assert!(missing.contains("sub-02/anat/sub-02_T1w.nii.gz\t12\tmd5:"), "{missing}");
        assert!(u["data"]["ds001.json"].as_str().unwrap().contains("\"README\":\"v1\""));
    }

    // from a snapshot, after the document changed
    t.json("POST", "/ds/ds001/_snapshot", Some(json!({"version": "1.0.0"})), &adm)
        .await;
    let (_, mut d) = t.json("GET", "/ds/ds001", None, &adm).await;
    d["README"] = json!("v2");
    assert_eq!(t.json("PUT", "/ds/ds001", Some(d), &adm).await.0, 201);
    let (st, z, h) = t
        .raw(
            "GET",
            "/ds/ds001/_snapshots/1.0.0/_bundle?paths=participants.tsv",
            None,
            &anon,
        )
        .await;
    assert_eq!(st, 200);
    assert!(h["content-disposition"].to_str().unwrap().contains("ds001-1.0.0.zip"));
    if let Some(u) = unzip(&z, &["participants.tsv", "ds001.json"]) {
        assert_eq!(u["data"]["participants.tsv"], "participant_id\nsub-01\nsub-02\n");
        assert!(u["data"]["ds001.json"].as_str().unwrap().contains("\"README\":\"v1\""));
    }
    let (_, v) = t
        .json(
            "GET",
            "/ds/ds001/_snapshots/1.0.0/_bundle?format=manifest&paths=participants.tsv",
            None,
            &anon,
        )
        .await;
    assert_eq!(v["version"], "1.0.0");
    assert_eq!(
        v["list"][0]["url"],
        "http://data.example.org/ds/ds001/_snapshots/1.0.0/_raw/participants.tsv"
    );

    // bad requests, and closed databases
    assert_eq!(t.json("GET", "/ds/ds001/_bundle?format=tar", None, &anon).await.0, 400);
    assert_eq!(
        t.json("POST", "/ds/ds001/_bundle", Some(json!({"selector": 1})), &anon)
            .await
            .0,
        400
    );
    t.json("PUT", "/ds/_access", Some(json!({"level": "admin_only"})), &adm)
        .await;
    assert_eq!(t.json("GET", "/ds/ds001/_bundle", None, &anon).await.0, 401);
    // counted
    let (_, st) = t.json("GET", "/ds/_stats", None, &adm).await;
    assert!(st["totals"]["bundles"].as_u64().unwrap() >= 8, "{st}");
    let _ = std::fs::remove_dir_all(&base);
}
