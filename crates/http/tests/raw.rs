//! LoungeDB's original files: a digest's `_DataLink_`s and `manifest.tsv` index its files,
//! which are served from a content-addressed store outside the database (`_raw`), by hash
//! (`/_cas/...`, `/io/cas.cgi`), or redirected to where they live when the store lacks them.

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

struct Resp {
    status: u16,
    body: Vec<u8>,
    headers: axum::http::HeaderMap,
}

impl T {
    async fn req(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        who: &Option<String>,
        extra: &[(&str, &str)],
    ) -> Resp {
        let mut b = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json");
        if let Some(h) = who {
            b = b.header("authorization", h);
        }
        for (k, v) in extra {
            b = b.header(*k, *v);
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
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        let body = resp.into_body().collect().await.unwrap().to_bytes().to_vec();
        Resp { status, body, headers }
    }

    async fn json(&self, method: &str, path: &str, body: Option<Value>, who: &Option<String>) -> (u16, Value) {
        let r = self.req(method, path, body, who, &[]).await;
        (r.status, serde_json::from_slice(&r.body).unwrap_or(Value::Null))
    }
}

fn hexs(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn put(root: &std::path::Path, hex: &str, suffix: &str, data: &[u8]) {
    let dir = root.join(&hex[..2]).join(&hex[2..4]);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(format!("{hex}{suffix}")), data).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn original_files() {
    let base = std::env::temp_dir().join(format!("lounge-raw-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let (sha_root, md5_root) = (base.join("sha256"), base.join("md5"));
    // an image, its derived encoding, a table, and a file the store does not have
    let nii = b"NIFTI original bytes, gzip in real life".to_vec();
    let bnii = b"{BJData encoding of it}".to_vec();
    let tsv = b"participant_id\tage\nsub-01\t26\n".to_vec();
    let (nii_md5, nii_sha) = (hexs(&md5::Md5::digest(&nii)), hexs(&sha2::Sha256::digest(&nii)));
    let bnii_sha = hexs(&sha2::Sha256::digest(&bnii));
    let tsv_md5 = hexs(&md5::Md5::digest(&tsv));
    put(&md5_root, &nii_md5, "", &nii);
    // the encoding, stored by its own hash
    put(&sha_root, &bnii_sha, "", &bnii);
    put(&md5_root, &tsv_md5, "", &tsv);
    let ini = |k: &str, v: String| ("loungedb".to_string(), k.to_string(), v);
    let t = T {
        app: router(
            Couch::new(Config {
                admins: vec![("adm".into(), "pass".into())],
                iterations: 10,
                ini: vec![
                    ini(
                        "cas",
                        format!("sha256:{}, md5:{}", sha_root.display(), md5_root.display()),
                    ),
                    (
                        "raw_fallback".into(),
                        "openneuro".into(),
                        "https://s3.example.org/openneuro.org/{doc}/{file}".into(),
                    ),
                ],
                ..Default::default()
            })
            .unwrap(),
        ),
    };
    let (adm, anon) = (basic("adm", "pass"), None);
    t.json("PUT", "/openneuro", None, &adm).await;
    t.json("PUT", "/openneuro/_access", Some(json!({"level": "public"})), &adm)
        .await;
    let link = |file: &str, key: &str| {
        format!(
            "https://neurojson.io/io/cas.cgi?action=get&db=openneuro&doc=ds000001&hash=sha256:{nii_sha}&ehash=sha256:{bnii_sha}&enc=_zlib.bnii&size={}&file={file}:$.{key}",
            nii.len()
        )
    };
    let missing_md5 = "0123456789abcdef0123456789abcdef";
    let manifest = format!(
        "md5:{nii_md5}\t{}\tsub-01/anat/sub-01_T1w.nii.gz\nmd5:{tsv_md5}\t{}\tparticipants.tsv\nmd5:{missing_md5}\t999\tsub-02/anat/sub-02_T1w.nii.gz\n",
        nii.len(),
        tsv.len()
    );
    let digest = json!({
        "participants.tsv": {"participant_id": ["sub-01"], "age": [26]},
        "sub-01": {"anat": {"sub-01_T1w.nii.gz": {
            "NIFTIHeader": {"Dim": [2, 2, 2]},
            "NIFTIData": {"_DataLink_": link("sub-01/anat/sub-01_T1w.nii.gz", "NIFTIData")}
        }}},
        "_attachments": {"manifest.tsv": {"content_type": "text/tab-separated-values",
            "data": base64::engine::general_purpose::STANDARD.encode(&manifest)}}
    });
    let (st, v) = t.json("PUT", "/openneuro/ds000001", Some(digest), &adm).await;
    assert_eq!(st, 201, "{v}");

    // an original file by its path in the dataset
    let r = t
        .req(
            "GET",
            "/openneuro/ds000001/_raw/sub-01/anat/sub-01_T1w.nii.gz",
            None,
            &anon,
            &[],
        )
        .await;
    assert_eq!((r.status, r.body.as_slice()), (200, nii.as_slice()));
    assert_eq!(r.headers["etag"], format!("\"md5:{nii_md5}\"").as_str());
    assert!(r.headers["content-disposition"]
        .to_str()
        .unwrap()
        .contains("sub-01_T1w.nii.gz"));
    assert!(r.headers["cache-control"].to_str().unwrap().contains("immutable"));
    // a range, HEAD, and a cached copy
    let r = t
        .req(
            "GET",
            "/openneuro/ds000001/_raw/sub-01/anat/sub-01_T1w.nii.gz",
            None,
            &anon,
            &[("range", "bytes=6-13")],
        )
        .await;
    assert_eq!((r.status, r.body.as_slice()), (206, &nii[6..14]));
    assert_eq!(r.headers["content-range"], format!("bytes 6-13/{}", nii.len()).as_str());
    let r = t
        .req("HEAD", "/openneuro/ds000001/_raw/participants.tsv", None, &anon, &[])
        .await;
    assert_eq!(
        (r.status, r.headers["content-length"].to_str().unwrap()),
        (200, tsv.len().to_string().as_str())
    );
    let etag = format!("\"md5:{tsv_md5}\"");
    let r = t
        .req(
            "GET",
            "/openneuro/ds000001/_raw/participants.tsv",
            None,
            &anon,
            &[("if-none-match", &etag)],
        )
        .await;
    assert_eq!(r.status, 304);
    // the derived encoding, by its own hash
    let r = t
        .req(
            "GET",
            "/openneuro/ds000001/_raw/sub-01/anat/sub-01_T1w.nii.gz?enc=_zlib.bnii",
            None,
            &anon,
            &[],
        )
        .await;
    assert_eq!((r.status, r.body.as_slice()), (200, bnii.as_slice()));
    assert_eq!(
        t.req(
            "GET",
            "/openneuro/ds000001/_raw/participants.tsv?enc=_zlib.bnii",
            None,
            &anon,
            &[]
        )
        .await
        .status,
        404
    );
    // not in the store: to where it lives
    let r = t
        .req(
            "GET",
            "/openneuro/ds000001/_raw/sub-02/anat/sub-02_T1w.nii.gz",
            None,
            &anon,
            &[],
        )
        .await;
    assert_eq!(r.status, 302);
    assert_eq!(
        r.headers["location"],
        "https://s3.example.org/openneuro.org/ds000001/sub-02/anat/sub-02_T1w.nii.gz"
    );
    assert_eq!(
        t.req("GET", "/openneuro/ds000001/_raw/nope.txt", None, &anon, &[])
            .await
            .status,
        404
    );

    // a folder's files
    let (_, l) = t.json("GET", "/openneuro/ds000001/_raw/?local=true", None, &anon).await;
    assert_eq!(l["files"], 3);
    assert_eq!(l["bytes"], (nii.len() + tsv.len() + 999) as u64);
    let local: Vec<bool> = l["list"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["local"].as_bool().unwrap())
        .collect();
    assert_eq!(local, [true, true, false], "{l}");
    let (_, l) = t.json("GET", "/openneuro/ds000001/_raw/sub-01/", None, &anon).await;
    assert_eq!(l["list"][0]["path"], "sub-01/anat/sub-01_T1w.nii.gz");
    assert_eq!(l["list"][0]["hashes"].as_array().unwrap().len(), 2);
    assert_eq!(l["list"][0]["encs"], json!(["_zlib.bnii"]));
    assert_eq!(
        t.json("GET", "/openneuro/ds000001/_raw/sub-09/", None, &anon).await.0,
        404
    );

    // by hash: the address the digests link, allowed through a document that lists it
    let cgi = format!("/io/cas.cgi?action=get&db=openneuro&doc=ds000001&hash=sha256:{bnii_sha}&size=1&file=sub-01/anat/sub-01_T1w.nii.gz:$.NIFTIData");
    let r = t.req("GET", &cgi, None, &anon, &[]).await;
    assert_eq!((r.status, r.body.as_slice()), (200, bnii.as_slice()));
    let other = format!("/io/cas.cgi?db=openneuro&doc=ds000001&hash=md5:{missing_md5}ffff");
    assert_eq!(t.req("GET", &other, None, &anon, &[]).await.status, 400);
    let unlisted = format!("/io/cas.cgi?db=openneuro&doc=ds000001&hash=md5:{}", "a".repeat(32));
    assert_eq!(t.req("GET", &unlisted, None, &anon, &[]).await.status, 404);
    // without a document: server admins, or anyone when the store is public
    let by_hash = format!("/_cas/md5:{nii_md5}");
    assert_eq!(t.req("GET", &by_hash, None, &anon, &[]).await.status, 403);
    let r = t.req("GET", &by_hash, None, &adm, &[]).await;
    assert_eq!((r.status, r.body.as_slice()), (200, nii.as_slice()));
    let r = t.req("GET", &format!("/_cas/sha256:{bnii_sha}"), None, &adm, &[]).await;
    assert_eq!(r.body, bnii);
    // the original by its sha256 (not in the store) and by its md5 (in it)
    assert_eq!(
        t.req("GET", &format!("/_cas/sha256:{nii_sha}"), None, &adm, &[])
            .await
            .status,
        404
    );
    // nothing outside the store: split paths go nowhere, and a name that is no hash is refused
    assert_eq!(
        t.req("GET", "/_cas/sha256:../../etc", None, &adm, &[]).await.status,
        404
    );
    assert_eq!(
        t.req("GET", "/_cas/sha256:..%2F..%2Fetc%2Fpasswd", None, &adm, &[])
            .await
            .status,
        400
    );
    let sneaky = format!("/_cas/sha256:{nii_sha}%2F..%2F..");
    assert_eq!(t.req("GET", &sneaky, None, &adm, &[]).await.status, 400);
    t.json(
        "PUT",
        "/_node/_local/_config/loungedb/cas_public",
        Some(json!("true")),
        &adm,
    )
    .await;
    assert_eq!(t.req("GET", &by_hash, None, &anon, &[]).await.status, 200);
    t.json("DELETE", "/_node/_local/_config/loungedb/cas_public", None, &adm)
        .await;

    // a closed database keeps its files closed
    t.json("PUT", "/openneuro/_access", Some(json!({"level": "admin_only"})), &adm)
        .await;
    assert_eq!(
        t.req("GET", "/openneuro/ds000001/_raw/participants.tsv", None, &anon, &[])
            .await
            .status,
        401
    );
    assert_eq!(t.req("GET", &cgi, None, &anon, &[]).await.status, 401);

    // a new revision is indexed again
    let (_, d) = t.json("GET", "/openneuro/ds000001", None, &adm).await;
    let mut d2 = d.clone();
    d2.as_object_mut().unwrap().remove("_attachments");
    let (st, _) = t.json("PUT", "/openneuro/ds000001", Some(d2), &adm).await;
    assert_eq!(st, 201);
    let (_, l) = t.json("GET", "/openneuro/ds000001/_raw/", None, &adm).await;
    assert_eq!(l["files"], 1, "without its manifest, only the linked file: {l}");

    // counted
    let (_, st) = t.json("GET", "/openneuro/_stats", None, &adm).await;
    assert!(st["totals"]["raw_reads"].as_u64().unwrap() >= 4, "{st}");
    assert_eq!(st["totals"]["raw_redirects"], 1);
    let _ = std::fs::remove_dir_all(&base);
}
