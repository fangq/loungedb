//! LoungeDB's snapshots: a digest and its files frozen for citation, with an identifier
//! anyone can check, served after the document changes, verified against the store, and
//! never edited.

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
            .header("content-type", "application/json");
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

fn sha256(b: &[u8]) -> String {
    hexs(&sha2::Sha256::digest(b))
}

fn put(root: &std::path::Path, hex: &str, data: &[u8]) -> std::path::PathBuf {
    let dir = root.join(&hex[..2]).join(&hex[2..4]);
    std::fs::create_dir_all(&dir).unwrap();
    let p = dir.join(hex);
    std::fs::write(&p, data).unwrap();
    p
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshots() {
    let base = std::env::temp_dir().join(format!("lounge-snap-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let (sha_root, md5_root) = (base.join("sha256"), base.join("md5"));
    let nii = b"NIFTI original bytes".to_vec();
    let bnii = b"{BJData encoding}".to_vec();
    let tsv = b"participant_id\tage\nsub-01\t26\n".to_vec();
    let (nii_md5, nii_sha, bnii_sha) = (hexs(&md5::Md5::digest(&nii)), sha256(&nii), sha256(&bnii));
    let tsv_md5 = hexs(&md5::Md5::digest(&tsv));
    put(&md5_root, &nii_md5, &nii);
    put(&sha_root, &bnii_sha, &bnii);
    let tsv_path = put(&md5_root, &tsv_md5, &tsv);
    let t = T {
        app: router(
            Couch::new(Config {
                admins: vec![("adm".into(), "pass".into())],
                iterations: 10,
                ini: vec![(
                    "loungedb".into(),
                    "cas".into(),
                    format!("sha256:{}, md5:{}", sha_root.display(), md5_root.display()),
                )],
                ..Default::default()
            })
            .unwrap(),
        ),
    };
    let (adm, anon) = (basic("adm", "pass"), None);
    t.json("PUT", "/_users", None, &adm).await;
    for n in ["ann", "dan"] {
        t.json(
            "PUT",
            &format!("/_users/org.couchdb.user:{n}"),
            Some(json!({"name": n, "password": "p", "type": "user", "roles": []})),
            &anon,
        )
        .await;
    }
    let (ann, dan) = (basic("ann", "p"), basic("dan", "p"));
    t.json("PUT", "/ds", None, &adm).await;
    // anyone reads; dan administers the database (but is no server admin)
    t.json(
        "PUT",
        "/ds/_access",
        Some(json!({"level": "public", "admins": {"names": ["dan"]}})),
        &adm,
    )
    .await;
    let manifest = format!(
        "md5:{nii_md5}\t{}\tsub-01/anat/T1w.nii.gz\nmd5:{tsv_md5}\t{}\tparticipants.tsv\nmd5:{}\t9\tsub-02/anat/T1w.nii.gz\n",
        nii.len(),
        tsv.len(),
        "0".repeat(32)
    );
    let b64 = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
    let link = format!(
        "https://neurojson.io/io/cas.cgi?db=ds&doc=ds001&hash=sha256:{nii_sha}&ehash=sha256:{bnii_sha}&enc=_zlib.bnii&size={}&file=sub-01/anat/T1w.nii.gz:$.NIFTIData",
        nii.len()
    );
    let digest = json!({
        "README": "version one",
        "participants.tsv": {"participant_id": ["sub-01"]},
        "sub-01": {"anat": {"T1w.nii.gz": {"NIFTIHeader": {"Dim": [2]}, "NIFTIData": {"_DataLink_": link}}}},
        "_attachments": {"manifest.tsv": {"content_type": "text/plain", "data": b64(manifest.as_bytes())}}
    });
    let (st, _) = t.json("PUT", "/ds/ds001", Some(digest), &adm).await;
    assert_eq!(st, 201);
    let (_, as_was, _) = t.raw("GET", "/ds/ds001", None, &anon).await;

    // database admins make them
    assert_eq!(
        t.json("POST", "/ds/ds001/_snapshot", Some(json!({"version": "1.0.0"})), &ann)
            .await
            .0,
        403
    );
    assert_eq!(
        t.json("POST", "/ds/ds001/_snapshot", Some(json!({"version": "a/b"})), &dan)
            .await
            .0,
        400
    );
    let (st, snap) = t
        .json(
            "POST",
            "/ds/ds001/_snapshot",
            Some(json!({"version": "1.0.0", "note": "first"})),
            &dan,
        )
        .await;
    assert_eq!(st, 201, "{snap}");
    let id = snap["snapshot"].as_str().unwrap().to_string();
    assert!(id.starts_with("sha256:"));
    assert_eq!(
        (snap["files"].as_u64(), snap["bytes"].as_u64()),
        (Some(3), Some((nii.len() + tsv.len() + 9) as u64))
    );
    // once
    assert_eq!(
        t.json("POST", "/ds/ds001/_snapshot", Some(json!({"version": "1.0.0"})), &dan)
            .await
            .0,
        409
    );

    // the identifier anyone can check: sha256sum -c SHA256SUMS && sha256sum SHA256SUMS
    let (st, digest_json, h) = t.raw("GET", "/ds/ds001/_snapshots/1.0.0", None, &anon).await;
    assert_eq!(st, 200);
    assert_eq!(h["x-snapshot-id"], id.as_str());
    assert_eq!(
        digest_json,
        as_was[..as_was.len() - 1],
        "the document's bytes as they were"
    );
    let (_, files, _) = t.raw("GET", "/ds/ds001/_snapshots/1.0.0/files.tsv", None, &anon).await;
    let files = String::from_utf8(files).unwrap();
    let paths: Vec<&str> = files.lines().map(|l| l.split('\t').next().unwrap()).collect();
    assert_eq!(
        paths,
        ["participants.tsv", "sub-01/anat/T1w.nii.gz", "sub-02/anat/T1w.nii.gz"]
    );
    assert!(
        files.contains(&format!("md5:{nii_md5},sha256:{nii_sha}\t_zlib.bnii=sha256:{bnii_sha}")),
        "{files}"
    );
    let (_, sums, _) = t.raw("GET", "/ds/ds001/_snapshots/1.0.0/SHA256SUMS", None, &anon).await;
    let sums = String::from_utf8(sums).unwrap();
    assert_eq!(
        sums,
        format!(
            "{}  digest.json\n{}  files.tsv\n",
            sha256(&digest_json),
            sha256(files.as_bytes())
        )
    );
    assert_eq!(id, format!("sha256:{}", sha256(sums.as_bytes())));
    let (_, info) = t.json("GET", "/ds/ds001/_snapshots/1.0.0/_info", None, &anon).await;
    assert_eq!(
        (info["version"].as_str(), info["note"].as_str()),
        (Some("1.0.0"), Some("first"))
    );

    // the document changes; the snapshot does not
    let (_, mut d) = t.json("GET", "/ds/ds001", None, &adm).await;
    d["README"] = json!("version two");
    d.as_object_mut().unwrap().remove("_attachments");
    assert_eq!(t.json("PUT", "/ds/ds001", Some(d), &adm).await.0, 201);
    assert_eq!(
        t.raw("GET", "/ds/ds001/_raw/participants.tsv", None, &anon).await.0,
        404
    );
    let (st, b, _) = t
        .raw("GET", "/ds/ds001/_snapshots/1.0.0/_raw/participants.tsv", None, &anon)
        .await;
    assert_eq!((st, b), (200, tsv.clone()));
    let (_, b, _) = t
        .raw(
            "GET",
            "/ds/ds001/_snapshots/1.0.0/_raw/sub-01/anat/T1w.nii.gz?enc=_zlib.bnii",
            None,
            &anon,
        )
        .await;
    assert_eq!(b, bnii);
    let (_, again, _) = t.raw("GET", "/ds/ds001/_snapshots/1.0.0", None, &anon).await;
    assert_eq!(again, digest_json);
    // a second version: the file it links alone (no manifest now)
    let (st, s2) = t
        .json("POST", "/ds/ds001/_snapshot", Some(json!({"version": "1.0.1"})), &dan)
        .await;
    assert_eq!((st, s2["files"].as_u64()), (201, Some(1)));
    assert_ne!(s2["snapshot"], snap["snapshot"]);
    let (_, l) = t.json("GET", "/ds/ds001/_snapshots", None, &anon).await;
    let versions: Vec<&str> = l["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["version"].as_str().unwrap())
        .collect();
    assert_eq!(versions, ["1.0.0", "1.0.1"]);

    // verified against the store
    let (_, v) = t.json("GET", "/ds/ds001/_snapshots/1.0.0/_verify", None, &anon).await;
    assert_eq!(
        (v["intact"].as_bool(), v["ok"].as_bool()),
        (Some(true), Some(true)),
        "{v}"
    );
    assert_eq!(
        (v["stored_here"].as_u64(), v["not_here"].as_u64()),
        (Some(3), Some(1)),
        "{v}"
    );
    assert_eq!(v["not_here_list"], json!(["sub-02/anat/T1w.nii.gz"]));
    let (_, v) = t
        .json("GET", "/ds/ds001/_snapshots/1.0.0/_verify?deep=true", None, &anon)
        .await;
    assert_eq!(v["ok"], true, "{v}");
    // a stored file changed in place: same size, other bytes
    let mut evil = tsv.clone();
    evil[0] = b'X';
    std::fs::write(&tsv_path, &evil).unwrap();
    let (_, v) = t.json("GET", "/ds/ds001/_snapshots/1.0.0/_verify", None, &anon).await;
    assert_eq!(v["ok"], true, "sizes alone do not see it");
    let (_, v) = t
        .json("GET", "/ds/ds001/_snapshots/1.0.0/_verify?deep=true", None, &anon)
        .await;
    assert_eq!(
        (v["ok"].as_bool(), &v["mismatched"]),
        (Some(false), &json!(["participants.tsv"])),
        "{v}"
    );

    // never edited, by anyone; withdrawn only by a server admin
    let comp = "/ds%24snapshots/ds001%401.0.0";
    let (_, cur) = t.json("GET", comp, None, &adm).await;
    let mut edited = cur.clone();
    edited["note"] = json!("changed");
    assert_eq!(t.json("PUT", comp, Some(edited), &adm).await.0, 403);
    assert_eq!(
        t.json("GET", comp, None, &anon).await.0,
        401,
        "the companion database is admins' only"
    );
    assert_eq!(t.json("DELETE", "/ds/ds001/_snapshots/1.0.0", None, &dan).await.0, 403);
    assert_eq!(t.json("DELETE", "/ds/ds001/_snapshots/1.0.0", None, &adm).await.0, 200);
    assert_eq!(t.raw("GET", "/ds/ds001/_snapshots/1.0.0", None, &anon).await.0, 404);

    // a file with no hash of its original cannot be cited
    let old =
        json!({"x": {"_DataLink_": format!("u?hash=sha256:{bnii_sha}&enc=_zlib.bnii&file=a.nii.gz:$.NIFTIData")}});
    t.json("PUT", "/ds/old", Some(old), &adm).await;
    let (st, v) = t
        .json("POST", "/ds/old/_snapshot", Some(json!({"version": "1"})), &adm)
        .await;
    assert_eq!(st, 400, "{v}");
    let _ = std::fs::remove_dir_all(&base);
}

/// The pinned list: every store object a snapshot cites, for a clean-up of the store to keep.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pinned_hashes() {
    let t = T {
        app: router(
            Couch::new(Config {
                admins: vec![("adm".into(), "pass".into())],
                iterations: 10,
                ..Default::default()
            })
            .unwrap(),
        ),
    };
    let (adm, anon) = (basic("adm", "pass"), None);
    let b64 = |s: &str| base64::engine::general_purpose::STANDARD.encode(s);
    let (m1, m2, m3) = ("1".repeat(32), "2".repeat(32), "3".repeat(32));
    let (raw, enc) = ("a".repeat(64), "b".repeat(64));
    let with_manifest = |files: &str, link: bool| {
        let mut d = json!({"_attachments": {"manifest.tsv": {"content_type": "text/plain", "data": b64(files)}}});
        if link {
            d["img"] = json!({"_DataLink_": format!("u?hash=sha256:{raw}&ehash=sha256:{enc}&enc=_zlib.bnii&file=img.nii.gz:$.NIFTIData")});
        }
        d
    };
    for db in ["/ds", "/other"] {
        t.json("PUT", db, None, &adm).await;
    }
    // ds001 1.0.0: two files (the image with its encoding); then 1.0.1: the image only, and a new table
    t.json(
        "PUT",
        "/ds/ds001",
        Some(with_manifest(
            &format!("md5:{m1}\t5\timg.nii.gz\nmd5:{m2}\t6\told.tsv\n"),
            true,
        )),
        &adm,
    )
    .await;
    t.json("POST", "/ds/ds001/_snapshot", Some(json!({"version": "1.0.0"})), &adm)
        .await;
    let (_, d) = t.json("GET", "/ds/ds001", None, &adm).await;
    let mut next = with_manifest(&format!("md5:{m1}\t5\timg.nii.gz\nmd5:{m3}\t7\tnew.tsv\n"), true);
    next["_rev"] = d["_rev"].clone();
    t.json("PUT", "/ds/ds001", Some(next), &adm).await;
    t.json("POST", "/ds/ds001/_snapshot", Some(json!({"version": "1.0.1"})), &adm)
        .await;
    // another database cites a file of ds001 too
    t.json(
        "PUT",
        "/other/x",
        Some(with_manifest(&format!("md5:{m2}\t6\tcopy.tsv\n"), false)),
        &adm,
    )
    .await;
    t.json("POST", "/other/x/_snapshot", Some(json!({"version": "1"})), &adm)
        .await;
    // a file only the current documents link
    t.json(
        "PUT",
        "/other/y",
        Some(with_manifest(&format!("md5:{}\t1\tlive.tsv\n", "4".repeat(32)), false)),
        &adm,
    )
    .await;

    let lines = |b: Vec<u8>| -> Vec<String> { String::from_utf8(b).unwrap().lines().map(String::from).collect() };
    assert_eq!(t.raw("GET", "/_snapshots/_pinned", None, &anon).await.0, 401);
    let (st, b, h) = t.raw("GET", "/_snapshots/_pinned", None, &adm).await;
    assert_eq!(
        (st, h["content-type"].to_str().unwrap()),
        (200, "text/plain; charset=utf-8")
    );
    let all = lines(b);
    let want = vec![
        format!("md5:{m1}"),
        format!("md5:{m2}"),
        format!("md5:{m3}"),
        format!("sha256:{raw}"),
        format!("sha256:{enc}"),
        format!("sha256:{enc}_zlib.bnii"),
    ];
    assert_eq!(all, want, "sorted, each once, across databases and versions");
    // with what the documents link now
    let (_, b, _) = t.raw("GET", "/_snapshots/_pinned?live=true", None, &adm).await;
    let with_live = lines(b);
    assert_eq!(with_live.len(), want.len() + 1);
    assert!(with_live.contains(&format!("md5:{}", "4".repeat(32))));
    // one database; who cites what
    let (_, b, _) = t.raw("GET", "/_snapshots/_pinned?db=other", None, &adm).await;
    assert_eq!(lines(b), [format!("md5:{m2}")]);
    let (_, b, _) = t.raw("GET", "/_snapshots/_pinned?format=tsv", None, &adm).await;
    let cites: Vec<String> = lines(b)
        .into_iter()
        .filter(|l| l.starts_with(&format!("md5:{m2}")))
        .collect();
    assert_eq!(
        cites,
        [format!("md5:{m2}\tds/ds001@1.0.0"), format!("md5:{m2}\tother/x@1")]
    );
    // withdrawn: no longer pinned, unless cited elsewhere
    t.json("DELETE", "/ds/ds001/_snapshots/1.0.0", None, &adm).await;
    t.json("DELETE", "/other/x/_snapshots/1", None, &adm).await;
    let (_, b, _) = t.raw("GET", "/_snapshots/_pinned", None, &adm).await;
    let after = lines(b);
    assert!(!after.contains(&format!("md5:{m2}")), "{after:?}");
    assert!(after.contains(&format!("md5:{m1}")) && after.contains(&format!("md5:{m3}")));
    assert_eq!(t.raw("GET", "/_snapshots/_pinned?db=nope", None, &adm).await.0, 404);
}
