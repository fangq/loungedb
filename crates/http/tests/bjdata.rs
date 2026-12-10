//! BJData requests and responses (`application/bjdata`), with JData payloads as byte arrays
//! in BJData and base64 in JSON, checked against jdaiconv's own JSON and BJData files.

use std::path::Path;

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use lounge_http::{router, Couch};
use lounge_jvalue::{DType, JValue};
use serde_json::{json, Value};
use tower::ServiceExt;

const BJ: &str = "application/bjdata";

async fn call(
    app: &axum::Router,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Vec<u8>,
) -> (u16, String, Vec<u8>) {
    let mut b = Request::builder().method(method).uri(path);
    for (k, v) in headers {
        b = b.header(*k, *v);
    }
    let resp = app.clone().oneshot(b.body(Body::from(body)).unwrap()).await.unwrap();
    let status = resp.status().as_u16();
    let ct = resp
        .headers()
        .get("content-type")
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default();
    (
        status,
        ct,
        resp.into_body().collect().await.unwrap().to_bytes().to_vec(),
    )
}

fn fixture(name: &str) -> Vec<u8> {
    std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/jdata")
            .join(name),
    )
    .unwrap()
}

/// Equal as text, member order included.
fn same(a: &Value, b: &Value) {
    assert_eq!(serde_json::to_string(a).unwrap(), serde_json::to_string(b).unwrap());
}

fn without_rev(mut v: Value) -> Value {
    v.as_object_mut().unwrap().shift_remove("_rev");
    v
}

async fn setup() -> axum::Router {
    let app = router(Couch::in_memory());
    call(&app, "PUT", "/db", &[], Vec::new()).await;
    app
}

#[tokio::test]
async fn jdai_bjdata_reads_back_as_jdai_json() {
    let app = setup().await;
    // jdaiconv wrote the same document twice, in BJData and in JSON
    let (s, _, b) = call(
        &app,
        "PUT",
        "/db/vol",
        &[("content-type", BJ)],
        fixture("vol_zlib_chunks.bjd"),
    )
    .await;
    assert_eq!(s, 201, "{}", String::from_utf8_lossy(&b));
    let (_, ct, b) = call(&app, "GET", "/db/vol", &[], Vec::new()).await;
    assert_eq!(ct, "application/json");
    let want: Value = serde_json::from_slice(&fixture("vol_zlib_chunks.json")).unwrap();
    same(&without_rev(serde_json::from_slice(&b).unwrap()), &want);

    // the JSON one reads back the same
    let app2 = setup().await;
    call(
        &app2,
        "PUT",
        "/db/vol",
        &[("content-type", "application/json")],
        fixture("vol_zlib_chunks.json"),
    )
    .await;
    let (_, _, b2) = call(&app2, "GET", "/db/vol", &[], Vec::new()).await;
    same(&without_rev(serde_json::from_slice(&b2).unwrap()), &want);

    // read as BJData: the payloads are byte arrays again, as jdai wrote them
    let (s, ct, b) = call(&app2, "GET", "/db/vol", &[("accept", BJ)], Vec::new()).await;
    assert_eq!((s, ct.as_str()), (200, BJ));
    let v = lounge_bjdata::decode(&b).unwrap();
    let zip = v.get("vol").unwrap().get("_ArrayZipData_").unwrap().as_array().unwrap();
    assert_eq!(zip.len(), 8);
    let JValue::NdArray(a) = &zip[0] else {
        panic!("a byte array, not {:?}", zip[0])
    };
    assert_eq!(a.dtype, DType::UInt8);
    // the one uploaded as BJData reads back as jdai wrote it, typed annotations and all
    let (_, _, b) = call(&app, "GET", "/db/vol", &[("accept", BJ)], Vec::new()).await;
    let jdai = lounge_bjdata::decode(&fixture("vol_zlib_chunks.bjd")).unwrap();
    assert_eq!(
        lounge_bjdata::decode(&b).unwrap().get("vol"),
        jdai.get("vol"),
        "the array object as jdai wrote it"
    );
}

#[tokio::test]
async fn bjdata_documents_and_listings() {
    let app = setup().await;
    // a BJData document with typed values: they read back as JSON lists, and as BJData unchanged
    let doc: JValue = serde_json::from_value::<serde_json::Value>(json!({"n": 1, "s": "x"}))
        .unwrap()
        .into();
    let mut o = doc.as_object().unwrap().clone();
    o.insert(
        "m".into(),
        JValue::NdArray(Box::new(lounge_jvalue::NdArray {
            dtype: DType::Int16,
            dims: vec![2, 2],
            order: lounge_jvalue::Order::RowMajor,
            complex: false,
            data: [1i16, 2, 3, 4].iter().flat_map(|x| x.to_le_bytes()).collect(),
        })),
    );
    let bytes = lounge_bjdata::encode(&JValue::Object(o.clone()), &lounge_bjdata::WriteOptions::storage()).unwrap();
    assert_eq!(call(&app, "PUT", "/db/t", &[("content-type", BJ)], bytes).await.0, 201);
    // in JSON, as a JData annotation (as jdai writes it)
    let (_, _, b) = call(&app, "GET", "/db/t", &[], Vec::new()).await;
    let v: Value = serde_json::from_slice(&b).unwrap();
    same(
        &v["m"],
        &json!({"_ArrayType_":"int16","_ArraySize_":[2,2],"_ArrayData_":[1,2,3,4]}),
    );
    let (_, _, b) = call(&app, "GET", "/db/t", &[("accept", BJ)], Vec::new()).await;
    assert_eq!(lounge_bjdata::decode(&b).unwrap().get("m"), o.get("m"));

    // _all_docs and _bulk_get answer in BJData when asked
    let (s, ct, b) = call(
        &app,
        "GET",
        "/db/_all_docs?include_docs=true",
        &[("accept", BJ)],
        Vec::new(),
    )
    .await;
    assert_eq!((s, ct.as_str()), (200, BJ));
    let v = lounge_bjdata::decode(&b).unwrap();
    assert_eq!(v.get("total_rows"), Some(&JValue::Int(1)));
    let body = serde_json::to_vec(&json!({"docs":[{"id":"t"}]})).unwrap();
    let (_, ct, b) = call(
        &app,
        "POST",
        "/db/_bulk_get",
        &[("accept", BJ), ("content-type", "application/json")],
        body,
    )
    .await;
    assert_eq!(ct, BJ);
    assert!(lounge_bjdata::decode(&b).unwrap().get("results").is_some());
    // _bulk_docs takes BJData bodies too
    let bulk = lounge_bjdata::encode(
        &serde_json::from_value::<serde_json::Value>(json!({"docs":[{"_id":"b1"},{"_id":"b2"}]}))
            .unwrap()
            .into(),
        &lounge_bjdata::WriteOptions::storage(),
    )
    .unwrap();
    assert_eq!(
        call(&app, "POST", "/db/_bulk_docs", &[("content-type", BJ)], bulk)
            .await
            .0,
        201
    );
    assert_eq!(call(&app, "GET", "/db/b2", &[], Vec::new()).await.0, 200);
}

#[tokio::test]
async fn bad_bjdata_is_refused() {
    let app = setup().await;
    assert_eq!(
        call(&app, "PUT", "/db/x", &[("content-type", BJ)], b"[[[".to_vec())
            .await
            .0,
        400
    );
    // loungedb's own blob references may not come from clients
    let mut o = lounge_jvalue::Object::new();
    o.insert(
        "r".into(),
        JValue::Ext {
            kind: lounge_db::jdata::BLOB_REF,
            bytes: vec![0; 40],
        },
    );
    let bytes = lounge_bjdata::encode(&JValue::Object(o), &lounge_bjdata::WriteOptions::storage()).unwrap();
    assert_eq!(call(&app, "PUT", "/db/x", &[("content-type", BJ)], bytes).await.0, 400);
}

/// `_bulk_get` writes JSON from the documents' text; BJData builds the values: the same
/// answer either way.
#[tokio::test]
async fn bulk_get_text_matches_its_values() {
    let app = setup().await;
    let put = |path: &'static str, body: Value| {
        let app = app.clone();
        async move {
            let (_, _, b) = call(
                &app,
                "PUT",
                path,
                &[("content-type", "application/json")],
                body.to_string().into_bytes(),
            )
            .await;
            serde_json::from_slice::<Value>(&b).unwrap()
        }
    };
    let r = put("/db/a", json!({"n": 1, "s": "x\"y", "o": {"l": [1, 2.5, null]}})).await;
    let r1 = r["rev"].as_str().unwrap().to_string();
    put("/db/e", json!({})).await;
    let bulk = json!({"new_edits": false, "docs": [
        {"_id": "c", "_rev": "1-aaaa", "v": 1},
        {"_id": "c", "_rev": "1-bbbb", "v": 2},
        {"_id": "d", "_rev": "2-cccc", "_deleted": true, "_revisions": {"start": 2, "ids": ["cccc", "dddd"]}}
    ]});
    call(
        &app,
        "POST",
        "/db/_bulk_docs",
        &[("content-type", "application/json")],
        bulk.to_string().into_bytes(),
    )
    .await;
    let body = json!({"docs": [
        {"id": "a"}, {"id": "a", "rev": r1}, {"id": "nope"}, {"rev": "1-x"}, {"id": "a", "rev": "bad"},
        {"id": "c", "rev": "1-aaaa"}, {"id": "c", "rev": "1-zzzz"}, {"id": "d", "rev": "2-cccc"}, {"id": "e"}
    ]})
    .to_string()
    .into_bytes();
    for q in ["", "?revs=true", "?revs=true&latest=true", "?attachments=true"] {
        let path = format!("/db/_bulk_get{q}");
        let (s, _, j) = call(
            &app,
            "POST",
            &path,
            &[("content-type", "application/json")],
            body.clone(),
        )
        .await;
        assert_eq!(s, 200);
        let (_, _, b) = call(
            &app,
            "POST",
            &path,
            &[("content-type", "application/json"), ("accept", BJ)],
            body.clone(),
        )
        .await;
        let text = std::str::from_utf8(&j).unwrap().trim_end().to_string();
        assert_eq!(text, lounge_bjdata::decode(&b).unwrap().to_json_string(), "{q}");
    }
}
