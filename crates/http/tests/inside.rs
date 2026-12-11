//! LoungeDB's reads inside stored JData files (`_raw/...?enc=...&jpath=` and `&region=`):
//! a block-indexed zlib payload (`_ArrayZipOffsets_`, written as pyjdata's multi-threaded
//! zlib writes it) and `_ArrayChunks_` tiles, each region checked against the data and
//! against how much was decoded.

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use lounge_http::{router, Config, Couch};
use lounge_jvalue::{DType, JValue, NdArray, Order};
use serde_json::{json, Value};
use sha2::Digest as _;
use tower::ServiceExt;

struct T {
    app: axum::Router,
}

impl T {
    async fn get(&self, path: &str, accept: &str) -> (u16, Vec<u8>, axum::http::HeaderMap) {
        let req = Request::builder()
            .uri(path)
            .header("accept", accept)
            .body(Body::empty())
            .unwrap();
        let resp = self.app.clone().oneshot(req).await.unwrap();
        let s = resp.status().as_u16();
        let h = resp.headers().clone();
        (s, resp.into_body().collect().await.unwrap().to_bytes().to_vec(), h)
    }
}

fn bytes(b: Vec<u8>) -> JValue {
    JValue::NdArray(Box::new(NdArray {
        dtype: DType::UInt8,
        dims: vec![b.len() as u64],
        order: Order::RowMajor,
        complex: false,
        data: b,
    }))
}

fn adler32(d: &[u8]) -> u32 {
    let (mut a, mut b) = (1u32, 0u32);
    for x in d {
        a = (a + *x as u32) % 65521;
        b = (b + a) % 65521;
    }
    (b << 16) | a
}

/// A zlib stream of independently deflated blocks, and its `[[compressed, uncompressed]]`
/// index (a sentinel last), as pyjdata's zlibmt writes them.
fn zlib_blocks(data: &[u8], block: usize) -> (Vec<u8>, Vec<(u64, u64)>) {
    let mut out = vec![0x78, 0x9c];
    let mut idx = Vec::new();
    for (i, chunk) in data.chunks(block).enumerate() {
        idx.push((out.len() as u64, (i * block) as u64));
        let mut c = flate2::Compress::new(flate2::Compression::new(6), false);
        let mut buf = Vec::with_capacity(chunk.len() + 1024);
        c.compress_vec(chunk, &mut buf, flate2::FlushCompress::Full).unwrap();
        out.extend(buf);
    }
    idx.push((out.len() as u64, data.len() as u64));
    // the final empty block, and the checksum
    let mut c = flate2::Compress::new(flate2::Compression::new(6), false);
    let mut buf = Vec::with_capacity(64);
    c.compress_vec(&[], &mut buf, flate2::FlushCompress::Finish).unwrap();
    out.extend(buf);
    out.extend_from_slice(&adler32(data).to_be_bytes());
    (out, idx)
}

fn zlib(data: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut e = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::new(6));
    e.write_all(data).unwrap();
    e.finish().unwrap()
}

fn sha(b: &[u8]) -> String {
    sha2::Sha256::digest(b).iter().map(|x| format!("{x:02x}")).collect()
}

fn store(root: &std::path::Path, data: &[u8]) -> String {
    let h = sha(data);
    let dir = root.join(&h[..2]).join(&h[2..4]);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(&h), data).unwrap();
    h
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reading_inside_jdata_files() {
    let base = std::env::temp_dir().join(format!("lounge-inside-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let root = base.join("sha256");
    // an int16 array [8, 8, 4, 600] (row-major), values that do not compress
    let dims = [8u64, 8, 4, 600];
    let n: u64 = dims.iter().product();
    let mut x = 0x2545_f491_4f6c_dd1du64;
    let vals: Vec<i16> = (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 48) as i16
        })
        .collect();
    let raw: Vec<u8> = vals.iter().flat_map(|v| v.to_le_bytes()).collect();
    let (stream, idx) = zlib_blocks(&raw, 64 << 10);
    let nblocks = idx.len() - 1;
    let offsets = JValue::Array(
        idx.iter()
            .map(|(c, u)| JValue::Array(vec![JValue::UInt(*c), JValue::UInt(*u)]))
            .collect(),
    );
    // a header array compressed as pyjdata compresses even small ones
    let dim_bytes: Vec<u8> = dims.iter().flat_map(|d| (*d as u16).to_le_bytes()).collect();
    let doc: JValue = JValue::Object(
        [
            (
                "NIFTIHeader".into(),
                JValue::Object(
                    [
                        ("DataType".into(), JValue::Str("int16".into())),
                        (
                            "Dim".into(),
                            JValue::Object(
                                [
                                    ("_ArrayType_".into(), JValue::Str("uint16".into())),
                                    ("_ArraySize_".into(), JValue::Array(vec![JValue::UInt(4)])),
                                    ("_ArrayZipType_".into(), JValue::Str("zlib".into())),
                                    (
                                        "_ArrayZipSize_".into(),
                                        JValue::Array(vec![JValue::UInt(1), JValue::UInt(4)]),
                                    ),
                                    ("_ArrayZipData_".into(), bytes(zlib(&dim_bytes))),
                                ]
                                .into_iter()
                                .collect(),
                            ),
                        ),
                    ]
                    .into_iter()
                    .collect(),
                ),
            ),
            (
                "NIFTIData".into(),
                JValue::Object(
                    [
                        ("_ArrayType_".into(), JValue::Str("int16".into())),
                        (
                            "_ArraySize_".into(),
                            JValue::Array(dims.iter().map(|d| JValue::UInt(*d)).collect()),
                        ),
                        ("_ArrayZipType_".into(), JValue::Str("zlib".into())),
                        (
                            "_ArrayZipSize_".into(),
                            JValue::Array(vec![JValue::UInt(1), JValue::UInt(n)]),
                        ),
                        ("_ArrayZipData_".into(), bytes(stream)),
                        ("_ArrayZipOffsets_".into(), offsets),
                    ]
                    .into_iter()
                    .collect(),
                ),
            ),
        ]
        .into_iter()
        .collect(),
    );
    let file = lounge_bjdata::encode(&doc, &lounge_bjdata::WriteOptions::default()).unwrap();
    let h1 = store(&root, &file);

    // a uint16 array [6, 10] in 4x4 tiles (_ArrayChunks_, the edge tiles clipped)
    let (r, c) = (6usize, 10usize);
    let small: Vec<u16> = (0..r * c).map(|i| i as u16 * 3).collect();
    let mut tiles = Vec::new();
    for ti in 0..2 {
        for tj in 0..3 {
            let mut t = Vec::new();
            for i in ti * 4..(ti * 4 + 4).min(r) {
                for j in tj * 4..(tj * 4 + 4).min(c) {
                    t.extend_from_slice(&small[i * c + j].to_le_bytes());
                }
            }
            tiles.push(bytes(zlib(&t)));
        }
    }
    let chunked = JValue::Object(
        [(
            "data".into(),
            JValue::Object(
                [
                    ("_ArrayType_".into(), JValue::Str("uint16".into())),
                    (
                        "_ArraySize_".into(),
                        JValue::Array(vec![JValue::UInt(6), JValue::UInt(10)]),
                    ),
                    ("_ArrayZipType_".into(), JValue::Str("zlib".into())),
                    (
                        "_ArrayChunks_".into(),
                        JValue::Array(vec![JValue::UInt(4), JValue::UInt(4)]),
                    ),
                    ("_ArrayZipData_".into(), JValue::Array(tiles)),
                ]
                .into_iter()
                .collect(),
            ),
        )]
        .into_iter()
        .collect(),
    );
    let file2 = lounge_bjdata::encode(&chunked, &lounge_bjdata::WriteOptions::default()).unwrap();
    let h2 = store(&root, &file2);

    let t = T {
        app: router(
            Couch::new(Config {
                ini: vec![("loungedb".into(), "cas".into(), format!("sha256:{}", root.display()))],
                ..Default::default()
            })
            .unwrap(),
        ),
    };
    let link = |file: &str, eh: &str, enc: &str| {
        format!(
            "x?hash=md5:{}&ehash=sha256:{eh}&enc={enc}&file={file}:$.Data",
            "0".repeat(32)
        )
    };
    let digest = json!({
        "bold.nii.gz": {"NIFTIData": {"_DataLink_": link("bold.nii.gz", &h1, "_zlib.bnii")}},
        "map.mat": {"data": {"_DataLink_": link("map.mat", &h2, "_zlib.jdb")}}
    });
    let req = Request::builder()
        .method("PUT")
        .uri("/ds/d")
        .header("content-type", "application/json")
        .body(Body::from(digest.to_string()))
        .unwrap();
    t.app
        .clone()
        .oneshot(Request::builder().method("PUT").uri("/ds").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(t.app.clone().oneshot(req).await.unwrap().status().as_u16(), 201);
    let bold = "/ds/d/_raw/bold.nii.gz?enc=_zlib.bnii";

    // a member of the file: small JData arrays come back plain
    let (st, b, _) = t
        .get(&format!("{bold}&jpath=%24.NIFTIHeader"), "application/json")
        .await;
    assert_eq!(st, 200);
    let v: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(v, json!({"DataType": "int16", "Dim": [8, 8, 4, 600]}));
    assert_eq!(
        t.get(&format!("{bold}&jpath=%24.Nope"), "application/json").await.0,
        404
    );

    // regions, against the data, and what each decoded
    let at = |i: u64, j: u64, k: u64, l: u64| vals[(((i * 8 + j) * 4 + k) * 600 + l) as usize];
    let cases: Vec<(&str, [std::ops::Range<u64>; 4], usize)> = vec![
        ("3,5,2,:", [3..4, 5..6, 2..3, 0..600], 1),
        ("0,0,0,0:10", [0..1, 0..1, 0..1, 0..10], 1),
        ("7,7,3,590:600", [7..8, 7..8, 3..4, 590..600], 1),
        ("2:4,:,:,:", [2..4, 0..8, 0..4, 0..600], 2),
        (":,:,:,100", [0..8, 0..8, 0..4, 100..101], nblocks),
        (":,:,:,:", [0..8, 0..8, 0..4, 0..600], nblocks),
    ];
    for (r, rg, want_blocks) in cases {
        let (st, b, h) = t
            .get(
                &format!("{bold}&region=%24.NIFTIData&r={r}"),
                "application/octet-stream",
            )
            .await;
        assert_eq!(st, 200, "{r}: {}", String::from_utf8_lossy(&b));
        let mut expect = Vec::new();
        for i in rg[0].clone() {
            for j in rg[1].clone() {
                for k in rg[2].clone() {
                    for l in rg[3].clone() {
                        expect.extend_from_slice(&at(i, j, k, l).to_le_bytes());
                    }
                }
            }
        }
        assert_eq!(b, expect, "{r}");
        let decoded = h["x-region-decoded"].to_str().unwrap().to_string();
        assert!(
            decoded.starts_with(&format!("{want_blocks}/{nblocks};")),
            "{r}: {decoded}"
        );
        assert_eq!(h["x-jdata-type"], "int16");
    }
    // as JSON: a JData array
    let (_, b, _) = t
        .get(&format!("{bold}&region=%24.NIFTIData&r=3,5,2,0:3"), "application/json")
        .await;
    let v: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(v["_ArraySize_"], json!([1, 1, 1, 3]));
    assert_eq!(
        v["_ArrayData_"],
        json!([at(3, 5, 2, 0), at(3, 5, 2, 1), at(3, 5, 2, 2)])
    );

    // tiles: those the region meets
    let map = "/ds/d/_raw/map.mat?enc=_zlib.jdb&region=%24.data";
    for (r, rows, cols, tiles) in [
        ("0:2,0:2", 0..2, 0..2, 1),
        ("3:6,3:9", 3..6, 3..9, 6),
        ("5,9", 5..6, 9..10, 1),
    ] {
        let (st, b, h) = t.get(&format!("{map}&r={r}"), "application/octet-stream").await;
        assert_eq!(st, 200, "{r}");
        let expect: Vec<u8> = rows
            .clone()
            .flat_map(|i| cols.clone().map(move |j| (i, j)))
            .flat_map(|(i, j)| small[i * c + j].to_le_bytes())
            .collect();
        assert_eq!(b, expect, "{r}");
        assert!(
            h["x-region-decoded"]
                .to_str()
                .unwrap()
                .starts_with(&format!("{tiles}/6")),
            "{r}"
        );
    }

    // what is not there, or not right
    assert_eq!(t.get(&format!("{bold}&region=%24.NIFTIHeader&r=0"), "*/*").await.0, 404);
    assert_eq!(t.get(&format!("{bold}&region=%24.NIFTIData&r=0,0"), "*/*").await.0, 400);
    assert_eq!(
        t.get(&format!("{bold}&region=%24.NIFTIData&r=9,0,0,0"), "*/*").await.0,
        400
    );
    let _ = std::fs::remove_dir_all(&base);
}
