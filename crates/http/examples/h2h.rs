//! Head-to-head HTTP benchmark: the same requests against CouchDB and loungedb.
//!
//!   h2h load  <name> <url>          # make the databases (timed once)
//!   h2h run   <name> <url> <round>  # the read and write tests
//!   h2h compact <name> <url> <when> # compact every database; sizes before and after
//!
//! Prints one JSON object per measurement. `compat/run-h2h.sh` runs it in a container next to
//! both servers and `compat/h2h-report.py` makes the tables. Small documents and array
//! documents both; arrays are stored as CouchDB users store them (a JSON list, one binary
//! attachment, or one attachment per tile) and, on loungedb, also as a chunked JData array.

use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine;
use lounge_jdata::codec::{shuffle, Codec};
use lounge_jdata::Grid;
use lounge_jvalue::{DType, JValue, NdArray, Order};
use reqwest::{Client, Method, StatusCode};
use serde_json::{json, Value};

const SMALL: usize = 20_000;
const CITIES: usize = 50;
/// The big volume: 128³ float32 (8 MiB), in 32³ tiles.
const BIG: u64 = 128;
const TILE: u64 = 32;
const NBIG: usize = 3;
/// The scanned set: documents with a 32³ float32 array (128 KiB) each.
const NSCAN: usize = 200;
const SCAN: u64 = 32;

type Res = Result<usize, String>;

#[derive(Clone)]
struct T {
    c: Client,
    url: String,
    auth: String,
    name: String,
}

impl T {
    fn req(&self, m: Method, path: &str) -> reqwest::RequestBuilder {
        self.c
            .request(m, format!("{}{}", self.url, path))
            .header("authorization", &self.auth)
    }

    async fn send(&self, rb: reqwest::RequestBuilder) -> Result<(StatusCode, axum::body::Bytes), String> {
        let r = rb.send().await.map_err(|e| e.to_string())?;
        let s = r.status();
        let b = r.bytes().await.map_err(|e| e.to_string())?;
        Ok((s, b))
    }

    /// The body of a successful request; anything else is an error with its text.
    async fn ok(&self, rb: reqwest::RequestBuilder) -> Result<axum::body::Bytes, String> {
        let (s, b) = self.send(rb).await?;
        if !s.is_success() {
            return Err(format!("{s}: {}", String::from_utf8_lossy(&b[..b.len().min(300)])));
        }
        Ok(b)
    }

    async fn json(&self, rb: reqwest::RequestBuilder) -> Value {
        let b = self.ok(rb).await.unwrap_or_else(|e| panic!("{}: {e}", self.name));
        serde_json::from_slice(&b).unwrap()
    }

    async fn put_json(&self, path: &str, v: &Value) -> Value {
        self.json(
            self.req(Method::PUT, path)
                .header("content-type", "application/json")
                .body(serde_json::to_vec(v).unwrap()),
        )
        .await
    }

    async fn post_json(&self, path: &str, v: &Value) -> Value {
        self.json(
            self.req(Method::POST, path)
                .header("content-type", "application/json")
                .body(serde_json::to_vec(v).unwrap()),
        )
        .await
    }

    async fn recreate(&self, db: &str) {
        let _ = self.send(self.req(Method::DELETE, &format!("/{db}"))).await;
        self.json(self.req(Method::PUT, &format!("/{db}?q=1&n=1"))).await;
    }

    fn lounge(&self) -> bool {
        self.name.starts_with("lounge")
    }
}

fn emit(t: &T, round: usize, test: &str, unit: &str, value: f64, extra: Value) {
    let mut o = json!({"target": t.name, "round": round, "test": test, "unit": unit, "value": value});
    if let (Value::Object(o), Value::Object(e)) = (&mut o, extra) {
        o.extend(e);
    }
    println!("{o}");
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// `total` requests from `conc` tasks; `f(i)` makes request `i` and gives the bytes it read.
async fn load<F, Fut>(conc: usize, total: usize, base: usize, f: F) -> (f64, f64, f64, usize)
where
    F: Fn(usize) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Res> + Send,
{
    let f = Arc::new(f);
    let next = Arc::new(AtomicUsize::new(0));
    let t0 = Instant::now();
    let mut tasks = Vec::new();
    for _ in 0..conc {
        let (f, next) = (f.clone(), next.clone());
        tasks.push(tokio::spawn(async move {
            let mut lat = Vec::new();
            let mut bytes = 0;
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                if i >= total {
                    break;
                }
                let s = Instant::now();
                bytes += f(base + i).await.unwrap_or_else(|e| panic!("request {i}: {e}"));
                lat.push(s.elapsed());
            }
            (lat, bytes)
        }));
    }
    let mut lat: Vec<Duration> = Vec::new();
    let mut bytes = 0;
    for t in tasks {
        let (l, b) = t.await.unwrap();
        lat.extend(l);
        bytes += b;
    }
    let secs = t0.elapsed().as_secs_f64();
    lat.sort();
    let pct = |p: f64| lat[((lat.len() as f64 * p) as usize).min(lat.len() - 1)].as_secs_f64() * 1e3;
    (total as f64 / secs, pct(0.5), pct(0.99), bytes / total.max(1))
}

/// A throughput test: warm up, then measure; one line of output.
async fn bench<F, Fut>(t: &T, round: usize, test: &str, conc: usize, total: usize, f: F)
where
    F: Fn(usize) -> Fut + Send + Sync + Clone + 'static,
    Fut: Future<Output = Res> + Send,
{
    // the warm-up's requests are numbered apart from the measured ones (new document ids)
    load(conc, (total / 10).clamp(1, 500), 10_000_000, f.clone()).await;
    let (rps, p50, p99, bytes) = load(conc, total, 0, f).await;
    eprintln!(
        "{:8} r{round} {test:34} c={conc:<3} {rps:>10.1}/s  p50 {p50:.3} ms  p99 {p99:.3} ms",
        t.name
    );
    emit(
        t,
        round,
        test,
        "req/s",
        rps,
        json!({"conc": conc, "p50_ms": p50, "p99_ms": p99, "bytes": bytes}),
    );
}

// ---- data ----

fn small_doc(i: usize) -> Value {
    json!({
        "_id": format!("doc{i:08}"),
        "type": (["subject", "scan", "session"])[i % 3],
        "name": format!("name-{i}"),
        "age": (i * 7919) % 90,
        "score": ((i * 104729) % 10000) as f64 / 100.0,
        "city": format!("city-{:02}", (i * 31) % CITIES),
        "active": i.is_multiple_of(2),
        "tags": ["mri", "fmri", "dti"],
        "created": format!("2026-{:02}-{:02}T10:00:00Z", 1 + i % 12, 1 + i % 28),
        "meta": {"site": i % 17, "scanner": "3T", "operator": format!("op-{}", i % 40)},
    })
}

/// A smooth field with a little noise: as compressible as a real scan, roughly.
fn volume(n: u64, seed: u64) -> Vec<f32> {
    let mut r = Rng(0x9e3779b97f4a7c15 ^ seed);
    let mut v = Vec::with_capacity((n * n * n) as usize);
    for i in 0..n {
        for j in 0..n {
            for k in 0..n {
                let base = (i as f32 * 0.1).sin() * (j as f32 * 0.07).cos() * 100.0 + k as f32 * 0.5;
                let noise = (r.next() % 1000) as f32 / 1000.0;
                v.push(((base + noise) * 100.0).round() / 100.0);
            }
        }
    }
    v
}

fn f32_bytes(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

/// The volume as nested JSON lists, n × n × n.
fn nested(v: &[f32], n: u64) -> Value {
    let n = n as usize;
    Value::Array(
        (0..n)
            .map(|i| {
                Value::Array(
                    (0..n)
                        .map(|j| {
                            let row = &v[(i * n + j) * n..(i * n + j + 1) * n];
                            Value::Array(row.iter().map(|x| json!(*x as f64)).collect())
                        })
                        .collect(),
                )
            })
            .collect(),
    )
}

/// The tiles of a row-major volume, each its raw bytes.
fn tiles(raw: &[u8], n: u64, tile: u64) -> (Grid, Vec<Vec<u8>>) {
    let g = Grid::new(&[n, n, n], &[tile, tile, tile], 4).unwrap();
    let out = (0..g.ntiles)
        .map(|c| {
            let mut t = vec![0u8; g.tile_bytes(c)];
            g.from_region(c, &mut t, &[0, 0, 0], &[n, n, n], raw);
            t
        })
        .collect();
    (g, out)
}

fn jdata_head(n: u64, tile: u64) -> Value {
    json!({
        "_ArrayType_": "single", "_ArraySize_": [n, n, n], "_ArrayZipType_": "zstd",
        "_ArrayShuffle_": 4, "_ArrayChunks_": [tile, tile, tile], "_ArrayZipData_": []
    })
}

fn zipped(raw: &[u8], n: u64, tile: u64) -> Vec<Vec<u8>> {
    let (_, ts) = tiles(raw, n, tile);
    ts.iter()
        .map(|t| Codec::Zstd.compress(&shuffle(t, 4)).unwrap())
        .collect()
}

/// The JData annotation of a chunked, zstd-compressed, byte-shuffled float32 array, with its
/// payloads as byte arrays: for a BJData document.
fn jdata(raw: &[u8], n: u64, tile: u64) -> JValue {
    let payloads: Vec<JValue> = zipped(raw, n, tile)
        .into_iter()
        .map(|z| {
            JValue::NdArray(Box::new(NdArray {
                dtype: DType::UInt8,
                dims: vec![z.len() as u64],
                order: Order::RowMajor,
                complex: false,
                data: z,
            }))
        })
        .collect();
    let JValue::Object(mut o) = JValue::from(jdata_head(n, tile)) else {
        unreachable!()
    };
    o.insert("_ArrayZipData_".into(), JValue::Array(payloads));
    JValue::Object(o)
}

/// The same with base64 payloads: for a JSON document.
fn jdata_json(raw: &[u8], n: u64, tile: u64) -> Value {
    let z: Vec<Value> = zipped(raw, n, tile)
        .into_iter()
        .map(|z| json!(base64::engine::general_purpose::STANDARD.encode(z)))
        .collect();
    with(jdata_head(n, tile), "_ArrayZipData_", Value::Array(z))
}

/// Region `[lo, lo+n)³` of a row-major cube of side `side` (float32) set to `x`.
fn poke(raw: &mut [u8], side: usize, lo: usize, n: usize, x: f32) {
    for i in lo..lo + n {
        for j in lo..lo + n {
            for k in lo..lo + n {
                let o = ((i * side + j) * side + k) * 4;
                raw[o..o + 4].copy_from_slice(&x.to_le_bytes());
            }
        }
    }
}

/// A document's current revision, from the ETag of a HEAD request.
async fn rev_of(t: &T, path: &str) -> Result<String, String> {
    let r = t.req(Method::HEAD, path).send().await.map_err(|e| e.to_string())?;
    let e = r.headers().get("etag").ok_or("no ETag")?.to_str().unwrap();
    Ok(e.trim_matches('"').to_string())
}

fn meta(i: usize) -> Value {
    json!({
        "subject": format!("sub-{i:03}"), "group": i % 10, "age": 20 + i % 50,
        "meta": {"units": "mm", "voxel": [1.0, 1.0, 1.5], "modality": "T1w"},
    })
}

fn with(mut v: Value, k: &str, x: Value) -> Value {
    v.as_object_mut().unwrap().insert(k.into(), x);
    v
}

fn bj(v: &JValue) -> Vec<u8> {
    lounge_bjdata::encode(v, &lounge_bjdata::WriteOptions::storage()).unwrap()
}

const BJ: &str = "application/bjdata";
/// The forms a volume is stored in, a database each: a JSON list, one attachment, one
/// attachment per tile, and (loungedb) JData tiles sent as BJData and as JSON, and a BJData
/// typed array.
const FORMS: [&str; 6] = ["json", "att", "tiles", "jd", "jdj", "nd"];

// ---- load ----

async fn timed<Fut: Future<Output = ()>>(f: Fut) -> f64 {
    let t0 = Instant::now();
    f.await;
    t0.elapsed().as_secs_f64()
}

async fn db_size(t: &T, db: &str) -> Value {
    let v = t.json(t.req(Method::GET, &format!("/{db}"))).await;
    json!({"file": v["sizes"]["file"], "active": v["sizes"]["active"], "external": v["sizes"]["external"]})
}

/// Compacts every database (`POST /{db}/_compact`), one at a time, waiting for each to
/// finish: its file and live sizes before and after, and how long it took.
async fn compact_all(t: &T, when: &str) {
    let dbs: Vec<String> = serde_json::from_value(t.json(t.req(Method::GET, "/_all_dbs")).await).unwrap();
    for db in dbs.iter().filter(|d| !d.starts_with('_') && *d != "w") {
        let before = db_size(t, db).await;
        let t0 = Instant::now();
        t.json(
            t.req(Method::POST, &format!("/{db}/_compact"))
                .header("content-type", "application/json"),
        )
        .await;
        loop {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let v = t.json(t.req(Method::GET, &format!("/{db}"))).await;
            if v["compact_running"] == json!(false) {
                break;
            }
            assert!(
                t0.elapsed() < Duration::from_secs(600),
                "{db}: compaction still running"
            );
        }
        let secs = t0.elapsed().as_secs_f64();
        // CouchDB swaps in the compacted file as the compaction ends
        tokio::time::sleep(Duration::from_millis(500)).await;
        let after = db_size(t, db).await;
        eprintln!(
            "{:8} compact {db:12} {when}: file {} -> {} (live {} -> {}) in {secs:.2} s",
            t.name, before["file"], after["file"], before["active"], after["active"]
        );
        emit(
            t,
            0,
            &format!("compact {when}: {db}"),
            "compact",
            secs * 1e3,
            json!({"before": before, "after": after}),
        );
    }
}

async fn put_att(t: &T, path: &str, rev: &str, body: Vec<u8>) -> String {
    let v = t
        .json(
            t.req(Method::PUT, &format!("{path}?rev={rev}"))
                .header("content-type", "application/octet-stream")
                .body(body),
        )
        .await;
    v["rev"].as_str().unwrap().to_string()
}

async fn load_all(t: &T) {
    // small documents
    t.recreate("small").await;
    let secs = timed(async {
        for b in 0..SMALL / 1000 {
            let docs: Vec<Value> = (b * 1000..(b + 1) * 1000).map(small_doc).collect();
            t.post_json("/small/_bulk_docs", &json!({ "docs": docs })).await;
        }
    })
    .await;
    emit(
        t,
        0,
        "load: _bulk_docs 20x1000",
        "docs/s",
        SMALL as f64 / secs,
        json!({}),
    );
    t.put_json(
        "/small/_design/d",
        &json!({"views": {"by_city": {
            "map": "function(doc){ if (doc.city) emit(doc.city, doc.score); }", "reduce": "_stats"}}}),
    )
    .await;
    let secs = timed(async {
        t.json(t.req(Method::GET, "/small/_design/d/_view/by_city?limit=1&reduce=false"))
            .await;
    })
    .await;
    emit(
        t,
        0,
        "load: JS view build (20k docs)",
        "docs/s",
        SMALL as f64 / secs,
        json!({}),
    );
    let secs = timed(async {
        t.post_json(
            "/small/_index",
            &json!({"index": {"fields": ["age"]}, "name": "age", "ddoc": "age"}),
        )
        .await;
        t.post_json("/small/_find", &json!({"selector": {"age": {"$gt": 0}}, "limit": 1}))
            .await;
    })
    .await;
    emit(
        t,
        0,
        "load: Mango index build (20k docs)",
        "docs/s",
        SMALL as f64 / secs,
        json!({}),
    );
    emit(
        t,
        0,
        "size: small (20k docs + indexes)",
        "bytes",
        0.0,
        db_size(t, "small").await,
    );

    // big volumes, in each representation
    for f in FORMS {
        if t.lounge() || !matches!(f, "jd" | "jdj" | "nd") {
            t.recreate(&format!("v_{f}")).await;
        }
    }
    let vols: Vec<Vec<f32>> = (0..NBIG).map(|i| volume(BIG, i as u64)).collect();
    let mut secs = [0.0f64; 6];
    for (i, v) in vols.iter().enumerate() {
        let raw = f32_bytes(v);
        let m = meta(i);
        // a JSON list
        let doc = serde_json::to_vec(&with(m.clone(), "vol", nested(v, BIG))).unwrap();
        let t0 = Instant::now();
        t.json(
            t.req(Method::PUT, &format!("/v_json/v{i}"))
                .header("content-type", "application/json")
                .body(doc),
        )
        .await;
        secs[0] += t0.elapsed().as_secs_f64();
        // one attachment
        let t0 = Instant::now();
        let r = t.put_json(&format!("/v_att/v{i}"), &m).await;
        put_att(
            t,
            &format!("/v_att/v{i}/vol.bin"),
            r["rev"].as_str().unwrap(),
            raw.clone(),
        )
        .await;
        secs[1] += t0.elapsed().as_secs_f64();
        // one attachment per tile, as a client that tiles for itself would store it
        let (_, ts) = tiles(&raw, BIG, TILE);
        let t0 = Instant::now();
        let atts: serde_json::Map<String, Value> = ts
            .iter()
            .enumerate()
            .map(|(c, b)| {
                (
                    format!("t{c}"),
                    json!({"content_type": "application/octet-stream",
                           "data": base64::engine::general_purpose::STANDARD.encode(b)}),
                )
            })
            .collect();
        let d = with(
            with(m.clone(), "tiles", json!([TILE, TILE, TILE])),
            "_attachments",
            Value::Object(atts),
        );
        t.put_json(&format!("/v_tiles/v{i}"), &d).await;
        secs[2] += t0.elapsed().as_secs_f64();
        if t.lounge() {
            // a chunked JData array, sent as BJData, and as JSON
            let JValue::Object(mut o) = JValue::from(m.clone()) else {
                unreachable!()
            };
            o.insert("vol".into(), jdata(&raw, BIG, TILE));
            let body = bj(&JValue::Object(o));
            let t0 = Instant::now();
            t.ok(t
                .req(Method::PUT, &format!("/v_jd/v{i}"))
                .header("content-type", BJ)
                .body(body))
                .await
                .unwrap();
            secs[3] += t0.elapsed().as_secs_f64();
            let body = serde_json::to_vec(&with(m.clone(), "vol", jdata_json(&raw, BIG, TILE))).unwrap();
            let t0 = Instant::now();
            t.ok(t
                .req(Method::PUT, &format!("/v_jdj/v{i}"))
                .header("content-type", "application/json")
                .body(body))
                .await
                .unwrap();
            secs[4] += t0.elapsed().as_secs_f64();
            // a plain BJData typed array (no JData annotations)
            let JValue::Object(mut o) = JValue::from(m.clone()) else {
                unreachable!()
            };
            o.insert(
                "vol".into(),
                JValue::NdArray(Box::new(NdArray {
                    dtype: DType::Float32,
                    dims: vec![BIG, BIG, BIG],
                    order: Order::RowMajor,
                    complex: false,
                    data: raw.clone(),
                })),
            );
            let t0 = Instant::now();
            t.ok(t
                .req(Method::PUT, &format!("/v_nd/v{i}"))
                .header("content-type", BJ)
                .body(bj(&JValue::Object(o))))
                .await
                .unwrap();
            secs[5] += t0.elapsed().as_secs_f64();
        }
    }
    for (k, name) in [
        "upload 8 MiB volume: JSON list",
        "upload 8 MiB volume: one attachment",
        "upload 8 MiB volume: 64 tile attachments",
        "upload 8 MiB volume: JData tiles as BJData",
        "upload 8 MiB volume: JData tiles as JSON",
        "upload 8 MiB volume: BJData typed array",
    ]
    .iter()
    .enumerate()
    {
        if secs[k] > 0.0 {
            emit(t, 0, name, "ms", secs[k] * 1e3 / NBIG as f64, json!({}));
        }
    }
    for f in FORMS {
        if t.lounge() || !matches!(f, "jd" | "jdj" | "nd") {
            emit(
                t,
                0,
                &format!("size: 3 volumes, {f}"),
                "bytes",
                0.0,
                db_size(t, &format!("v_{f}")).await,
            );
        }
    }

    // documents with a smaller array, for scans
    for form in ["scan_json", "scan_att", "scan_jd"] {
        if form == "scan_jd" && !t.lounge() {
            continue;
        }
        t.recreate(form).await;
        let secs = timed(async {
            for i in 0..NSCAN {
                let v = volume(SCAN, 100 + i as u64);
                let m = with(meta(i), "_id", json!(format!("s{i:04}")));
                match form {
                    "scan_json" => {
                        t.put_json(&format!("/{form}/s{i:04}"), &with(m, "vol", nested(&v, SCAN)))
                            .await;
                    }
                    "scan_att" => {
                        let r = t.put_json(&format!("/{form}/s{i:04}"), &m).await;
                        put_att(
                            t,
                            &format!("/{form}/s{i:04}/vol.bin"),
                            r["rev"].as_str().unwrap(),
                            f32_bytes(&v),
                        )
                        .await;
                    }
                    _ => {
                        let JValue::Object(mut o) = JValue::from(m) else {
                            unreachable!()
                        };
                        o.insert("vol".into(), jdata(&f32_bytes(&v), SCAN, 16));
                        t.ok(t
                            .req(Method::PUT, &format!("/{form}/s{i:04}"))
                            .header("content-type", BJ)
                            .body(bj(&JValue::Object(o))))
                            .await
                            .unwrap();
                    }
                }
            }
        })
        .await;
        emit(
            t,
            0,
            &format!("load: {form} (200 docs)"),
            "docs/s",
            NSCAN as f64 / secs,
            json!({}),
        );
        emit(t, 0, &format!("size: {form}"), "bytes", 0.0, db_size(t, form).await);
    }
}

// ---- run ----

fn ok_len(r: Result<axum::body::Bytes, String>) -> Res {
    r.map(|b| b.len())
}

async fn run_all(t: &T, round: usize) {
    let tt = t.clone();
    // single documents
    bench(t, round, "GET doc", 1, 10_000, move |i| {
        let t = tt.clone();
        async move {
            let id = (i * 7919) % SMALL;
            ok_len(t.ok(t.req(Method::GET, &format!("/small/doc{id:08}"))).await)
        }
    })
    .await;
    let tt = t.clone();
    bench(t, round, "GET doc", 16, 100_000, move |i| {
        let t = tt.clone();
        async move {
            let id = (i * 7919) % SMALL;
            ok_len(t.ok(t.req(Method::GET, &format!("/small/doc{id:08}"))).await)
        }
    })
    .await;
    if t.lounge() {
        let tt = t.clone();
        bench(t, round, "GET doc (Accept: bjdata)", 16, 100_000, move |i| {
            let t = tt.clone();
            async move {
                let id = (i * 7919) % SMALL;
                ok_len(
                    t.ok(t.req(Method::GET, &format!("/small/doc{id:08}")).header("accept", BJ))
                        .await,
                )
            }
        })
        .await;
    }
    // writes, into a fresh database
    t.recreate("w").await;
    let tt = t.clone();
    bench(t, round, "PUT new doc", 1, 1000, move |i| {
        let t = tt.clone();
        async move {
            let d = small_doc(i + 1_000_000);
            ok_len(
                t.ok(t
                    .req(Method::PUT, &format!("/w/{}", d["_id"].as_str().unwrap()))
                    .header("content-type", "application/json")
                    .body(serde_json::to_vec(&d).unwrap()))
                    .await,
            )
        }
    })
    .await;
    let tt = t.clone();
    bench(t, round, "PUT new doc", 16, 5000, move |i| {
        let t = tt.clone();
        async move {
            let d = small_doc(i + 2_000_000);
            ok_len(
                t.ok(t
                    .req(Method::PUT, &format!("/w/{}", d["_id"].as_str().unwrap()))
                    .header("content-type", "application/json")
                    .body(serde_json::to_vec(&d).unwrap()))
                    .await,
            )
        }
    })
    .await;
    let tt = t.clone();
    bench(t, round, "_bulk_docs 1000 docs", 1, 20, move |i| {
        let t = tt.clone();
        async move {
            let docs: Vec<Value> = (0..1000).map(|k| small_doc(3_000_000 + i * 1000 + k)).collect();
            ok_len(
                t.ok(t
                    .req(Method::POST, "/w/_bulk_docs")
                    .header("content-type", "application/json")
                    .body(serde_json::to_vec(&json!({ "docs": docs })).unwrap()))
                    .await,
            )
        }
    })
    .await;
    let _ = t.send(t.req(Method::DELETE, "/w")).await;
    // listings and queries
    let tt = t.clone();
    bench(t, round, "_all_docs limit=100", 16, 20_000, move |i| {
        let t = tt.clone();
        async move {
            let id = (i * 7919) % (SMALL - 200);
            ok_len(
                t.ok(t.req(
                    Method::GET,
                    &format!("/small/_all_docs?limit=100&startkey=%22doc{id:08}%22"),
                ))
                .await,
            )
        }
    })
    .await;
    let tt = t.clone();
    bench(t, round, "_all_docs limit=100 include_docs", 16, 5000, move |i| {
        let t = tt.clone();
        async move {
            let id = (i * 7919) % (SMALL - 200);
            ok_len(
                t.ok(t.req(
                    Method::GET,
                    &format!("/small/_all_docs?limit=100&include_docs=true&startkey=%22doc{id:08}%22"),
                ))
                .await,
            )
        }
    })
    .await;
    let tt = t.clone();
    bench(t, round, "view key= limit=20", 16, 20_000, move |i| {
        let t = tt.clone();
        async move {
            ok_len(
                t.ok(t.req(
                    Method::GET,
                    &format!(
                        "/small/_design/d/_view/by_city?key=%22city-{:02}%22&limit=20&reduce=false",
                        i % CITIES
                    ),
                ))
                .await,
            )
        }
    })
    .await;
    let tt = t.clone();
    bench(t, round, "view reduce group=true", 16, 5000, move |_| {
        let t = tt.clone();
        async move {
            ok_len(
                t.ok(t.req(Method::GET, "/small/_design/d/_view/by_city?group=true"))
                    .await,
            )
        }
    })
    .await;
    let tt = t.clone();
    bench(t, round, "_find with index, limit 25", 16, 20_000, move |i| {
        let t = tt.clone();
        async move {
            let q = json!({"selector": {"age": {"$gt": i % 80}}, "limit": 25});
            ok_len(
                t.ok(t
                    .req(Method::POST, "/small/_find")
                    .header("content-type", "application/json")
                    .body(q.to_string()))
                    .await,
            )
        }
    })
    .await;
    let tt = t.clone();
    bench(t, round, "_find no index (full scan, 20k docs)", 4, 40, move |i| {
        let t = tt.clone();
        async move {
            let q = json!({"selector": {"name": format!("name-{}", (i * 7919) % SMALL)}});
            ok_len(
                t.ok(t
                    .req(Method::POST, "/small/_find")
                    .header("content-type", "application/json")
                    .body(q.to_string()))
                    .await,
            )
        }
    })
    .await;
    let tt = t.clone();
    bench(t, round, "_changes include_docs limit=100", 16, 5000, move |_| {
        let t = tt.clone();
        async move {
            ok_len(
                t.ok(t.req(Method::GET, "/small/_changes?include_docs=true&limit=100"))
                    .await,
            )
        }
    })
    .await;
    let tt = t.clone();
    bench(t, round, "_bulk_get 100 docs", 16, 2000, move |i| {
        let t = tt.clone();
        async move {
            let docs: Vec<Value> = (0..100)
                .map(|k| json!({"id": format!("doc{:08}", (i * 7919 + k * 197) % SMALL)}))
                .collect();
            ok_len(
                t.ok(t
                    .req(Method::POST, "/small/_bulk_get")
                    .header("content-type", "application/json")
                    .body(json!({ "docs": docs }).to_string()))
                    .await,
            )
        }
    })
    .await;

    // the big volumes: whole reads
    macro_rules! get {
        ($test:expr, $conc:expr, $n:expr, $path:expr, $accept:expr) => {{
            let tt = t.clone();
            bench(t, round, $test, $conc, $n, move |i| {
                let t = tt.clone();
                async move {
                    let mut rb = t.req(Method::GET, &($path)(i % NBIG));
                    if let Some(a) = $accept {
                        rb = rb.header("accept", a);
                    }
                    ok_len(t.ok(rb).await)
                }
            })
            .await;
        }};
    }
    let none: Option<&str> = None;
    get!("volume, whole: JSON list doc", 1, 15, |i| format!("/v_json/v{i}"), none);
    get!(
        "volume, whole: one attachment",
        1,
        60,
        |i| format!("/v_att/v{i}/vol.bin"),
        none
    );
    // one field of a big document
    get!(
        "volume doc, one field: GET JSON-list doc",
        1,
        15,
        |i| format!("/v_json/v{i}"),
        none
    );
    get!(
        "volume doc, one field: GET att doc (stub)",
        1,
        2000,
        |i| format!("/v_att/v{i}"),
        none
    );
    if t.lounge() {
        get!(
            "volume, whole: JData doc as JSON",
            1,
            60,
            |i| format!("/v_jd/v{i}"),
            none
        );
        get!(
            "volume, whole: JData doc as BJData",
            1,
            60,
            |i| format!("/v_jd/v{i}"),
            Some(BJ)
        );
        get!(
            "volume, whole: _region raw (all)",
            1,
            60,
            |i| format!("/v_jd/v{i}/_region/$.vol?r=:,:,:"),
            Some("application/octet-stream")
        );
        get!(
            "volume, whole: BJData typed array doc",
            1,
            60,
            |i| format!("/v_nd/v{i}"),
            Some(BJ)
        );
        get!(
            "volume, whole: JSON list doc as BJData",
            1,
            15,
            |i| format!("/v_json/v{i}"),
            Some(BJ)
        );
        get!(
            "volume doc, one field: _jpath",
            1,
            2000,
            |i| format!("/v_jd/v{i}/_jpath/$.subject"),
            none
        );
        get!(
            "volume doc, one field: _jpath on JSON-list doc",
            1,
            2000,
            |i| format!("/v_json/v{i}/_jpath/$.subject"),
            none
        );
    }
    // a region: 32³ on a tile, and 40³ across 8 tiles
    for (label, lo, n) in [("32^3 aligned", 32u64, 32u64), ("40^3 across 8 tiles", 44, 40)] {
        let hi = lo + n;
        // CouchDB, tiles as attachments: fetch the tiles the region meets, in parallel
        let g = Grid::new(&[BIG, BIG, BIG], &[TILE, TILE, TILE], 4).unwrap();
        let meet: Vec<u64> = g.meeting(&[lo, lo, lo], &[hi, hi, hi]);
        let tt = t.clone();
        let meet2 = meet.clone();
        bench(
            t,
            round,
            &format!("region {label}: tile attachments ({} GETs)", meet.len()),
            1,
            200,
            move |i| {
                let t = tt.clone();
                let meet = meet2.clone();
                async move {
                    let mut hs = Vec::new();
                    for c in meet {
                        let t = t.clone();
                        hs.push(tokio::spawn(async move {
                            t.ok(t.req(Method::GET, &format!("/v_tiles/v{}/t{c}", i % NBIG))).await
                        }));
                    }
                    let mut n = 0;
                    for h in hs {
                        n += h.await.unwrap()?.len();
                    }
                    Ok(n)
                }
            },
        )
        .await;
        if t.lounge() {
            let tt = t.clone();
            bench(t, round, &format!("region {label}: _region"), 1, 500, move |i| {
                let t = tt.clone();
                async move {
                    ok_len(
                        t.ok(t
                            .req(
                                Method::GET,
                                &format!("/v_jd/v{}/_region/$.vol?r={lo}:{hi},{lo}:{hi},{lo}:{hi}", i % NBIG),
                            )
                            .header("accept", "application/octet-stream"))
                            .await,
                    )
                }
            })
            .await;
        }
    }
    // a partial update: 16³ at (40,40,40), inside one tile (1,1,1); a new value each time
    {
        let tt = t.clone();
        bench(
            t,
            round,
            "update 16^3: re-PUT the one attachment (8 MiB)",
            1,
            20,
            move |i| {
                let t = tt.clone();
                async move {
                    let rev = rev_of(&t, "/v_att/v0").await?;
                    let mut raw = t.ok(t.req(Method::GET, "/v_att/v0/vol.bin")).await?.to_vec();
                    poke(&mut raw, BIG as usize, 40, 16, i as f32 + round as f32 * 1000.0);
                    Ok(put_att(&t, "/v_att/v0/vol.bin", &rev, raw).await.len())
                }
            },
        )
        .await;
        let tt = t.clone();
        bench(t, round, "update 16^3: re-PUT one tile attachment", 1, 100, move |i| {
            let t = tt.clone();
            async move {
                let rev = rev_of(&t, "/v_tiles/v0").await?;
                let c = 21; // tile (1,1,1)
                let mut tile = t.ok(t.req(Method::GET, &format!("/v_tiles/v0/t{c}"))).await?.to_vec();
                poke(&mut tile, TILE as usize, 8, 16, i as f32 + round as f32 * 1000.0);
                Ok(put_att(&t, &format!("/v_tiles/v0/t{c}"), &rev, tile).await.len())
            }
        })
        .await;
        if t.lounge() {
            let tt = t.clone();
            bench(t, round, "update 16^3: PUT _region", 1, 100, move |i| {
                let t = tt.clone();
                async move {
                    let rev = rev_of(&t, "/v_jd/v0").await?;
                    let patch = f32_bytes(&vec![i as f32 + round as f32 * 1000.0; 16 * 16 * 16]);
                    ok_len(
                        t.ok(t
                            .req(
                                Method::PUT,
                                &format!("/v_jd/v0/_region/$.vol?rev={rev}&r=40:56,40:56,40:56"),
                            )
                            .header("content-type", "application/octet-stream")
                            .body(patch))
                            .await,
                    )
                }
            })
            .await;
        }
    }
    for f in ["att", "tiles", "jd"] {
        if t.lounge() || f != "jd" {
            emit(
                t,
                round,
                &format!("size: 3 volumes, {f}, after the updates"),
                "bytes",
                0.0,
                db_size(t, &format!("v_{f}")).await,
            );
        }
    }
    // scans over documents carrying arrays
    for form in ["scan_json", "scan_att", "scan_jd"] {
        if form == "scan_jd" && !t.lounge() {
            continue;
        }
        let tt = t.clone();
        bench(
            t,
            round,
            &format!("_find no index over {form} (200 docs)"),
            1,
            20,
            move |i| {
                let t = tt.clone();
                async move {
                    let q = json!({"selector": {"subject": format!("sub-{:03}", (i * 37) % NSCAN)}});
                    ok_len(
                        t.ok(t
                            .req(Method::POST, &format!("/{form}/_find"))
                            .header("content-type", "application/json")
                            .body(q.to_string()))
                            .await,
                    )
                }
            },
        )
        .await;
    }
}

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let (cmd, name, url) = (a[0].as_str(), a[1].clone(), a[2].clone());
    let t = T {
        c: Client::builder().pool_max_idle_per_host(64).build().unwrap(),
        url,
        auth: format!("Basic {}", base64::engine::general_purpose::STANDARD.encode("adm:pass")),
        name,
    };
    match cmd {
        "load" => load_all(&t).await,
        "run" => run_all(&t, a[3].parse().unwrap()).await,
        "compact" => compact_all(&t, &a[3]).await,
        _ => panic!("load, run or compact"),
    }
}
