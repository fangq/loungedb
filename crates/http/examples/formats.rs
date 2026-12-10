//! The same requests answered as JSON and as BJData (`Accept: application/bjdata`), and the
//! same documents sent both ways, over HTTP on loopback:
//!
//!   cargo run --release -p lounge-http --example formats [seconds per measurement]
//!
//! For each request: the response's size, the latency with one client (p50) and the
//! throughput with 16, and the time the client takes to decode the response (serde_json into
//! a `serde_json::Value`, lounge-bjdata into a `JValue`: what a Rust client would do).

use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine;
use lounge_http::{router, Config, Couch};
use lounge_jvalue::{DType, JValue, NdArray, Order};
use serde_json::{json, Value};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const JSON: &str = "application/json";
const BJD: &str = "application/bjdata";

type Make = Arc<dyn Fn(&reqwest::Client, u64) -> reqwest::RequestBuilder + Send + Sync>;

/// Requests from `conc` clients for `secs`: requests per second, and the median latency (ms).
async fn load(client: &reqwest::Client, conc: usize, secs: f64, make: &Make) -> (f64, f64) {
    let until = Instant::now() + Duration::from_secs_f64(secs);
    let mut tasks = Vec::new();
    for c in 0..conc {
        let (client, make) = (client.clone(), make.clone());
        tasks.push(tokio::spawn(async move {
            let mut lat = Vec::new();
            let mut i = c as u64 * 1_000_003;
            while Instant::now() < until {
                i += 1;
                let t = Instant::now();
                let r = make(&client, i).send().await.unwrap();
                assert!(r.status().is_success(), "{}", r.status());
                r.bytes().await.unwrap();
                lat.push(t.elapsed().as_secs_f64() * 1e3);
            }
            lat
        }));
    }
    let t = Instant::now();
    let mut lat = Vec::new();
    for task in tasks {
        lat.extend(task.await.unwrap());
    }
    let el = t.elapsed().as_secs_f64();
    lat.sort_by(f64::total_cmp);
    (lat.len() as f64 / el, lat[lat.len() / 2])
}

/// Median time to decode `body` (µs).
fn decode_us(body: &[u8], bjdata: bool) -> f64 {
    let mut times = Vec::new();
    let until = Instant::now() + Duration::from_millis(300);
    while Instant::now() < until || times.len() < 5 {
        let t = Instant::now();
        if bjdata {
            std::hint::black_box(lounge_bjdata::decode(body).unwrap());
        } else {
            std::hint::black_box(serde_json::from_slice::<Value>(body).unwrap());
        }
        times.push(t.elapsed().as_secs_f64() * 1e6);
    }
    times.sort_by(f64::total_cmp);
    times[times.len() / 2]
}

fn size(n: usize) -> String {
    match n {
        n if n >= 1 << 20 => format!("{:.2} MiB", n as f64 / (1 << 20) as f64),
        n if n >= 1 << 10 => format!("{:.1} KiB", n as f64 / 1024.0),
        n => format!("{n} B"),
    }
}

fn num(x: f64) -> String {
    if x >= 100.0 {
        let s = format!("{x:.0}");
        let mut out = String::new();
        for (i, c) in s.chars().enumerate() {
            if i > 0 && (s.len() - i) % 3 == 0 {
                out.push(',');
            }
            out.push(c);
        }
        out
    } else if x >= 10.0 {
        format!("{x:.1}")
    } else {
        format!("{x:.2}")
    }
}

fn small(i: usize) -> Value {
    json!({
        "_id": format!("s{i:06}"),
        "type": (["subject", "scan", "session"])[i % 3],
        "age": (i * 7) % 90,
        "name": format!("name {}", i % 1000),
        "tags": ["a", "b", "c"],
        "meta": {"site": i % 17, "ok": i.is_multiple_of(2), "score": (i as f64) * 0.5},
    })
}

/// A BIDS-like sidecar: about 4 KB of nested metadata (strings, numbers, a channel table).
fn sidecar(i: usize) -> Value {
    let channels: Vec<Value> = (0..32u32)
        .map(|c| {
            json!({"name": format!("EEG{c:03}"), "type": "EEG", "units": "uV",
                   "sampling_frequency": 512, "low_cutoff": 0.1, "high_cutoff": 100.0 + c as f64,
                   "status": if c.is_multiple_of(7) { "bad" } else { "good" }})
        })
        .collect();
    json!({
        "_id": format!("m{i:05}"),
        "TaskName": "rest", "Manufacturer": "BrainProducts", "ManufacturersModelName": "actiCHamp",
        "SamplingFrequency": 512, "PowerLineFrequency": 60, "EEGReference": "Cz",
        "RecordingDuration": 600.5 + i as f64, "EEGChannelCount": 32, "subject": format!("sub-{i:03}"),
        "channels": channels,
    })
}

/// A recording: 10,000 samples as a JSON list of numbers.
fn series(i: usize, ints: bool) -> Value {
    let v: Vec<Value> = (0..10_000)
        .map(|k| {
            let x = ((k as f64) * 0.013 + i as f64).sin() * 120.0;
            if ints {
                json!((x as i64 + 128).clamp(0, 255))
            } else {
                json!((x * 1000.0).round() / 1000.0)
            }
        })
        .collect();
    json!({"_id": format!("{}{i:04}", if ints { "i" } else { "f" }), "subject": format!("sub-{i:03}"), "signal": v})
}

fn volume_value(i: usize, j: usize, k: usize) -> f32 {
    let base = (i as f32 * 0.1).sin() * (j as f32 * 0.07).cos() * 100.0 + k as f32 * 0.5;
    ((base + ((i * 7 + j * 13 + k * 31) % 1000) as f32 / 1000.0) * 100.0).round() / 100.0
}

/// A 128³ float32 volume as a chunked JData array: 64 tiles of 32³, zlib each, base64.
fn jdata_volume() -> Value {
    let n = 128;
    let t = 32;
    let mut tiles = Vec::new();
    for ti in 0..n / t {
        for tj in 0..n / t {
            for tk in 0..n / t {
                let mut raw = Vec::with_capacity(t * t * t * 4);
                for i in 0..t {
                    for j in 0..t {
                        for k in 0..t {
                            raw.extend_from_slice(&volume_value(ti * t + i, tj * t + j, tk * t + k).to_le_bytes());
                        }
                    }
                }
                let mut z = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
                std::io::Write::write_all(&mut z, &raw).unwrap();
                tiles.push(base64::engine::general_purpose::STANDARD.encode(z.finish().unwrap()));
            }
        }
    }
    json!({"_id": "vol", "subject": "sub-001",
           "vol": {"_ArrayType_": "single", "_ArraySize_": [n, n, n], "_ArrayZipType_": "zlib",
                   "_ArrayChunks_": [t, t, t], "_ArrayZipData_": tiles}})
}

/// A 64³ float32 array as a BJData typed N-D array (1 MiB), with a few fields beside it.
fn typed_array_doc() -> Vec<u8> {
    let n = 64;
    let mut data = Vec::with_capacity(n * n * n * 4);
    for i in 0..n {
        for j in 0..n {
            for k in 0..n {
                data.extend_from_slice(&volume_value(i, j, k).to_le_bytes());
            }
        }
    }
    let mut o = lounge_jvalue::Object::new();
    o.insert("subject".into(), JValue::Str("sub-001".into()));
    o.insert("modality".into(), JValue::Str("T1w".into()));
    o.insert(
        "img".into(),
        JValue::NdArray(Box::new(NdArray {
            dtype: DType::Float32,
            dims: vec![n as u64; 3],
            order: Order::RowMajor,
            complex: false,
            data,
        })),
    );
    lounge_bjdata::encode(&JValue::Object(o), &lounge_bjdata::WriteOptions::default()).unwrap()
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let secs: f64 = std::env::args().nth(1).and_then(|a| a.parse().ok()).unwrap_or(1.0);
    // the server, on a runtime of its own
    let dir = std::env::temp_dir().join(format!("lounge-formats-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let couch = Couch::new(Config {
        data_dir: Some(dir.clone()),
        ..Default::default()
    })
    .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let l = tokio::net::TcpListener::from_std(listener).unwrap();
            axum::serve(l, router(couch)).await.unwrap();
        });
    });
    let base = format!("http://{addr}/f");
    let client = reqwest::Client::builder().pool_max_idle_per_host(64).build().unwrap();

    // the data
    let put = |path: String, body: Vec<u8>, ct: &'static str| {
        let c = client.clone();
        async move {
            let r = c.put(path).header("content-type", ct).body(body).send().await.unwrap();
            assert!(r.status().is_success(), "{} {}", r.status(), r.text().await.unwrap());
        }
    };
    let post = |path: String, v: Value| {
        let c = client.clone();
        async move {
            let r = c.post(path).json(&v).send().await.unwrap();
            assert!(r.status().is_success(), "{} {}", r.status(), r.text().await.unwrap());
        }
    };
    client.put(&base).send().await.unwrap();
    for chunk in (0..5000).collect::<Vec<_>>().chunks(1000) {
        post(
            format!("{base}/_bulk_docs"),
            json!({"docs": chunk.iter().map(|&i| small(i)).collect::<Vec<_>>()}),
        )
        .await;
    }
    post(
        format!("{base}/_bulk_docs"),
        json!({"docs": (0..200).map(sidecar).collect::<Vec<_>>()}),
    )
    .await;
    for ints in [false, true] {
        for chunk in (0..100).collect::<Vec<_>>().chunks(20) {
            post(
                format!("{base}/_bulk_docs"),
                json!({"docs": chunk.iter().map(|&i| series(i, ints)).collect::<Vec<_>>()}),
            )
            .await;
        }
    }
    put(format!("{base}/nd"), typed_array_doc(), BJD).await;
    put(format!("{base}/vol"), jdata_volume().to_string().into_bytes(), JSON).await;
    post(
        format!("{base}/_index"),
        json!({"index": {"fields": ["type"]}, "name": "by-type"}),
    )
    .await;
    put(
        format!("{base}/_design/v"),
        json!({"views": {"by_age": {"map": "function(d){ if (d.age !== undefined) emit(d.age, d.name); }"}}})
            .to_string()
            .into_bytes(),
        JSON,
    )
    .await;
    // build the indexes
    client
        .get(format!("{base}/_design/v/_view/by_age?limit=1"))
        .send()
        .await
        .unwrap();
    client
        .post(format!("{base}/_find"))
        .json(&json!({"selector": {"type": "scan"}, "limit": 1}))
        .send()
        .await
        .unwrap();

    // the requests
    let b = Arc::new(base.clone());
    let get = |f: fn(u64) -> String| -> Make {
        let b = b.clone();
        Arc::new(move |c: &reqwest::Client, i| c.get(format!("{b}/{}", f(i))))
    };
    let bulk_get = {
        let b = b.clone();
        Arc::new(move |c: &reqwest::Client, i: u64| {
            let start = (i * 7919) % 4900;
            let docs: Vec<Value> = (start..start + 100)
                .map(|k| json!({"id": format!("s{k:06}")}))
                .collect();
            c.post(format!("{b}/_bulk_get")).json(&json!({"docs": docs}))
        }) as Make
    };
    let find = {
        let b = b.clone();
        Arc::new(move |c: &reqwest::Client, i: u64| {
            c.post(format!("{b}/_find"))
                .json(&json!({"selector": {"type": "scan"}, "limit": 100, "skip": (i * 31) % 1500}))
        }) as Make
    };
    let cases: Vec<(&str, Make)> = vec![
        (
            "GET a small document (6 fields)",
            get(|i| format!("s{:06}", (i * 7919) % 5000)),
        ),
        (
            "GET a 4 KB metadata document (BIDS-like)",
            get(|i| format!("m{:05}", (i * 7919) % 200)),
        ),
        (
            "GET 10,000 floats (a JSON list)",
            get(|i| format!("f{:04}", (i * 7919) % 100)),
        ),
        (
            "GET 10,000 small integers (a JSON list)",
            get(|i| format!("i{:04}", (i * 7919) % 100)),
        ),
        ("GET a 64³ float32 typed array (1 MiB)", get(|_| "nd".into())),
        ("GET a 128³ float32 JData volume (64 zlib tiles)", get(|_| "vol".into())),
        (
            "`_all_docs?include_docs`, 100 small documents",
            get(|i| {
                format!(
                    "_all_docs?include_docs=true&limit=100&startkey=%22s{:06}%22",
                    (i * 7919) % 4900
                )
            }),
        ),
        (
            "`_all_docs?include_docs`, 10 float lists",
            get(|i| {
                format!(
                    "_all_docs?include_docs=true&limit=10&startkey=%22f{:04}%22",
                    (i * 7919) % 90
                )
            }),
        ),
        ("`_bulk_get`, 100 small documents", bulk_get),
        ("`_find` (indexed), 100 small documents", find),
        (
            "view, 100 rows",
            get(|i| format!("_design/v/_view/by_age?limit=100&skip={}", (i * 31) % 4000)),
        ),
    ];

    println!("server and client in one process, loopback HTTP; {secs} s per measurement\n");
    println!("| request | format | response | 1 client: p50 ms | 16 clients: req/s | client decode | p50 + decode |");
    println!("|---|---|---:|---:|---:|---:|---:|");
    for (what, make) in &cases {
        for (fmt, accept) in [("JSON", JSON), ("BJData", BJD)] {
            let m = make.clone();
            let make: Make = Arc::new(move |c: &reqwest::Client, i| m(c, i).header("accept", accept));
            let body = make(&client, 1).send().await.unwrap();
            assert_eq!(
                body.headers()["content-type"]
                    .to_str()
                    .unwrap()
                    .split(';')
                    .next()
                    .unwrap(),
                accept,
                "{what}"
            );
            let body = body.bytes().await.unwrap();
            let dec = decode_us(&body, accept == BJD);
            // warm
            load(&client, 1, secs / 5.0, &make).await;
            let (_, p50) = load(&client, 1, secs, &make).await;
            let (rps, _) = load(&client, 16, secs, &make).await;
            println!(
                "| {what} | {fmt} | {} | {} | {} | {} | {} |",
                size(body.len()),
                num(p50),
                num(rps),
                if dec >= 1000.0 {
                    format!("{} ms", num(dec / 1000.0))
                } else {
                    format!("{} µs", num(dec))
                },
                num(p50 + dec / 1000.0)
            );
        }
    }

    // uploads: each document as the server gave it in each format, under new ids
    println!("\n| PUT a new document | format | request | 1 client: p50 ms |");
    println!("|---|---|---:|---:|");
    for (what, id) in [
        ("small document", "s000001"),
        ("4 KB metadata document", "m00001"),
        ("10,000 floats", "f0001"),
        ("64³ float32 typed array", "nd"),
        ("128³ JData volume", "vol"),
    ] {
        for (fmt, ct) in [("JSON", JSON), ("BJData", BJD)] {
            let got = client
                .get(format!("{base}/{id}"))
                .header("accept", ct)
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            // without _id and _rev
            let body: Vec<u8> = if ct == JSON {
                let mut v: Value = serde_json::from_slice(&got).unwrap();
                let o = v.as_object_mut().unwrap();
                o.remove("_id");
                o.remove("_rev");
                serde_json::to_vec(&v).unwrap()
            } else {
                let JValue::Object(mut o) = lounge_bjdata::decode(&got).unwrap() else {
                    panic!()
                };
                o.shift_remove("_id");
                o.shift_remove("_rev");
                lounge_bjdata::encode(&JValue::Object(o), &lounge_bjdata::WriteOptions::default()).unwrap()
            };
            let len = body.len();
            let body = Arc::new(body);
            let (b2, tag) = (b.clone(), format!("up-{id}-{fmt}"));
            let make: Make = Arc::new(move |c: &reqwest::Client, i| {
                c.put(format!("{b2}/{tag}-{i}"))
                    .header("content-type", ct)
                    .body((*body).clone())
            });
            let (_, p50) = load(&client, 1, secs, &make).await;
            println!("| {what} | {fmt} | {} | {} |", size(len), num(p50));
        }
    }
    let _ = std::fs::remove_dir_all(dir);
}
