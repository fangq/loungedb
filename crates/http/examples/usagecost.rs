//! What usage counting costs: the same requests to two servers, one counting
//! (`[loungedb] usage_stats`, the default) and one not, over HTTP on loopback, with 1, 16
//! and 64 clients; rounds alternate between the two, the best of each is kept.
//!
//!   cargo run --release -p lounge-http --example usagecost [seconds per measurement] [rounds] [only]
//!
//! `only`: the requests whose name contains it.

use std::sync::Arc;
use std::time::{Duration, Instant};

use lounge_http::{router, Config, Couch};
use serde_json::{json, Value};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

type Make = Arc<dyn Fn(&reqwest::Client, &str, u64) -> reqwest::RequestBuilder + Send + Sync>;

const DOCS: u64 = 20_000;

/// Requests from `conc` clients for `secs`: requests per second, and the p99 latency (ms).
async fn load(client: &reqwest::Client, base: &str, conc: usize, secs: f64, make: &Make) -> (f64, f64) {
    let until = Instant::now() + Duration::from_secs_f64(secs);
    let mut tasks = Vec::new();
    for c in 0..conc {
        let (client, make, base) = (client.clone(), make.clone(), base.to_string());
        tasks.push(tokio::spawn(async move {
            let mut lat = Vec::new();
            // spread over the documents, differently for each client
            let mut i = (c as u64).wrapping_mul(0x9E37_79B9) % DOCS;
            while Instant::now() < until {
                i = (i * 48_271 + 11) % 2_147_483_647;
                let t = Instant::now();
                let r = make(&client, &base, i).send().await.unwrap();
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
    (lat.len() as f64 / el, lat[lat.len() * 99 / 100])
}

/// A server on a runtime of its own (4 workers), counting or not.
fn serve(counting: bool) -> String {
    let dir = std::env::temp_dir().join(format!("lounge-usagecost-{}-{counting}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let ini = if counting {
        vec![]
    } else {
        vec![("loungedb".into(), "usage_stats".into(), "false".into())]
    };
    let couch = Couch::new(Config {
        data_dir: Some(dir),
        ini,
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
    format!("http://{addr}")
}

async fn setup(client: &reqwest::Client, base: &str) {
    let ok = |r: reqwest::Response| async move {
        let s = r.status();
        assert!(s.is_success(), "{s} {}", r.text().await.unwrap());
    };
    ok(client.put(format!("{base}/db")).send().await.unwrap()).await;
    for chunk in (0..DOCS).collect::<Vec<_>>().chunks(1000) {
        let docs: Vec<Value> = chunk
            .iter()
            .map(|i| json!({"_id": format!("d{i:06}"), "n": i, "name": format!("subject {i}"), "tags": ["a", "b"]}))
            .collect();
        ok(client
            .post(format!("{base}/db/_bulk_docs"))
            .json(&json!({"docs": docs}))
            .send()
            .await
            .unwrap())
        .await;
    }
    // one small attachment on 1000 documents
    for i in 0..1000u64 {
        let id = format!("d{i:06}");
        let rev: Value = client
            .get(format!("{base}/db/{id}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let r = client
            .put(format!("{base}/db/{id}/a.txt?rev={}", rev["_rev"].as_str().unwrap()))
            .header("content-type", "text/plain")
            .body(vec![b'x'; 2048])
            .send()
            .await
            .unwrap();
        ok(r).await;
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 8)]
async fn main() {
    let secs: f64 = std::env::args().nth(1).and_then(|a| a.parse().ok()).unwrap_or(2.0);
    let rounds: usize = std::env::args().nth(2).and_then(|a| a.parse().ok()).unwrap_or(3);
    let only = std::env::args().nth(3).unwrap_or_default();
    let client = reqwest::Client::builder().pool_max_idle_per_host(128).build().unwrap();
    let on = serve(true);
    let off = serve(false);
    tokio::time::sleep(Duration::from_millis(200)).await;
    setup(&client, &on).await;
    setup(&client, &off).await;

    let seq = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let ops: Vec<(&str, Make)> = vec![
        (
            "GET one doc (every client the same)",
            Arc::new(|c: &reqwest::Client, b: &str, _| c.get(format!("{b}/db/d000007"))),
        ),
        (
            "GET doc (20k docs)",
            Arc::new(|c: &reqwest::Client, b: &str, i| c.get(format!("{b}/db/d{:06}", i % DOCS))),
        ),
        (
            "GET attachment 2 KiB (1k docs)",
            Arc::new(|c: &reqwest::Client, b: &str, i| c.get(format!("{b}/db/d{:06}/a.txt", i % 1000))),
        ),
        ("PUT new doc", {
            let seq = seq.clone();
            Arc::new(move |c: &reqwest::Client, b: &str, _| {
                let n = seq.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                c.put(format!("{b}/db/new{n:09}"))
                    .header("content-type", "application/json")
                    .body(r#"{"v":1,"name":"new"}"#)
            })
        }),
        (
            "_all_docs limit=10",
            Arc::new(|c: &reqwest::Client, b: &str, i| {
                c.get(format!("{b}/db/_all_docs?limit=10&startkey=%22d{:06}%22", i % DOCS))
            }),
        ),
    ];
    println!("| request | clients | counting off (req/s) | counting on (req/s) | change | p99 off / on (ms) |");
    println!("|---|---:|---:|---:|---:|---:|");
    for (name, make) in ops.iter().filter(|(n, _)| n.contains(only.as_str())) {
        for conc in [1usize, 16, 64] {
            let (mut best_off, mut best_on) = ((0.0f64, 0.0f64), (0.0f64, 0.0f64));
            for _ in 0..rounds {
                let r = load(&client, &off, conc, secs, make).await;
                if r.0 > best_off.0 {
                    best_off = r;
                }
                let r = load(&client, &on, conc, secs, make).await;
                if r.0 > best_on.0 {
                    best_on = r;
                }
            }
            println!(
                "| {name} | {conc} | {:.0} | {:.0} | {:+.1}% | {:.2} / {:.2} |",
                best_off.0,
                best_on.0,
                (best_on.0 / best_off.0 - 1.0) * 100.0,
                best_off.1,
                best_on.1
            );
        }
    }
    // the counts the counting server kept
    let st: Value = client
        .get(format!("{on}/db/_stats?top=1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    println!("\ncounted: {}", st["totals"]);
}
