//! A map function over a folder of JSON documents, QuickJS alone (parse + map + emit):
//!   cargo run --release -p lounge-js --example digestmap -- <dir>
use std::time::Instant;

fn main() {
    let dir = std::env::args().nth(1).expect("a folder of .json files");
    let js = lounge_js::Js::with_defaults().unwrap();
    let f = js
        .compile("function(doc){ var d = doc['dataset_description.json']; if (d && d.Name) emit(d.Name, null); }")
        .unwrap();
    let (mut secs, mut n, mut bytes, mut rows) = (0.0, 0, 0usize, 0);
    for e in std::fs::read_dir(&dir).unwrap().flatten() {
        let p = e.path();
        if p.extension().and_then(|x| x.to_str()) != Some("json") {
            continue;
        }
        let text = std::fs::read_to_string(&p).unwrap();
        js.ensure_memory(text.len() * 24);
        let t = Instant::now();
        if let Ok(r) = js.map(&[f], &text) {
            n += 1;
            rows += r[0].as_ref().map_or(0, |v| v.len());
        }
        secs += t.elapsed().as_secs_f64();
        bytes += text.len();
    }
    println!(
        "quickjs: {n} docs, {:.2} GB, parse+map {secs:.1}s, {rows} rows",
        bytes as f64 / 1e9
    );
}
