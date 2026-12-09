//! Time of map calls alone: cargo run --release -p lounge-js --example jsbench
use std::time::Instant;

fn main() {
    let js = lounge_js::Js::with_defaults().unwrap();
    let a = js
        .compile("function(d){ if (d.age !== undefined) emit(d.age, null); }")
        .unwrap();
    let b = js.compile("function(d){ emit(d.type, 1); }").unwrap();
    let doc = r#"{"_id":"doc00000001","_rev":"1-abcdef0123456789abcdef0123456789","type":"scan","age":7,"name":"name 1","tags":["a","b","c"],"meta":{"site":1,"ok":false,"score":0.5}}"#;
    let n = 22000;
    for fns in [vec![a], vec![a, b]] {
        let t = Instant::now();
        for _ in 0..n {
            js.map(&fns, doc).unwrap();
        }
        let s = t.elapsed().as_secs_f64();
        println!("{} fns: {:.2} us/doc", fns.len(), s * 1e6 / n as f64);
    }
}
