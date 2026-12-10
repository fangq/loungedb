//! Single-document updates from several threads at once, on a database file:
//!
//!   cargo run --release -p lounge-db --example putconc -- <dir> [threads] [per-thread]

use std::time::Instant;

use lounge_db::{Database, Doc, UpdateOptions};

fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let dir = std::path::PathBuf::from(&a[0]);
    let threads: usize = a.get(1).map_or(16, |s| s.parse().unwrap());
    let per: usize = a.get(2).map_or(2000, |s| s.parse().unwrap());
    let path = dir.join(format!("putconc-{threads}.redb"));
    let _ = std::fs::remove_file(&path);
    let db = Database::open("putconc", &path).unwrap();
    let t = Instant::now();
    std::thread::scope(|s| {
        for k in 0..threads {
            let db = &db;
            s.spawn(move || {
                for i in 0..per {
                    let d = serde_json::json!({"_id": format!("t{k:02}-{i:08}"), "type": "scan", "age": i % 90,
                        "name": format!("name {i}"), "tags": ["a", "b"]});
                    let r = db
                        .update_docs(vec![Doc::from_json(d.into()).unwrap()], UpdateOptions::default())
                        .unwrap();
                    r[0].as_ref().unwrap();
                }
            });
        }
    });
    let s = t.elapsed().as_secs_f64();
    println!("threads {threads:3}: {:9.0} docs/s", (threads * per) as f64 / s);
    drop(db);
    for f in std::fs::read_dir(&dir).unwrap().flatten() {
        if f.file_name().to_string_lossy().starts_with("putconc-") {
            let _ = std::fs::remove_file(f.path());
        }
    }
}
