//! Where storing one large attachment goes: its digest, then the blob (chunk hashes,
//! compression, writes) and the commit.
//!
//!   cargo run --release -p lounge-db --example atttime -- <dir>

use std::time::Instant;

use md5::{Digest, Md5};

fn volume(n: usize) -> Vec<u8> {
    let mut x = 0x9e3779b97f4a7c15u64;
    let mut out = Vec::with_capacity(n * n * n * 4);
    for i in 0..n {
        for j in 0..n {
            for k in 0..n {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                let base = (i as f32 * 0.1).sin() * (j as f32 * 0.07).cos() * 100.0 + k as f32 * 0.5;
                let v = ((base + (x % 1000) as f32 / 1000.0) * 100.0).round() / 100.0;
                out.extend_from_slice(&v.to_le_bytes());
            }
        }
    }
    out
}

fn main() {
    let dir = std::path::PathBuf::from(std::env::args().nth(1).expect("a directory"));
    let path = dir.join("atttime.redb");
    let _ = std::fs::remove_file(&path);
    let db = lounge_db::Database::open("t", &path).unwrap();
    for round in 0..5 {
        let mut data = volume(128);
        // every chunk new
        for c in data.chunks_mut(lounge_blobstore::CHUNK) {
            c[0] = round as u8;
        }
        let t = Instant::now();
        let _ = Md5::digest(&data);
        let md5 = t.elapsed();
        let t = Instant::now();
        let txn = db.write_txn().unwrap();
        {
            let mut w = txn.writer();
            lounge_blobstore::put(&mut w, &data).unwrap();
        }
        let put = t.elapsed();
        let t = Instant::now();
        txn.commit().unwrap();
        let commit = t.elapsed();
        println!(
            "md5 {:5.1} ms  blob {:5.1} ms  commit {:5.1} ms",
            md5.as_secs_f64() * 1e3,
            put.as_secs_f64() * 1e3,
            commit.as_secs_f64() * 1e3
        );
    }
    drop(db);
    for f in std::fs::read_dir(&dir).unwrap().flatten() {
        if f.file_name().to_string_lossy().starts_with("atttime") {
            let _ = std::fs::remove_file(f.path());
        }
    }
}
