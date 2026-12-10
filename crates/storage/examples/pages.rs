//! How much file a value of a given size takes in redb (after compaction), in a table that
//! does not spill: redb rounds a large value up to a power of two (see the `log` module).
//!
//!   cargo run --release -p lounge-storage --example pages -- <directory>
use lounge_storage::{Reader, Store, Table};
const T: Table = Table::new("t");
fn main() {
    let dir = std::path::PathBuf::from(std::env::args().nth(1).unwrap());
    for size in [
        64 * 1024 - 200,
        64 * 1024 + 1,
        1 << 20,
        (1 << 20) + 1,
        (1 << 20) - 200,
        700_000,
        5_500_000,
    ] {
        let p = dir.join(format!("v{size}.redb"));
        let _ = std::fs::remove_file(&p);
        let mut s = Store::open(&p).unwrap();
        for i in 0..20u32 {
            let mut w = s.write().unwrap();
            w.put(T, &i.to_be_bytes(), &vec![7u8; size]).unwrap();
            w.commit().unwrap();
        }
        while s.compact(&[]).unwrap() {}
        let live = 20 * size;
        let file = std::fs::metadata(&p).unwrap().len() as usize;
        assert_eq!(s.read().unwrap().len(T).unwrap(), 20);
        println!(
            "value {size:>8}: file {:.2} MiB for {:.2} MiB of values ({:.2}x)",
            file as f64 / 1048576.0,
            live as f64 / 1048576.0,
            file as f64 / live as f64
        );
    }
}
