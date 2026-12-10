//! The value log: large values of spilled tables kept outside the B-tree.

use std::ops::Bound;
use std::path::PathBuf;

use lounge_storage::{disk_size, log_files, remove_files, Reader, Store, Table, SPILL_MIN};

const S: Table = Table::spilled("s");
/// The same table, read and written as before the value log: no spilling.
const S_PLAIN: Table = Table::new("s");

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("lounge-log-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn big(n: usize, seed: u8) -> Vec<u8> {
    (0..n).map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed)).collect()
}

fn values(s: &Store) -> Vec<(Vec<u8>, Vec<u8>)> {
    s.read()
        .unwrap()
        .collect(S, Bound::Unbounded, Bound::Unbounded, false, usize::MAX)
        .unwrap()
}

#[test]
fn large_values_go_to_the_log_and_read_back() {
    let d = dir("rt");
    let p = d.join("a.redb");
    let want = vec![
        (b"a".to_vec(), big(10_000, 1)),
        (b"b".to_vec(), b"small".to_vec()),
        // short, but starting with the marker byte: spilled too, so never taken for a marker
        (b"c".to_vec(), vec![0xB1; 21]),
        (b"d".to_vec(), big(SPILL_MIN, 2)),
        (b"e".to_vec(), big(3 << 20, 3)),
    ];
    {
        let s = Store::open(&p).unwrap();
        let mut w = s.write().unwrap();
        for (k, v) in &want {
            w.put(S, k, v).unwrap();
        }
        // a write transaction reads its own spilled values
        assert_eq!(w.get(S, b"a").unwrap().unwrap(), want[0].1);
        w.commit().unwrap();
        assert_eq!(values(&s), want);
        // what the B-tree holds is small: the large values are in the log
        let raw = s
            .read()
            .unwrap()
            .collect(S_PLAIN, Bound::Unbounded, Bound::Unbounded, false, usize::MAX)
            .unwrap();
        assert!(raw.iter().all(|(_, v)| v.len() <= 21 || v == b"small"));
        assert_eq!(log_files(&p).len(), 1);
        // a writer (tables kept open) reads and writes them the same way
        let w = s.write().unwrap();
        {
            let mut wr = w.writer();
            lounge_storage::Write::put(&mut wr, S, b"f", &big(9000, 4)).unwrap();
            assert_eq!(wr.get(S, b"f").unwrap().unwrap(), big(9000, 4));
            assert_eq!(wr.get(S, b"e").unwrap().unwrap(), want[4].1);
        }
        w.commit().unwrap();
    }
    // and after the store is opened again
    let s = Store::open(&p).unwrap();
    let got = values(&s);
    assert_eq!(&got[..5], &want[..]);
    assert_eq!(got[5].1, big(9000, 4));
    assert!(disk_size(&p) > (3 << 20));
    drop(s);
    remove_files(&p).unwrap();
    assert!(!p.exists() && log_files(&p).is_empty());
}

#[test]
fn appends_of_a_transaction_that_did_not_commit_are_cut_off() {
    let d = dir("abort");
    let p = d.join("a.redb");
    {
        let s = Store::open(&p).unwrap();
        let mut w = s.write().unwrap();
        w.put(S, b"kept", &big(5000, 1)).unwrap();
        w.commit().unwrap();
        let mut w = s.write().unwrap();
        w.put(S, b"gone", &big(50_000, 2)).unwrap();
        w.abort().unwrap();
    }
    let (_, log) = log_files(&p).into_iter().next().unwrap();
    assert_eq!(
        std::fs::metadata(&log).unwrap().len(),
        50_000 + 5000,
        "the aborted append is there"
    );
    let s = Store::open(&p).unwrap();
    assert_eq!(std::fs::metadata(&log).unwrap().len(), 5000, "and cut off on open");
    // the space is used again
    let mut w = s.write().unwrap();
    w.put(S, b"next", &big(6000, 3)).unwrap();
    w.commit().unwrap();
    assert_eq!(
        values(&s),
        vec![(b"kept".to_vec(), big(5000, 1)), (b"next".to_vec(), big(6000, 3))]
    );
    assert_eq!(std::fs::metadata(&log).unwrap().len(), 11_000);
}

#[test]
fn compaction_copies_live_values_into_a_new_log() {
    let d = dir("compact");
    let p = d.join("a.redb");
    let mut s = Store::open(&p).unwrap();
    for i in 0..10u8 {
        let mut w = s.write().unwrap();
        w.put(S, &[i], &big(100_000, i)).unwrap();
        w.commit().unwrap();
    }
    // replaced and removed values leave garbage
    let mut w = s.write().unwrap();
    for i in 0..8u8 {
        w.put(S, &[i], &big(5000, i + 100)).unwrap();
    }
    w.delete(S, &[9]).unwrap();
    w.commit().unwrap();
    let (used, free) = s.space().unwrap();
    assert!(free >= 900_000, "the replaced values are free: {free}");
    assert!(used >= 140_000);
    let before = s.read().unwrap();
    let log0 = log_files(&p);
    assert!(s.compact(&[S]).unwrap());
    let log1 = log_files(&p);
    assert_eq!(log1.len(), 1);
    assert_ne!(log0, log1, "a new generation");
    assert_eq!(std::fs::metadata(&log1[0].1).unwrap().len(), 8 * 5000 + 100_000);
    // a snapshot from before reads as before (the old file stays open for it)
    assert_eq!(before.get(S, &[9]).unwrap(), None);
    assert_eq!(before.get(S, &[8]).unwrap().unwrap(), big(100_000, 8));
    assert_eq!(before.get(S, &[3]).unwrap().unwrap(), big(5000, 103));
    drop(before);
    let want: Vec<(Vec<u8>, Vec<u8>)> = (0..9u8)
        .map(|i| (vec![i], if i < 8 { big(5000, i + 100) } else { big(100_000, 8) }))
        .collect();
    assert_eq!(values(&s), want);
    // nothing more to do
    while s.compact(&[S]).unwrap() {}
    drop(s);
    let s = Store::open(&p).unwrap();
    assert_eq!(values(&s), want);
}

#[test]
fn large_values_from_before_the_log_move_to_it_when_compacted() {
    let d = dir("migrate");
    let p = d.join("a.redb");
    {
        let s = Store::open(&p).unwrap();
        let mut w = s.write().unwrap();
        for i in 0..20u8 {
            // a file of the earlier layout: large values in the B-tree, and no record of the
            // value log
            w.put(S_PLAIN, &[i], &big((1 << 20) + 1, i)).unwrap();
        }
        w.put(S_PLAIN, b"small", b"x").unwrap();
        w.clear(Table::new("lounge_log")).unwrap();
        w.commit().unwrap();
    }
    let mut s = Store::open(&p).unwrap();
    assert!(s.needs_upgrade());
    s.shrink().unwrap();
    let redb_before = std::fs::metadata(&p).unwrap().len();
    assert!(log_files(&p).is_empty());
    // read as a spilled table, the old values read as they are
    assert_eq!(s.read().unwrap().get(S, &[3]).unwrap().unwrap(), big((1 << 20) + 1, 3));
    while s.compact(&[S]).unwrap() {}
    assert!(!s.needs_upgrade());
    let redb_after = std::fs::metadata(&p).unwrap().len();
    let log = std::fs::metadata(&log_files(&p)[0].1).unwrap().len();
    assert_eq!(log, 20 * ((1 << 20) + 1));
    assert!(redb_before > 40 << 20, "power-of-two pages: {redb_before}");
    assert!(redb_after < 1 << 20, "{redb_after}");
    for i in 0..20u8 {
        assert_eq!(s.read().unwrap().get(S, &[i]).unwrap().unwrap(), big((1 << 20) + 1, i));
    }
    assert_eq!(s.read().unwrap().get(S, b"small").unwrap().unwrap(), b"x");
}

#[test]
fn a_store_in_memory_spills_too() {
    let mut s = Store::in_memory().unwrap();
    let mut w = s.write().unwrap();
    w.put(S, b"a", &big(70_000, 1)).unwrap();
    w.put(S, b"b", &big(70_000, 2)).unwrap();
    w.commit().unwrap();
    let mut w = s.write().unwrap();
    w.delete(S, b"a").unwrap();
    w.commit().unwrap();
    assert!(s.compact(&[S]).unwrap());
    assert_eq!(values(&s), vec![(b"b".to_vec(), big(70_000, 2))]);
}

#[test]
fn a_damaged_log_is_an_error_not_wrong_data() {
    let d = dir("crc");
    let p = d.join("a.redb");
    {
        let s = Store::open(&p).unwrap();
        let mut w = s.write().unwrap();
        w.put(S, b"a", &big(8000, 1)).unwrap();
        w.commit().unwrap();
    }
    let (_, log) = log_files(&p).into_iter().next().unwrap();
    let mut bytes = std::fs::read(&log).unwrap();
    bytes[100] ^= 1;
    std::fs::write(&log, &bytes).unwrap();
    let s = Store::open(&p).unwrap();
    assert!(s.read().unwrap().get(S, b"a").is_err());
    drop(s);
    // and a log shorter than committed is refused when opened
    std::fs::write(&log, &bytes[..10]).unwrap();
    assert!(Store::open(&p).is_err());
}

#[test]
fn compaction_runs_while_writers_change_entries() {
    let d = dir("online");
    let p = d.join("a.redb");
    let key = |i: u32| i.to_be_bytes().to_vec();
    let mut want: std::collections::BTreeMap<Vec<u8>, Vec<u8>> = Default::default();
    let s = Store::open(&p).unwrap();
    // 3000 entries (three runs of copies), half of them replaced: half the log is garbage
    let mut w = s.write().unwrap();
    for i in 0..3000u32 {
        w.put(S, &key(i), &big(5000, i as u8)).unwrap();
        want.insert(key(i), big(5000, i as u8));
    }
    w.commit().unwrap();
    let mut w = s.write().unwrap();
    for i in (0..3000u32).step_by(2) {
        w.put(S, &key(i), &big(5001, 7)).unwrap();
        want.insert(key(i), big(5001, 7));
    }
    w.commit().unwrap();
    // between runs of copies: entries replaced (some already copied, some not yet), removed,
    // added, and made small
    let mut calls = 0;
    let mut changes: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::new();
    let moved = s
        .compact_log(&[S], &mut |_, _| {
            calls += 1;
            let mut w = s.write().unwrap();
            for j in 0..20u32 {
                let i = (calls * 997 + j * 131) % 3000;
                let (k, v) = match j % 4 {
                    0 => (key(i), Some(big(6000, calls as u8))),
                    1 => (key(i), None),
                    2 => (key(10_000 + calls * 100 + j), Some(big(4500, j as u8))),
                    _ => (key(i), Some(b"tiny".to_vec())),
                };
                match &v {
                    Some(v) => w.put(S, &k, v).unwrap(),
                    None => {
                        w.delete(S, &k).unwrap();
                    }
                }
                changes.push((k, v));
            }
            w.commit().unwrap();
        })
        .unwrap();
    assert!(moved);
    assert!(calls >= 4, "progress between runs: {calls}");
    for (k, v) in changes {
        match v {
            Some(v) => want.insert(k, v),
            None => want.remove(&k),
        };
    }
    let got: std::collections::BTreeMap<Vec<u8>, Vec<u8>> = values(&s).into_iter().collect();
    assert_eq!(got.len(), want.len());
    assert!(got == want, "every entry holds its last value");
    // two generations remain (the writers' and the copies'), and the space is given back
    let (used, free) = s.space().unwrap();
    assert!(free * 4 < used, "{used} in use, {free} free");
    assert!(log_files(&p).len() <= 2);
    drop(s);
    let s = Store::open(&p).unwrap();
    let got: std::collections::BTreeMap<Vec<u8>, Vec<u8>> = values(&s).into_iter().collect();
    assert!(got == want, "and after opening again");
}

#[test]
fn back_to_back_commits_from_many_threads_keep_every_value() {
    // a transaction that begins as the one before commits starts from the log's end that
    // commit left, not the one before it (which would write over its values)
    let d = dir("race");
    let p = d.join("a.redb");
    let s = Store::open(&p).unwrap();
    const THREADS: usize = 8;
    const EACH: usize = 150;
    std::thread::scope(|sc| {
        for t in 0..THREADS {
            let s = &s;
            sc.spawn(move || {
                for i in 0..EACH {
                    let mut w = s.write().unwrap();
                    w.set_durable(false).unwrap();
                    w.put(S, format!("{t:02}-{i:04}").as_bytes(), &big(SPILL_MIN + i, t as u8))
                        .unwrap();
                    w.commit().unwrap();
                }
            });
        }
    });
    let got = values(&s);
    assert_eq!(got.len(), THREADS * EACH);
    for (k, v) in got {
        let k = String::from_utf8(k).unwrap();
        let (t, i) = k.split_once('-').unwrap();
        assert_eq!(
            v,
            big(SPILL_MIN + i.parse::<usize>().unwrap(), t.parse().unwrap()),
            "{k}"
        );
    }
    drop(s);
    let _ = remove_files(&p);
    let _ = std::fs::remove_dir_all(&d);
}
