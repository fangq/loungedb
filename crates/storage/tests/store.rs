use std::ops::Bound::{self, Excluded, Included, Unbounded};

use lounge_storage::{Reader, Store, Table};

const T: Table = Table("t");
const U: Table = Table("u");

fn filled() -> Store {
    let s = Store::in_memory().unwrap();
    let mut w = s.write().unwrap();
    for k in ["a", "b", "ba", "c", "d"] {
        w.put(T, k.as_bytes(), format!("v{k}").as_bytes()).unwrap();
    }
    w.commit().unwrap();
    s
}

fn keys(r: &(impl Reader + ?Sized), lo: Bound<&[u8]>, hi: Bound<&[u8]>, rev: bool) -> Vec<String> {
    r.collect(T, lo, hi, rev, usize::MAX)
        .unwrap()
        .into_iter()
        .map(|(k, _)| String::from_utf8(k).unwrap())
        .collect()
}

#[test]
fn get_put_delete() {
    let s = filled();
    let r = s.read().unwrap();
    assert_eq!(r.get(T, b"b").unwrap().as_deref(), Some(&b"vb"[..]));
    assert_eq!(r.get(T, b"x").unwrap(), None);
    assert_eq!(r.len(T).unwrap(), 5);
    drop(r);
    let mut w = s.write().unwrap();
    assert!(w.delete(T, b"b").unwrap());
    assert!(!w.delete(T, b"b").unwrap());
    w.put(T, b"a", b"new").unwrap();
    assert_eq!(
        w.get(T, b"a").unwrap().as_deref(),
        Some(&b"new"[..]),
        "a writer sees its own changes"
    );
    w.commit().unwrap();
    let r = s.read().unwrap();
    assert_eq!(r.get(T, b"b").unwrap(), None);
    assert_eq!(r.get(T, b"a").unwrap().as_deref(), Some(&b"new"[..]));
}

#[test]
fn ranges_forward_and_reverse() {
    let s = filled();
    let r = s.read().unwrap();
    assert_eq!(keys(&r, Unbounded, Unbounded, false), ["a", "b", "ba", "c", "d"]);
    assert_eq!(keys(&r, Unbounded, Unbounded, true), ["d", "c", "ba", "b", "a"]);
    assert_eq!(keys(&r, Included(b"b"), Included(b"c"), false), ["b", "ba", "c"]);
    assert_eq!(keys(&r, Excluded(b"b"), Excluded(b"c"), false), ["ba"]);
    assert_eq!(keys(&r, Included(b"b"), Unbounded, true), ["d", "c", "ba", "b"]);
    assert_eq!(keys(&r, Unbounded, Excluded(b"b"), true), ["a"]);
    // empty and inverted ranges are empty, not errors
    assert!(keys(&r, Included(b"c"), Included(b"b"), false).is_empty());
    assert!(keys(&r, Excluded(b"b"), Excluded(b"b"), false).is_empty());
    assert!(keys(&r, Included(b"b"), Excluded(b"b"), false).is_empty());
    assert_eq!(keys(&r, Included(b"b"), Included(b"b"), false), ["b"]);
    // stopping early
    assert_eq!(r.collect(T, Unbounded, Unbounded, false, 2).unwrap().len(), 2);
    assert_eq!(r.last(T).unwrap().unwrap().0, b"d");
}

#[test]
fn missing_tables_read_as_empty() {
    let s = filled();
    let r = s.read().unwrap();
    assert_eq!(r.get(U, b"a").unwrap(), None);
    assert_eq!(r.len(U).unwrap(), 0);
    assert!(r.is_empty(U).unwrap());
    assert_eq!(r.last(U).unwrap(), None);
}

#[test]
fn readers_keep_their_snapshot() {
    let s = filled();
    let before = s.read().unwrap();
    let mut w = s.write().unwrap();
    w.put(T, b"e", b"ve").unwrap();
    w.delete(T, b"a").unwrap();
    w.commit().unwrap();
    assert_eq!(keys(&before, Unbounded, Unbounded, false), ["a", "b", "ba", "c", "d"]);
    assert_eq!(
        keys(&s.read().unwrap(), Unbounded, Unbounded, false),
        ["b", "ba", "c", "d", "e"]
    );
}

#[test]
fn uncommitted_changes_are_discarded() {
    let s = filled();
    let mut w = s.write().unwrap();
    w.put(T, b"x", b"1").unwrap();
    w.abort().unwrap();
    {
        let mut w = s.write().unwrap();
        w.put(T, b"y", b"1").unwrap();
        w.clear(T).unwrap();
        // dropped without commit
    }
    let r = s.read().unwrap();
    assert_eq!(r.get(T, b"x").unwrap(), None);
    assert_eq!(r.len(T).unwrap(), 5);
}

#[test]
fn files_persist_and_compact() {
    let dir = std::env::temp_dir().join(format!("lounge-storage-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("db.redb");
    {
        let mut s = Store::open(&path).unwrap();
        let mut w = s.write().unwrap();
        let big = vec![7u8; 4096];
        for i in 0u32..2000 {
            w.put(T, &i.to_be_bytes(), &big).unwrap();
        }
        w.commit().unwrap();
        let mut w = s.write().unwrap();
        for i in 0u32..1990 {
            w.delete(T, &i.to_be_bytes()).unwrap();
        }
        w.commit().unwrap();
        let before = std::fs::metadata(&path).unwrap().len();
        while s.compact().unwrap() {}
        let after = std::fs::metadata(&path).unwrap().len();
        assert!(after < before, "compaction shrinks the file: {before} -> {after}");
    }
    let s = Store::open(&path).unwrap();
    assert_eq!(s.read().unwrap().len(T).unwrap(), 10);
    // only one Store may hold a file
    assert!(Store::open(&path).is_err());
    drop(s);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn readers_run_beside_the_writer() {
    let s = std::sync::Arc::new(filled());
    let mut w = s.write().unwrap();
    w.put(T, b"z", b"1").unwrap();
    let s2 = s.clone();
    let seen = std::thread::spawn(move || s2.read().unwrap().get(T, b"z").unwrap())
        .join()
        .unwrap();
    assert_eq!(seen, None, "a reader does not wait for the writer, nor see its changes");
    w.commit().unwrap();
    assert!(s.read().unwrap().get(T, b"z").unwrap().is_some());
}
