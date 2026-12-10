use std::ops::Bound::{self, Excluded, Included, Unbounded};

use lounge_storage::{Reader, Store, Table};

const T: Table = Table::new("t");
const U: Table = Table::new("u");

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
        while s.compact(&[]).unwrap() {}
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

#[test]
fn readers_reused_see_every_commit() {
    let dir = std::env::temp_dir().join(format!("lounge-idle-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut s = Store::open(dir.join("s.redb")).unwrap();
    let put = |s: &Store, v: &str| {
        let mut w = s.write().unwrap();
        w.put(T, b"k", v.as_bytes()).unwrap();
        w.commit().unwrap();
    };
    let get = |s: &Store| String::from_utf8(s.read().unwrap().get(T, b"k").unwrap().unwrap()).unwrap();
    put(&s, "1");
    // readers come and go (and are kept idle between commits)
    for _ in 0..3 {
        assert_eq!(get(&s), "1");
    }
    let (r1, r2) = (s.read().unwrap(), s.read().unwrap());
    assert_eq!(r1.get(T, b"k").unwrap().as_deref(), Some(&b"1"[..]));
    put(&s, "2");
    // a reader from before the commit still sees its snapshot...
    assert_eq!(r2.get(T, b"k").unwrap().as_deref(), Some(&b"1"[..]));
    drop((r1, r2));
    // ...but is not handed to a later reader
    for _ in 0..3 {
        assert_eq!(get(&s), "2");
    }
    // an aborted write leaves the idle readers as they are
    let mut w = s.write().unwrap();
    w.put(T, b"k", b"3").unwrap();
    w.abort().unwrap();
    assert_eq!(get(&s), "2");
    // compaction needs no reader open: the idle ones go
    s.compact(&[]).unwrap();
    assert_eq!(get(&s), "2");
    put(&s, "4");
    assert_eq!(get(&s), "4");
    drop(s);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn group_commits_from_many_writers_are_all_kept() {
    // writers committing at once share disk syncs (see `Group`): every commit must be there
    // after the file is closed and opened again, and a compaction still runs afterwards
    let dir = std::env::temp_dir().join(format!("lounge-group-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("g.redb");
    {
        let s = std::sync::Arc::new(Store::open(&path).unwrap());
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let s = s.clone();
                std::thread::spawn(move || {
                    for i in 0..50 {
                        let mut w = s.write().unwrap();
                        w.put(T, format!("{t}-{i:03}").as_bytes(), b"x").unwrap();
                        w.commit().unwrap();
                        // a writer sees its own commit as soon as commit returns
                        let r = s.read().unwrap();
                        assert!(r.get(T, format!("{t}-{i:03}").as_bytes()).unwrap().is_some());
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        let mut s = std::sync::Arc::into_inner(s).unwrap();
        s.compact(&[]).unwrap();
    }
    let s = Store::open(&path).unwrap();
    assert_eq!(s.read().unwrap().len(T).unwrap(), 400);
    drop(s);
    std::fs::remove_dir_all(&dir).unwrap();
}
