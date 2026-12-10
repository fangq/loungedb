//! The same operations on a database of one shard and on databases of several give the same
//! answers: documents, `_all_docs` (ranges, skip, limit, descending, keys), counts, `_local`
//! documents, purges; and `_changes` read in pages, resuming from each answer's sequence,
//! lists every document once, at its last revision.

use std::collections::BTreeMap;

use lounge_changes::SeqVec;
use lounge_db::{AllDocsQuery, ChangesStyle, Doc, OpenOptions, UpdateOptions};
use lounge_fabric::{Db, Loopback, Remote, Shard};
use lounge_jvalue::JValue;
use proptest::prelude::*;
use std::sync::Arc;

#[derive(Clone, Debug)]
enum Op {
    Put(u8, i64),
    Delete(u8),
    Local(u8, i64),
    Purge(u8),
    /// Several at once, in one batch.
    Batch(Vec<(u8, i64)>),
}

fn id(n: u8) -> String {
    // ids that spread over the shards, some sharing prefixes
    format!(
        "{}{}",
        ["a", "b", "ab", "doc", "z", "_design/d"][(n % 6) as usize],
        n / 6
    )
}

fn doc(db: &Db, id: &str, v: i64) -> Doc {
    let mut body = lounge_jvalue::Object::new();
    body.insert("v".into(), JValue::Int(v));
    let mut d = Doc {
        id: id.into(),
        body,
        ..Default::default()
    };
    if let Ok(cur) = db.get_doc(id, None) {
        d.revs = cur.revs;
        d.revs.ids.truncate(1);
    }
    d
}

fn apply(db: &Db, op: &Op) {
    match op {
        Op::Put(n, v) => {
            let _ = db.update_docs(vec![doc(db, &id(*n), *v)], UpdateOptions::default());
        }
        Op::Delete(n) => {
            if let Ok(cur) = db.get_doc(&id(*n), None) {
                let mut d = doc(db, &id(*n), 0);
                d.revs = cur.revs;
                d.revs.ids.truncate(1);
                d.deleted = true;
                let _ = db.update_docs(vec![d], UpdateOptions::default());
            }
        }
        Op::Local(n, v) => {
            let mut d = doc(db, &format!("_local/{}", id(*n)), *v);
            d.revs = Default::default();
            db.put_local(&d).unwrap();
        }
        Op::Purge(n) => {
            if let Ok(Some(info)) = db.doc_info(&id(*n)) {
                let revs: Vec<_> = info.leaves().into_iter().map(|l| l.rev).collect();
                db.purge(&[(id(*n), revs)]).unwrap();
            }
        }
        Op::Batch(items) => {
            // one document once per batch
            let mut seen = std::collections::HashSet::new();
            let docs: Vec<Doc> = items
                .iter()
                .filter(|(n, _)| seen.insert(id(*n)))
                .map(|(n, v)| doc(db, &id(*n), *v))
                .collect();
            let _ = db.update_docs(docs, UpdateOptions::default());
        }
    }
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (0u8..30, -5i64..5).prop_map(|(n, v)| Op::Put(n, v)),
        1 => (0u8..30).prop_map(Op::Delete),
        1 => (0u8..10, 0i64..5).prop_map(|(n, v)| Op::Local(n, v)),
        1 => (0u8..30).prop_map(Op::Purge),
        2 => proptest::collection::vec((0u8..30, -5i64..5), 1..8).prop_map(Op::Batch),
    ]
}

/// `q` shards, every other one "remote": called through a loopback that sends each call and
/// answer through bytes.
fn mixed(q: usize) -> Db {
    let rpc = Arc::new(Loopback::default());
    let shards = lounge_fabric::ranges(q)
        .into_iter()
        .enumerate()
        .map(|(i, r)| {
            let d = lounge_db::Database::in_memory("d").unwrap();
            if i % 2 == 1 {
                let range = lounge_fabric::range_name(r);
                rpc.hold("d", &range, Arc::new(d));
                Shard::Remote(Remote {
                    db: "d".into(),
                    range,
                    node: "other".into(),
                    rpc: rpc.clone(),
                })
            } else {
                Shard::Local(d)
            }
        })
        .collect();
    Db::with_shards("d", shards).unwrap()
}

/// `q` ranges of `n` copies each; with `down`, one copy of every range is on a node that
/// never answers (the first copy of odd ranges, the last of even ones).
fn copied(q: usize, n: usize, down: bool) -> Db {
    let nobody = Arc::new(Loopback::default());
    let copies = lounge_fabric::ranges(q)
        .into_iter()
        .enumerate()
        .map(|(i, r)| {
            (0..n)
                .map(|c| {
                    let gone = down && c == if i % 2 == 1 { 0 } else { n - 1 };
                    if gone {
                        Shard::Remote(Remote {
                            db: "d".into(),
                            range: lounge_fabric::range_name(r),
                            node: "down".into(),
                            rpc: nobody.clone(),
                        })
                    } else {
                        Shard::Local(lounge_db::Database::in_memory("d").unwrap())
                    }
                })
                .collect()
        })
        .collect();
    Db::with_copies("d", copies).unwrap()
}

fn rows(db: &Db, q: &AllDocsQuery) -> serde_json::Value {
    let r = db.all_docs(q).unwrap();
    serde_json::json!({
        "total_rows": r.total_rows,
        "offset": r.offset,
        "rows": r.rows.iter().map(|r| serde_json::json!([
            r.id,
            r.rev.as_ref().map(|x| x.to_string()),
            r.doc.as_ref().map(|d| serde_json::Value::from(&JValue::Object(d.clone()))),
        ])).collect::<Vec<_>>(),
    })
}

/// Every document's last revision, by reading the feed in pages of `page`.
fn feed(db: &Db, page: usize) -> BTreeMap<String, String> {
    let mut since = SeqVec::zero(db.q());
    let mut out = BTreeMap::new();
    for _ in 0..10_000 {
        let mut n = 0;
        let mut got = Vec::new();
        since = db
            .changes(&since, false, ChangesStyle::MainOnly, &mut |_, c| {
                if n == page {
                    return false;
                }
                n += 1;
                got.push((c.id, c.revs[0].to_string()));
                true
            })
            .unwrap();
        if got.is_empty() {
            return out;
        }
        for (id, rev) in got {
            out.insert(id, rev);
        }
    }
    panic!("the feed does not end");
}

fn compare(a: &Db, b: &Db) {
    let ia = a.info().unwrap();
    let ib = b.info().unwrap();
    assert_eq!((ia.doc_count, ia.doc_del_count), (ib.doc_count, ib.doc_del_count));
    let queries = [
        AllDocsQuery::default(),
        AllDocsQuery {
            include_docs: true,
            ..Default::default()
        },
        AllDocsQuery {
            descending: true,
            skip: 3,
            limit: Some(5),
            ..Default::default()
        },
        AllDocsQuery {
            start: Some("ab".into()),
            end: Some("doc".into()),
            inclusive_end: false,
            skip: 1,
            limit: Some(4),
            ..Default::default()
        },
        AllDocsQuery {
            start: Some("z".into()),
            end: Some("b".into()),
            descending: true,
            limit: Some(0),
            ..Default::default()
        },
    ];
    for q in &queries {
        assert_eq!(rows(a, q), rows(b, q), "{q:?}");
    }
    let keys: Vec<String> = (0..12).map(id).chain(["nope".to_string()]).collect();
    let k = |db: &Db| {
        let r = db.all_docs_keys_with(&keys, true, &OpenOptions::default()).unwrap();
        r.rows
            .iter()
            .map(|r| (r.id.clone(), r.rev.as_ref().map(|x| x.to_string()), r.deleted))
            .collect::<Vec<_>>()
    };
    assert_eq!(k(a), k(b));
    let la = a.local_docs(&AllDocsQuery::default()).unwrap();
    let lb = b.local_docs(&AllDocsQuery::default()).unwrap();
    let ids = |r: &lounge_db::AllDocs| r.rows.iter().map(|r| r.id.clone()).collect::<Vec<_>>();
    assert_eq!(ids(&la), ids(&lb));
    for n in 0..30 {
        let o = OpenOptions {
            revs: true,
            conflicts: true,
            ..Default::default()
        };
        let da = a
            .open_doc(&id(n), &o)
            .map(|d| serde_json::Value::from(&JValue::Object(d)));
        let db = b
            .open_doc(&id(n), &o)
            .map(|d| serde_json::Value::from(&JValue::Object(d)));
        assert_eq!(da.ok(), db.ok(), "{}", id(n));
    }
    // the feed: the same documents at the same revisions, however it is paged
    let full = feed(a, usize::MAX);
    for page in [1, 3, 1000] {
        assert_eq!(feed(b, page), full, "page {page}");
    }
    let mut raw_a = Vec::new();
    a.scan_docs_raw(None, None, true, &mut |id, rev, _| {
        raw_a.push((id, rev.to_string()));
        true
    })
    .unwrap();
    let mut raw_b = Vec::new();
    b.scan_docs_raw(None, None, true, &mut |id, rev, _| {
        raw_b.push((id, rev.to_string()));
        true
    })
    .unwrap();
    assert_eq!(raw_a, raw_b);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn shards_answer_as_one(ops in proptest::collection::vec(op(), 1..60)) {
        let one = Db::in_memory("d", 1).unwrap();
        let four = Db::in_memory("d", 4).unwrap();
        let three = Db::in_memory("d", 3).unwrap();
        let remote = mixed(4);
        let copies = copied(4, 3, false);
        let degraded = copied(4, 3, true);
        for o in &ops {
            apply(&one, o);
            apply(&four, o);
            apply(&three, o);
            apply(&remote, o);
            apply(&copies, o);
            apply(&degraded, o);
        }
        compare(&one, &four);
        compare(&one, &three);
        compare(&one, &remote);
        compare(&one, &copies);
        compare(&one, &degraded);
    }
}

#[test]
fn ranges_cover_the_hash_space() {
    for q in [1, 2, 3, 4, 8, 16, 24] {
        let r = lounge_fabric::ranges(q);
        assert_eq!(r.len(), q);
        assert_eq!(r[0].0, 0);
        assert_eq!(r[q - 1].1, u32::MAX);
        for w in r.windows(2) {
            assert_eq!(w[0].1 as u64 + 1, w[1].0 as u64);
        }
    }
    // as CouchDB names them
    assert_eq!(
        lounge_fabric::ranges(2)
            .into_iter()
            .map(lounge_fabric::range_name)
            .collect::<Vec<_>>(),
        ["00000000-7fffffff", "80000000-ffffffff"]
    );
    // documents spread over the shards, and always to the same one
    let db = Db::in_memory("d", 4).unwrap();
    let mut seen = [0; 4];
    for i in 0..400 {
        seen[db.shard_index(&format!("doc{i}"))] += 1;
    }
    assert!(seen.iter().all(|n| *n > 50), "{seen:?}");
    // erlang:crc32(<<"foo">>), as mem3 hashes ids
    assert_eq!(crc32fast::hash(b"foo"), 2356372769);
}

#[test]
fn feeds_resume_with_writes_between_pages() {
    let db = Db::in_memory("d", 4).unwrap();
    let put = |id: &str| {
        db.update_docs(vec![doc(&db, id, 1)], UpdateOptions::default()).unwrap();
    };
    for i in 0..20 {
        put(&format!("x{i}"));
    }
    let mut since = SeqVec::zero(4);
    let mut seen = Vec::new();
    for round in 0..40 {
        let mut n = 0;
        since = db
            .changes(&since, false, ChangesStyle::MainOnly, &mut |_, c| {
                if n == 2 {
                    return false;
                }
                n += 1;
                seen.push(c.id);
                true
            })
            .unwrap();
        // writes land between the pages, on every shard
        if round < 10 {
            put(&format!("y{round}"));
        }
    }
    seen.sort();
    let mut want: Vec<String> = (0..20)
        .map(|i| format!("x{i}"))
        .chain((0..10).map(|i| format!("y{i}")))
        .collect();
    want.sort();
    assert_eq!(seen, want);
    assert_eq!(db.pending_changes(&since).unwrap(), 0);
    assert_eq!(since.sum(), db.info().unwrap().update_seq);
}
