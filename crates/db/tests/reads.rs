//! _all_docs, changes, open_revs and revs_diff (after CouchDB's all_docs_test.exs,
//! changes_test.exs and the replicator's use of _revs_diff and open_revs).

use lounge_db::{AllDocsQuery, ChangesStyle, Database, Doc, OpenOptions, OpenRevs, UpdateOptions};
use lounge_jvalue::JValue;
use lounge_revtree::Rev;

fn doc(t: &str) -> Doc {
    Doc::from_json(serde_json::from_str::<serde_json::Value>(t).unwrap().into()).unwrap()
}

fn put(db: &Database, t: &str) -> Rev {
    db.update_docs(vec![doc(t)], UpdateOptions::default())
        .unwrap()
        .remove(0)
        .unwrap()
}

fn replicate(db: &Database, t: &str) {
    db.update_docs(
        vec![doc(t)],
        UpdateOptions {
            new_edits: false,
            all_or_nothing: false,
        },
    )
    .unwrap()
    .remove(0)
    .unwrap();
}

fn rev(s: &str) -> Rev {
    Rev::parse(s).unwrap()
}

/// Docs "0".."4", then "1" deleted.
fn five() -> (Database, Vec<Rev>) {
    let db = Database::in_memory("t").unwrap();
    let revs: Vec<Rev> = (0..5)
        .map(|i| put(&db, &format!(r#"{{"_id":"{i}","n":{i}}}"#)))
        .collect();
    put(&db, &format!(r#"{{"_id":"1","_rev":"{}","_deleted":true}}"#, revs[1]));
    (db, revs)
}

fn ids(db: &Database, q: &AllDocsQuery) -> Vec<String> {
    db.all_docs(q).unwrap().rows.into_iter().map(|r| r.id).collect()
}

#[test]
fn all_docs_ranges() {
    let (db, revs) = five();
    let all = db.all_docs(&AllDocsQuery::default()).unwrap();
    assert_eq!(all.total_rows, 4);
    assert_eq!(all.offset, 0);
    assert_eq!(
        all.rows.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
        ["0", "2", "3", "4"]
    );
    assert_eq!(all.rows[0].rev.as_ref(), Some(&revs[0]));
    let q = |f: &dyn Fn(&mut AllDocsQuery)| {
        let mut q = AllDocsQuery::default();
        f(&mut q);
        q
    };
    assert_eq!(ids(&db, &q(&|q| q.descending = true)), ["4", "3", "2", "0"]);
    // offset counts the live rows before the range: "0" (the deleted "1" does not count)
    let r = db.all_docs(&q(&|q| q.start = Some("2".into()))).unwrap();
    assert_eq!(r.offset, 1);
    assert_eq!(r.rows.len(), 3);
    assert_eq!(ids(&db, &q(&|q| q.end = Some("3".into()))), ["0", "2", "3"]);
    assert_eq!(
        ids(
            &db,
            &q(&|q| {
                q.end = Some("3".into());
                q.inclusive_end = false
            })
        ),
        ["0", "2"]
    );
    assert_eq!(
        ids(
            &db,
            &q(&|q| {
                q.descending = true;
                q.start = Some("3".into());
                q.end = Some("0".into())
            })
        ),
        ["3", "2", "0"]
    );
    assert_eq!(
        ids(
            &db,
            &q(&|q| {
                q.descending = true;
                q.start = Some("3".into());
                q.end = Some("0".into());
                q.inclusive_end = false
            })
        ),
        ["3", "2"]
    );
    let r = db
        .all_docs(&q(&|q| {
            q.skip = 1;
            q.limit = Some(2)
        }))
        .unwrap();
    assert_eq!(r.rows.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(), ["2", "3"]);
    assert_eq!(r.offset, 1);
    assert_eq!(
        db.all_docs(&q(&|q| q.skip = 10)).unwrap().offset,
        4,
        "offset is capped at total_rows"
    );
    assert!(ids(
        &db,
        &q(&|q| {
            q.start = Some("3".into());
            q.end = Some("2".into())
        })
    )
    .is_empty());
    let r = db
        .all_docs(&q(&|q| {
            q.include_docs = true;
            q.limit = Some(1)
        }))
        .unwrap();
    assert_eq!(r.rows[0].doc.as_ref().unwrap().get("n"), Some(&JValue::Int(0)));
}

#[test]
fn all_docs_offset_like_couchdb() {
    // all_docs_test.exs: docs 0..4, startkey "2" -> offset 2
    let db = Database::in_memory("t").unwrap();
    for i in 0..5 {
        put(&db, &format!(r#"{{"_id":"{i}"}}"#));
    }
    assert_eq!(
        db.all_docs(&AllDocsQuery {
            start: Some("2".into()),
            ..Default::default()
        })
        .unwrap()
        .offset,
        2
    );
    let r = db
        .all_docs(&AllDocsQuery {
            start: Some("2".into()),
            descending: true,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(r.offset, 2, "descending from 2: 3 and 4 come before");
}

#[test]
fn all_docs_keys() {
    let (db, revs) = five();
    let r = db
        .all_docs_keys(&["3".into(), "1".into(), "nope".into(), "3".into()], true, false, false)
        .unwrap();
    assert_eq!(r.rows.len(), 4);
    assert_eq!((r.rows[0].id.as_str(), r.rows[0].deleted), ("3", false));
    assert!(r.rows[0].doc.is_some());
    assert!(r.rows[1].deleted, "deleted docs are listed for keys");
    assert_eq!(r.rows[1].rev.as_ref().unwrap().pos, 2);
    assert!(r.rows[1].doc.is_none());
    assert!(r.rows[2].rev.is_none(), "unknown ids have no revision");
    assert_eq!(r.rows[3].rev.as_ref(), Some(&revs[3]));
}

#[test]
fn changes_list_each_doc_once() {
    let (db, _) = five();
    let mut rows = Vec::new();
    let last = db
        .changes(0, false, ChangesStyle::MainOnly, &mut |c| {
            rows.push((c.seq, c.id, c.deleted, c.revs.len()));
            true
        })
        .unwrap();
    assert_eq!(last, 6);
    // "1" moved to its last change, seq 6
    assert_eq!(
        rows,
        [
            (1, "0".into(), false, 1),
            (3, "2".into(), false, 1),
            (4, "3".into(), false, 1),
            (5, "4".into(), false, 1),
            (6, "1".into(), true, 1)
        ]
    );
    let mut since4 = Vec::new();
    db.changes(4, false, ChangesStyle::MainOnly, &mut |c| {
        since4.push(c.seq);
        true
    })
    .unwrap();
    assert_eq!(since4, [5, 6]);
    let mut desc = Vec::new();
    db.changes(0, true, ChangesStyle::MainOnly, &mut |c| {
        desc.push(c.seq);
        desc.len() < 2
    })
    .unwrap();
    assert_eq!(desc, [6, 5]);
}

#[test]
fn changes_all_docs_style_lists_leaves() {
    let db = Database::in_memory("t").unwrap();
    replicate(&db, r#"{"_id":"d","_revisions":{"start":2,"ids":["b","a"]}}"#);
    replicate(&db, r#"{"_id":"d","_revisions":{"start":2,"ids":["c","a"]}}"#);
    let mut revs = Vec::new();
    db.changes(0, false, ChangesStyle::AllDocs, &mut |c| {
        revs = c.revs.iter().map(|r| r.to_string()).collect();
        true
    })
    .unwrap();
    assert_eq!(revs, ["2-c", "2-b"], "winner first");
}

#[test]
fn open_revs_found_missing_latest() {
    let db = Database::in_memory("t").unwrap();
    replicate(&db, r#"{"_id":"d","_revisions":{"start":2,"ids":["b","a"]},"v":"b"}"#);
    replicate(
        &db,
        r#"{"_id":"d","_revisions":{"start":3,"ids":["c","x","a"]},"v":"c","_deleted":true}"#,
    );
    let o = OpenOptions {
        revs: true,
        ..Default::default()
    };
    let all = db.open_revs("d", &OpenRevs::All, false, &o).unwrap();
    assert_eq!(all.len(), 2, "every leaf, deleted or not");
    assert!(all.iter().all(|r| r.is_ok()));
    let deleted = all.iter().flatten().find(|d| d.get("_deleted").is_some()).unwrap();
    assert_eq!(
        serde_json::Value::from(&JValue::Object(deleted.clone()))["_revisions"]["ids"],
        serde_json::json!(["c", "x", "a"])
    );

    let asked = OpenRevs::Revs(vec![rev("2-b"), rev("1-a"), rev("9-zz")]);
    let r = db.open_revs("d", &asked, false, &o).unwrap();
    // found revisions in tree order (as couch_key_tree:get gives them), then the unknown ones
    assert_eq!(r.len(), 3);
    assert_eq!(
        r[0].as_ref().unwrap_err(),
        &rev("1-a"),
        "an ancestor without a body is missing"
    );
    assert_eq!(r[1].as_ref().unwrap().get("_rev"), Some(&JValue::Str("2-b".into())));
    assert_eq!(r[2].as_ref().unwrap_err(), &rev("9-zz"));
    // latest: the leaves under 1-a
    let r = db.open_revs("d", &OpenRevs::Revs(vec![rev("1-a")]), true, &o).unwrap();
    assert_eq!(r.iter().filter(|x| x.is_ok()).count(), 2);
    // an unknown document
    assert!(db.open_revs("nope", &OpenRevs::All, false, &o).unwrap().is_empty());
    assert_eq!(db.open_revs("nope", &asked, false, &o).unwrap().len(), 3);
}

#[test]
fn revs_diff_and_possible_ancestors() {
    let db = Database::in_memory("t").unwrap();
    replicate(&db, r#"{"_id":"d","_revisions":{"start":2,"ids":["b","a"]}}"#);
    let d = db
        .revs_diff("d", &[rev("2-b"), rev("3-c"), rev("1-a"), rev("2-z")])
        .unwrap();
    assert_eq!(d.missing, [rev("2-z"), rev("3-c")]);
    assert_eq!(d.possible_ancestors, [rev("2-b")]);
    let d = db.revs_diff("d", &[rev("2-b")]).unwrap();
    assert!(d.missing.is_empty() && d.possible_ancestors.is_empty());
    let d = db.revs_diff("new", &[rev("1-a")]).unwrap();
    assert_eq!(d.missing, [rev("1-a")]);
    assert!(d.possible_ancestors.is_empty());
    // a leaf at the same depth is no ancestor
    let d = db.revs_diff("d", &[rev("2-y")]).unwrap();
    assert!(d.possible_ancestors.is_empty());
}

mod pending {
    use lounge_db::{ChangesStyle, Database, Doc, UpdateOptions};
    use lounge_jvalue::JValue;
    use proptest::prelude::*;

    fn put(db: &Database, id: &str, delete: bool) {
        let mut d = Doc::from_json(serde_json::json!({"_id": id}).into()).unwrap();
        if let Ok(cur) = db.get_doc(id, None) {
            d.revs = cur.revs;
            d.revs.ids.truncate(1);
        }
        d.deleted = delete;
        let _ = db.update_docs(vec![d], UpdateOptions::default());
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]
        /// The changes after any sequence, as the count blocks give them, are those a scan
        /// of the feed finds (after writes, deletions and purges, past block splits).
        #[test]
        fn pending_counts_the_changes_after(ops in proptest::collection::vec((0u16..700, 0u8..10), 1..1500)) {
            let db = Database::in_memory("p").unwrap();
            for (n, kind) in ops {
                let id = format!("d{n}");
                match kind {
                    0 => put(&db, &id, true),
                    1 => {
                        if let Ok(Some(info)) = db.doc_info(&id) {
                            let revs = info.leaves().into_iter().map(|l| l.rev).collect();
                            db.purge(&[(id, revs)]).unwrap();
                        }
                    }
                    _ => put(&db, &id, false),
                }
            }
            let mut seqs = Vec::new();
            db.changes(0, false, ChangesStyle::MainOnly, &mut |c| {
                seqs.push(c.seq);
                true
            })
            .unwrap();
            let top = db.info().unwrap().update_seq;
            for since in (0..=top + 1).step_by(7).chain([0, top, top + 5]) {
                let want = seqs.iter().filter(|s| **s > since).count() as u64;
                prop_assert_eq!(db.pending_changes(since).unwrap(), want, "since {}", since);
            }
            let _ = JValue::Null;
        }
    }
}

/// A document opened member by member reads back as the whole of it, byte for byte.
#[test]
fn documents_member_by_member() {
    use lounge_db::DocMembers;
    let db = Database::in_memory("t").unwrap();
    let big = "x".repeat(70_000);
    let body = serde_json::json!({
        "_id": "d", "s": big, "n": 1, "f": 2.5, "neg": -3, "big": 12345678901234567890u64,
        "list": [1, 2, 3, 4, 5, 6, 7, 8], "mixed": [1, "a", null, true, {"k": [1.5, 2.5]}],
        "nested": {"a": {"b": {"c": "ünïcödé \u{1F600}"}}}, "empty": {}, "nil": null,
        "_attachments": {"a.txt": {"content_type": "text/plain", "data": "aGVsbG8="}}
    });
    let d = lounge_db::Doc::from_json(body.into()).unwrap();
    let rev = db
        .update_docs(vec![d], UpdateOptions::default())
        .unwrap()
        .remove(0)
        .unwrap();
    // a conflict too
    let c = lounge_db::Doc::from_json(
        serde_json::json!({"_id": "d", "_rev": "1-00000000000000000000000000000000", "s": "other"}).into(),
    )
    .unwrap();
    db.update_docs(
        vec![c],
        UpdateOptions {
            new_edits: false,
            all_or_nothing: false,
        },
    )
    .unwrap();
    for o in [
        OpenOptions::default(),
        OpenOptions {
            conflicts: true,
            local_seq: true,
            ..Default::default()
        },
    ] {
        let whole = lounge_jvalue::JValue::Object(db.open_doc("d", &o).unwrap()).to_json_string();
        let m = db.doc_members("d", &o, 1024).unwrap().expect("large enough");
        let mut parts: Vec<String> = Vec::new();
        for (k, v) in &m.head {
            parts.push(format!("{}:{v}", serde_json::to_string(k).unwrap()));
        }
        for (k, r) in &m.members {
            parts.push(format!(
                "{}:{}",
                serde_json::to_string(k).unwrap(),
                DocMembers::field_json(&m.fields[r.clone()])
            ));
        }
        for (k, v) in &m.tail {
            parts.push(format!("{}:{v}", serde_json::to_string(k).unwrap()));
        }
        let assembled = format!("{{{}}}", parts.join(","));
        let a: serde_json::Value = serde_json::from_str(&assembled).unwrap();
        let b: serde_json::Value = serde_json::from_str(&whole).unwrap();
        assert_eq!(a, b);
        assert_eq!(
            serde_json::to_string(&a).unwrap(),
            serde_json::to_string(&b).unwrap(),
            "same order"
        );
    }
    // small documents are opened whole
    assert!(db
        .doc_members("d", &OpenOptions::default(), 10_000_000)
        .unwrap()
        .is_none());
    let _ = rev;
}
