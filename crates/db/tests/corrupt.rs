//! Damaged files: every read and write reports the damage as an error, never panics.

use std::ops::Bound;

use lounge_db::{AllDocsQuery, ChangesStyle, Database, Doc, Error, OpenOptions, OpenRevs, UpdateOptions};
use lounge_revtree::Rev;
use lounge_storage::{Reader, Table};

fn doc(t: &str) -> Doc {
    Doc::from_json(serde_json::from_str::<serde_json::Value>(t).unwrap().into()).unwrap()
}

fn fresh() -> (Database, Rev) {
    let db = Database::in_memory("c").unwrap();
    let r = db
        .update_docs(
            vec![
                doc(r#"{"_id": "a", "v": 1}"#),
                doc(r#"{"_id": "b", "_attachments": {"t": {"content_type": "text/plain", "data": "aGk="}}}"#),
            ],
            UpdateOptions::default(),
        )
        .unwrap()
        .remove(0)
        .unwrap();
    db.put_local(&doc(r#"{"_id": "_local/x", "v": 1}"#)).unwrap();
    db.purge(&[("a".into(), vec![Rev::parse("9-abc").unwrap()])]).unwrap();
    (db, r)
}

/// Replaces every value of a table.
fn overwrite(db: &Database, table: &'static str, value: &[u8]) {
    let mut w = db.write_txn().unwrap();
    let mut keys = Vec::new();
    w.scan(
        Table::new(table),
        Bound::Unbounded,
        Bound::Unbounded,
        false,
        &mut |k, _| {
            keys.push(k.to_vec());
            true
        },
    )
    .unwrap();
    assert!(!keys.is_empty(), "{table} is empty");
    for k in keys {
        w.put(Table::new(table), &k, value).unwrap();
    }
    w.commit().unwrap();
}

fn corrupt<T: std::fmt::Debug>(r: Result<T, Error>) {
    match r {
        Err(Error::Corrupt(_)) => {}
        other => panic!("expected corruption, got {other:?}"),
    }
}

#[test]
fn damaged_doc_infos() {
    let (db, rev) = fresh();
    overwrite(&db, "by_id", b"\x09garbage");
    let all = AllDocsQuery {
        include_docs: true,
        ..Default::default()
    };
    corrupt(db.all_docs(&all));
    corrupt(db.all_docs_keys(&["a".into()], true, false, false));
    corrupt(db.changes(0, false, ChangesStyle::MainOnly, &mut |_| true));
    corrupt(db.get_doc("a", None));
    corrupt(db.open_doc("a", &OpenOptions::default()));
    corrupt(db.open_revs("a", &OpenRevs::All, false, &OpenOptions::default()));
    corrupt(db.revs_diff("a", std::slice::from_ref(&rev)));
    corrupt(db.doc_info("a"));
    corrupt(db.attachment("b", None, "t"));
    corrupt(db.update_docs(vec![doc(r#"{"_id": "a"}"#)], UpdateOptions::default()));
    corrupt(db.purge(&[("a".into(), vec![rev])]));
    corrupt(db.compact());
    // a truncated info, and one with trailing bytes
    let (db, _) = fresh();
    let mut w = db.write_txn().unwrap();
    let good = w.get(Table::new("by_id"), b"a").unwrap().unwrap();
    w.put(Table::new("by_id"), b"a", &good[..good.len() / 2]).unwrap();
    let mut long = good.clone();
    long.push(0);
    w.put(Table::new("by_id"), b"b", &long).unwrap();
    w.commit().unwrap();
    corrupt(db.doc_info("a"));
    corrupt(db.doc_info("b"));
}

#[test]
fn damaged_bodies() {
    for garbage in [
        &b"\x09"[..],
        b"\x01[",
        b"\x01i\x01",
        b"\x02\x00",
        b"\x03\x05\x00\x00\x00x",
        b"\x03\xff\xff\xff\xff",
    ] {
        let (db, _) = fresh();
        overwrite(&db, "bodies", garbage);
        corrupt(db.get_doc("a", None));
        corrupt(db.open_doc("a", &OpenOptions::default()));
        let all = AllDocsQuery {
            include_docs: true,
            ..Default::default()
        };
        corrupt(db.all_docs(&all));
        corrupt(db.compact());
    }
}

#[test]
fn damaged_sequences_locals_and_purges() {
    let (db, _) = fresh();
    // by_seq names a document by_id does not have
    let mut w = db.write_txn().unwrap();
    w.delete(Table::new("by_id"), b"a").unwrap();
    w.commit().unwrap();
    corrupt(db.changes(0, false, ChangesStyle::MainOnly, &mut |_| true));
    let (db, _) = fresh();
    overwrite(&db, "local", b"\xff");
    corrupt(db.get_local("_local/x"));
    corrupt(db.local_docs(&AllDocsQuery::default()));
    overwrite(&db, "purges", b"\xff");
    corrupt(db.purged_infos(0));
}

#[test]
fn local_doc_listing() {
    let db = Database::in_memory("l").unwrap();
    for id in ["a", "b", "c", "d"] {
        db.put_local(&doc(&format!(r#"{{"_id": "_local/{id}"}}"#))).unwrap();
    }
    let ids = |q: AllDocsQuery| -> Vec<String> { db.local_docs(&q).unwrap().rows.into_iter().map(|r| r.id).collect() };
    assert_eq!(
        ids(AllDocsQuery {
            descending: true,
            start: Some("_local/c".into()),
            end: Some("_local/a".into()),
            inclusive_end: false,
            ..Default::default()
        }),
        ["_local/c", "_local/b"]
    );
    assert_eq!(
        ids(AllDocsQuery {
            skip: 1,
            limit: Some(2),
            end: Some("_local/d".into()),
            inclusive_end: false,
            ..Default::default()
        }),
        ["_local/b", "_local/c"]
    );
    // a rev that is not a local one
    let mut d = doc(r#"{"_id": "_local/a"}"#);
    d.revs = lounge_db::Revs {
        start: 1,
        ids: vec![Rev::parse("1-x").unwrap().id],
    };
    assert!(matches!(db.put_local(&d), Err(Error::InvalidRev)));
    assert!(matches!(
        db.put_local(&doc(r#"{"_id": "nope"}"#)),
        Err(Error::IllegalDocId(_))
    ));
}

#[test]
fn errors_say_what_couchdb_says() {
    let Err(storage) = lounge_storage::Store::open("/nonexistent/dir/x.redb") else {
        panic!("opened a file in a missing directory")
    };
    let cases: Vec<(Error, &str, u16)> = vec![
        (Error::BadRequest("x".into()), "bad_request", 400),
        (Error::IllegalDocId("x".into()), "illegal_docid", 400),
        (Error::DocValidation("x".into()), "doc_validation", 400),
        (Error::InvalidRev, "bad_request", 400),
        (Error::Forbidden("x".into()), "forbidden", 403),
        (Error::Unauthorized("x".into()), "unauthorized", 401),
        (Error::Conflict, "conflict", 409),
        (Error::MissingStub("x".into()), "missing_stub", 412),
        (Error::NotFound("missing"), "not_found", 404),
        (Error::Aborted, "aborted", 417),
        (Error::Corrupt("x".into()), "internal_server_error", 500),
        (storage.into(), "internal_server_error", 500),
        (
            lounge_blobstore::Error::Corrupt("b".into()).into(),
            "internal_server_error",
            500,
        ),
    ];
    for (e, error, status) in cases {
        assert_eq!((e.error(), e.status()), (error, status), "{e:?}");
        assert!(!e.reason().is_empty());
        assert_eq!(e.is_document_error(), status < 500);
    }
    assert_eq!(Error::InvalidRev.reason(), "Invalid rev format");
    assert_eq!(Error::Aborted.reason(), "Aborted");
}
