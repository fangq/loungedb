//! _local documents, _security, purge and compaction.

use lounge_db::{AllDocsQuery, ChangesStyle, Database, Doc, Error, OpenOptions, UpdateOptions};
use lounge_jvalue::JValue;
use lounge_revtree::Rev;

fn j(t: &str) -> JValue {
    serde_json::from_str::<serde_json::Value>(t).unwrap().into()
}

fn doc(t: &str) -> Doc {
    Doc::from_json(j(t)).unwrap()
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

#[test]
fn local_docs_have_no_conflicts() {
    let db = Database::in_memory("t").unwrap();
    assert_eq!(
        db.put_local(&doc(r#"{"_id":"_local/a","v":1}"#)).unwrap().to_string(),
        "0-1"
    );
    assert_eq!(
        db.put_local(&doc(r#"{"_id":"_local/a","_rev":"0-1","v":2}"#))
            .unwrap()
            .to_string(),
        "0-2"
    );
    // a stale or missing _rev is no conflict: last write wins
    assert_eq!(
        db.put_local(&doc(r#"{"_id":"_local/a","_rev":"0-7","v":3}"#))
            .unwrap()
            .to_string(),
        "0-8"
    );
    assert_eq!(
        db.put_local(&doc(r#"{"_id":"_local/a","v":4}"#)).unwrap().to_string(),
        "0-1"
    );
    let d = serde_json::Value::from(&JValue::Object(db.get_local("_local/a").unwrap()));
    assert_eq!(d, serde_json::json!({"_id":"_local/a","_rev":"0-1","v":4}));
    assert!(matches!(
        db.put_local(&doc(r#"{"_id":"_local/a","_rev":"1-abc"}"#)),
        Err(Error::InvalidRev)
    ));
    assert!(matches!(
        db.put_local(&doc(r#"{"_id":"_local/a","_rev":"0-x"}"#)),
        Err(Error::InvalidRev)
    ));
    assert!(db.put_local(&doc(r#"{"_id":"plain"}"#)).is_err());
    // listed by _local_docs, not by _all_docs or the changes
    db.put_local(&doc(r#"{"_id":"_local/b"}"#)).unwrap();
    let l = db
        .local_docs(&AllDocsQuery {
            include_docs: true,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        l.rows.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
        ["_local/a", "_local/b"]
    );
    assert!(l.rows[0].doc.is_some());
    assert!(db.all_docs(&AllDocsQuery::default()).unwrap().rows.is_empty());
    assert_eq!(db.info().unwrap().update_seq, 0);
    // deleting answers 0-0 and forgets the document
    assert_eq!(
        db.put_local(&doc(r#"{"_id":"_local/a","_rev":"0-1","_deleted":true}"#))
            .unwrap()
            .to_string(),
        "0-0"
    );
    assert!(matches!(db.get_local("_local/a"), Err(Error::NotFound("missing"))));
    // update_docs refuses them
    let r = db
        .update_docs(vec![doc(r#"{"_id":"_local/c"}"#)], UpdateOptions::default())
        .unwrap();
    assert!(r[0].is_err());
}

#[test]
fn security_objects() {
    let db = Database::in_memory("t").unwrap();
    assert_eq!(db.security().unwrap(), None);
    let sec = j(r#"{"admins":{"names":["a"],"roles":[]},"members":{"roles":["r"]},"extra":1}"#);
    db.set_security(&sec).unwrap();
    assert_eq!(db.security().unwrap(), Some(sec));
    for bad in [
        "[]",
        r#"{"admins":[]}"#,
        r#"{"members":{"names":"a"}}"#,
        r#"{"members":{"roles":[1]}}"#,
    ] {
        assert!(matches!(db.set_security(&j(bad)), Err(Error::BadRequest(_))), "{bad}");
    }
}

#[test]
fn purge_leaves() {
    let db = Database::in_memory("t").unwrap();
    replicate(&db, r#"{"_id":"d","_revisions":{"start":2,"ids":["b","a"]},"v":"b"}"#);
    replicate(&db, r#"{"_id":"d","_revisions":{"start":2,"ids":["c","a"]},"v":"c"}"#);
    put(&db, r#"{"_id":"e"}"#);
    assert_eq!(db.info().unwrap().update_seq, 3);
    // purging an inner revision, or an unknown document, changes nothing (but is recorded)
    let r = db
        .purge(&[("d".into(), vec![rev("1-a")]), ("nope".into(), vec![rev("1-x")])])
        .unwrap();
    assert!(r.iter().all(|x| x.is_empty()));
    assert_eq!(db.purge_seq().unwrap(), 2);
    // purge the winner: the other leaf wins, with a new sequence
    let r = db.purge(&[("d".into(), vec![rev("2-c")])]).unwrap();
    assert_eq!(r, [vec![rev("2-c")]]);
    let d = db.open_doc("d", &OpenOptions::default()).unwrap();
    assert_eq!(d.get("_rev"), Some(&JValue::Str("2-b".into())));
    assert_eq!(db.info().unwrap().update_seq, 4);
    assert!(db
        .open_doc(
            "d",
            &OpenOptions {
                rev: Some(rev("2-c")),
                ..Default::default()
            }
        )
        .is_err());
    // purge the rest: the document is gone everywhere
    db.purge(&[("d".into(), vec![rev("2-b")])]).unwrap();
    assert!(db.doc_info("d").unwrap().is_none());
    assert_eq!(db.info().unwrap().doc_count, 1);
    let mut ids = Vec::new();
    db.changes(0, false, ChangesStyle::MainOnly, &mut |c| {
        ids.push(c.id);
        true
    })
    .unwrap();
    assert_eq!(ids, ["e"]);
    let infos = db.purged_infos(0).unwrap();
    assert_eq!(infos.len(), 4);
    assert_eq!(
        (infos[2].purge_seq, infos[2].id.as_str(), infos[2].revs.clone()),
        (3, "d", vec![rev("2-c")])
    );
    assert_eq!(infos[0].uuid.len(), 32);
    assert_eq!(db.purged_infos(3).unwrap().len(), 1);
}

#[test]
fn compaction_drops_old_revisions() {
    let dir = std::env::temp_dir().join(format!("lounge-db-compact-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("c.redb");
    let db = Database::open("c", &path).unwrap();
    let big = "x".repeat(20_000);
    let mut revs = Vec::new();
    for i in 0..50 {
        let mut r = put(&db, &format!(r#"{{"_id":"d{i}","big":"{big}"}}"#));
        for _ in 0..4 {
            r = put(&db, &format!(r#"{{"_id":"d{i}","_rev":"{r}","big":"{big}"}}"#));
        }
        revs.push(r);
    }
    let first = db.doc_info("d0").unwrap().unwrap().tree[0].root.key.clone();
    let old = Rev::new(1, first);
    assert!(db
        .open_doc(
            "d0",
            &OpenOptions {
                rev: Some(old.clone()),
                ..Default::default()
            }
        )
        .is_ok());
    let before = std::fs::metadata(&path).unwrap().len();
    db.compact().unwrap();
    let after = std::fs::metadata(&path).unwrap().len();
    assert!(after < before, "{before} -> {after}");
    assert!(db
        .open_doc(
            "d0",
            &OpenOptions {
                rev: Some(old),
                ..Default::default()
            }
        )
        .is_err());
    let d = db
        .open_doc(
            "d0",
            &OpenOptions {
                revs_info: true,
                ..Default::default()
            },
        )
        .unwrap();
    let info = serde_json::Value::from(&JValue::Object(d));
    assert_eq!(info["_revs_info"][0]["status"], "available");
    assert_eq!(info["_revs_info"][1]["status"], "missing");
    assert_eq!(info["_rev"], revs[0].to_string());
    // and the database still works
    put(&db, &format!(r#"{{"_id":"d0","_rev":"{}"}}"#, revs[0]));
    drop(db);
    std::fs::remove_dir_all(&dir).ok();
}

/// Found by the Elixir suite (a filtered continuous feed losing a change): what `changes`
/// returns as the update sequence is the one of the snapshot it read, so a write that lands
/// during the scan is left for the next call instead of being skipped.
#[test]
fn changes_report_their_own_snapshot() {
    let db = Database::in_memory("snap").unwrap();
    put(&db, r#"{"_id":"a"}"#);
    put(&db, r#"{"_id":"b"}"#);
    let mut seen = Vec::new();
    let last = db
        .changes(0, false, ChangesStyle::MainOnly, &mut |c| {
            if seen.is_empty() {
                // committed while the scan is under way
                put(&db, r#"{"_id":"c"}"#);
            }
            seen.push(c.id);
            true
        })
        .unwrap();
    assert_eq!(seen, ["a", "b"]);
    assert_eq!(last, 2);
    let mut next = Vec::new();
    db.changes(last, false, ChangesStyle::MainOnly, &mut |c| {
        next.push(c.id);
        true
    })
    .unwrap();
    assert_eq!(next, ["c"]);
}
