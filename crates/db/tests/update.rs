//! Update semantics, checked against CouchDB's behaviour (couch_db, couch_db_updater, and the
//! Elixir suites basics_test, conflicts_test, rev_stemming_test, bulk_docs_test).

use lounge_db::{Database, Doc, Error, OpenOptions, UpdateOptions};
use lounge_jvalue::{JValue, Object};
use lounge_revtree::Rev;

fn j(t: &str) -> JValue {
    serde_json::from_str::<serde_json::Value>(t).unwrap().into()
}

fn doc(t: &str) -> Doc {
    Doc::from_json(j(t)).unwrap()
}

fn json(o: &Object) -> serde_json::Value {
    serde_json::Value::from(&JValue::Object(o.clone()))
}

fn put(db: &Database, t: &str) -> Result<Rev, Error> {
    db.update_docs(vec![doc(t)], UpdateOptions::default())
        .unwrap()
        .remove(0)
}

fn replicate(db: &Database, t: &str) -> Result<Rev, Error> {
    db.update_docs(
        vec![doc(t)],
        UpdateOptions {
            new_edits: false,
            all_or_nothing: false,
        },
    )
    .unwrap()
    .remove(0)
}

fn get(db: &Database, id: &str) -> Result<serde_json::Value, Error> {
    db.open_doc(id, &OpenOptions::default()).map(|o| json(&o))
}

fn get_with(db: &Database, id: &str, o: OpenOptions) -> serde_json::Value {
    json(&db.open_doc(id, &o).unwrap())
}

#[test]
fn create_update_conflict() {
    let db = Database::in_memory("t").unwrap();
    let r1 = put(&db, r#"{"_id":"a","v":1}"#).unwrap();
    assert_eq!(r1.pos, 1);
    assert_eq!(r1.id.as_bytes().len(), 16, "md5 revision ids");
    let d = get(&db, "a").unwrap();
    assert_eq!(d["_rev"], r1.to_string());
    assert_eq!(d["v"], 1);
    // no _rev on an existing document, or a stale one: conflict
    assert!(matches!(put(&db, r#"{"_id":"a","v":2}"#), Err(Error::Conflict)));
    let r2 = put(&db, &format!(r#"{{"_id":"a","_rev":"{r1}","v":2}}"#)).unwrap();
    assert_eq!(r2.pos, 2);
    assert!(matches!(
        put(&db, &format!(r#"{{"_id":"a","_rev":"{r1}","v":3}}"#)),
        Err(Error::Conflict)
    ));
    // a _rev on a new document: conflict
    assert!(matches!(
        put(&db, &format!(r#"{{"_id":"b","_rev":"{r1}"}}"#)),
        Err(Error::Conflict)
    ));
    let info = db.info().unwrap();
    assert_eq!((info.doc_count, info.doc_del_count, info.update_seq), (1, 0, 2));
    // the same edit gives the same revision id: ids are deterministic
    let db2 = Database::in_memory("t2").unwrap();
    assert_eq!(put(&db2, r#"{"_id":"a","v":1}"#).unwrap(), r1);
    // the old revision stays readable until compaction
    let old = get_with(
        &db,
        "a",
        OpenOptions {
            rev: Some(r1.clone()),
            ..Default::default()
        },
    );
    assert_eq!(old["v"], 1);
}

#[test]
fn delete_and_recreate() {
    let db = Database::in_memory("t").unwrap();
    let r1 = put(&db, r#"{"_id":"a","v":1}"#).unwrap();
    let r2 = put(&db, &format!(r#"{{"_id":"a","_rev":"{r1}","_deleted":true}}"#)).unwrap();
    assert!(matches!(get(&db, "a"), Err(Error::NotFound("deleted"))));
    assert!(matches!(get(&db, "nope"), Err(Error::NotFound("missing"))));
    let info = db.info().unwrap();
    assert_eq!((info.doc_count, info.doc_del_count), (0, 1));
    // the deleted revision itself can be read
    let d = get_with(
        &db,
        "a",
        OpenOptions {
            rev: Some(r2.clone()),
            ..Default::default()
        },
    );
    assert_eq!(d["_deleted"], true);
    // updating the deleted leaf by its rev is a conflict (only re-creation from the root)
    assert!(matches!(
        put(&db, &format!(r#"{{"_id":"a","_rev":"{r2}","v":9}}"#)),
        Err(Error::Conflict)
    ));
    // re-creation without _rev grafts onto the deleted winner: 3-...
    let r3 = put(&db, r#"{"_id":"a","v":3}"#).unwrap();
    assert_eq!(r3.pos, 3);
    let d = get_with(
        &db,
        "a",
        OpenOptions {
            revs: true,
            ..Default::default()
        },
    );
    assert_eq!(d["v"], 3);
    assert_eq!(d["_revisions"]["start"], 3);
    assert_eq!(d["_revisions"]["ids"].as_array().unwrap().len(), 3);
    assert_eq!(d["_revisions"]["ids"][1], r2.id_str());
    let info = db.info().unwrap();
    assert_eq!((info.doc_count, info.doc_del_count, info.update_seq), (1, 0, 3));
    // creating a document deleted from the start is allowed
    put(&db, r#"{"_id":"z","_deleted":true}"#).unwrap();
    assert_eq!(db.info().unwrap().doc_del_count, 1);
}

#[test]
fn replicated_edits_make_conflicts() {
    let db = Database::in_memory("t").unwrap();
    replicate(&db, r#"{"_id":"d","_revisions":{"start":2,"ids":["b","a"]},"v":"b"}"#).unwrap();
    replicate(&db, r#"{"_id":"d","_revisions":{"start":2,"ids":["c","a"]},"v":"c"}"#).unwrap();
    // the winner: highest id among the deepest live leaves
    let d = get_with(
        &db,
        "d",
        OpenOptions {
            conflicts: true,
            ..Default::default()
        },
    );
    assert_eq!(d["_rev"], "2-c");
    assert_eq!(d["v"], "c");
    assert_eq!(d["_conflicts"], serde_json::json!(["2-b"]));
    assert_eq!(db.info().unwrap().update_seq, 2);
    // the same revision again changes nothing (no new sequence)
    replicate(
        &db,
        r#"{"_id":"d","_revisions":{"start":2,"ids":["b","a"]},"v":"other"}"#,
    )
    .unwrap();
    assert_eq!(db.info().unwrap().update_seq, 2);
    let b = get_with(
        &db,
        "d",
        OpenOptions {
            rev: Some(Rev::parse("2-b").unwrap()),
            ..Default::default()
        },
    );
    assert_eq!(b["v"], "b", "a stored revision keeps its body");
    // resolve the conflict by deleting the loser
    put(&db, r#"{"_id":"d","_rev":"2-b","_deleted":true}"#).unwrap();
    let d = get_with(
        &db,
        "d",
        OpenOptions {
            conflicts: true,
            deleted_conflicts: true,
            ..Default::default()
        },
    );
    assert!(d.get("_conflicts").is_none());
    assert_eq!(d["_deleted_conflicts"].as_array().unwrap().len(), 1);
    assert_eq!(d["_rev"], "2-c");
    // ancestors are missing: no bodies
    let ri = get_with(
        &db,
        "d",
        OpenOptions {
            revs_info: true,
            ..Default::default()
        },
    );
    assert_eq!(
        ri["_revs_info"],
        serde_json::json!([{"rev":"2-c","status":"available"},{"rev":"1-a","status":"missing"}])
    );
    assert!(matches!(
        db.open_doc(
            "d",
            &OpenOptions {
                rev: Some(Rev::parse("1-a").unwrap()),
                ..Default::default()
            }
        ),
        Err(Error::NotFound("missing"))
    ));
}

#[test]
fn replicated_paths_can_connect_fragments() {
    // we have {1,[a]} and {2,[b]} apart, then get {2,[b,a]}: one path, bodies kept
    let db = Database::in_memory("t").unwrap();
    replicate(&db, r#"{"_id":"d","_revisions":{"start":1,"ids":["a"]},"v":"a"}"#).unwrap();
    replicate(&db, r#"{"_id":"d","_revisions":{"start":2,"ids":["b"]},"v":"b"}"#).unwrap();
    assert_eq!(db.doc_info("d").unwrap().unwrap().tree.len(), 2);
    replicate(
        &db,
        r#"{"_id":"d","_revisions":{"start":2,"ids":["b","a"]},"v":"ignored"}"#,
    )
    .unwrap();
    let info = db.doc_info("d").unwrap().unwrap();
    assert_eq!(info.tree.len(), 1);
    assert_eq!(info.seq, 3, "the longer path is a change");
    let d = get(&db, "d").unwrap();
    assert_eq!((d["_rev"].as_str().unwrap(), d["v"].as_str().unwrap()), ("2-b", "b"));
}

#[test]
fn stemming_keeps_revs_limit() {
    let db = Database::in_memory("t").unwrap();
    db.set_revs_limit(3).unwrap();
    let mut rev = put(&db, r#"{"_id":"a","n":0}"#).unwrap();
    let first = rev.clone();
    for n in 1..6 {
        rev = put(&db, &format!(r#"{{"_id":"a","_rev":"{rev}","n":{n}}}"#)).unwrap();
    }
    let d = get_with(
        &db,
        "a",
        OpenOptions {
            revs: true,
            ..Default::default()
        },
    );
    assert_eq!(d["_revisions"]["start"], 6);
    assert_eq!(d["_revisions"]["ids"].as_array().unwrap().len(), 3);
    // stemmed revisions are gone, bodies and all
    assert!(db
        .open_doc(
            "a",
            &OpenOptions {
                rev: Some(first),
                ..Default::default()
            }
        )
        .is_err());
    assert_eq!(db.revs_limit().unwrap(), 3);
    assert!(db.set_revs_limit(0).is_err());
}

#[test]
fn all_or_nothing_allows_conflicts() {
    let db = Database::in_memory("t").unwrap();
    let r1 = put(&db, r#"{"_id":"a","v":1}"#).unwrap();
    let res = db
        .update_docs(
            vec![
                doc(&format!(r#"{{"_id":"a","_rev":"{r1}","v":2}}"#)),
                doc(&format!(r#"{{"_id":"a","_rev":"{r1}","v":3}}"#)),
            ],
            UpdateOptions {
                new_edits: true,
                all_or_nothing: true,
            },
        )
        .unwrap();
    assert!(res.iter().all(|r| r.is_ok()));
    let d = get_with(
        &db,
        "a",
        OpenOptions {
            conflicts: true,
            ..Default::default()
        },
    );
    assert_eq!(d["_conflicts"].as_array().unwrap().len(), 1);
    // and a rejected document stops the whole batch
    let res = db
        .update_docs(
            vec![doc(r#"{"_id":"x"}"#), Doc::default()],
            UpdateOptions {
                new_edits: true,
                all_or_nothing: true,
            },
        )
        .unwrap();
    assert!(matches!(res[0], Err(Error::Aborted)));
    assert!(matches!(res[1], Err(Error::IllegalDocId(_))));
    assert!(matches!(get(&db, "x"), Err(Error::NotFound(_))));
}

#[test]
fn batches_with_repeated_ids() {
    let db = Database::in_memory("t").unwrap();
    let res = db
        .update_docs(
            vec![
                doc(r#"{"_id":"a","v":1}"#),
                doc(r#"{"_id":"a","v":2}"#),
                doc(r#"{"_id":"b"}"#),
            ],
            UpdateOptions::default(),
        )
        .unwrap();
    assert!(res[0].is_ok());
    assert!(matches!(res[1], Err(Error::Conflict)));
    assert!(res[2].is_ok());
    // one sequence per id changed
    assert_eq!(db.info().unwrap().update_seq, 2);
    assert_eq!(db.doc_ids().unwrap(), ["a", "b"]);
}

#[test]
fn open_options() {
    let db = Database::in_memory("t").unwrap();
    let r1 = put(&db, r#"{"_id":"a","v":1}"#).unwrap();
    let r2 = put(&db, &format!(r#"{{"_id":"a","_rev":"{r1}","v":2}}"#)).unwrap();
    let d = get_with(
        &db,
        "a",
        OpenOptions {
            revs_info: true,
            local_seq: true,
            ..Default::default()
        },
    );
    assert_eq!(d["_local_seq"], 2);
    assert_eq!(
        d["_revs_info"][0],
        serde_json::json!({"rev": r2.to_string(), "status": "available"})
    );
    assert_eq!(
        d["_revs_info"][1],
        serde_json::json!({"rev": r1.to_string(), "status": "available"})
    );
    // member order: _id, _rev, fields, then the extras
    let keys: Vec<&String> = d.as_object().unwrap().keys().collect();
    assert_eq!(keys, ["_id", "_rev", "v", "_revs_info", "_local_seq"]);
}

#[test]
fn revision_paths_must_fit_their_start() {
    let db = Database::in_memory("t").unwrap();
    let r = replicate(&db, r#"{"_id":"a","_revisions":{"start":1,"ids":["b","a"]}}"#);
    assert!(matches!(r, Err(Error::DocValidation(_))));
    // but a _local checkpoint's 0-based revisions parse
    assert!(Doc::from_json(j(r#"{"_id":"_local/x","_revisions":{"start":0,"ids":["1"]}}"#)).is_ok());
}

#[test]
fn files_persist() {
    let dir = std::env::temp_dir().join(format!("lounge-db-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("t.redb");
    let rev = {
        let db = Database::open("t", &path).unwrap();
        put(&db, r#"{"_id":"a","nested":{"x":[1,2.5,"s",null]}}"#).unwrap()
    };
    let db = Database::open("t", &path).unwrap();
    let d = get(&db, "a").unwrap();
    assert_eq!(d["_rev"], rev.to_string());
    assert_eq!(d["nested"], serde_json::json!({"x":[1,2.5,"s",null]}));
    assert_eq!(db.info().unwrap().update_seq, 1);
    drop(db);
    std::fs::remove_dir_all(&dir).ok();
}

/// Found by PouchDB's tests (#4204): a replicated revision with a history of 5000 overflowed
/// the stack (the revision tree is one path that deep until stemmed). It is stemmed to
/// revs_limit (1000) and read back.
#[test]
fn very_long_histories() {
    let db = Database::in_memory("deep").unwrap();
    let ids: Vec<String> = (0..5000).map(|i| format!("{i:032x}")).collect();
    let v: serde_json::Value = serde_json::json!({
        "_id": "doc",
        "_rev": format!("5000-{}", ids[0]),
        "_revisions": {"start": 5000, "ids": ids},
    });
    let d = Doc::from_json(v.into()).unwrap();
    let r = db
        .update_docs(
            vec![d],
            UpdateOptions {
                new_edits: false,
                all_or_nothing: false,
            },
        )
        .unwrap()
        .remove(0);
    assert!(r.is_ok(), "{r:?}");
    let doc = db
        .open_doc(
            "doc",
            &OpenOptions {
                revs: true,
                ..Default::default()
            },
        )
        .unwrap();
    let revs = doc
        .get("_revisions")
        .and_then(|r| r.get("ids"))
        .and_then(JValue::as_array)
        .unwrap();
    assert_eq!(revs.len(), 1000);
}
