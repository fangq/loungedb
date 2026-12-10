//! Concurrent updates grouped into shared commits.

use std::sync::atomic::{AtomicUsize, Ordering};

use lounge_db::{Database, Doc, Error, UpdateOptions, Validator};

fn doc(v: serde_json::Value) -> Doc {
    Doc::from_json(v.into()).unwrap()
}

const THREADS: usize = 16;
const NEW: usize = 200;
const BUMPS: usize = 20;

#[test]
fn concurrent_updates_all_apply_and_persist() {
    let dir = std::env::temp_dir().join(format!("lounge-batch-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("b.redb");
    {
        let db = Database::open("b", &path).unwrap();
        db.update_docs(
            vec![doc(serde_json::json!({"_id": "c", "n": 0}))],
            UpdateOptions::default(),
        )
        .unwrap()[0]
            .as_ref()
            .unwrap();
        let conflicts = AtomicUsize::new(0);
        std::thread::scope(|s| {
            for t in 0..THREADS {
                let (db, conflicts) = (&db, &conflicts);
                s.spawn(move || {
                    for i in 0..NEW {
                        let r = db
                            .update_docs(
                                vec![doc(serde_json::json!({"_id": format!("t{t:02}-{i:04}")}))],
                                Default::default(),
                            )
                            .unwrap();
                        r[0].as_ref().unwrap();
                        // every few documents, one edit of the shared one, retried on conflict
                        if i % (NEW / BUMPS) == 0 {
                            loop {
                                let cur = db.open_doc("c", &Default::default()).unwrap();
                                let r = db
                                    .update_docs(
                                        vec![Doc::from_json(lounge_jvalue::JValue::Object(cur)).unwrap()],
                                        Default::default(),
                                    )
                                    .unwrap();
                                match &r[0] {
                                    Ok(_) => break,
                                    Err(Error::Conflict) => {
                                        conflicts.fetch_add(1, Ordering::Relaxed);
                                    }
                                    Err(e) => panic!("{e}"),
                                }
                            }
                        }
                    }
                });
            }
        });
        check(&db);
    }
    // and all of it durable
    let db = Database::open("b", &path).unwrap();
    check(&db);
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

fn check(db: &Database) {
    let info = db.info().unwrap();
    assert_eq!(info.doc_count, (THREADS * NEW + 1) as u64);
    assert_eq!(info.update_seq, (1 + THREADS * NEW + THREADS * BUMPS) as u64);
    let c = db.doc_info("c").unwrap().unwrap();
    assert_eq!(c.winner().unwrap().0.pos, (1 + THREADS * BUMPS) as u64);
    assert_eq!(c.leaves().len(), 1);
}

struct Reject;

impl Validator for Reject {
    fn validate(&self, _: &Doc, _: Option<&Doc>) -> Result<(), Error> {
        Err(Error::Forbidden("no".into()))
    }
}

struct Panic;

impl Validator for Panic {
    fn validate(&self, _: &Doc, _: Option<&Doc>) -> Result<(), Error> {
        panic!("validator")
    }
}

#[test]
fn a_rejected_document_does_not_fail_the_others_in_its_batch() {
    let db = Database::in_memory("b").unwrap();
    std::thread::scope(|s| {
        for t in 0..THREADS {
            let db = &db;
            s.spawn(move || {
                for i in 0..50 {
                    let d = vec![doc(serde_json::json!({"_id": format!("t{t:02}-{i:04}")}))];
                    let r = if t % 2 == 0 {
                        db.update_docs_with(d, Default::default(), &Reject).unwrap()
                    } else {
                        db.update_docs(d, Default::default()).unwrap()
                    };
                    assert_eq!(r[0].is_ok(), t % 2 == 1);
                }
            });
        }
    });
    assert_eq!(db.info().unwrap().doc_count, (THREADS / 2 * 50) as u64);
}

#[test]
fn an_update_that_panics_writes_nothing_and_the_next_works() {
    let db = Database::in_memory("b").unwrap();
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        db.update_docs_with(vec![doc(serde_json::json!({"_id": "p"}))], Default::default(), &Panic)
    }));
    assert!(r.is_err());
    db.update_docs(vec![doc(serde_json::json!({"_id": "q"}))], Default::default())
        .unwrap()[0]
        .as_ref()
        .unwrap();
    assert!(db.doc_info("p").unwrap().is_none());
    assert_eq!(db.info().unwrap().doc_count, 1);
}
