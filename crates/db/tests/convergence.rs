//! Two databases edit the same documents apart, then replicate both ways (each leaf sent with
//! its full `_revisions`, `new_edits=false`, as the replicator does). They must end up with the
//! same leaves, the same winner and the same winning body.

use std::collections::BTreeSet;

use lounge_db::{Database, Doc, OpenOptions, UpdateOptions};
use lounge_jvalue::JValue;
use lounge_revtree::Rev;
use proptest::prelude::*;

#[derive(Clone, Debug)]
enum Op {
    /// Edit the winner of a document (create it if needed), on database 0 or 1.
    Edit { db: usize, doc: u8, value: u8 },
    /// Delete the winner.
    Delete { db: usize, doc: u8 },
    /// Replicate one way.
    Sync { from: usize },
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        6 => (0..2usize, 0..3u8, any::<u8>()).prop_map(|(db, doc, value)| Op::Edit { db, doc, value }),
        2 => (0..2usize, 0..3u8).prop_map(|(db, doc)| Op::Delete { db, doc }),
        2 => (0..2usize).prop_map(|from| Op::Sync { from }),
    ]
}

fn winner(db: &Database, id: &str) -> Option<(Rev, bool)> {
    db.doc_info(id).unwrap().and_then(|i| i.winner())
}

fn edit(db: &Database, id: &str, body: Option<u8>) {
    let mut o = lounge_jvalue::Object::new();
    o.insert("_id".into(), JValue::Str(id.into()));
    if let Some((rev, deleted)) = winner(db, id) {
        if !deleted {
            o.insert("_rev".into(), JValue::Str(rev.to_string().into()));
        }
    }
    match body {
        Some(v) => {
            o.insert("v".into(), JValue::Int(v as i64));
        }
        None => {
            if !o.contains_key("_rev") {
                return; // nothing to delete
            }
            o.insert("_deleted".into(), JValue::Bool(true));
        }
    }
    let r = db
        .update_docs(
            vec![Doc::from_json(JValue::Object(o)).unwrap()],
            UpdateOptions::default(),
        )
        .unwrap();
    assert!(r[0].is_ok(), "{r:?}");
}

/// Sends every stored leaf of `from` to `to`, with its revision path.
fn sync(from: &Database, to: &Database) {
    let mut docs = Vec::new();
    for id in from.doc_ids().unwrap() {
        for leaf in from.doc_info(&id).unwrap().unwrap().leaves() {
            let o = OpenOptions {
                rev: Some(leaf.rev.clone()),
                revs: true,
                ..Default::default()
            };
            let Ok(body) = from.open_doc(&id, &o) else { continue };
            docs.push(Doc::from_json(JValue::Object(body)).unwrap());
        }
    }
    let r = to
        .update_docs(
            docs,
            UpdateOptions {
                new_edits: false,
                all_or_nothing: false,
            },
        )
        .unwrap();
    assert!(r.iter().all(|x| x.is_ok()), "{r:?}");
}

fn leaves(db: &Database, id: &str) -> BTreeSet<(String, bool)> {
    db.doc_info(id)
        .unwrap()
        .map(|i| i.leaves().into_iter().map(|l| (l.rev.to_string(), l.deleted)).collect())
        .unwrap_or_default()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(300))]

    #[test]
    fn replicas_converge(ops in proptest::collection::vec(op(), 1..40)) {
        let dbs = [Database::in_memory("a").unwrap(), Database::in_memory("b").unwrap()];
        for op in &ops {
            match op {
                Op::Edit { db, doc, value } => edit(&dbs[*db], &format!("d{doc}"), Some(*value)),
                Op::Delete { db, doc } => edit(&dbs[*db], &format!("d{doc}"), None),
                Op::Sync { from } => sync(&dbs[*from], &dbs[1 - from]),
            }
        }
        sync(&dbs[0], &dbs[1]);
        sync(&dbs[1], &dbs[0]);
        // a second round changes nothing
        let seqs = (dbs[0].info().unwrap().update_seq, dbs[1].info().unwrap().update_seq);
        sync(&dbs[0], &dbs[1]);
        sync(&dbs[1], &dbs[0]);
        prop_assert_eq!(seqs, (dbs[0].info().unwrap().update_seq, dbs[1].info().unwrap().update_seq));

        prop_assert_eq!(dbs[0].doc_ids().unwrap(), dbs[1].doc_ids().unwrap());
        for id in dbs[0].doc_ids().unwrap() {
            prop_assert_eq!(leaves(&dbs[0], &id), leaves(&dbs[1], &id), "{}", id);
            prop_assert_eq!(winner(&dbs[0], &id), winner(&dbs[1], &id));
            let get = |db: &Database| db.open_doc(&id, &OpenOptions::default()).ok().map(|o| serde_json::Value::from(&JValue::Object(o)));
            prop_assert_eq!(get(&dbs[0]), get(&dbs[1]));
        }
        let (i0, i1) = (dbs[0].info().unwrap(), dbs[1].info().unwrap());
        prop_assert_eq!((i0.doc_count, i0.doc_del_count), (i1.doc_count, i1.doc_del_count));
    }
}
