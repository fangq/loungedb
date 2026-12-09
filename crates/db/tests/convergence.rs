//! Two databases edit the same documents apart, then replicate both ways (each leaf sent with
//! its full `_revisions`, `new_edits=false`, as the replicator does). They must end up with the
//! same leaves, the same winner and the same winning body.

use std::collections::BTreeSet;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use lounge_db::{ChangesStyle, Database, Doc, OpenOptions, OpenRevs, UpdateOptions};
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
            // keep the winner's attachments (as stubs); every third edit adds or replaces one
            let mut atts = lounge_jvalue::Object::new();
            if o.contains_key("_rev") {
                for a in db.get_doc(id, None).unwrap().atts {
                    let stub: lounge_jvalue::Object = [("stub".into(), JValue::Bool(true))].into_iter().collect();
                    atts.insert(a.name.as_str().into(), JValue::Object(stub));
                }
            }
            if v % 3 == 0 {
                let data: lounge_jvalue::Object =
                    [("data".into(), JValue::Str(STANDARD.encode(format!("data {v}")).into()))]
                        .into_iter()
                        .collect();
                atts.insert(format!("a{}", v % 2).into(), JValue::Object(data));
            }
            if !atts.is_empty() {
                o.insert("_attachments".into(), JValue::Object(atts));
            }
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

/// Replicates as CouchDB's replicator does: the changes of `from` (every leaf), the revisions
/// `to` lacks (`revs_diff`), those revisions with their paths (`open_revs`, `revs=true`), then
/// a replicated write.
fn sync(from: &Database, to: &Database) {
    let mut changes = Vec::new();
    from.changes(0, false, ChangesStyle::AllDocs, &mut |c| {
        changes.push((c.id, c.revs));
        true
    })
    .unwrap();
    let mut docs = Vec::new();
    for (id, revs) in changes {
        let diff = to.revs_diff(&id, &revs).unwrap();
        if diff.missing.is_empty() {
            continue;
        }
        // as the replicator asks: data only for attachments newer than what the target has
        let o = OpenOptions {
            revs: true,
            atts_since: Some(diff.possible_ancestors.clone()),
            ..Default::default()
        };
        for got in from.open_revs(&id, &OpenRevs::Revs(diff.missing), false, &o).unwrap() {
            docs.push(Doc::from_json(JValue::Object(got.expect("a listed leaf is stored"))).unwrap());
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
            let all = OpenOptions { attachments: true, ..Default::default() };
            let get = |db: &Database| db.open_doc(&id, &all).ok().map(|o| serde_json::Value::from(&JValue::Object(o)));
            prop_assert_eq!(get(&dbs[0]), get(&dbs[1]));
        }
        let (i0, i1) = (dbs[0].info().unwrap(), dbs[1].info().unwrap());
        prop_assert_eq!((i0.doc_count, i0.doc_del_count), (i1.doc_count, i1.doc_del_count));
    }
}
