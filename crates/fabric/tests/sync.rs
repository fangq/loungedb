//! Internal replication between copies of a shard: copies that took different writes
//! (conflicting edits of one document included) end with the same revision trees.

use lounge_db::{Database, Doc, OpenOptions, OpenRevs, UpdateOptions};
use lounge_fabric::sync::{checkpoint, save_checkpoint, sync};
use lounge_fabric::Shard;
use lounge_jvalue::JValue;

fn j(t: &str) -> JValue {
    serde_json::from_str::<serde_json::Value>(t).unwrap().into()
}

fn put(s: &Shard, t: &str) -> lounge_revtree::Rev {
    s.update_docs_with(
        vec![Doc::from_json(j(t)).unwrap()],
        UpdateOptions::default(),
        &lounge_db::NoValidation,
    )
    .unwrap()
    .remove(0)
    .unwrap()
}

/// Every document's tree and bodies, as JSON, for comparing copies.
fn state(s: &Shard) -> Vec<serde_json::Value> {
    let Shard::Local(d) = s else { panic!() };
    let mut out = Vec::new();
    for id in d.doc_ids().unwrap() {
        let leaves = s
            .open_revs(
                &id,
                &OpenRevs::All,
                false,
                &OpenOptions {
                    revs: true,
                    attachments: true,
                    ..Default::default()
                },
            )
            .unwrap();
        for l in leaves {
            out.push(serde_json::Value::from(&JValue::Object(l.unwrap())));
        }
    }
    out.sort_by_key(|v| v.to_string());
    out
}

#[test]
fn copies_converge() {
    let a = Shard::Local(Database::in_memory("s").unwrap());
    let b = Shard::Local(Database::in_memory("s").unwrap());
    // what both took
    let r1 = put(&a, r#"{"_id":"both","v":1}"#);
    sync(&a, &b, 0).unwrap();
    // then each its own: an edit of "both" on each side (a conflict), and documents of its own
    put(&a, &format!(r#"{{"_id":"both","_rev":"{r1}","v":"a"}}"#));
    put(&b, &format!(r#"{{"_id":"both","_rev":"{r1}","v":"b"}}"#));
    for i in 0..250 {
        put(&a, &format!(r#"{{"_id":"a{i:03}","n":{i}}}"#));
    }
    put(
        &a,
        r#"{"_id":"att","_attachments":{"t.txt":{"content_type":"text/plain","data":"aGVsbG8gaGVsbG8gaGVsbG8="}}}"#,
    );
    let rg = put(&b, r#"{"_id":"gone","v":1}"#);
    put(&b, &format!(r#"{{"_id":"gone","_rev":"{rg}","_deleted":true}}"#));
    // a checkpoint where the first sync ended
    let since = checkpoint(&a, "b");
    assert_eq!(since, 0);
    let ab = sync(&a, &b, since).unwrap();
    assert_eq!(ab.sent, 252, "{ab:?}");
    save_checkpoint(&a, "b", ab.seq).unwrap();
    assert_eq!(checkpoint(&a, "b"), ab.seq);
    let ba = sync(&b, &a, 0).unwrap();
    assert!(ba.sent >= 2, "{ba:?}");
    assert_eq!(state(&a), state(&b));
    // the conflict is on both, with the same winner
    let w = |s: &Shard| {
        s.open_doc(
            "both",
            &OpenOptions {
                conflicts: true,
                ..Default::default()
            },
        )
        .unwrap()
    };
    assert_eq!(w(&a), w(&b));
    assert_eq!(w(&a)["_conflicts"].as_array().map(|c| c.len()), Some(1));
    // the attachment's bytes and digest came along
    let at = |s: &Shard| s.attachment("att", None, "t.txt").unwrap();
    assert_eq!(at(&a).digest, at(&b).digest);
    assert_eq!(b_data(&b, &at(&b)), b"hello hello hello");
    // nothing new: nothing sent, and from the checkpoint nothing looked at
    assert_eq!(sync(&a, &b, 0).unwrap().sent, 0);
    // from the checkpoint: the two revisions a got from b are looked at, none is sent back
    let again = sync(&a, &b, ab.seq).unwrap();
    assert_eq!((again.seen, again.sent), (2, 0));
    // the checkpoint is no _local document users see
    let db = lounge_fabric::Db::with_copies("s", vec![vec![a]]).unwrap();
    assert!(db.local_docs(&Default::default()).unwrap().rows.is_empty());
}

fn b_data(s: &Shard, a: &lounge_db::StoredAtt) -> Vec<u8> {
    s.attachment_data(a, None).unwrap()
}
