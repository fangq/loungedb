//! Remote shards through the loopback (every call and answer through bytes): attachments,
//! N-D array payloads, `_local` documents, errors and validators cross as they are.

use std::sync::Arc;

use lounge_db::{Database, Doc, Error, OpenOptions, UpdateOptions};
use lounge_fabric::{Db, Loopback, Remote, Shard};
use lounge_jvalue::JValue;

fn j(t: &str) -> JValue {
    serde_json::from_str::<serde_json::Value>(t).unwrap().into()
}

/// Two shards, both remote.
fn remote() -> Db {
    let rpc = Arc::new(Loopback::default());
    let shards = lounge_fabric::ranges(2)
        .into_iter()
        .map(|r| {
            let range = lounge_fabric::range_name(r);
            rpc.hold("r", &range, Arc::new(Database::in_memory("r").unwrap()));
            Shard::Remote(Remote {
                db: "r".into(),
                range,
                node: "n2".into(),
                rpc: rpc.clone(),
            })
        })
        .collect();
    Db::with_shards("r", shards).unwrap()
}

#[test]
fn attachments_payloads_and_local_documents() {
    let db = remote();
    let text = "hello world, ".repeat(50);
    let doc = Doc::from_json(j(&format!(
        r#"{{"_id":"a","_attachments":{{"t.txt":{{"content_type":"text/plain","data":"{}"}}}},
            "arr":{{"_ArrayType_":"double","_ArraySize_":[2,2],"_ArrayData_":[1,2,3,4]}}}}"#,
        base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &text)
    )))
    .unwrap();
    let r = db
        .update_docs(vec![doc], UpdateOptions::default())
        .unwrap()
        .remove(0)
        .unwrap();
    assert_eq!(r.pos, 1);
    let a = db.attachment("a", None, "t.txt").unwrap();
    assert!(a.gzip, "stored gzip-encoded on the remote shard");
    assert_eq!(db.attachment_data("a", &a, None).unwrap(), text.as_bytes());
    assert_eq!(db.attachment_data("a", &a, Some((6, 11))).unwrap(), b"world");
    assert_eq!(db.attachment_raw("a", &a).unwrap().len() as u64, a.encoded_length);
    // the document with its attachment data, and its array rendered as JData
    let d = db
        .open_doc(
            "a",
            &OpenOptions {
                attachments: true,
                revs: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(d["_attachments"].get("t.txt").and_then(|t| t.get("data")).is_some());
    assert_eq!(d.get("_revisions").and_then(|r| r.get("start")), Some(&JValue::Int(1)));
    let mut v = db
        .get_path("a", None, &[lounge_bjdata::Step::Key("arr")])
        .unwrap()
        .unwrap();
    db.render_value("a", &mut v, false).unwrap();
    assert!(v.get("_ArrayType_").is_some(), "{v:?}");
    // an update with a stub keeps the attachment
    let mut cur = db.get_doc("a", None).unwrap();
    cur.revs.ids.truncate(1);
    for a in &mut cur.atts {
        a.data = lounge_db::AttData::Stub;
    }
    cur.body.insert("x".into(), JValue::Int(1));
    let r2 = db
        .update_docs(vec![cur], UpdateOptions::default())
        .unwrap()
        .remove(0)
        .unwrap();
    assert_eq!(r2.pos, 2);
    assert_eq!(db.attachment("a", None, "t.txt").unwrap().revpos, 1);
    // _local documents
    let l = Doc::from_json(j(r#"{"_id":"_local/x","v":1}"#)).unwrap();
    assert_eq!(db.put_local(&l).unwrap().to_string(), "0-1");
    assert_eq!(db.get_local("_local/x").unwrap()["v"], JValue::Int(1));
}

#[test]
fn errors_and_validators_cross() {
    let db = remote();
    // a conflict, a missing document, a bad id: the same errors as from a local shard
    let put = |t: &str| db.update_docs(vec![Doc::from_json(j(t)).unwrap()], UpdateOptions::default());
    put(r#"{"_id":"c"}"#).unwrap().remove(0).unwrap();
    assert!(matches!(put(r#"{"_id":"c"}"#).unwrap().remove(0), Err(Error::Conflict)));
    assert!(matches!(db.get_doc("nope", None), Err(Error::NotFound("missing"))));
    // a validator that cannot be sent is refused, not skipped
    struct Local;
    impl lounge_db::Validator for Local {
        fn validate(&self, _: &Doc, _: Option<&Doc>) -> Result<(), Error> {
            Ok(())
        }
    }
    let r = db.update_docs_with(
        vec![Doc::from_json(j(r#"{"_id":"v"}"#)).unwrap()],
        UpdateOptions::default(),
        &Local,
    );
    assert!(r.is_err());
    // a shard nobody holds: unavailable
    let lost = Db::with_shards(
        "gone",
        vec![Shard::Remote(Remote {
            db: "gone".into(),
            range: "00000000-ffffffff".into(),
            node: "n9".into(),
            rpc: Arc::new(Loopback::default()),
        })],
    )
    .unwrap();
    assert!(matches!(lost.info(), Err(Error::Unavailable(_))));
}

#[test]
fn errors_of_other_kinds_keep_their_name_and_status() {
    use lounge_fabric::wire;
    let e = Error::from_parts_status(500, "os_process_error", "timed out");
    let back = wire::error_of(&wire::decode(&wire::encode(&wire::error(&e)).unwrap()).unwrap());
    assert_eq!(
        (back.status(), back.error(), back.reason()),
        (500, "os_process_error", "timed out".to_string())
    );
    let c = wire::error_of(&wire::error(&Error::Conflict));
    assert!(matches!(c, Error::Conflict));
    let q = Error::from_parts_status(400, "query_parse_error", "bad");
    assert_eq!((q.status(), q.error()), (400, "query_parse_error"));
}
