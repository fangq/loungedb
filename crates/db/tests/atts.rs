//! Attachments: inline data, stubs, revpos, atts_since, replicated documents, re-creation,
//! gzip-encoded data and compaction (after CouchDB's attachments_test.exs and couch_att).

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use lounge_db::{Database, Doc, Error, OpenOptions, UpdateOptions};
use lounge_jvalue::JValue;
use lounge_revtree::Rev;
use serde_json::{json, Value};

fn doc(v: Value) -> Doc {
    Doc::from_json(v.into()).unwrap()
}

fn put(db: &Database, v: Value) -> Result<Rev, Error> {
    db.update_docs(vec![doc(v)], UpdateOptions::default())
        .unwrap()
        .remove(0)
}

fn replicate(db: &Database, v: Value) -> Result<Rev, Error> {
    db.update_docs(
        vec![doc(v)],
        UpdateOptions {
            new_edits: false,
            all_or_nothing: false,
        },
    )
    .unwrap()
    .remove(0)
}

fn get(db: &Database, id: &str, o: OpenOptions) -> Value {
    serde_json::Value::from(&JValue::Object(db.open_doc(id, &o).unwrap()))
}

fn b64(s: &str) -> String {
    STANDARD.encode(s)
}

#[test]
fn inline_stub_and_data() {
    let db = Database::in_memory("t").unwrap();
    let r1 = put(&db, json!({"_id":"d","_attachments":{"foo.txt":{"content_type":"text/plain","data":b64("This is a base64 encoded text")}}}))
        .unwrap();
    let d = get(&db, "d", OpenOptions::default());
    // the stub, with the md5 of the data as digest
    assert_eq!(
        d["_attachments"]["foo.txt"],
        json!({"content_type":"text/plain","revpos":1,"digest":"md5-aEI7pOYCRBLTRQvvqYrrJQ==","length":29,"stub":true})
    );
    let d = get(
        &db,
        "d",
        OpenOptions {
            attachments: true,
            ..Default::default()
        },
    );
    assert_eq!(
        d["_attachments"]["foo.txt"]["data"],
        b64("This is a base64 encoded text")
    );
    let a = db.attachment("d", None, "foo.txt").unwrap();
    assert_eq!(db.attachment_data(&a, None).unwrap(), b"This is a base64 encoded text");
    assert_eq!(db.attachment_data(&a, Some((5, 7))).unwrap(), b"is");

    // a stub keeps it (revpos 1); new data gets the new revpos
    let r2 = put(
        &db,
        json!({"_id":"d","_rev":r1.to_string(),"_attachments":{
        "foo.txt":{"stub":true},
        "bar.txt":{"content_type":"text/plain","data":b64("bar")}}}),
    )
    .unwrap();
    let d = get(&db, "d", OpenOptions::default());
    assert_eq!(d["_attachments"]["foo.txt"]["revpos"], 1);
    assert_eq!(d["_attachments"]["bar.txt"]["revpos"], 2);
    // atts_since=[r1]: only what changed after it carries data
    let d = get(
        &db,
        "d",
        OpenOptions {
            atts_since: Some(vec![r1.clone()]),
            ..Default::default()
        },
    );
    assert_eq!(d["_attachments"]["foo.txt"]["stub"], true);
    assert_eq!(d["_attachments"]["bar.txt"]["data"], b64("bar"));
    // ... and follows instead of data, for multipart responses
    let d = get(
        &db,
        "d",
        OpenOptions {
            atts_since: Some(vec![r1.clone()]),
            att_follows: true,
            ..Default::default()
        },
    );
    assert_eq!(d["_attachments"]["bar.txt"]["follows"], true);
    // the old revision still has only foo.txt
    let d = get(
        &db,
        "d",
        OpenOptions {
            rev: Some(r1.clone()),
            ..Default::default()
        },
    );
    assert_eq!(d["_attachments"].as_object().unwrap().len(), 1);
    // leaving _attachments out drops them
    put(&db, json!({"_id":"d","_rev":r2.to_string(),"x":1})).unwrap();
    assert!(get(&db, "d", OpenOptions::default()).get("_attachments").is_none());
}

#[test]
fn stubs_must_match() {
    let db = Database::in_memory("t").unwrap();
    // a stub on a new document
    let e = put(&db, json!({"_id":"d","_attachments":{"a":{"stub":true}}})).unwrap_err();
    assert_eq!((e.error(), e.status()), ("missing_stub", 412));
    assert_eq!(e.reason(), "Invalid attachment stub in d for a");
    let r1 = put(&db, json!({"_id":"d","_attachments":{"a":{"data":b64("x")}}})).unwrap();
    // an unknown name, or the wrong revpos
    assert!(matches!(
        put(
            &db,
            json!({"_id":"d","_rev":r1.to_string(),"_attachments":{"b":{"stub":true}}})
        ),
        Err(Error::MissingStub(_))
    ));
    assert!(matches!(
        put(
            &db,
            json!({"_id":"d","_rev":r1.to_string(),"_attachments":{"a":{"stub":true,"revpos":7}}})
        ),
        Err(Error::MissingStub(_))
    ));
    assert!(put(
        &db,
        json!({"_id":"d","_rev":r1.to_string(),"_attachments":{"a":{"stub":true,"revpos":1}}})
    )
    .is_ok());
    // follows without the data
    assert!(matches!(
        put(&db, json!({"_id":"e","_attachments":{"a":{"follows":true,"length":3}}})),
        Err(Error::BadRequest(_))
    ));
}

#[test]
fn replicated_attachments() {
    let db = Database::in_memory("t").unwrap();
    // revpos and digest as given
    replicate(&db, json!({"_id":"d","_revisions":{"start":1,"ids":["a"]},
        "_attachments":{"f":{"content_type":"x/y","revpos":1,"digest":"md5-AAAAAAAAAAAAAAAAAAAAAA==","data":b64("one")}}}))
    .unwrap();
    // a later revision with a stub resolves against the stored ancestor
    replicate(
        &db,
        json!({"_id":"d","_revisions":{"start":3,"ids":["c","b","a"]},
        "_attachments":{"f":{"stub":true,"revpos":1},"g":{"revpos":3,"data":b64("three")}}}),
    )
    .unwrap();
    let d = get(
        &db,
        "d",
        OpenOptions {
            attachments: true,
            ..Default::default()
        },
    );
    assert_eq!(d["_rev"], "3-c");
    assert_eq!(d["_attachments"]["f"]["digest"], "md5-AAAAAAAAAAAAAAAAAAAAAA==");
    assert_eq!(d["_attachments"]["f"]["data"], b64("one"));
    assert_eq!(d["_attachments"]["g"]["revpos"], 3);
    // a stub with no stored ancestor
    let e = replicate(
        &db,
        json!({"_id":"z","_revisions":{"start":2,"ids":["b","a"]},"_attachments":{"f":{"stub":true}}}),
    )
    .unwrap_err();
    assert_eq!(e.error(), "missing_stub");
}

#[test]
fn gzip_encoded_data_is_stored_decoded() {
    use std::io::Write;
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(b"hello hello hello").unwrap();
    let encoded = gz.finish().unwrap();
    let db = Database::in_memory("t").unwrap();
    let mut d = doc(json!({"_id":"d","_revisions":{"start":1,"ids":["a"]},
        "_attachments":{"t":{"follows":true,"content_type":"text/plain","revpos":1,"length":17,"encoding":"gzip","encoded_length":encoded.len()}}}));
    d.atts[0].data = lounge_db::AttData::Inline(encoded);
    db.update_docs(
        vec![d],
        UpdateOptions {
            new_edits: false,
            all_or_nothing: false,
        },
    )
    .unwrap()
    .remove(0)
    .unwrap();
    let a = db.attachment("d", None, "t").unwrap();
    assert_eq!(db.attachment_data(&a, None).unwrap(), b"hello hello hello");
    assert_eq!(a.length, 17);
}

#[test]
fn recreated_documents_renumber_new_attachments() {
    let db = Database::in_memory("t").unwrap();
    let r1 = put(&db, json!({"_id":"d"})).unwrap();
    put(&db, json!({"_id":"d","_rev":r1.to_string(),"_deleted":true})).unwrap();
    let r3 = put(&db, json!({"_id":"d","_attachments":{"a":{"data":b64("x")}}})).unwrap();
    assert_eq!(r3.pos, 3);
    assert_eq!(get(&db, "d", OpenOptions::default())["_attachments"]["a"]["revpos"], 3);
}

#[test]
fn compaction_frees_attachment_data() {
    let dir = std::env::temp_dir().join(format!("lounge-atts-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("a.redb");
    let db = Database::open("a", &path).unwrap();
    // incompressible, so that compression at rest does not hide what compaction frees
    let mut x = 1u64;
    let noise: Vec<u8> = (0..3 << 20)
        .map(|_| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (x >> 56) as u8
        })
        .collect();
    let big = STANDARD.encode(noise);
    let r1 = put(&db, json!({"_id":"d","_attachments":{"big":{"data":big}}})).unwrap();
    // the same data in another document is stored once
    put(&db, json!({"_id":"e","_attachments":{"same":{"data":big}}})).unwrap();
    let e = db.get_doc("e", None).unwrap();
    put(&db, json!({"_id":"e","_rev":e.rev().unwrap().to_string(),"gone":true})).unwrap();
    put(&db, json!({"_id":"d","_rev":r1.to_string()})).unwrap();
    let before = std::fs::metadata(&path).unwrap().len();
    db.compact().unwrap();
    let after = std::fs::metadata(&path).unwrap().len();
    assert!(
        after + (2 << 20) < before,
        "the attachment's 3 MiB are freed: {before} -> {after}"
    );
    drop(db);
    std::fs::remove_dir_all(&dir).ok();
}
