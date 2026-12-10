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
    let r1 = put(&db, json!({"_id":"d","_attachments":{"foo.txt":{"content_type":"application/x-test","data":b64("This is a base64 encoded text")}}}))
        .unwrap();
    let d = get(&db, "d", OpenOptions::default());
    // the stub, with the md5 of the data as digest
    assert_eq!(
        d["_attachments"]["foo.txt"],
        json!({"content_type":"application/x-test","revpos":1,"digest":"md5-aEI7pOYCRBLTRQvvqYrrJQ==","length":29,"stub":true})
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
        "bar.txt":{"content_type":"application/x-test","data":b64("bar")}}}),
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
    // the database file and its value log, where the attachment data is
    let before = lounge_storage::disk_size(&path);
    assert!(
        lounge_storage::log_files(&path).len() == 1,
        "the data went to the value log"
    );
    db.compact().unwrap();
    let after = lounge_storage::disk_size(&path);
    assert!(
        after + (2 << 20) < before,
        "the attachment's 3 MiB are freed: {before} -> {after}"
    );
    drop(db);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn compressible_types_are_stored_gzip_encoded() {
    use lounge_db::AttCompression;
    let db = Database::in_memory("t").unwrap();
    let text = "This is a base64 encoded text, ".repeat(40);
    put(
        &db,
        json!({"_id":"d","_attachments":{
            "a.txt":{"content_type":"text/plain; charset=utf-8","data":b64(&text)},
            "b.bin":{"content_type":"image/png","data":b64("raw")}
        }}),
    )
    .unwrap();
    let a = db.attachment("d", None, "a.txt").unwrap();
    let raw = db.attachment_raw(&a).unwrap();
    assert!(a.gzip && a.encoded_length == raw.len() as u64 && raw.len() < text.len());
    assert_eq!(a.length, text.len() as u64);
    // the digest is the stored (encoded) bytes', as CouchDB's is
    let md5: [u8; 16] = <md5::Md5 as md5::Digest>::digest(&raw).into();
    assert_eq!(a.digest, md5);
    assert_eq!(db.attachment_data(&a, None).unwrap(), text.as_bytes());
    assert_eq!(db.attachment_data(&a, Some((5, 7))).unwrap(), b"is");
    let b = db.attachment("d", None, "b.bin").unwrap();
    assert!(!b.gzip && b.encoded_length == 3);
    // the encoding is told only with att_encoding_info; inline data is decoded
    let plain = get(&db, "d", OpenOptions::default());
    assert!(plain["_attachments"]["a.txt"].get("encoding").is_none());
    let info = get(
        &db,
        "d",
        OpenOptions {
            att_encoding_info: true,
            attachments: true,
            ..Default::default()
        },
    );
    assert_eq!(info["_attachments"]["a.txt"]["encoding"], "gzip");
    assert_eq!(info["_attachments"]["a.txt"]["encoded_length"], raw.len());
    assert_eq!(info["_attachments"]["a.txt"]["data"], b64(&text));
    assert!(info["_attachments"]["b.bin"].get("encoding").is_none());
    // a stub keeps the encoded attachment as it is
    let rev = plain["_rev"].as_str().unwrap();
    put(
        &db,
        json!({"_id":"d","_rev":rev,"x":1,"_attachments":{"a.txt":{"stub":true},"b.bin":{"stub":true}}}),
    )
    .unwrap();
    assert_eq!(db.attachment("d", None, "a.txt").unwrap(), a);
    // data that comes encoded (a replication's) is kept, with the sender's digest
    let z = db.attachment_raw(&a).unwrap();
    let mut d = doc(
        json!({"_id":"e","_attachments":{"z.txt":{"follows":true,"content_type":"text/plain","encoding":"gzip","length":text.len()}}}),
    );
    d.atts[0].data = lounge_db::AttData::Inline(z.clone());
    db.update_docs(vec![d], UpdateOptions::default())
        .unwrap()
        .remove(0)
        .unwrap();
    let e = db.attachment("e", None, "z.txt").unwrap();
    assert!(e.gzip && e.length == text.len() as u64);
    assert_eq!(db.attachment_raw(&e).unwrap(), z);
    // bad gzip data is refused
    let mut bad = doc(json!({"_id":"f","_attachments":{"z.txt":{"follows":true,"encoding":"gzip"}}}));
    bad.atts[0].data = lounge_db::AttData::Inline(b"not gzip".to_vec());
    assert!(db
        .update_docs(vec![bad], UpdateOptions::default())
        .unwrap()
        .remove(0)
        .is_err());
    // a digest given with inline data is not read (couch_att:inline_from_json): the stored
    // data's is kept, as clients send the old digest with new data
    put(
        &db,
        json!({"_id":"g","_attachments":{"t.txt":{"content_type":"text/plain","data":b64("hi"),"digest":"md5-AAAAAAAAAAAAAAAAAAAAAA=="}}}),
    )
    .unwrap();
    let g = db.attachment("g", None, "t.txt").unwrap();
    let md5: [u8; 16] = <md5::Md5 as md5::Digest>::digest(db.attachment_raw(&g).unwrap()).into();
    assert_eq!(g.digest, md5);
    // compression off: stored as it comes
    db.set_att_compression(AttCompression::from_settings(Some("0"), None));
    put(
        &db,
        json!({"_id":"h","_attachments":{"t.txt":{"content_type":"text/plain","data":b64("hello")}}}),
    )
    .unwrap();
    assert!(!db.attachment("h", None, "t.txt").unwrap().gzip);
    // only the listed types
    db.set_att_compression(AttCompression::from_settings(
        Some("5"),
        Some("application/x-*, text/csv"),
    ));
    put(
        &db,
        json!({"_id":"i","_attachments":{
            "t.txt":{"content_type":"text/plain","data":b64("hello")},
            "c.csv":{"content_type":"TEXT/CSV","data":b64("a,b")},
            "x.x":{"content_type":"application/x-thing","data":b64("x")}
        }}),
    )
    .unwrap();
    let gz = |n: &str| db.attachment("i", None, n).unwrap().gzip;
    assert_eq!((gz("t.txt"), gz("c.csv"), gz("x.x")), (false, true, true));
}

#[test]
fn compression_settings() {
    use lounge_db::AttCompression;
    let d = AttCompression::default();
    assert!(d.compressible("text/html") && d.compressible("application/json; charset=utf-8"));
    assert!(!d.compressible("application/octet-stream") && !d.compressible("image/png"));
    let c = AttCompression::from_settings(Some(" 12 "), Some(" , text/x-* , "));
    assert_eq!((c.level, c.types.clone()), (9, vec!["text/x-*".to_string()]));
    assert!(c.compressible("text/x-log") && !c.compressible("text/"));
    assert_eq!(AttCompression::from_settings(Some("junk"), None), d);
}

/// Found by PouchDB's tests, which know CouchDB's digests: gzip-stored attachments are the
/// bytes CouchDB's zlib makes (level 8, its gzip header), so their digests agree.
#[test]
fn gzip_digests_are_couchdbs() {
    let db = Database::in_memory("z").unwrap();
    let big: String = (0..20000u32)
        .map(|i| format!("line {i} of some text {}\n", i * 7919 % 1000))
        .collect();
    put(
        &db,
        json!({"_id":"d","_attachments":{
            "small.txt":{"content_type":"text/plain","data":b64("This is a base64 encoded text")},
            "big.txt":{"content_type":"text/plain","data":b64(&big)}
        }}),
    )
    .unwrap();
    let digest = |name: &str| {
        let a = db.attachment("d", None, name).unwrap();
        format!("md5-{}", STANDARD.encode(a.digest))
    };
    // what CouchDB 3 (and C zlib: compressobj(8, DEFLATED, 31)) gives
    assert_eq!(digest("small.txt"), "md5-qUUYqS41RhwF0TrCsTAxFg==");
    assert_eq!(digest("big.txt"), "md5-DddDzdw5rhA45JzrF9QE3g==");
}

#[test]
fn compaction_runs_while_documents_change() {
    // writers replace documents and their attachments while compactions run; afterwards every
    // document reads with its last attachment, also after the file is opened again
    let dir = std::env::temp_dir().join(format!("lounge-atts-online-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("a.redb");
    let db = std::sync::Arc::new(Database::open("a", &path).unwrap());
    let data = |d: usize, v: usize| -> String {
        let mut x = (d * 7919 + v * 104729) as u64 | 1;
        let bytes: Vec<u8> = (0..20_000)
            .map(|_| {
                x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                (x >> 56) as u8
            })
            .collect();
        STANDARD.encode(bytes)
    };
    for d in 0..40 {
        put(
            &db,
            json!({"_id": format!("d{d}"), "_attachments": {"a": {"data": data(d, 0)}}}),
        )
        .unwrap();
    }
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writers: Vec<_> = (0..2)
        .map(|t| {
            let (db, stop) = (db.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut last = std::collections::HashMap::new();
                let mut v = 0;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) || v < 30 {
                    v += 1;
                    let d = t * 20 + v % 20;
                    let id = format!("d{d}");
                    let rev = db.get_doc(&id, None).unwrap().rev().unwrap().to_string();
                    put(
                        &db,
                        json!({"_id": id, "_rev": rev, "v": v, "_attachments": {"a": {"data": data(d, v)}}}),
                    )
                    .unwrap();
                    last.insert(d, v);
                }
                last
            })
        })
        .collect();
    for _ in 0..5 {
        db.compact().unwrap();
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut last: std::collections::HashMap<usize, usize> = (0..40).map(|d| (d, 0)).collect();
    for w in writers {
        last.extend(w.join().unwrap());
    }
    db.compact().unwrap();
    let check = |db: &Database| {
        for (d, v) in &last {
            let doc = get(
                db,
                &format!("d{d}"),
                OpenOptions {
                    attachments: true,
                    ..Default::default()
                },
            );
            assert_eq!(doc["_attachments"]["a"]["data"], json!(data(*d, *v)), "d{d}");
        }
    };
    check(&db);
    // what compaction left: the data in use, not much more
    let (file, active) = db.sizes().unwrap();
    assert!(file < active * 2, "{file} on disk for {active} in use");
    drop(db);
    let db = Database::open("a", &path).unwrap();
    check(&db);
    drop(db);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn active_counts_the_leaves_when_attachments_change_in_part() {
    // a 3 MiB attachment (three chunks) changed in its first MiB ten times: the other chunks
    // are shared, and what is active stays about one copy, as CouchDB counts its leaves
    let db = Database::in_memory("t").unwrap();
    let mut x = 7u64;
    let mut data: Vec<u8> = (0..3 << 20)
        .map(|_| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (x >> 56) as u8
        })
        .collect();
    let mut rev: Option<String> = None;
    for i in 0..10u8 {
        data[1000] = i;
        let mut d = json!({"_id": "d", "_attachments": {"a": {"content_type": "application/octet-stream", "data": STANDARD.encode(&data)}}});
        if let Some(r) = &rev {
            d["_rev"] = json!(r);
        }
        rev = Some(put(&db, d).unwrap().to_string());
    }
    let (_, active) = db.sizes().unwrap();
    assert!((3 << 20..4 << 20).contains(&active), "active {active}");
    db.compact().unwrap();
    let (_, after) = db.sizes().unwrap();
    assert!((3 << 20..4 << 20).contains(&after), "after compaction {after}");
}

#[test]
fn active_stays_right_when_a_revision_is_replaced_during_compaction() {
    // compaction drops what was stale when it began; a revision replaced while it runs stays
    // stored, and counted stale, until the next one
    let db = Database::in_memory("t").unwrap();
    let noise = |seed: u64| {
        let mut x = seed | 1;
        let b: Vec<u8> = (0..300_000)
            .map(|_| {
                x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                (x >> 56) as u8
            })
            .collect();
        STANDARD.encode(b)
    };
    let att = |seed: u64| json!({"a": {"content_type": "application/octet-stream", "data": noise(seed)}});
    let r1 = put(&db, json!({"_id": "d", "_attachments": att(10)})).unwrap();
    let r2 = put(
        &db,
        json!({"_id": "d", "_rev": r1.to_string(), "_attachments": att(20)}),
    )
    .unwrap();
    let mut replaced = false;
    db.compact_with(&mut |phase, done, total| {
        if phase == "revisions" && done == total && !replaced {
            replaced = true;
            put(
                &db,
                json!({"_id": "d", "_rev": r2.to_string(), "_attachments": att(30)}),
            )
            .unwrap();
        }
    })
    .unwrap();
    assert!(replaced);
    let (_, active) = db.sizes().unwrap();
    assert!((300_000..400_000).contains(&active), "active {active}");
    let d = get(
        &db,
        "d",
        OpenOptions {
            attachments: true,
            ..Default::default()
        },
    );
    assert_eq!(d["_attachments"]["a"]["data"], json!(noise(30)));
    // the next compaction drops the revision replaced during the last
    db.compact().unwrap();
    let (file, active) = db.sizes().unwrap();
    assert!((300_000..400_000).contains(&active), "active {active}");
    assert!(file < 2 * active, "{file} for {active}");
}
