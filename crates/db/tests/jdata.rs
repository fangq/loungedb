//! JData array payloads stored apart: exact round trips (real jdaiconv output included),
//! small bodies, tiles shared between revisions, compaction, and replication.

use std::path::Path;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use lounge_db::{jdata, Database, Doc, OpenOptions, UpdateOptions};
use lounge_jvalue::JValue;
use serde_json::{json, Value};

fn put(db: &Database, v: &Value) -> lounge_revtree::Rev {
    let doc = Doc::from_json(v.clone().into()).unwrap();
    db.update_docs(vec![doc], UpdateOptions::default())
        .unwrap()
        .remove(0)
        .unwrap()
}

fn get(db: &Database, id: &str) -> Value {
    serde_json::Value::from(&JValue::Object(db.open_doc(id, &OpenOptions::default()).unwrap()))
}

/// Strips _rev for comparison with what was written (keeping member order: serde_json's
/// `remove` would swap the last member into its place).
fn body(mut v: Value) -> Value {
    v.as_object_mut().unwrap().shift_remove("_rev");
    v
}

/// Equal as text, member order included (`Value` equality ignores order).
fn same(a: &Value, b: &Value) {
    assert_eq!(serde_json::to_string(a).unwrap(), serde_json::to_string(b).unwrap());
}

/// Pseudo-random bytes (a fixed LCG), incompressible like real compressed tiles.
fn noise(n: usize, seed: u64) -> Vec<u8> {
    let mut x = seed;
    (0..n)
        .map(|_| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (x >> 56) as u8
        })
        .collect()
}

fn tiles(n: usize, size: usize, seed: u64) -> Vec<Value> {
    (0..n)
        .map(|i| Value::String(STANDARD.encode(noise(size, seed + i as u64))))
        .collect()
}

fn leaf_size(db: &Database, id: &str) -> u64 {
    db.doc_info(id).unwrap().unwrap().leaf_size()
}

#[test]
fn jdai_documents_read_back_exactly() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/jdata");
    let db = Database::in_memory("t").unwrap();
    for f in ["vol_zlib_chunks.json", "vol_zstd_chunks.json", "vol_zlib_single.json"] {
        let text = std::fs::read_to_string(dir.join(f)).unwrap();
        let v: Value = serde_json::from_str(&text).unwrap();
        let id = f.trim_end_matches(".json");
        let mut v2 = v.clone();
        v2["_id"] = json!(id);
        put(&db, &v2);
        let back = body(get(&db, id));
        same(&back, &v2);
        // and the body keeps only the annotations
        assert!(leaf_size(&db, id) < 1000, "{f}: {}", leaf_size(&db, id));
    }
}

#[test]
fn what_stays_in_the_body() {
    let db = Database::in_memory("t").unwrap();
    let big = STANDARD.encode(noise(4000, 1));
    // base64 with a line break: decodable by some, not canonical
    let unpadded = format!("{}\n{}", &big[..76], &big[76..]);
    let doc = json!({
        "_id": "d",
        // a JData array: stored apart
        "a": {"_ArrayType_": "uint8", "_ArraySize_": [4000], "_ArrayZipType_": "zlib", "_ArrayZipData_": big},
        // not JData (no _ArrayType_), not canonical, too small, or mixed: all stay as they are
        "b": {"_ArraySize_": [4000], "_ArrayZipData_": big},
        "c": {"_ArrayType_": "uint8", "_ArraySize_": [1], "_ArrayZipData_": unpadded},
        "d": {"_ArrayType_": "uint8", "_ArraySize_": [3], "_ArrayZipData_": "AAEC"},
        "e": {"_ArrayType_": "uint8", "_ArraySize_": [2], "_ArrayZipData_": [big, 7]},
        "nested": [{"deeper": {"_ArrayType_": "single", "_ArraySize_": [1000], "_ArrayZipData_": [big]}}]
    });
    put(&db, &doc);
    same(&body(get(&db, "d")), &doc);
    let size = leaf_size(&db, "d");
    // a and nested moved out (two 5.3 KB strings); b, c, e stay (three more)
    assert!(size > 3 * 5000 && size < 4 * 5000, "{size}");
    assert_eq!(jdata::payload_len(&doc.clone().into()), 2 * big.len());
}

#[test]
fn revisions_share_unchanged_tiles() {
    let dir = std::env::temp_dir().join(format!("lounge-jdata-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("j.redb");
    let db = Database::open("j", &path).unwrap();
    let mut t = tiles(8, 256 << 10, 100);
    let mut doc = json!({"_id":"vol","vol":{"_ArrayType_":"uint8","_ArraySize_":[128,128,128],
        "_ArrayZipType_":"zlib","_ArrayChunks_":[64,64,64],"_ArrayZipData_":t.clone()}});
    let r1 = put(&db, &doc);
    let after_first = std::fs::metadata(&path).unwrap().len();
    // change one tile of eight
    t[3] = Value::String(STANDARD.encode(noise(256 << 10, 999)));
    doc["vol"]["_ArrayZipData_"] = Value::Array(t.clone());
    doc["_rev"] = json!(r1.to_string());
    put(&db, &doc);
    let after_second = std::fs::metadata(&path).unwrap().len();
    assert!(
        after_second - after_first < 3 * (256 << 10),
        "one changed tile costs about one tile: {after_first} -> {after_second}"
    );
    doc.as_object_mut().unwrap().shift_remove("_rev");
    same(&body(get(&db, "vol")), &doc);
    // the old revision still reads back whole until compaction ...
    let old = db
        .open_doc(
            "vol",
            &OpenOptions {
                rev: Some(r1.clone()),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        serde_json::Value::from(&JValue::Object(old))["vol"]["_ArrayZipData_"][3],
        tiles(8, 256 << 10, 100)[3]
    );
    // ... which frees its own tile and keeps the shared ones
    db.compact().unwrap();
    same(&body(get(&db, "vol")), &doc);
    assert!(std::fs::metadata(&path).unwrap().len() < after_second);
    drop(db);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn replicated_documents_keep_their_form() {
    // what open_revs sends goes into another database unchanged, as replication does
    let a = Database::in_memory("a").unwrap();
    let b = Database::in_memory("b").unwrap();
    let doc = json!({"_id":"d","x":{"_ArrayType_":"double","_ArraySize_":[2],"_ArrayZipType_":"zstd","_ArrayZipData_":tiles(3, 1000, 7)}});
    put(&a, &doc);
    let sent = a
        .open_doc(
            "d",
            &OpenOptions {
                revs: true,
                ..Default::default()
            },
        )
        .unwrap();
    let d = Doc::from_json(JValue::Object(sent)).unwrap();
    b.update_docs(
        vec![d],
        UpdateOptions {
            new_edits: false,
            all_or_nothing: false,
        },
    )
    .unwrap()
    .remove(0)
    .unwrap();
    same(&get(&a, "d"), &get(&b, "d"));
    // and reading it back as a Doc and writing it again (as standalone attachment requests do)
    let again = a.get_doc("d", None).unwrap();
    a.update_docs(vec![again], UpdateOptions::default())
        .unwrap()
        .remove(0)
        .unwrap();
    let mut want = doc.clone();
    want["_id"] = json!("d");
    same(&body(get(&a, "d")), &want);
}

#[test]
fn typed_arrays_render_as_jdai_writes_jdata_json() {
    let out = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/bjdata/out");
    let typed = lounge_bjdata::decode(&std::fs::read(out.join("typed.bjd")).unwrap()).unwrap();
    let want: Value = serde_json::from_slice(&std::fs::read(out.join("typed.jdata.json")).unwrap()).unwrap();
    let db = Database::in_memory("t").unwrap();
    let mut o = typed.as_object().unwrap().clone();
    o.insert("_id".into(), JValue::Str("typed".into()));
    let doc = Doc::from_json(JValue::Object(o)).unwrap();
    db.update_docs(vec![doc], UpdateOptions::default())
        .unwrap()
        .remove(0)
        .unwrap();
    let mut got = body(get(&db, "typed"));
    got.as_object_mut().unwrap().shift_remove("_id");
    same(&got, &want);
}

#[test]
fn active_counts_the_leaves_when_tiles_change() {
    // an array of 8 tiles of 100 KB, one tile replaced in each of ten revisions: what is
    // active stays one revision's data, as CouchDB counts its leaves
    let db = Database::in_memory("t").unwrap();
    let mut tiles: Vec<String> = (0..8).map(|t| STANDARD.encode(noise(100_000, t + 1))).collect();
    let mut rev: Option<String> = None;
    for i in 0..10u64 {
        tiles[0] = STANDARD.encode(noise(100_000, 100 + i));
        let mut d = json!({"_id": "vol", "vol": {"_ArrayType_": "uint8", "_ArraySize_": [800_000],
            "_ArrayChunks_": [100_000], "_ArrayZipType_": "zlib", "_ArrayZipData_": tiles}});
        if let Some(r) = &rev {
            d["_rev"] = json!(r);
        }
        rev = Some(put(&db, &d).to_string());
    }
    let (_, active) = db.sizes().unwrap();
    assert!((800_000..1_000_000).contains(&active), "active {active}");
    db.compact().unwrap();
    let (_, after) = db.sizes().unwrap();
    assert!((800_000..1_000_000).contains(&after), "after compaction {after}");
}
