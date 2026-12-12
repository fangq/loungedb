//! `scan_docs_raw` reads each live document's winner, as reading them one by one does.

use lounge_db::{Database, Doc, OpenOptions, UpdateOptions};
use lounge_jvalue::JValue;
use lounge_revtree::Rev;

fn j(t: &str) -> JValue {
    serde_json::from_str::<JValue>(t).unwrap()
}

fn put(db: &Database, t: &str, new_edits: bool) -> Rev {
    db.update_docs(
        vec![Doc::from_json(j(t)).unwrap()],
        UpdateOptions {
            new_edits,
            all_or_nothing: false,
        },
    )
    .unwrap()
    .remove(0)
    .unwrap()
}

#[test]
fn scans_match_reads() {
    let db = Database::in_memory("s").unwrap();
    // ids of many lengths (some past 127 bytes, whose length takes two bytes in a body key),
    // more than a chunk of them
    let mut ids: Vec<String> = Vec::new();
    for n in 0..300usize {
        let len = [1, 2, 5, 8, 8, 8, 31, 127, 128, 200][n % 10];
        let mut id = format!("{n:03}");
        while id.len() < len {
            id.push((b'a' + (n % 26) as u8) as char);
        }
        id.truncate(len.max(3));
        ids.push(id);
    }
    ids.sort();
    ids.dedup();
    for (n, id) in ids.iter().enumerate() {
        let mut rev = put(&db, &format!(r#"{{"_id":"{id}","n":{n}}}"#), true);
        // older revisions keep their bodies until compaction
        for v in 0..n % 4 {
            rev = put(
                &db,
                &format!(r#"{{"_id":"{id}","_rev":"{rev}","n":{n},"v":{v}}}"#),
                true,
            );
        }
        match n % 7 {
            // a conflict
            3 => {
                put(
                    &db,
                    &format!(r#"{{"_id":"{id}","_rev":"1-ffff","n":{n},"c":true}}"#),
                    false,
                );
            }
            // deleted
            5 => {
                put(
                    &db,
                    &format!(r#"{{"_id":"{id}","_rev":"{rev}","_deleted":true}}"#),
                    true,
                );
            }
            _ => {}
        }
    }
    let want: Vec<(String, String, Vec<u8>)> = ids
        .iter()
        .filter_map(|id| {
            let doc = db.open_doc(id, &OpenOptions::default()).ok()?;
            let rev = doc.get("_rev").and_then(JValue::as_str).unwrap().to_string();
            Some((id.clone(), rev, db.raw_fields(id).unwrap().unwrap()))
        })
        .collect();
    assert!(want.len() > 200);
    for descending in [false, true] {
        for stop in [usize::MAX, 0, 1, 63, 64, 65, 130] {
            let mut got = Vec::new();
            db.scan_docs_raw(None, None, descending, &mut |id, rev, fields| {
                got.push((id, rev.to_string(), fields.bytes().unwrap().to_vec()));
                got.len() <= stop
            })
            .unwrap();
            let mut w = want.clone();
            if descending {
                w.reverse();
            }
            w.truncate(stop.saturating_add(1));
            assert_eq!(got, w, "descending {descending}, stop {stop}");
        }
    }
    // a range
    let (a, b) = (&want[40].0, &want[180].0);
    let mut got = Vec::new();
    db.scan_docs_raw(Some(a), Some((b, false)), false, &mut |id, _, _| {
        got.push(id);
        true
    })
    .unwrap();
    let w: Vec<String> = want[40..180].iter().map(|x| x.0.clone()).collect();
    assert_eq!(got, w);
}
