//! Documents read as JSON text are the text of the documents read as values.

use lounge_db::{Database, Doc, OpenOptions, OpenRevs, UpdateOptions};
use lounge_jvalue::JValue;
use lounge_revtree::Rev;

fn j(t: &str) -> JValue {
    serde_json::from_str::<JValue>(t).unwrap()
}

fn update(db: &Database, t: &str, new_edits: bool) -> Rev {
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

fn options() -> Vec<OpenOptions> {
    let mut out = Vec::new();
    for bits in 0..64u32 {
        let on = |b: u32| bits & (1 << b) != 0;
        out.push(OpenOptions {
            revs: on(0),
            revs_info: on(1),
            conflicts: on(2),
            deleted_conflicts: on(3),
            local_seq: on(4),
            attachments: on(5),
            ..Default::default()
        });
    }
    out
}

fn text(v: Result<lounge_jvalue::Object, lounge_db::Error>) -> Result<String, String> {
    v.map(|o| JValue::Object(o).to_json_string()).map_err(|e| e.to_string())
}

#[test]
fn texts_match_values() {
    let db = Database::in_memory("t").unwrap();
    db.set_revs_limit(3).unwrap();
    update(
        &db,
        r#"{"_id":"plain","n":1,"f":0.1,"big":12345678901234567890123,"s":"é \" \n","a":[1,[2,{}],null],"o":{"x":true}}"#,
        true,
    );
    update(&db, r#"{"_id":"empty"}"#, true);
    let mut r = update(&db, r#"{"_id":"long","v":0}"#, true);
    let long_first = r.clone();
    for v in 1..6 {
        r = update(&db, &format!(r#"{{"_id":"long","_rev":"{r}","v":{v}}}"#), true);
    }
    let del = update(&db, r#"{"_id":"gone","v":1}"#, true);
    let del = update(
        &db,
        &format!(r#"{{"_id":"gone","_rev":"{del}","_deleted":true}}"#),
        true,
    );
    update(&db, r#"{"_id":"c","_rev":"1-aaaa","v":1}"#, false);
    update(&db, r#"{"_id":"c","_rev":"1-bbbb","v":2}"#, false);
    update(&db, r#"{"_id":"c","_rev":"1-cccc","_deleted":true}"#, false);
    update(
        &db,
        r#"{"_id":"att","_attachments":{"a.txt":{"content_type":"text/plain","data":"aGVsbG8="}}}"#,
        true,
    );
    update(
        &db,
        r#"{"_id":"nd","m":{"_ArrayType_":"double","_ArraySize_":[2,2],"_ArrayData_":[1,2,3,4]}}"#,
        true,
    );
    let zip = format!(
        r#"{{"_id":"zip","m":{{"_ArrayType_":"uint8","_ArraySize_":[3000],"_ArrayZipType_":"zlib","_ArrayZipSize_":[3000],"_ArrayZipData_":"{}"}}}}"#,
        "QUFB".repeat(1000)
    );
    update(&db, &zip, true);
    let ids = ["plain", "empty", "long", "gone", "c", "att", "nd", "zip", "nope"];
    // each document's last revision (deleted or not), read alone: the path read without the tree
    let lasts: Vec<Option<Rev>> = ids
        .iter()
        .map(|id| match *id {
            "gone" => Some(del.clone()),
            _ => db
                .open_doc(id, &OpenOptions::default())
                .ok()
                .and_then(|d| d.get("_rev").and_then(JValue::as_str).map(|r| Rev::parse(r).unwrap())),
        })
        .collect();
    for o in options() {
        for (n, id) in ids.into_iter().enumerate() {
            let mut revs = vec![None];
            if id == "gone" {
                revs.push(Some(del.clone()));
            }
            if id == "c" {
                revs.push(Some(Rev::parse("1-aaaa").unwrap()));
                revs.push(Some(Rev::parse("1-cccc").unwrap()));
                revs.push(Some(Rev::parse("1-dddd").unwrap()));
            }
            for rev in revs {
                let o = OpenOptions { rev, ..o.clone() };
                let t = db.open_doc_text(id, &o).map(|t| String::from_utf8(t.json).unwrap());
                assert_eq!(t.map_err(|e| e.to_string()), text(db.open_doc(id, &o)), "{id} {o:?}");
            }
            for (which, latest) in [
                (OpenRevs::All, false),
                (
                    OpenRevs::Revs(vec![Rev::parse("1-aaaa").unwrap(), Rev::parse("9-ffff").unwrap()]),
                    false,
                ),
                (OpenRevs::Revs(vec![Rev::parse("1-bbbb").unwrap()]), true),
            ]
            .into_iter()
            .chain(lasts[n].iter().flat_map(|l| {
                [
                    (OpenRevs::Revs(vec![l.clone()]), false),
                    (OpenRevs::Revs(vec![l.clone()]), true),
                ]
            }))
            .chain((id == "long").then(|| (OpenRevs::Revs(vec![long_first.clone()]), true)))
            {
                let by_value: Vec<Result<String, Rev>> = db
                    .open_revs(id, &which, latest, &o)
                    .unwrap()
                    .into_iter()
                    .map(|r| r.map(|d| JValue::Object(d).to_json_string()))
                    .collect();
                let by_text: Vec<Result<String, Rev>> = db
                    .open_revs_text(id, &which, latest, &o)
                    .unwrap()
                    .into_iter()
                    .map(|r| r.map(|t| String::from_utf8(t).unwrap()))
                    .collect();
                assert_eq!(by_text, by_value, "{id} {which:?} {o:?}");
                // and in a batch
                let batch = db
                    .open_revs_texts(&[(id.to_string(), which.clone())], latest, &o)
                    .unwrap()
                    .remove(0);
                let batch: Vec<Result<String, Rev>> = batch
                    .into_iter()
                    .map(|r| r.map(|t| String::from_utf8(t).unwrap()))
                    .collect();
                assert_eq!(batch, by_value, "{id} {which:?} {o:?} batch");
            }
        }
    }
    let list: Vec<(String, Option<Rev>)> = ids.iter().map(|i| (i.to_string(), None)).collect();
    let by_text: Vec<Option<String>> = db
        .open_docs_text(&list, &OpenOptions::default())
        .unwrap()
        .into_iter()
        .map(|t| t.ok().map(|t| String::from_utf8(t).unwrap()))
        .collect();
    let by_value: Vec<Option<String>> = db
        .open_docs(&list, &OpenOptions::default())
        .unwrap()
        .into_iter()
        .map(|d| d.ok().map(|d| JValue::Object(d).to_json_string()))
        .collect();
    assert_eq!(by_text, by_value);
}
