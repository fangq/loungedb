//! Views, after CouchDB's view_collation_test, reduce_test, view_update_seq_test and the
//! basics of couch_mrview.

use lounge_db::{Database, Doc, UpdateOptions};
use lounge_jvalue::{JValue, Object};
use lounge_views::{result_json, Update, ViewIndex, ViewQuery, ViewResult};
use serde_json::{json, Value};

fn j(v: Value) -> JValue {
    v.into()
}

fn put(db: &Database, v: Value) -> String {
    let d = Doc::from_json(j(v)).unwrap();
    db.update_docs(vec![d], UpdateOptions::default())
        .unwrap()
        .remove(0)
        .unwrap()
        .to_string()
}

fn ddoc(views: Value) -> ViewIndex {
    let d = j(json!({"_id": "_design/t", "views": views}));
    ViewIndex::from_ddoc("_design/t", d.as_object().unwrap())
        .unwrap()
        .unwrap()
}

fn rows(ix: &ViewIndex, db: &Database, view: &str, q: &ViewQuery) -> Value {
    serde_json::Value::from(&result_json(&ix.query(db, view, q).unwrap(), false))
}

fn keys(v: &Value) -> Vec<Value> {
    v["rows"].as_array().unwrap().iter().map(|r| r["key"].clone()).collect()
}

fn ids(v: &Value) -> Vec<String> {
    v["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap().to_string())
        .collect()
}

fn setup() -> (Database, ViewIndex) {
    let db = Database::in_memory("v").unwrap();
    for i in 0..10 {
        put(
            &db,
            json!({"_id": format!("d{i}"), "n": i, "tag": if i % 2 == 0 { "even" } else { "odd" }}),
        );
    }
    let ix = ddoc(json!({
        "by_n": {"map": "function(doc) { if (doc.n !== undefined) emit(doc.n, doc.n * 10); }", "reduce": "_sum"},
        "by_tag": {"map": "function(doc) { emit([doc.tag, doc.n], 1); }", "reduce": "_count"},
        "plain": {"map": "function(doc) { emit(doc._id, null); }"}
    }));
    (db, ix)
}

#[test]
fn map_queries() {
    let (db, ix) = setup();
    let q = |f: &dyn Fn(&mut ViewQuery)| {
        let mut q = ViewQuery {
            reduce: Some(false),
            ..Default::default()
        };
        f(&mut q);
        q
    };
    let all = rows(&ix, &db, "by_n", &q(&|_| {}));
    assert_eq!(all["total_rows"], 10);
    assert_eq!(keys(&all), (0..10).map(|i| json!(i)).collect::<Vec<_>>());
    assert_eq!(all["rows"][3]["value"], 30);
    let r = rows(
        &ix,
        &db,
        "by_n",
        &q(&|q| {
            q.start_key = Some(j(json!(3)));
            q.end_key = Some(j(json!(6)));
        }),
    );
    assert_eq!(keys(&r), [json!(3), json!(4), json!(5), json!(6)]);
    assert_eq!(r["offset"], 3);
    let r = rows(
        &ix,
        &db,
        "by_n",
        &q(&|q| {
            q.start_key = Some(j(json!(3)));
            q.end_key = Some(j(json!(6)));
            q.inclusive_end = false;
        }),
    );
    assert_eq!(keys(&r), [json!(3), json!(4), json!(5)]);
    let r = rows(
        &ix,
        &db,
        "by_n",
        &q(&|q| {
            q.descending = true;
            q.start_key = Some(j(json!(6)));
            q.end_key = Some(j(json!(3)));
        }),
    );
    assert_eq!(keys(&r), [json!(6), json!(5), json!(4), json!(3)]);
    assert_eq!(r["offset"], 3, "descending: 9, 8, 7 come before");
    let r = rows(
        &ix,
        &db,
        "by_n",
        &q(&|q| {
            q.descending = true;
            q.start_key = Some(j(json!(6)));
            q.end_key = Some(j(json!(3)));
            q.inclusive_end = false;
        }),
    );
    assert_eq!(keys(&r), [json!(6), json!(5), json!(4)]);
    let r = rows(
        &ix,
        &db,
        "by_n",
        &q(&|q| {
            q.skip = 2;
            q.limit = Some(3);
        }),
    );
    assert_eq!(keys(&r), [json!(2), json!(3), json!(4)]);
    let r = rows(
        &ix,
        &db,
        "by_n",
        &q(&|q| q.keys = Some(vec![j(json!(7)), j(json!(1)), j(json!(42))])),
    );
    assert_eq!(keys(&r), [json!(7), json!(1)]);
    // array keys with start/end ranges: all the odd ones
    let r = rows(
        &ix,
        &db,
        "by_tag",
        &q(&|q| {
            q.start_key = Some(j(json!(["odd"])));
            q.end_key = Some(j(json!(["odd", {}])));
        }),
    );
    assert_eq!(ids(&r), ["d1", "d3", "d5", "d7", "d9"]);
    let r = rows(
        &ix,
        &db,
        "by_n",
        &q(&|q| {
            q.include_docs = true;
            q.limit = Some(1);
        }),
    );
    assert_eq!(r["rows"][0]["doc"]["_id"], "d0");
}

#[test]
fn reduce_queries() {
    let (db, ix) = setup();
    let r = rows(&ix, &db, "by_n", &ViewQuery::default());
    assert_eq!(r["rows"], json!([{"key": null, "value": 450}]));
    let r = rows(
        &ix,
        &db,
        "by_n",
        &ViewQuery {
            start_key: Some(j(json!(2))),
            end_key: Some(j(json!(4))),
            ..Default::default()
        },
    );
    assert_eq!(r["rows"][0]["value"], 90);
    let r = rows(
        &ix,
        &db,
        "by_tag",
        &ViewQuery {
            group_level: Some(1),
            ..Default::default()
        },
    );
    assert_eq!(
        r["rows"],
        json!([{"key": ["even"], "value": 5}, {"key": ["odd"], "value": 5}])
    );
    let r = rows(
        &ix,
        &db,
        "by_tag",
        &ViewQuery {
            group: true,
            limit: Some(2),
            skip: 1,
            ..Default::default()
        },
    );
    assert_eq!(keys(&r), [json!(["even", 2]), json!(["even", 4])]);
    let r = rows(
        &ix,
        &db,
        "by_n",
        &ViewQuery {
            keys: Some(vec![j(json!(3)), j(json!(3)), j(json!(8))]),
            group: true,
            ..Default::default()
        },
    );
    assert_eq!(
        r["rows"],
        json!([{"key": 3, "value": 30}, {"key": 3, "value": 30}, {"key": 8, "value": 80}])
    );
    // errors
    assert!(ix
        .query(
            &db,
            "plain",
            &ViewQuery {
                reduce: Some(true),
                ..Default::default()
            }
        )
        .is_err());
    assert!(ix
        .query(
            &db,
            "by_n",
            &ViewQuery {
                include_docs: true,
                ..Default::default()
            }
        )
        .is_err());
    assert!(ix.query(&db, "nope", &ViewQuery::default()).is_err());
    let e = ix
        .query(
            &db,
            "plain",
            &ViewQuery {
                group: true,
                ..Default::default()
            },
        )
        .unwrap_err();
    assert_eq!(e.parts().0, 400);
}

#[test]
fn js_reduce_with_rereduce() {
    let db = Database::in_memory("v").unwrap();
    let docs: Vec<Doc> = (0..2500)
        .map(|i| Doc::from_json(j(json!({"_id": format!("{i:05}"), "k": i % 3}))).unwrap())
        .collect();
    db.update_docs(docs, UpdateOptions::default()).unwrap();
    let ix = ddoc(json!({"v": {
        "map": "function(doc) { emit(doc.k, 1); }",
        "reduce": "function(keys, values, rereduce) { return sum(values); }"
    }}));
    let r = rows(&ix, &db, "v", &ViewQuery::default());
    assert_eq!(r["rows"][0]["value"], 2500, "reduced in chunks, then rereduced");
    let r = rows(
        &ix,
        &db,
        "v",
        &ViewQuery {
            group: true,
            ..Default::default()
        },
    );
    assert_eq!(
        r["rows"],
        json!([{"key": 0, "value": 834}, {"key": 1, "value": 833}, {"key": 2, "value": 833}])
    );
    let stats = ddoc(
        json!({"s": {"map": "function(doc) { emit(null, doc.k); }", "reduce": "_stats"},
                            "d": {"map": "function(doc) { emit(doc.k, null); }", "reduce": "_approx_count_distinct"}}),
    );
    let r = rows(&stats, &db, "s", &ViewQuery::default());
    assert_eq!(
        r["rows"][0]["value"],
        json!({"sum": 2499, "count": 2500, "min": 0, "max": 2, "sumsqr": 4165})
    );
    assert_eq!(rows(&stats, &db, "d", &ViewQuery::default())["rows"][0]["value"], 3);
}

#[test]
fn incremental_updates() {
    let (db, ix) = setup();
    let q = ViewQuery {
        reduce: Some(false),
        ..Default::default()
    };
    assert_eq!(rows(&ix, &db, "by_n", &q)["total_rows"], 10);
    // change, delete, add
    let d3 = db.get_doc("d3", None).unwrap();
    put(
        &db,
        json!({"_id": "d3", "_rev": d3.rev().unwrap().to_string(), "n": 30}),
    );
    let d4 = db.get_doc("d4", None).unwrap();
    put(
        &db,
        json!({"_id": "d4", "_rev": d4.rev().unwrap().to_string(), "_deleted": true}),
    );
    put(&db, json!({"_id": "new", "n": -1}));
    // stale: still the old rows
    let stale = rows(
        &ix,
        &db,
        "by_n",
        &ViewQuery {
            update: Update::False,
            ..q.clone()
        },
    );
    assert_eq!(stale["total_rows"], 10);
    let r = rows(&ix, &db, "by_n", &q);
    assert_eq!(r["total_rows"], 10);
    assert_eq!(keys(&r), [-1, 0, 1, 2, 5, 6, 7, 8, 9, 30].map(|i| json!(i)));
    // a purged document leaves
    let rev = db.get_doc("new", None).unwrap().rev().unwrap();
    db.purge(&[("new".into(), vec![rev])]).unwrap();
    assert_eq!(rows(&ix, &db, "by_n", &q)["total_rows"], 9);
    // a document emitting several rows, two with the same key
    put(&db, json!({"_id": "multi"}));
    let ix2 = ddoc(
        json!({"m": {"map": "function(doc) { if (doc._id == 'multi') { emit('a', 1); emit('a', 2); emit('b', 3); } }"}}),
    );
    let r = rows(&ix2, &db, "m", &ViewQuery::default());
    assert_eq!(
        r["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["value"].clone())
            .collect::<Vec<_>>(),
        [json!(1), json!(2), json!(3)]
    );
}

#[test]
fn collation_and_docid_ranges() {
    let db = Database::in_memory("v").unwrap();
    let values = [
        json!(null),
        json!(false),
        json!(true),
        json!(1),
        json!(2),
        json!(3.0),
        json!(4),
        json!("a"),
        json!("A"),
        json!("aa"),
        json!("b"),
        json!("B"),
        json!(["a"]),
        json!(["b", "c"]),
        json!({"a": 1}),
        json!({"b": 2, "a": 1}),
    ];
    for (i, v) in values.iter().enumerate() {
        put(&db, json!({"_id": format!("{i:02}"), "foo": v}));
    }
    let ix = ddoc(json!({"foo": {"map": "function(doc) { emit(doc.foo, null); }"}}));
    // keys pass through JavaScript, where 3.0 is 3 (as in CouchDB)
    let mut want = values.to_vec();
    want[5] = json!(3);
    let r = rows(&ix, &db, "foo", &ViewQuery::default());
    assert_eq!(keys(&r), want, "CouchDB's collation order");
    let r = rows(
        &ix,
        &db,
        "foo",
        &ViewQuery {
            descending: true,
            ..Default::default()
        },
    );
    assert_eq!(keys(&r), want.iter().rev().cloned().collect::<Vec<_>>());
    // raw collation
    let raw = ViewIndex::from_ddoc("_design/r", j(json!({"views": {"foo": {"map": "function(doc) { emit(doc.foo, null); }"}}, "options": {"collation": "raw"}})).as_object().unwrap())
        .unwrap()
        .unwrap();
    let r = rows(&raw, &db, "foo", &ViewQuery::default());
    let k = keys(&r);
    assert_eq!(k[0], json!(1), "numbers first in raw collation");
    assert_eq!(k.last().unwrap(), &json!("b"));
    // the same key in several documents: startkey_docid / endkey_docid
    for id in ["x1", "x2", "x3", "x4"] {
        put(&db, json!({"_id": id, "foo": "same"}));
    }
    let r = rows(
        &ix,
        &db,
        "foo",
        &ViewQuery {
            start_key: Some(j(json!("same"))),
            start_docid: Some("x2".into()),
            end_key: Some(j(json!("same"))),
            end_docid: Some("x3".into()),
            ..Default::default()
        },
    );
    assert_eq!(ids(&r), ["x2", "x3"]);
    let r = rows(
        &ix,
        &db,
        "foo",
        &ViewQuery {
            descending: true,
            start_key: Some(j(json!("same"))),
            start_docid: Some("x3".into()),
            end_key: Some(j(json!("same"))),
            end_docid: Some("x1".into()),
            inclusive_end: false,
            ..Default::default()
        },
    );
    assert_eq!(ids(&r), ["x3", "x2"]);
}

#[test]
fn signatures_cleanup_and_linked_docs() {
    let (db, ix) = setup();
    ix.update(&db).unwrap();
    put(
        &db,
        json!({"_id": "_design/t", "views": {"plain": {"map": "function(doc) { emit(doc._id, null); }"}}}),
    );
    // a changed ddoc is another index; the old one is cleaned up
    let mut changed = ix.clone();
    changed.sig[0] ^= 1;
    assert_eq!(
        lounge_views::cleanup(&db).unwrap(),
        1,
        "by_n/by_tag/plain index is not the stored ddoc's"
    );
    assert_eq!(ix.meta(&db).unwrap().seq, 0);
    // linked documents
    put(&db, json!({"_id": "link", "to": "d2"}));
    let lix = ddoc(json!({"l": {"map": "function(doc) { if (doc.to) emit(null, {_id: doc.to}); }"}}));
    let r = rows(
        &lix,
        &db,
        "l",
        &ViewQuery {
            include_docs: true,
            ..Default::default()
        },
    );
    assert_eq!(r["rows"][0]["doc"]["_id"], "d2");
    // design documents are left out unless include_design
    let o: Object =
        j(json!({"views": {"v": {"map": "function(doc) { emit(doc._id); }"}}, "options": {"include_design": true}}))
            .as_object()
            .unwrap()
            .clone();
    let inc = ViewIndex::from_ddoc("_design/i", &o).unwrap().unwrap();
    let r = rows(
        &inc,
        &db,
        "v",
        &ViewQuery {
            start_key: Some(j(json!("_design/"))),
            end_key: Some(j(json!("_design0"))),
            ..Default::default()
        },
    );
    assert!(!ids(&r).is_empty());
    assert!(matches!(
        ix.query(&db, "plain", &ViewQuery::default()).unwrap(),
        ViewResult::Map { .. }
    ));
    let info = lounge_views::info(&ix, &db).unwrap();
    assert_eq!(info.get("signature").unwrap().as_str().unwrap().len(), 32);
}
