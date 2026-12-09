use std::time::Duration;

use lounge_js::{Error, Js};
use serde_json::json;

#[test]
fn map_emits() {
    let js = Js::with_defaults().unwrap();
    let a = js
        .compile("function(doc) { emit(doc.n, doc.s); if (doc.n > 1) emit([doc.n, 'x'], null); }")
        .unwrap();
    let b = js
        .compile("function(doc) { if (doc.n == 2) throw new Error('bad doc'); emit(doc._id); }")
        .unwrap();
    let r = js.map(&[a, b], r#"{"_id":"d","n":2,"s":"hi"}"#).unwrap();
    assert_eq!(
        r[0].as_ref().unwrap(),
        &vec![(json!(2), json!("hi")), (json!([2, "x"]), json!(null))]
    );
    assert_eq!(r[1].as_ref().unwrap_err(), "bad doc");
    let r = js.map(&[a, b], r#"{"_id":"e","n":1}"#).unwrap();
    assert_eq!(r[1].as_ref().unwrap(), &vec![(json!("e"), json!(null))]);
    // a document cannot leak between functions: it is sealed, as CouchDB seals it
    let m = js
        .compile("function(doc) { doc.n = 99; doc.o.x = 5; emit(doc.n, doc.o.x === undefined); }")
        .unwrap();
    let r = js.map(&[m, a], r#"{"n":1,"o":{}}"#).unwrap();
    assert_eq!(r[0].as_ref().unwrap()[0], (json!(1), json!(true)));
    assert_eq!(r[1].as_ref().unwrap()[0].0, json!(1));
    // sloppy mode, as in CouchDB: an undeclared variable is a global
    let g = js
        .compile("function(doc) { total = (doc.n || 0) + 1; emit(total); }")
        .unwrap();
    assert_eq!(js.map(&[g], r#"{"n":1}"#).unwrap()[0].as_ref().unwrap()[0].0, json!(2));
    assert!(matches!(js.compile("function(doc { emit(1) }"), Err(Error::Script(_))));
    assert!(matches!(js.compile("42"), Err(Error::Script(_))));
}

#[test]
fn reduce_and_helpers() {
    let js = Js::with_defaults().unwrap();
    let f = js
        .compile(
            "function(keys, values, rereduce) { if (rereduce) return sum(values) * 10; log('r'); return sum(values); }",
        )
        .unwrap();
    assert_eq!(
        js.reduce(f, &json!([[1, "a"], [2, "b"]]), &json!([3, 4]), false)
            .unwrap(),
        json!(7)
    );
    assert_eq!(js.reduce(f, &json!(null), &json!([7, 1]), true).unwrap(), json!(80));
    assert_eq!(js.take_logs(), ["r"]);
    assert!(js.take_logs().is_empty());
    let t = js
        .compile("function(k, v) { return [isArray(v), toJSON({a: 1})]; }")
        .unwrap();
    assert_eq!(
        js.reduce(t, &json!([]), &json!([]), false).unwrap(),
        json!([true, "{\"a\":1}"])
    );
}

#[test]
fn require_modules_from_the_design_doc() {
    let js = Js::with_defaults().unwrap();
    js.set_ddoc(
        &json!({"views": {"lib": {
            "util": "exports.twice = function(x) { return 2 * x; }; exports.k = require('./consts').k;",
            "consts": "exports.k = 21;"
        }}})
        .to_string(),
    )
    .unwrap();
    let f = js
        .compile("function(doc) { var u = require('views/lib/util'); emit(u.twice(u.k)); }")
        .unwrap();
    assert_eq!(js.map(&[f], "{}").unwrap()[0].as_ref().unwrap()[0].0, json!(42));
    let g = js.compile("function(doc) { require('views/lib/nope'); }").unwrap();
    assert!(js.map(&[g], "{}").unwrap()[0]
        .as_ref()
        .unwrap_err()
        .contains("not found"));
}

#[test]
fn validation_and_filters() {
    let js = Js::with_defaults().unwrap();
    let v = js
        .compile(
            r#"function(newDoc, oldDoc, userCtx, secObj) {
            if (!newDoc.author) throw({forbidden: 'needs an author'});
            if (userCtx.name !== newDoc.author) throw({unauthorized: 'not you'});
            if (newDoc.boom) throw new Error('boom');
        }"#,
        )
        .unwrap();
    let u = r#"{"name":"bob","roles":[]}"#;
    assert_eq!(
        js.validate(v, "{}", "null", u, "{}"),
        Err(Error::Forbidden("needs an author".into()))
    );
    assert_eq!(
        js.validate(v, r#"{"author":"al"}"#, "null", u, "{}"),
        Err(Error::Unauthorized("not you".into()))
    );
    assert_eq!(js.validate(v, r#"{"author":"bob"}"#, "null", u, "{}"), Ok(()));
    assert!(matches!(
        js.validate(v, r#"{"author":"bob","boom":1}"#, "null", u, "{}"),
        Err(Error::Script(_))
    ));
    let f = js
        .compile("function(doc, req) { return doc.type === req.query.type; }")
        .unwrap();
    assert!(js.filter(f, r#"{"type":"a"}"#, r#"{"query":{"type":"a"}}"#).unwrap());
    assert!(!js.filter(f, r#"{"type":"b"}"#, r#"{"query":{"type":"a"}}"#).unwrap());
}

#[test]
fn limits() {
    let js = Js::new(16 << 20, Duration::from_millis(200)).unwrap();
    let spin = js.compile("function(doc) { while (true) {} }").unwrap();
    let t0 = std::time::Instant::now();
    assert_eq!(js.map(&[spin], "{}").map(|_| ()), Err(Error::Timeout));
    assert!(t0.elapsed() < Duration::from_secs(3));
    // the context still works afterwards
    let ok = js.compile("function(doc) { emit(1); }").unwrap();
    assert!(js.map(&[ok], "{}").unwrap()[0].is_ok());
    let hog = js
        .compile("function(doc) { var a = []; while (true) a.push(new Array(100000).join('x')); }")
        .unwrap();
    assert!(js.map(&[hog], "{}").is_err() || js.map(&[hog], "{}").unwrap()[0].is_err());
}
