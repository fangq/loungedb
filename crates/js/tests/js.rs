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

#[test]
fn shows_and_lists_as_render_js_runs_them() {
    let js = Js::with_defaults().unwrap();
    js.set_ddoc(r#"{"lib":{"m":"exports.x = 'X';"}}"#).unwrap();
    // a show: a string is the body; provides picks by Accept, registerType adds a type
    let plain = js
        .compile("function(doc, req) { return doc ? doc.name : 'none'; }")
        .unwrap();
    let r = js
        .show(plain, r#"{"name":"tom"}"#, r#"{"headers":{},"path":[]}"#)
        .unwrap();
    assert_eq!(r["body"], "tom");
    let prov = js
        .compile(
            "function(doc, req) { registerType('foo', 'application/x-foo');
               provides('html', function() { return 'H' + require('lib/m').x; });
               provides('foo', function() { return 'F'; }); }",
        )
        .unwrap();
    let r = js
        .show(prov, "null", r#"{"headers":{"Accept":"application/x-foo"},"path":[]}"#)
        .unwrap();
    assert_eq!(
        (r["body"].as_str(), r["headers"]["Content-Type"].as_str()),
        (Some("F"), Some("application/x-foo"))
    );
    let r = js
        .show(prov, "null", r#"{"headers":{"Accept":"text/html"},"path":[]}"#)
        .unwrap();
    assert_eq!(r["body"], "HX");
    let err = js
        .show(prov, "null", r#"{"headers":{"Accept":"text/monkeys"},"path":[]}"#)
        .unwrap_err();
    assert!(matches!(err, lounge_js::Error::Thrown(e, _) if e == "not_acceptable"));
    // a missing document on a document's path is not found
    let err = js
        .show(
            plain_throw(&js),
            "null",
            r#"{"headers":{},"path":["db","_design","d","_show","s","id"]}"#,
        )
        .unwrap_err();
    assert!(matches!(err, lounge_js::Error::Thrown(e, _) if e == "not_found"));
    // a list: rows by getRow, text by send and return; a start() after getRow() but before
    // any text still sets the response
    let list = js
        .compile(
            "function(head, req) { var r; getRow(); start({code: 400, headers: {'X-H': 'h'}});
               send('n=' + head.total_rows + ';'); while (r = getRow()) send(r.key); return '.'; }",
        )
        .unwrap();
    let (start, body) = js
        .list(
            list,
            r#"{"total_rows":3}"#,
            r#"[{"key":"a"},{"key":"b"},{"key":"c"}]"#,
            r#"{"headers":{}}"#,
        )
        .unwrap();
    assert_eq!(body, "n=3;bc.");
    assert_eq!(
        (start["code"].as_u64(), start["headers"]["X-H"].as_str()),
        (Some(400), Some("h"))
    );
}

fn plain_throw(js: &Js) -> lounge_js::FnId {
    js.compile("function(doc, req) { return doc.name; }").unwrap()
}

/// A large document's members parsed only when read, and only once; the document behaves as
/// a whole one (keys, stringify, `in`, sealed).
#[test]
fn lazy_documents() {
    use lounge_js::{Js, Member};
    use std::cell::Cell;
    use std::rc::Rc;
    let js = Js::with_defaults().unwrap();
    let reads = Rc::new(Cell::new(0u32));
    let members = |reads: &Rc<Cell<u32>>| -> Vec<(String, Member)> {
        [
            ("_id", r#""d1""#),
            ("meta", r#"{"Name":"x","n":[1,2]}"#),
            ("big", r#"{"huge":[1,2,3]}"#),
        ]
        .into_iter()
        .map(|(k, v)| {
            let r = reads.clone();
            let v = v.to_string();
            let m: Member = Box::new(move || {
                r.set(r.get() + 1);
                v.clone()
            });
            (k.to_string(), m)
        })
        .collect()
    };
    let one = js
        .compile("function(doc){ emit(doc.meta.Name, doc.meta.n[1]); emit(doc._id, doc.meta.n.length); }")
        .unwrap();
    let r = js.map_lazy(&[one], members(&reads)).unwrap();
    let rows = r[0].as_ref().unwrap();
    assert_eq!(rows[0], (serde_json::json!("x"), serde_json::json!(2)));
    assert_eq!(rows[1], (serde_json::json!("d1"), serde_json::json!(2)));
    assert_eq!(reads.get(), 2, "big never read; meta read once");
    // sealed: changing what is in it throws (the document is left out, as in CouchDB)
    let push = js
        .compile("function(doc){ doc.big.huge.push(4); emit(1, 1); }")
        .unwrap();
    assert!(js.map_lazy(&[push], members(&reads)).unwrap()[0].is_err());
    // the whole document, as a plain one would be
    let show = js
        .compile(
            "function(doc){ emit(Object.keys(doc), 'big' in doc); emit(JSON.stringify(doc), Object.isFrozen(doc)); \
             doc.meta = 1; emit(doc.meta.Name, null); }",
        )
        .unwrap();
    let r = js.map_lazy(&[show], members(&reads)).unwrap();
    let rows = r[0].as_ref().unwrap();
    assert_eq!(
        rows[0],
        (serde_json::json!(["_id", "meta", "big"]), serde_json::json!(true))
    );
    assert_eq!(
        rows[1],
        (
            serde_json::json!(r#"{"_id":"d1","meta":{"Name":"x","n":[1,2]},"big":{"huge":[1,2,3]}}"#),
            serde_json::json!(true)
        )
    );
    assert_eq!(
        rows[2].0,
        serde_json::json!("x"),
        "an assignment does not change a sealed document"
    );
    let plain = js
        .map(
            &[show],
            r#"{"_id":"d1","meta":{"Name":"x","n":[1,2]},"big":{"huge":[1,2,3]}}"#,
        )
        .unwrap();
    assert_eq!(plain[0].as_ref().unwrap(), rows);
}

#[test]
fn search_index_functions() {
    let js = lounge_js::Js::with_defaults().unwrap();
    let f = js
        .compile("function(doc){ index('item', doc.item, {facet: true}); index('price', doc.price); }")
        .unwrap();
    let r = js
        .index_doc(&[f], r#"{"_id":"a","item":"apple","price":0.99}"#, "search")
        .unwrap();
    assert_eq!(
        serde_json::Value::Array(r[0].clone().unwrap()).to_string(),
        r#"[["item","apple",{"facet":true}],["price",0.99,{}]]"#
    );
    // a reserved name is an error of that document
    let bad = js.compile("function(doc){ index('_x', 1); }").unwrap();
    assert!(js.index_doc(&[bad], r#"{"_id":"a"}"#, "search").unwrap()[0].is_err());
    let n = js
        .compile("function(doc){ index('double', 'bar', doc.bar, {store: true}); index('text', 't', 'hi'); }")
        .unwrap();
    let r = js.index_doc(&[n], r#"{"_id":"a","bar":42}"#, "nouveau").unwrap();
    let list = r[0].clone().unwrap();
    assert_eq!(list[0]["@type"], "double");
    assert_eq!(list[0]["store"], true);
    assert_eq!(list[1]["@type"], "text");
    // a wrong type for the value
    let w = js.compile("function(doc){ index('double', 'bar', 'x'); }").unwrap();
    assert!(js.index_doc(&[w], r#"{"_id":"a"}"#, "nouveau").unwrap()[0].is_err());
}
