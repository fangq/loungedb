//! Writing part of a document (LoungeDB; Couchbase's sub-document operations, with the web's
//! standard formats):
//!
//! - `PATCH /{db}/{doc}` with a JSON Patch (RFC 6902, `application/json-patch+json`: `add`,
//!   `remove`, `replace`, `move`, `copy`, `test`, and LoungeDB's `incr`) or a JSON Merge Patch
//!   (RFC 7386, `application/merge-patch+json`, or any other JSON object);
//! - `PUT /{db}/{doc}/_jpath/{path}` (the body is the new value; `create=true` makes the
//!   missing objects on the way) and `DELETE /{db}/{doc}/_jpath/{path}`, by JSON-Mmap path.
//!
//! Each makes a new revision, validated and replicated as any other; the client sends only
//! the change. With `rev` (or `If-Match`) the change applies to that revision and a newer one
//! is a conflict, as for `PUT`; without, it applies to the current revision, and is tried again
//! (up to ten times) if another write comes in between.

use axum::http::Method;
use lounge_jdata::path::{self, Step};
use lounge_jvalue::{JValue, Object};

use crate::api::{explicit_rev, put_doc};
use crate::couch::{Couch, DbHandle};
use crate::util::{ApiError, ApiResult, Req};

/// Tries for a change without a revision, when writes race it.
const TRIES: usize = 10;

fn bad(m: impl Into<String>) -> ApiError {
    ApiError::bad_request(m.into())
}

/// A step of a path into a document.
#[derive(Clone, Debug, PartialEq)]
enum Key {
    Member(String),
    /// An array position (or, on an object, a member of that name).
    Index(usize),
    /// `-`: past the end of an array.
    End,
}

/// RFC 6901: `/a/b~1c/0` (`~1` is `/`, `~0` is `~`).
fn pointer(p: &str) -> Result<Vec<Key>, ApiError> {
    if p.is_empty() {
        return Ok(Vec::new());
    }
    let Some(rest) = p.strip_prefix('/') else {
        return Err(bad(format!("Invalid JSON pointer: {p:?}")));
    };
    rest.split('/')
        .map(|t| {
            let t = t.replace("~1", "/").replace("~0", "~");
            Ok(if t == "-" {
                Key::End
            } else if !t.is_empty() && t.bytes().all(|c| c.is_ascii_digit()) && (t == "0" || !t.starts_with('0')) {
                match t.parse() {
                    Ok(i) => Key::Index(i),
                    Err(_) => Key::Member(t),
                }
            } else {
                Key::Member(t)
            })
        })
        .collect()
}

fn of_steps(steps: &[Step]) -> Vec<Key> {
    steps
        .iter()
        .map(|s| match s {
            Step::Member(m) => Key::Member(m.clone()),
            Step::Item(i) => Key::Index(*i as usize),
        })
        .collect()
}

/// A member name a document may not be given (they are the document's own: `_id`, `_rev`,
/// `_attachments`, ...).
fn check_top(keys: &[Key]) -> Result<(), ApiError> {
    if let Some(Key::Member(m)) = keys.first() {
        if m.starts_with('_') {
            return Err(ApiError::new(
                400,
                "doc_validation",
                format!("Bad special document member: {m}"),
            ));
        }
    }
    Ok(())
}

fn show(keys: &[Key]) -> String {
    let mut s = String::new();
    for k in keys {
        s.push('/');
        match k {
            Key::Member(m) => s.push_str(&m.replace('~', "~0").replace('/', "~1")),
            Key::Index(i) => s.push_str(&i.to_string()),
            Key::End => s.push('-'),
        }
    }
    s
}

fn missing(keys: &[Key]) -> ApiError {
    ApiError::new(409, "patch_failed", format!("no value at {}", show(keys)))
}

/// The value a path names (the parent must exist).
fn get<'a>(v: &'a JValue, keys: &[Key]) -> Option<&'a JValue> {
    let mut cur = v;
    for k in keys {
        cur = match (k, cur) {
            (Key::Member(m), JValue::Object(o)) => o.get(m.as_str())?,
            (Key::Index(i), JValue::Object(o)) => o.get(i.to_string().as_str())?,
            (Key::Index(i), JValue::Array(a)) => a.get(*i)?,
            _ => return None,
        };
    }
    Some(cur)
}

fn get_mut<'a>(v: &'a mut JValue, keys: &[Key], create: bool) -> Option<&'a mut JValue> {
    let mut cur = v;
    for k in keys {
        cur = match (k, cur) {
            (Key::Member(m), JValue::Object(o)) => {
                if create && !o.contains_key(m.as_str()) {
                    o.insert(m.as_str().into(), JValue::Object(Object::new()));
                }
                o.get_mut(m.as_str())?
            }
            (Key::Index(i), JValue::Object(o)) => o.get_mut(i.to_string().as_str())?,
            (Key::Index(i), JValue::Array(a)) => a.get_mut(*i)?,
            _ => return None,
        };
    }
    Some(cur)
}

/// RFC 6902's `add`: a member set, an array item inserted (or appended with `-`).
fn add(doc: &mut JValue, keys: &[Key], v: JValue, create: bool) -> Result<(), ApiError> {
    let Some((last, parent)) = keys.split_last() else {
        return Err(bad("the whole document cannot be replaced by a patch"));
    };
    let p = get_mut(doc, parent, create).ok_or_else(|| missing(parent))?;
    match (last, p) {
        (Key::Member(m), JValue::Object(o)) => {
            o.insert(m.as_str().into(), v);
        }
        (Key::Index(i), JValue::Object(o)) => {
            o.insert(i.to_string().into(), v);
        }
        (Key::End, JValue::Object(o)) => {
            o.insert("-".into(), v);
        }
        (Key::Index(i), JValue::Array(a)) if *i <= a.len() => a.insert(*i, v),
        (Key::End, JValue::Array(a)) => a.push(v),
        _ => return Err(missing(keys)),
    }
    Ok(())
}

/// Sets a value that may or may not be there (`_jpath` PUT): a member set, an array item
/// replaced, or appended at the array's length.
fn set(doc: &mut JValue, keys: &[Key], v: JValue, create: bool) -> Result<(), ApiError> {
    if let (Some((Key::Index(i), parent)), false) = (keys.split_last(), keys.is_empty()) {
        if let Some(JValue::Array(a)) = get_mut(doc, parent, false) {
            if *i < a.len() {
                a[*i] = v;
                return Ok(());
            }
        }
    }
    add(doc, keys, v, create)
}

fn remove(doc: &mut JValue, keys: &[Key]) -> Result<JValue, ApiError> {
    let Some((last, parent)) = keys.split_last() else {
        return Err(bad("the whole document cannot be removed by a patch"));
    };
    let p = get_mut(doc, parent, false).ok_or_else(|| missing(parent))?;
    let gone = match (last, p) {
        (Key::Member(m), JValue::Object(o)) => o.shift_remove(m.as_str()),
        (Key::Index(i), JValue::Object(o)) => o.shift_remove(i.to_string().as_str()),
        (Key::Index(i), JValue::Array(a)) if *i < a.len() => Some(a.remove(*i)),
        _ => None,
    };
    gone.ok_or_else(|| missing(keys))
}

fn replace(doc: &mut JValue, keys: &[Key], v: JValue) -> Result<(), ApiError> {
    if keys.is_empty() {
        return Err(bad("the whole document cannot be replaced by a patch"));
    }
    let t = get_mut(doc, keys, false).ok_or_else(|| missing(keys))?;
    *t = v;
    Ok(())
}

fn number(v: &JValue) -> Option<f64> {
    match v {
        JValue::Int(i) => Some(*i as f64),
        JValue::UInt(u) => Some(*u as f64),
        JValue::Float(f) => Some(*f),
        JValue::BigNum(s) => s.parse().ok(),
        _ => None,
    }
}

/// LoungeDB's `incr`: adds a number (missing: 0); integers stay integers.
fn incr(doc: &mut JValue, keys: &[Key], by: &JValue) -> Result<(), ApiError> {
    let d = number(by).ok_or_else(|| bad("incr needs a number value"))?;
    let cur = get(doc, keys).cloned();
    let next = match (&cur, by) {
        (None, b) => b.clone(),
        (Some(JValue::Int(a)), JValue::Int(b)) => match a.checked_add(*b) {
            Some(n) => JValue::Int(n),
            None => JValue::Float(*a as f64 + *b as f64),
        },
        (Some(c), _) => match number(c) {
            Some(x) => {
                let s = x + d;
                if s.fract() == 0.0
                    && s.abs() < 9e15
                    && matches!(c, JValue::Int(_) | JValue::UInt(_))
                    && matches!(by, JValue::Int(_) | JValue::UInt(_))
                {
                    JValue::Int(s as i64)
                } else {
                    JValue::Float(s)
                }
            }
            None => {
                return Err(ApiError::new(
                    409,
                    "patch_failed",
                    format!("{} is not a number", show(keys)),
                ))
            }
        },
    };
    set(doc, keys, next, false)
}

/// Equal as JSON values (numbers by value).
fn same(a: &JValue, b: &JValue) -> bool {
    lounge_collate::compare_with(a, b, lounge_collate::Collation::Raw) == std::cmp::Ordering::Equal
}

/// Applies a JSON Patch, all of it or none (the document is not written on an error).
fn json_patch(doc: &mut JValue, ops: &JValue) -> Result<(), ApiError> {
    let JValue::Array(list) = ops else {
        return Err(bad("a JSON Patch is an array of operations"));
    };
    for op in list {
        let JValue::Object(o) = op else {
            return Err(bad("each JSON Patch operation is an object"));
        };
        let name = o
            .get("op")
            .and_then(JValue::as_str)
            .ok_or_else(|| bad("an operation needs \"op\""))?;
        let path = pointer(
            o.get("path")
                .and_then(JValue::as_str)
                .ok_or_else(|| bad("an operation needs \"path\""))?,
        )?;
        let value = || {
            o.get("value")
                .cloned()
                .ok_or_else(|| bad(format!("{name} needs \"value\"")))
        };
        let from = || -> Result<Vec<Key>, ApiError> {
            pointer(
                o.get("from")
                    .and_then(JValue::as_str)
                    .ok_or_else(|| bad(format!("{name} needs \"from\"")))?,
            )
        };
        if name != "test" {
            check_top(&path)?;
        }
        match name {
            "add" => add(doc, &path, value()?, false)?,
            "remove" => {
                remove(doc, &path)?;
            }
            "replace" => replace(doc, &path, value()?)?,
            "move" => {
                let f = from()?;
                check_top(&f)?;
                if path.len() > f.len() && path[..f.len()] == f[..] {
                    return Err(bad("cannot move a value into itself"));
                }
                let v = remove(doc, &f)?;
                add(doc, &path, v, false)?;
            }
            "copy" => {
                let f = from()?;
                let v = get(doc, &f).cloned().ok_or_else(|| missing(&f))?;
                add(doc, &path, v, false)?;
            }
            "test" => {
                let v = value()?;
                match get(doc, &path) {
                    Some(x) if same(x, &v) => {}
                    _ => {
                        return Err(ApiError::new(
                            412,
                            "test_failed",
                            format!("the value at {} is not the one tested", show(&path)),
                        ))
                    }
                }
            }
            "incr" => incr(doc, &path, &value()?)?,
            other => return Err(bad(format!("unknown JSON Patch operation: {other}"))),
        }
    }
    Ok(())
}

/// RFC 7386: members merged into objects, `null` removing them.
fn merge_patch(target: &mut JValue, patch: &JValue) {
    match patch {
        JValue::Object(p) => {
            if !matches!(target, JValue::Object(_)) {
                *target = JValue::Object(Object::new());
            }
            let JValue::Object(t) = target else { unreachable!() };
            for (k, v) in p {
                if matches!(v, JValue::Null) {
                    t.shift_remove(k.as_ref());
                } else {
                    let slot = t.entry(k.clone()).or_insert(JValue::Null);
                    merge_patch(slot, v);
                }
            }
        }
        other => *target = other.clone(),
    }
}

type Locks = std::sync::Mutex<std::collections::HashMap<String, std::sync::Weak<std::sync::Mutex<()>>>>;

/// The lock of a document's changes without a revision.
fn doc_lock(db: &str, id: &str) -> std::sync::Arc<std::sync::Mutex<()>> {
    static LOCKS: std::sync::OnceLock<Locks> = std::sync::OnceLock::new();
    let mut m = LOCKS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let key = format!("{db}\u{0}{id}");
    if let Some(l) = m.get(&key).and_then(|w| w.upgrade()) {
        return l;
    }
    if m.len() > 1024 {
        m.retain(|_, w| w.strong_count() > 0);
    }
    let l = std::sync::Arc::new(std::sync::Mutex::new(()));
    m.insert(key, std::sync::Arc::downgrade(&l));
    l
}

/// Reads the current (or given) revision, changes its fields with `f`, and writes it as a new
/// revision; without a revision given, tries again when another write came first.
fn change(
    couch: &Couch,
    h: &DbHandle,
    id: &str,
    req: &Req,
    f: &dyn Fn(&mut JValue) -> Result<(), ApiError>,
) -> ApiResult {
    if id.starts_with("_local/") {
        return Err(bad("local documents cannot be patched"));
    }
    let given = explicit_rev(req)?;
    // changes without a revision to one document go one at a time (they would only conflict
    // with each other); other writes can still come in between, hence the tries
    let lock = if given.is_none() {
        Some(doc_lock(h.db.name(), id))
    } else {
        None
    };
    let _held = lock.as_ref().map(|l| l.lock().unwrap_or_else(|e| e.into_inner()));
    for _ in 0..TRIES {
        let mut doc = h.db.get_doc(id, given.as_ref()).map_err(|e| match (e, &given) {
            // an old or unknown revision given: a conflict, as for PUT
            (lounge_db::Error::NotFound(_), Some(_)) => ApiError::from(lounge_db::Error::Conflict),
            (e, _) => ApiError::from(e),
        })?;
        let rev = doc.rev().ok_or_else(|| ApiError::not_found("missing"))?;
        let mut body = JValue::Object(std::mem::take(&mut doc.body));
        f(&mut body)?;
        let JValue::Object(b) = body else {
            return Err(bad("a document is an object"));
        };
        if let Some(k) = b.keys().find(|k| k.starts_with('_')) {
            return Err(ApiError::new(
                400,
                "doc_validation",
                format!("Bad special document member: {k}"),
            ));
        }
        doc.body = b;
        doc.revs = lounge_db::Revs {
            start: rev.pos,
            ids: vec![rev.id.clone()],
        };
        match put_doc(couch, h, id, doc, req.body.len(), req, Some(rev)) {
            Err(e) if given.is_none() && e.status == 409 && e.error == "conflict" => continue,
            r => return r,
        }
    }
    Err(lounge_db::Error::Conflict.into())
}

/// `PATCH /{db}/{doc}`.
pub fn patch_doc(couch: &Couch, h: &DbHandle, id: &str, req: &Req) -> ApiResult {
    let ct = req.header("content-type").unwrap_or("").to_ascii_lowercase();
    let body = req.json_body()?;
    if ct.starts_with("application/json-patch+json") || matches!(body, JValue::Array(_)) {
        change(couch, h, id, req, &|doc| json_patch(doc, &body))
    } else {
        let JValue::Object(p) = &body else {
            return Err(bad("a merge patch is a JSON object"));
        };
        if let Some(k) = p.keys().find(|k| k.starts_with('_')) {
            return Err(ApiError::new(
                400,
                "doc_validation",
                format!("Bad special document member: {k}"),
            ));
        }
        change(couch, h, id, req, &|doc| {
            merge_patch(doc, &body);
            Ok(())
        })
    }
}

/// `PUT` and `DELETE /{db}/{doc}/_jpath/{path}`.
pub fn jpath_write(couch: &Couch, h: &DbHandle, id: &str, p: &str, req: &Req) -> ApiResult {
    let steps = path::parse(p).map_err(|e| bad(e.to_string()))?;
    let keys = of_steps(&steps);
    check_top(&keys)?;
    match req.method {
        Method::PUT => {
            let v = req.json_body()?;
            let create = req.flag_or("create", false)?;
            change(couch, h, id, req, &|doc| set(doc, &keys, v.clone(), create))
        }
        Method::DELETE => change(couch, h, id, req, &|doc| remove(doc, &keys).map(|_| ())),
        _ => Err(ApiError::method_not_allowed("GET,HEAD,PUT,DELETE")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn j(s: &str) -> JValue {
        JValue::from(serde_json::from_str::<serde_json::Value>(s).unwrap())
    }

    #[test]
    fn rfc6902() {
        let mut d = j(r#"{"a": {"b": [1, 2]}, "n": 1}"#);
        json_patch(
            &mut d,
            &j(r#"[{"op": "add", "path": "/a/b/1", "value": 9},
                   {"op": "add", "path": "/a/b/-", "value": 3},
                   {"op": "replace", "path": "/n", "value": "x"},
                   {"op": "copy", "from": "/a/b", "path": "/c"},
                   {"op": "move", "from": "/c", "path": "/a/d"},
                   {"op": "remove", "path": "/a/b/0"},
                   {"op": "test", "path": "/a/d", "value": [1, 9, 2, 3]},
                   {"op": "incr", "path": "/k", "value": 2},
                   {"op": "incr", "path": "/k", "value": 3}]"#),
        )
        .unwrap();
        assert_eq!(d, j(r#"{"a": {"b": [9, 2, 3], "d": [1, 9, 2, 3]}, "n": "x", "k": 5}"#));
        let e = json_patch(&mut d, &j(r#"[{"op": "test", "path": "/n", "value": "y"}]"#)).unwrap_err();
        assert_eq!(e.status, 412);
        assert_eq!(
            json_patch(&mut d, &j(r#"[{"op": "remove", "path": "/zz"}]"#))
                .unwrap_err()
                .status,
            409
        );
        assert_eq!(
            json_patch(&mut d, &j(r#"[{"op": "add", "path": "/_id", "value": 1}]"#))
                .unwrap_err()
                .status,
            400
        );
        assert_eq!(
            pointer("/a~1b/~0c").unwrap(),
            [Key::Member("a/b".into()), Key::Member("~c".into())]
        );
    }

    #[test]
    fn rfc7386() {
        let mut d = j(r#"{"a": "b", "c": {"d": "e", "f": "g"}}"#);
        merge_patch(&mut d, &j(r#"{"a": "z", "c": {"f": null}}"#));
        assert_eq!(d, j(r#"{"a": "z", "c": {"d": "e"}}"#));
    }
}
