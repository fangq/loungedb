//! Built-in map functions (LoungeDB): view maps computed in Rust, no JavaScript.
//!
//! `"map": "_datalinks"`, and NeuroJSON's `view_links.js` itself (recognized by its source,
//! so a design document written for CouchDB runs unchanged and fast here), emit what that
//! function emits: for each `_DataLink_` URL in a document (once per URL before any
//! `:$` path), `[doc._id, suffix, size]` -> `{path, url, file, suffix, ref, algo, hash}`.
//! The walk follows the JavaScript's: `Object.keys` order (integer-like keys first, in
//! numeric order), arrays by index, at most 10 levels, keys' dots escaped in the path.

use std::collections::HashSet;
use std::sync::OnceLock;

use lounge_jvalue::{JValue, Object};

/// A built-in map.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Builtin {
    DataLinks,
}

/// NeuroJSON's `view_links.js`, as its design documents hold it.
const VIEW_LINKS: &str = include_str!("view_links.js");

impl Builtin {
    /// The built-in a map source names (`_datalinks`) or is (`view_links.js`, unchanged).
    pub fn of(src: &str) -> Option<Builtin> {
        let norm = |s: &str| s.replace("\r\n", "\n").trim().to_string();
        if src.trim() == "_datalinks" || norm(src) == norm(VIEW_LINKS) {
            return Some(Builtin::DataLinks);
        }
        None
    }

    /// What a document emits.
    pub fn map(self, doc: &Object) -> Vec<(JValue, JValue)> {
        match self {
            Builtin::DataLinks => datalinks(doc),
        }
    }
}

struct Patterns {
    filename: regex::Regex,
    filesize: regex::Regex,
    jsonpath: regex::Regex,
    hash: regex::Regex,
}

fn patterns() -> &'static Patterns {
    static P: OnceLock<Patterns> = OnceLock::new();
    P.get_or_init(|| Patterns {
        // the JavaScript's, \d as ASCII digits
        filename: regex::Regex::new(r"file=([^/]*/)*([^&/]+?)(\.[^.&%:]+(\.gz)*)([&:].*)*$").expect("regex"),
        filesize: regex::Regex::new(r"size=([0-9]+)").expect("regex"),
        jsonpath: regex::Regex::new(r":(\$[^&]+)").expect("regex"),
        hash: regex::Regex::new(r"hash=([a-z0-9]+):([0-9a-f]+)").expect("regex"),
    })
}

/// An array index as JavaScript orders object keys: a canonical integer below 2^32 - 1.
fn array_index(k: &str) -> Option<u32> {
    if k.is_empty() || (k.len() > 1 && k.starts_with('0')) || !k.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    k.parse::<u32>().ok().filter(|n| *n != u32::MAX)
}

/// An object's keys in `Object.keys` order.
fn js_keys(o: &Object) -> Vec<&str> {
    let mut ints: Vec<(u32, &str)> = Vec::new();
    let mut rest = Vec::new();
    for k in o.keys() {
        match array_index(k) {
            Some(n) => ints.push((n, k)),
            None => rest.push(&**k),
        }
    }
    ints.sort_by_key(|(n, _)| *n);
    ints.into_iter().map(|(_, k)| k).chain(rest).collect()
}

fn datalinks(doc: &Object) -> Vec<(JValue, JValue)> {
    let id = doc.get("_id").cloned().unwrap_or(JValue::Null);
    let mut seen: HashSet<String> = HashSet::new();
    let mut out = Vec::new();
    walk_object(doc, 1, "$", &id, &mut seen, &mut out);
    out
}

fn walk(
    v: &JValue,
    level: usize,
    path: &str,
    id: &JValue,
    seen: &mut HashSet<String>,
    out: &mut Vec<(JValue, JValue)>,
) {
    match v {
        JValue::Object(o) => walk_object(o, level, path, id, seen, out),
        JValue::Array(a) => {
            if level > 10 {
                return;
            }
            for (i, x) in a.iter().enumerate() {
                if is_object(x) {
                    walk(x, level + 1, &format!("{path}.{i}"), id, seen, out);
                }
            }
        }
        _ => {}
    }
}

/// What `typeof x === 'object'` (and not null) traverses: objects and arrays (N-D arrays and
/// byte arrays are arrays to JavaScript too).
fn is_object(v: &JValue) -> bool {
    matches!(v, JValue::Object(_) | JValue::Array(_) | JValue::NdArray(_))
}

fn walk_object(
    o: &Object,
    level: usize,
    path: &str,
    id: &JValue,
    seen: &mut HashSet<String>,
    out: &mut Vec<(JValue, JValue)>,
) {
    if level > 10 {
        return;
    }
    for k in js_keys(o) {
        let v = &o[k];
        if k == "_DataLink_" {
            if let JValue::Str(url) = v {
                if url.contains("http") {
                    link(url, path, id, seen, out);
                }
            }
        }
        if is_object(v) {
            let sub = format!("{path}.{}", k.replace('.', "\\."));
            match v {
                JValue::NdArray(a) => {
                    if let Some(nested) = a.to_nested() {
                        walk(&nested, level + 1, &sub, id, seen, out);
                    }
                }
                v => walk(v, level + 1, &sub, id, seen, out),
            }
        }
    }
}

fn link(url: &str, path: &str, id: &JValue, seen: &mut HashSet<String>, out: &mut Vec<(JValue, JValue)>) {
    let uniq = url.split(":$").next().unwrap_or(url);
    if seen.contains(uniq) {
        return;
    }
    let p = patterns();
    let Some(f) = p.filename.captures(uniq) else {
        // "no suffix": not emitted, and not remembered
        return;
    };
    let size: u64 = p.filesize.captures(url).and_then(|c| c[1].parse().ok()).unwrap_or(0);
    let jpath = p.jsonpath.captures(url).map(|c| c[1].to_string());
    seen.insert(uniq.to_string());
    let (algo, hash) = match p.hash.captures(uniq) {
        Some(c) => (c[1].to_string(), c[2].to_string()),
        None => (String::new(), String::new()),
    };
    let name = f.get(2).map_or("", |m| m.as_str());
    let suffix = f.get(3).map_or("", |m| m.as_str());
    let s = |t: &str| JValue::Str(t.into());
    let mut v = Object::new();
    v.insert("path".into(), s(path));
    v.insert("url".into(), s(uniq));
    v.insert("file".into(), s(&format!("{name}{suffix}")));
    v.insert("suffix".into(), s(suffix));
    v.insert("ref".into(), jpath.map_or(JValue::Null, |j| s(&j)));
    v.insert("algo".into(), s(&algo));
    v.insert("hash".into(), s(&hash));
    out.push((
        JValue::Array(vec![id.clone(), s(suffix), JValue::UInt(size)]),
        JValue::Object(v),
    ));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognizes_the_source() {
        assert_eq!(Builtin::of("_datalinks"), Some(Builtin::DataLinks));
        assert_eq!(Builtin::of(VIEW_LINKS), Some(Builtin::DataLinks));
        assert_eq!(Builtin::of(&VIEW_LINKS.replace('\n', "\r\n")), Some(Builtin::DataLinks));
        assert_eq!(Builtin::of(&format!("{VIEW_LINKS}// changed")), None);
        assert_eq!(Builtin::of("function(doc){ emit(1,1); }"), None);
    }

    #[test]
    fn js_key_order() {
        let o: Object = serde_json::from_str::<serde_json::Value>(r#"{"b":1,"10":2,"a":3,"2":4,"01":5}"#)
            .map(|v| match JValue::from(v) {
                JValue::Object(o) => o,
                _ => unreachable!(),
            })
            .unwrap();
        assert_eq!(js_keys(&o), ["2", "10", "b", "a", "01"]);
    }
}
