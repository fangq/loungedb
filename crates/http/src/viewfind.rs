//! `POST /{db}/_design/{ddoc}/_view/{view}/_find` (LoungeDB): a Mango selector over a view's
//! rows, which CouchDB's view queries (one key range) cannot express.
//!
//! A row is matched as `{"id": ..., "key": ..., "value": ..., "doc": ...}`, plus a field for
//! each item of an array key the view names (`"key_names": ["age", "sex", "visits"]` in the
//! view, or in the request). Equality on the leading key items and a range on the next one
//! become the scanned key range; the rest of the selector is checked row by row as the
//! view is read, so `skip` and `limit` count matching rows.

use std::cmp::Ordering;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use lounge_db::OpenOptions;
use lounge_jvalue::{JValue, Object};
use lounge_mango::{Cond, Selector};
use lounge_views::{RowFilter, Update, ViewQuery, ViewResult};

use crate::couch::DbHandle;
use crate::util::{json, obj, s, ApiError, ApiResult, Req};

const DEFAULT_LIMIT: u64 = 25;

fn bad(reason: impl Into<String>) -> ApiError {
    ApiError::new(400, "bad_request", reason)
}

fn strings(v: &JValue, what: &str) -> Result<Vec<String>, ApiError> {
    match v {
        JValue::Array(a) => a
            .iter()
            .map(|x| {
                x.as_str()
                    .map(String::from)
                    .ok_or_else(|| bad(format!("{what} must be a list of strings")))
            })
            .collect(),
        _ => Err(bad(format!("{what} must be a list of strings"))),
    }
}

/// The key range a selector allows, from its conditions on the key's leading items: as
/// `(start, end)` in ascending order, inclusive (the selector decides the edges).
#[derive(Debug, Default, PartialEq)]
pub struct Plan {
    pub start: Option<JValue>,
    pub end: Option<JValue>,
    /// Key items fixed by equality, and whether a range on the next one narrows it further.
    pub fixed: usize,
    pub ranged: bool,
}

/// Which key item a field path names: `key.<i>`, or the i-th of `names`.
fn column(path: &[String], names: &[String]) -> Option<usize> {
    match path {
        [k, i] if k == "key" => i.parse().ok(),
        [n] => names.iter().position(|x| x == n),
        _ => None,
    }
}

pub fn plan(sel: &Selector, names: &[String]) -> Plan {
    let conj = sel.conjuncts();
    // the whole key: a scalar key's range
    for (p, c) in &conj {
        if p.len() == 1 && p[0] == "key" {
            if let Some((lo, hi)) = c.range() {
                return Plan {
                    start: lo.map(|(v, _)| v),
                    end: hi.map(|(v, _)| v),
                    fixed: usize::from(matches!(c, Cond::Eq(_))),
                    ranged: !matches!(c, Cond::Eq(_)),
                };
            }
        }
    }
    let mut prefix: Vec<JValue> = Vec::new();
    loop {
        let i = prefix.len();
        let eq = conj.iter().find_map(|(p, c)| match c {
            Cond::Eq(v) if column(p, names) == Some(i) => Some(v.clone()),
            _ => None,
        });
        match eq {
            Some(v) => prefix.push(v),
            None => break,
        }
    }
    let i = prefix.len();
    let (mut lo, mut hi) = (None, None);
    for (p, c) in &conj {
        if column(p, names) != Some(i) {
            continue;
        }
        if let Some((l, h)) = c.range() {
            lo = lo.or(l.map(|(v, _)| v));
            hi = hi.or(h.map(|(v, _)| v));
        }
    }
    if prefix.is_empty() && lo.is_none() && hi.is_none() {
        return Plan::default();
    }
    let ranged = lo.is_some() || hi.is_some();
    let with = |extra: Vec<JValue>| {
        let mut k = prefix.clone();
        k.extend(extra);
        JValue::Array(k)
    };
    // [p..., lo] up to [p..., hi, {}]: longer keys with the same items sort after a key
    let start = match lo {
        Some(l) => Some(with(vec![l])),
        None => Some(with(vec![])),
    };
    let end = match hi {
        Some(h) => Some(with(vec![h, JValue::Object(Object::new())])),
        None => Some(with(vec![JValue::Object(Object::new())])),
    };
    Plan {
        start,
        end,
        fixed: i,
        ranged,
    }
}

/// Puts `v` at a dotted path in `out`, making the objects on the way.
fn put_path(out: &mut Object, path: &[String], v: JValue) {
    match path {
        [] => {}
        [last] => {
            out.insert(last.as_str().into(), v);
        }
        [first, rest @ ..] => {
            let entry = out
                .entry(first.as_str().into())
                .or_insert_with(|| JValue::Object(Object::new()));
            if !matches!(entry, JValue::Object(_)) {
                *entry = JValue::Object(Object::new());
            }
            if let JValue::Object(o) = entry {
                put_path(o, rest, v);
            }
        }
    }
}

fn bookmark_text(key: &JValue, id: &str, n: u64) -> String {
    let b = JValue::Array(vec![key.clone(), s(id), JValue::UInt(n)]);
    URL_SAFE_NO_PAD.encode(b.to_json_string())
}

fn bookmark_of(t: &str) -> Result<(JValue, String, u64), ApiError> {
    let invalid = || ApiError::new(400, "invalid_bookmark", format!("Invalid bookmark value: {t}"));
    let bytes = URL_SAFE_NO_PAD.decode(t.trim_end_matches('=')).map_err(|_| invalid())?;
    let v: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
    match JValue::from(v) {
        JValue::Array(a) => match a.as_slice() {
            [k, JValue::Str(id), n] => {
                let n = match n {
                    JValue::Int(i) if *i >= 0 => *i as u64,
                    JValue::UInt(u) => *u,
                    _ => return Err(invalid()),
                };
                Ok((k.clone(), id.to_string(), n))
            }
            _ => Err(invalid()),
        },
        _ => Err(invalid()),
    }
}

/// `/{db}/_design/{ddoc}/_view/{view}/_find`.
pub fn view_find(h: &DbHandle, ddoc: &str, view: &str, req: &Req) -> ApiResult {
    if req.method != axum::http::Method::POST {
        return Err(ApiError::method_not_allowed("POST"));
    }
    let out = view_find_value(h, ddoc, view, req)?;
    Ok(if req.wants_bjdata() {
        crate::util::bjdata(200, &out)
    } else {
        json(200, &out)
    })
}

/// The view `_find`'s answer.
/// The text of a selector's `$text` (at its top level), as a query of the view's default
/// field.
fn text_of(sel: &lounge_mango::Selector) -> Option<String> {
    use lounge_mango::{Cond, Selector};
    let text = |c: &Cond| match c {
        Cond::Text(JValue::Str(s)) => Some(s.to_string()),
        Cond::Text(v) => Some(v.to_json_string()),
        _ => None,
    };
    match sel {
        Selector::Field(p, c) if p.len() == 1 && p[0] == "$default" => text(c),
        Selector::And(list) => list.iter().find_map(text_of),
        _ => None,
    }
}

pub fn view_find_value(h: &DbHandle, ddoc: &str, view: &str, req: &Req) -> Result<JValue, ApiError> {
    let body = req.json_object()?;
    let sel_json = body
        .get("selector")
        .ok_or_else(|| bad("Missing required key: selector"))?;
    if !matches!(sel_json, JValue::Object(_)) {
        return Err(bad("selector must be a JSON object"));
    }
    let sel_json = &crate::find::folder_condition(sel_json.clone(), &body, "id")?;
    let selector = crate::find::selector_of(sel_json).map_err(|e| bad(e.reason))?;
    let ix = crate::views::index_of(h, ddoc)?;
    // the key's item names: the request's, else the view's
    let names = match body.get("key_names") {
        Some(v) => strings(v, "key_names")?,
        None => {
            let d = h.db.open_doc(ddoc, &OpenOptions::default())?;
            match d
                .get("views")
                .and_then(|v| v.get(view))
                .and_then(|v| v.get("key_names"))
            {
                Some(v) => strings(v, "key_names")?,
                None => Vec::new(),
            }
        }
    };
    let uint = |k: &str, d: u64| -> Result<u64, ApiError> {
        match body.get(k) {
            None => Ok(d),
            Some(JValue::Int(i)) if *i >= 0 => Ok(*i as u64),
            Some(JValue::UInt(u)) => Ok(*u),
            Some(_) => Err(bad(format!("{k} must be a non-negative integer"))),
        }
    };
    let flag = |k: &str| -> Result<bool, ApiError> {
        match body.get(k) {
            None => Ok(false),
            Some(JValue::Bool(b)) => Ok(*b),
            Some(_) => Err(bad(format!("{k} must be true or false"))),
        }
    };
    let limit = uint("limit", DEFAULT_LIMIT)?;
    let skip = uint("skip", 0)?;
    let descending = flag("descending")?;
    let fields = match body.get("fields") {
        None => None,
        Some(v) => Some(strings(v, "fields")?),
    };
    // sort: [field or {field: "asc" | "desc"}, ...]
    let sort: Vec<(Vec<String>, bool)> = match body.get("sort") {
        None => Vec::new(),
        Some(JValue::Array(a)) => a
            .iter()
            .map(|x| match x {
                JValue::Str(f) => Ok((lounge_mango::split_field(f), false)),
                JValue::Object(o) if o.len() == 1 => {
                    let (f, d) = o.iter().next().expect("one");
                    match d.as_str() {
                        Some("asc") => Ok((lounge_mango::split_field(f), false)),
                        Some("desc") => Ok((lounge_mango::split_field(f), true)),
                        _ => Err(bad("sort direction must be \"asc\" or \"desc\"")),
                    }
                }
                _ => Err(bad("sort must be a list of fields or {field: direction}")),
            })
            .collect::<Result<_, _>>()?,
        Some(_) => return Err(bad("sort must be a list")),
    };
    let reads_doc = |f: &str| f == "doc" || f.starts_with("doc.");
    let needs_doc = selector.fields().iter().any(|f| reads_doc(f));
    let include_docs = flag("include_docs")?
        || fields.iter().flatten().any(|f| reads_doc(f))
        || sort.iter().any(|(p, _)| p.first().is_some_and(|x| x == "doc"));
    let resume = match body.get("bookmark") {
        None | Some(JValue::Null) => None,
        Some(JValue::Str(b)) if b.is_empty() || b.as_ref() == "nil" => None,
        Some(JValue::Str(b)) => Some(bookmark_of(b)?),
        Some(_) => return Err(bad("bookmark must be a string")),
    };
    let p = plan(&selector, &names);
    let (mut start, mut end) = (p.start.clone(), p.end.clone());
    if descending {
        std::mem::swap(&mut start, &mut end);
    }
    let mut start_docid = None;
    if let Some((k, id, _)) = &resume {
        // from where the last page stopped
        start = Some(k.clone());
        start_docid = Some(id.clone());
    }
    let sorted = !sort.is_empty();
    // `$text`: the rows a full-text search of the view finds (LoungeDB); with it, as with a
    // sort, every match is read and the page cut after
    let text_q = text_of(&selector);
    let whole = sorted || text_q.is_some();
    let filter = RowFilter {
        selector,
        key_names: names.clone(),
        needs_doc,
        resume: resume.clone(),
    };
    let q = ViewQuery {
        start_key: start,
        start_docid,
        end_key: end,
        descending,
        // sorting (and $text) need every match
        skip: if whole { 0 } else { skip },
        limit: if whole { None } else { Some(limit) },
        include_docs,
        conflicts: flag("conflicts")?,
        times: flag("times")?,
        reduce: Some(false),
        update: match body.get("update").and_then(JValue::as_str) {
            Some("false") => Update::False,
            Some("lazy") => Update::Lazy,
            _ => Update::True,
        },
        filter: Some(filter.clone()),
        ..Default::default()
    };
    let ViewResult::Map { rows, .. } = crate::views::query(h, &ix, view, &q)? else {
        return Err(ApiError::new(
            500,
            "internal_server_error",
            "a map query answered with reductions",
        ));
    };
    // rows of documents with readers the user is not among: left out
    let readers = crate::access::doc_filter(h, req)?;
    let mut rows: Vec<(JValue, lounge_views::Row)> = rows
        .into_iter()
        .filter(|r| readers.as_ref().is_none_or(|f| f.admits_id(h, &r.id)))
        .map(|r| (filter.row_json(&r.id, &r.key, &r.value, r.doc.as_ref()), r))
        .collect();
    if let Some(q) = &text_q {
        let found = crate::search::view_text_rows(h, req, ddoc, view, q)?;
        rows.retain(|(_, r)| found.contains(&(r.id.clone(), r.key.to_json_string())));
    }
    if sorted {
        rows.sort_by(|(a, _), (b, _)| {
            for (path, desc) in &sort {
                let o = match (lounge_mango::get(a, path), lounge_mango::get(b, path)) {
                    (Some(x), Some(y)) => lounge_collate::compare(x, y),
                    (None, Some(_)) => Ordering::Less,
                    (Some(_), None) => Ordering::Greater,
                    (None, None) => Ordering::Equal,
                };
                let o = if *desc { o.reverse() } else { o };
                if o != Ordering::Equal {
                    return o;
                }
            }
            Ordering::Equal
        });
    }
    if whole {
        rows = rows
            .into_iter()
            .skip(skip as usize)
            .take(limit.min(usize::MAX as u64) as usize)
            .collect();
    }
    // a full page in key order: where the next one starts
    let bookmark = match rows.last() {
        Some((_, last)) if !whole && rows.len() as u64 == limit => {
            let at = |r: &lounge_views::Row| r.id == last.id && lounge_collate::compare(&r.key, &last.key).is_eq();
            let mut n = rows.iter().rev().take_while(|(_, r)| at(r)).count() as u64;
            // the page did not move past the last bookmark's place
            if let Some((k, id, before)) = &resume {
                if *id == last.id && lounge_collate::compare(k, &last.key).is_eq() {
                    n += before;
                }
            }
            Some(bookmark_text(&last.key, &last.id, n))
        }
        _ => None,
    };
    let out_rows: Vec<JValue> = rows
        .into_iter()
        .map(|(whole, r)| match &fields {
            Some(fs) => {
                let mut o = Object::new();
                for f in fs {
                    let path = lounge_mango::split_field(f);
                    if let Some(v) = lounge_mango::get(&whole, &path) {
                        put_path(&mut o, &path, v.clone());
                    }
                }
                JValue::Object(o)
            }
            None => {
                let mut o = Object::new();
                o.insert("id".into(), s(&r.id));
                o.insert("key".into(), r.key);
                o.insert("value".into(), r.value);
                if let (true, Some(d)) = (include_docs, r.doc) {
                    o.insert("doc".into(), d);
                }
                JValue::Object(o)
            }
        })
        .collect();
    let mut members = vec![("rows", JValue::Array(out_rows))];
    members.push(("bookmark", bookmark.map_or(JValue::Null, s)));
    if p.start.is_none() && p.end.is_none() {
        members.push((
            "warning",
            s(if names.is_empty() {
                "No condition on the key (or key.0): every row of the view was read. Name the key's items with key_names to select on them."
            } else {
                "No condition on the leading key item: every row of the view was read."
            }),
        ));
    }
    let range = obj(vec![
        ("start_key", p.start.unwrap_or(JValue::Null)),
        ("end_key", p.end.unwrap_or(JValue::Null)),
    ]);
    members.push(("range", range));
    Ok(obj(members))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sel(t: &str) -> Selector {
        let v: JValue = serde_json::from_str::<serde_json::Value>(t).unwrap().into();
        Selector::parse(&v).unwrap()
    }

    fn j(t: &str) -> JValue {
        serde_json::from_str::<serde_json::Value>(t).unwrap().into()
    }

    #[test]
    fn plans() {
        let names: Vec<String> = ["age", "sex", "visits"].iter().map(|s| s.to_string()).collect();
        // equality on the first two items, a range on the third
        let p = plan(
            &sel(r#"{"sex": "F", "age": 30, "visits": {"$gte": 5, "$lt": 9}, "value.x": 1}"#),
            &names,
        );
        assert_eq!(p.start, Some(j(r#"[30, "F", 5]"#)));
        assert_eq!(p.end, Some(j(r#"[30, "F", 9, {}]"#)));
        assert_eq!((p.fixed, p.ranged), (2, true));
        // a range on the first item only
        let p = plan(&sel(r#"{"age": {"$gt": 40}, "visits": 3}"#), &names);
        assert_eq!(p.start, Some(j("[40]")));
        assert_eq!(p.end, Some(j("[{}]")));
        // by position, without names
        let p = plan(&sel(r#"{"key.0": "a", "key.1": {"$lte": 2}}"#), &[]);
        assert_eq!(p.start, Some(j(r#"["a"]"#)));
        assert_eq!(p.end, Some(j(r#"["a", 2, {}]"#)));
        // nothing on the first item: all of it
        assert_eq!(plan(&sel(r#"{"sex": "F"}"#), &names), Plan::default());
        // a scalar key
        let p = plan(&sel(r#"{"key": {"$gte": "m"}}"#), &[]);
        assert_eq!((p.start, p.end), (Some(j(r#""m""#)), None));
        // $or is checked row by row
        assert_eq!(
            plan(&sel(r#"{"$or": [{"age": 1}, {"age": 2}]}"#), &names),
            Plan::default()
        );
    }

    #[test]
    fn bookmarks_round_trip() {
        let t = bookmark_text(&j(r#"[30, "F"]"#), "doc/1", 2);
        assert_eq!(bookmark_of(&t).unwrap(), (j(r#"[30, "F"]"#), "doc/1".to_string(), 2));
        assert!(bookmark_of("not a bookmark").is_err());
    }
}
