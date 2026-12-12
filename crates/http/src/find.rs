//! Mango: `/{db}/_index` (json indexes as "query" design documents), `/{db}/_find` and
//! `/{db}/_explain` (`mango_httpd`, `mango_idx`, `mango_cursor_view`).
//!
//! A json index on fields `[f1, ..., fn]` is a view whose key is the list of those fields'
//! values, for the documents that have them all. `_find` picks an index whose fields the
//! selector constrains (every field must be required to exist, the first one constrained by
//! an equality or a range), scans the key range those conditions allow (equalities on the
//! leading fields, then one range), and matches each document against the whole selector.
//! Without a usable index it scans `_all_docs`, with a warning.

use std::ops::Bound;
use std::time::Instant;

use axum::http::Method;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use lounge_collate::{write_sort_key, Collation};
use lounge_db::{AllDocsQuery, OpenOptions, UpdateOptions};
use lounge_jvalue::{JValue, Object};
use lounge_mango::{Cond, Selector};
use lounge_revtree::Rev;
use lounge_views::{push_doc_id, Update, ViewQuery, ViewResult};
use md5::{Digest, Md5};

use lounge_search::analyzer::Flavor;

use crate::couch::{Couch, DbHandle};
use crate::mango_text::TextIndex;
use crate::util::{json, obj, s, ApiError, ApiResult, Req};

fn mango_error(status: u16, error: &str, reason: impl Into<String>) -> ApiError {
    ApiError::new(status, error, reason)
}

fn hex(b: &[u8]) -> String {
    lounge_revtree::rev::hex(b)
}

/// A json index.
#[derive(Clone, Debug)]
struct Index {
    ddoc: String,
    name: String,
    fields: Vec<(String, bool)>,
    partial: Option<JValue>,
}

impl Index {
    fn def_json(&self) -> JValue {
        let fields = self
            .fields
            .iter()
            .map(|(f, asc)| obj(vec![(f.as_str(), s(if *asc { "asc" } else { "desc" }))]))
            .collect();
        let mut d = vec![("fields", JValue::Array(fields))];
        if let Some(p) = &self.partial {
            d.push(("partial_filter_selector", p.clone()));
        }
        obj(d)
    }

    fn json(&self) -> JValue {
        obj(vec![
            ("ddoc", s(&self.ddoc)),
            ("name", s(&self.name)),
            ("type", s("json")),
            ("partitioned", JValue::Bool(false)),
            ("def", self.def_json()),
        ])
    }
}

/// `fields` as given to `_index` or `sort`: names, or `{name: "asc"|"desc"}`.
fn parse_fields(v: &JValue, what: &str) -> Result<Vec<(String, bool)>, ApiError> {
    let bad = || {
        let error = if what == "sort" {
            "invalid_sort_json"
        } else {
            "invalid_index_fields"
        };
        mango_error(
            400,
            error,
            format!("Invalid {what}: must be a list of field names or {{field: \"asc\"|\"desc\"}}"),
        )
    };
    let JValue::Array(a) = v else { return Err(bad()) };
    a.iter()
        .map(|x| match x {
            JValue::Str(f) => Ok((f.to_string(), true)),
            JValue::Object(o) if o.len() == 1 => {
                let (k, d) = o.iter().next().expect("one");
                match d.as_str() {
                    Some("asc") => Ok((k.to_string(), true)),
                    Some("desc") => Ok((k.to_string(), false)),
                    _ => Err(bad()),
                }
            }
            _ => Err(bad()),
        })
        .collect()
}

/// Every json index of a database.
fn indexes(h: &DbHandle) -> Result<std::sync::Arc<Vec<Index>>, ApiError> {
    h.design_read("mango indexes", || read_indexes(h))
}

/// Every text and nouveau index of a database.
fn text_indexes(h: &DbHandle) -> Result<std::sync::Arc<Vec<TextIndex>>, ApiError> {
    h.design_read("mango text indexes", || {
        let q = AllDocsQuery {
            start: Some("_design/".into()),
            end: Some("_design0".into()),
            inclusive_end: false,
            include_docs: true,
            ..Default::default()
        };
        let mut out = Vec::new();
        for row in h.db.all_docs(&q)?.rows {
            let Some(doc) = row.doc else { continue };
            if doc.get("language").and_then(JValue::as_str) == Some("query") {
                out.extend(crate::mango_text::of_ddoc(&row.id, &doc));
            }
        }
        out.sort_by(|a, b| (&a.ddoc, &a.name).cmp(&(&b.ddoc, &b.name)));
        Ok(out)
    })
}

fn read_indexes(h: &DbHandle) -> Result<Vec<Index>, ApiError> {
    let q = AllDocsQuery {
        start: Some("_design/".into()),
        end: Some("_design0".into()),
        inclusive_end: false,
        include_docs: true,
        ..Default::default()
    };
    let mut out = Vec::new();
    for row in h.db.all_docs(&q)?.rows {
        let Some(doc) = row.doc else { continue };
        if doc.get("language").and_then(JValue::as_str) != Some("query") {
            continue;
        }
        let Some(JValue::Object(views)) = doc.get("views") else {
            continue;
        };
        for (name, v) in views {
            let def = v.get("options").and_then(|o| o.get("def"));
            let Some(fields) = def.and_then(|d| d.get("fields")) else {
                continue;
            };
            let Ok(fields) = parse_fields(fields, "index") else {
                continue;
            };
            let partial = def.and_then(|d| d.get("partial_filter_selector")).cloned();
            out.push(Index {
                ddoc: row.id.clone(),
                name: name.to_string(),
                fields,
                partial,
            });
        }
    }
    out.sort_by(|a, b| (&a.ddoc, &a.name).cmp(&(&b.ddoc, &b.name)));
    Ok(out)
}

/// `/{db}/_index` and `/{db}/_index/{ddoc}/json/{name}`.
pub fn index_req(couch: &Couch, h: &DbHandle, rest: &[&str], req: &Req) -> ApiResult {
    match (req.method.clone(), rest) {
        (Method::GET, []) => {
            let mut list = vec![obj(vec![
                ("ddoc", JValue::Null),
                ("name", s("_all_docs")),
                ("type", s("special")),
                (
                    "def",
                    obj(vec![("fields", JValue::Array(vec![obj(vec![("_id", s("asc"))])]))]),
                ),
            ])];
            // json indexes, then text and nouveau ones, by design document
            let mut all: Vec<(String, u8, String, JValue)> = indexes(h)?
                .iter()
                .map(|ix| (ix.ddoc.clone(), 0, ix.name.clone(), ix.json()))
                .collect();
            all.extend(text_indexes(h)?.iter().map(|ix| {
                let order = if ix.flavor == Flavor::Search { 1 } else { 2 };
                (ix.ddoc.clone(), order, ix.name.clone(), ix.json())
            }));
            all.sort_by(|a, b| (&a.0, a.1, &a.2).cmp(&(&b.0, b.1, &b.2)));
            list.extend(all.into_iter().map(|x| x.3));
            // mango_httpd: limit >= 1 and skip >= 0, or a 500
            let bad = || {
                mango_error(
                    500,
                    "invalid_list_index_params",
                    "Index parameter ranges: limit > 1, skip > 0",
                )
            };
            let int = |k: &str| -> Result<Option<i64>, ApiError> {
                req.param(k).map(|v| v.parse::<i64>().map_err(|_| bad())).transpose()
            };
            let total = list.len();
            let limit = match int("limit")? {
                Some(l) if l < 1 => return Err(bad()),
                Some(l) => l as usize,
                None => total,
            };
            let skip = match int("skip")? {
                Some(k) if k < 0 => return Err(bad()),
                Some(k) => (k as usize).min(total),
                None => 0,
            };
            let page: Vec<JValue> = list.into_iter().skip(skip).take(limit).collect();
            Ok(json(
                200,
                &obj(vec![
                    ("total_rows", JValue::Int(total as i64)),
                    ("indexes", JValue::Array(page)),
                ]),
            ))
        }
        (Method::POST, []) => create_index(couch, h, req),
        (Method::POST, ["_bulk_delete"]) => {
            let body = req.json_object()?;
            let Some(JValue::Array(ids)) = body.get("docids") else {
                return Err(mango_error(
                    400,
                    "invalid_bulk_docs",
                    "Bulk Delete requires an array of non-null docids",
                ));
            };
            let (mut success, mut fail) = (Vec::new(), Vec::new());
            for id in ids {
                let Some(id) = id.as_str() else {
                    return Err(mango_error(
                        400,
                        "invalid_bulk_docs",
                        "Bulk Delete requires an array of non-null docids",
                    ));
                };
                let id = design_id(id);
                match delete_index(couch, h, req, &id, None) {
                    Ok(()) => success.push(obj(vec![("id", s(&id)), ("ok", JValue::Bool(true))])),
                    Err(e) => fail.push(obj(vec![("id", s(&id)), ("error", s(e.error))])),
                }
            }
            Ok(json(
                200,
                &obj(vec![("success", JValue::Array(success)), ("fail", JValue::Array(fail))]),
            ))
        }
        (_, ["_bulk_delete"]) => Err(ApiError::method_not_allowed("POST")),
        (Method::DELETE, [ddoc, kind, name]) | (Method::DELETE, ["_design", ddoc, kind, name]) => {
            let kind = match *kind {
                "json" => None,
                "text" => Some(Flavor::Search),
                "nouveau" => Some(Flavor::Nouveau),
                _ => return Err(ApiError::not_found("missing")),
            };
            delete_index(couch, h, req, &design_id(ddoc), Some((kind, name)))?;
            Ok(json(200, &obj(vec![("ok", JValue::Bool(true))])))
        }
        (_, [_, _, _]) | (_, ["_design", _, _, _]) => Err(ApiError::method_not_allowed("DELETE")),
        (_, []) => Err(ApiError::method_not_allowed("GET,POST")),
        _ => Err(ApiError::not_found("missing")),
    }
}

fn design_id(ddoc: &str) -> String {
    if ddoc.starts_with("_design/") {
        ddoc.to_string()
    } else {
        format!("_design/{ddoc}")
    }
}

/// Removes one index of a design document (`name`: of a kind, `None` for json), or all of
/// them; the design document goes when it holds no index left.
fn delete_index(
    couch: &Couch,
    h: &DbHandle,
    req: &Req,
    id: &str,
    name: Option<(Option<Flavor>, &str)>,
) -> Result<(), ApiError> {
    let missing = || ApiError::not_found("missing");
    let mut d = h.db.get_doc(id, None).map_err(|_| missing())?;
    if d.body.get("language").and_then(JValue::as_str) != Some("query") {
        return Err(missing());
    }
    match name {
        Some((Some(flavor), n)) => crate::mango_text::remove(&mut d.body, flavor, n)?,
        Some((None, n)) => {
            let Some(JValue::Object(views)) = d.body.get_mut("views") else {
                return Err(missing());
            };
            if views.shift_remove(n).is_none() {
                return Err(missing());
            }
        }
        None => {
            if !crate::mango_text::holds_indexes(&d.body) {
                return Err(missing());
            }
            for k in ["views", "indexes", "nouveau"] {
                if let Some(JValue::Object(o)) = d.body.get_mut(k) {
                    o.clear();
                }
            }
        }
    }
    if !crate::mango_text::holds_indexes(&d.body) {
        d.deleted = true;
    }
    let rev = d.rev().expect("a stored document");
    d.revs = lounge_db::Revs {
        start: rev.pos,
        ids: vec![rev.id],
    };
    crate::access::update(couch, h, req, vec![d], UpdateOptions::default())?.remove(0)?;
    h.notify(h.db.info()?.update_seq);
    Ok(())
}

fn create_index(couch: &Couch, h: &DbHandle, req: &Req) -> ApiResult {
    let body = req.json_object()?;
    match body.get("type") {
        None => {}
        Some(JValue::Str(t)) if &**t == "json" => {}
        Some(JValue::Str(t)) if &**t == "text" => {
            return crate::mango_text::create(couch, h, req, &body, Flavor::Search)
        }
        Some(JValue::Str(t)) if &**t == "nouveau" => {
            return crate::mango_text::create(couch, h, req, &body, Flavor::Nouveau)
        }
        Some(JValue::Str(t)) => {
            return Err(mango_error(
                400,
                "invalid_index_type",
                format!("Index type `{t}` is not supported"),
            ))
        }
        Some(_) => return Err(mango_error(400, "invalid_index_type", "Invalid index type")),
    }
    // mango_opts: a ddoc and a name are non-empty strings
    for key in ["ddoc", "name"] {
        match body.get(key) {
            None => {}
            Some(JValue::Str(v)) if !v.is_empty() && &**v != "_design/" => {}
            Some(_) => {
                return Err(mango_error(
                    400,
                    "invalid_param",
                    format!("Invalid value for {key}: must be a non-empty string"),
                ))
            }
        }
    }
    let Some(JValue::Object(index)) = body.get("index") else {
        return Err(mango_error(400, "missing_required_key", "Missing required key: index"));
    };
    let fields = parse_fields(index.get("fields").unwrap_or(&JValue::Null), "index")?;
    if fields.is_empty() {
        return Err(mango_error(
            400,
            "invalid_index_fields",
            "Index fields must not be empty",
        ));
    }
    if fields.iter().any(|(f, _)| f.is_empty()) {
        return Err(mango_error(
            400,
            "invalid_index_fields",
            "Index field names must not be empty",
        ));
    }
    if fields.iter().any(|(_, a)| *a != fields[0].1) {
        return Err(mango_error(
            400,
            "unsupported_mixed_sort",
            "Sorts currently only support a single direction for all fields.",
        ));
    }
    // kept normalized, as CouchDB stores it
    let partial = match index.get("partial_filter_selector") {
        Some(p) => Some(
            Selector::parse(p)
                .map_err(|e| mango_error(400, e.kind(), e.0))?
                .to_json(),
        ),
        None => None,
    };
    let mut ix = Index {
        ddoc: String::new(),
        name: String::new(),
        fields,
        partial,
    };
    // mango_idx:gen_name/2 hashes the definition with its options, the name included: two
    // indexes of the same fields but different names go to different design documents
    let options = serde_json::json!([
        serde_json::Value::from(&ix.def_json()),
        body.get("name").map(serde_json::Value::from),
        "json"
    ]);
    let digest = hex(&Md5::digest(options.to_string()));
    let ddoc = body
        .get("ddoc")
        .and_then(JValue::as_str)
        .map_or(digest.clone(), String::from);
    ix.ddoc = if ddoc.starts_with("_design/") {
        ddoc
    } else {
        format!("_design/{ddoc}")
    };
    ix.name = body.get("name").and_then(JValue::as_str).map_or(digest, String::from);
    // the view: fields in order, with the definition kept in options.def
    let mut map_fields = Object::new();
    for (f, asc) in &ix.fields {
        map_fields.insert(f.as_str().into(), s(if *asc { "asc" } else { "desc" }));
    }
    let mut map = vec![("fields", JValue::Object(map_fields))];
    if let Some(p) = &ix.partial {
        map.push(("partial_filter_selector", p.clone()));
    }
    let view = obj(vec![
        ("map", obj(map)),
        ("reduce", s("_count")),
        ("options", obj(vec![("def", ix.def_json())])),
    ]);
    let mut doc = match h.db.get_doc(&ix.ddoc, None) {
        Ok(d) => d,
        Err(_) => lounge_db::Doc {
            id: ix.ddoc.clone(),
            ..Default::default()
        },
    };
    if doc.rev().is_some() && doc.body.get("language").and_then(JValue::as_str) != Some("query") {
        return Err(mango_error(
            400,
            "invalid_design_doc",
            format!("{} is not a query design document", ix.ddoc),
        ));
    }
    doc.body.insert("language".into(), s("query"));
    let views = match doc
        .body
        .entry("views".into())
        .or_insert_with(|| JValue::Object(Object::new()))
    {
        JValue::Object(v) => v,
        other => {
            *other = JValue::Object(Object::new());
            match other {
                JValue::Object(v) => v,
                _ => unreachable!(),
            }
        }
    };
    if let Some(existing) = views.get(ix.name.as_str()) {
        if existing.get("options").and_then(|o| o.get("def")) == Some(&ix.def_json()) {
            return Ok(json(
                200,
                &obj(vec![
                    ("result", s("exists")),
                    ("id", s(&ix.ddoc)),
                    ("name", s(&ix.name)),
                ]),
            ));
        }
    }
    views.insert(ix.name.as_str().into(), view);
    if let Some(rev) = doc.rev() {
        doc.revs = lounge_db::Revs {
            start: rev.pos,
            ids: vec![rev.id],
        };
    }
    crate::access::update(couch, h, req, vec![doc], UpdateOptions::default())?.remove(0)?;
    h.notify(h.db.info()?.update_seq);
    Ok(json(
        200,
        &obj(vec![
            ("result", s("created")),
            ("id", s(&ix.ddoc)),
            ("name", s(&ix.name)),
        ]),
    ))
}

/// A parsed `_find` request.
struct Find {
    /// The response budget per document.
    max_inline: Option<u64>,
    selector: Selector,
    selector_json: JValue,
    limit: u64,
    skip: u64,
    sort: Vec<(String, bool)>,
    fields: Option<Vec<String>>,
    use_index: Option<(String, Option<String>)>,
    bookmark: Option<JValue>,
    stats: bool,
    update: bool,
    conflicts: bool,
    /// As given, for `_explain`.
    r: i64,
    bookmark_text: Option<String>,
    stable: bool,
    allow_fallback: bool,
    /// Documents with readers the user is not among are left out (`doc_readers`).
    doc_filter: Option<crate::access::DocFilter>,
}

/// LoungeDB's `"folder"` (with `"depth"` and `"delimiter"`) in a `_find` body: the selector
/// and-ed with `_id` beginning with the folder's path (which reads only that range of ids),
/// and, with a depth, no more levels than that below it.
pub fn with_folder(selector: JValue, body: &Object) -> Result<JValue, ApiError> {
    folder_condition(selector, body, "_id")
}

/// [`with_folder`] on another field (a view row's `id`).
pub fn folder_condition(selector: JValue, body: &Object, field: &str) -> Result<JValue, ApiError> {
    let Some(f) = body.get("folder") else {
        return Ok(selector);
    };
    let f = f
        .as_str()
        .ok_or_else(|| mango_error(400, "invalid_param", "folder must be a string"))?;
    let delim = match body.get("delimiter") {
        None => "/".to_string(),
        Some(JValue::Str(d)) if !d.is_empty() => d.to_string(),
        Some(_) => {
            return Err(mango_error(
                400,
                "invalid_param",
                "delimiter must be a non-empty string",
            ))
        }
    };
    let prefix = crate::tree::folder_prefix(f, &delim);
    let mut and = vec![selector];
    if !prefix.is_empty() {
        and.push(obj(vec![(field, obj(vec![("$beginsWith", s(&prefix))]))]));
    }
    let depth = match body.get("depth") {
        None => None,
        Some(JValue::Int(d)) => Some(*d),
        Some(JValue::UInt(d)) => Some(i64::try_from(*d).unwrap_or(i64::MAX)),
        Some(_) => Some(0),
    };
    match depth {
        None => {}
        Some(d) if (1..=64).contains(&d) => {
            let mut chars = delim.chars();
            let (Some(c), None) = (chars.next(), chars.next()) else {
                return Err(mango_error(
                    400,
                    "invalid_param",
                    "depth needs a one-character delimiter",
                ));
            };
            let c = regex::escape(&c.to_string());
            let re = format!("^{}(?:[^{c}]*{c}){{0,{}}}[^{c}]*$", regex::escape(&prefix), d - 1);
            and.push(obj(vec![(field, obj(vec![("$regex", s(re))]))]));
        }
        Some(_) => return Err(mango_error(400, "invalid_param", "depth must be 1 to 64")),
    }
    Ok(obj(vec![("$and", JValue::Array(and))]))
}

fn parse_find(req: &Req) -> Result<Find, ApiError> {
    let body = req.json_object()?;
    let selector_json = body
        .get("selector")
        .cloned()
        .ok_or_else(|| mango_error(400, "missing_required_key", "Missing required key: selector"))?;
    let selector_json = with_folder(selector_json, &body)?;
    let selector = Selector::parse(&selector_json).map_err(|e| mango_error(400, e.kind(), e.0))?;
    let uint = |k: &str, d: u64| match body.get(k) {
        None => Ok(d),
        Some(JValue::Int(n)) if *n >= 0 => Ok(*n as u64),
        Some(_) => Err(mango_error(
            400,
            "invalid_param",
            format!("Invalid value for {k}: must be a non-negative integer"),
        )),
    };
    let flag = |k: &str, d: bool| match body.get(k) {
        None => Ok(d),
        Some(JValue::Bool(b)) => Ok(*b),
        Some(_) => Err(mango_error(
            400,
            "invalid_param",
            format!("Invalid value for {k}: must be a boolean"),
        )),
    };
    let sort = match body.get("sort") {
        None => Vec::new(),
        Some(v) => parse_fields(v, "sort")?,
    };
    if sort
        .iter()
        .map(|(_, a)| *a)
        .collect::<std::collections::HashSet<_>>()
        .len()
        > 1
    {
        return Err(mango_error(
            400,
            "unsupported_mixed_sort",
            "Sorts currently only support a single direction for all fields.",
        ));
    }
    let fields = match body.get("fields") {
        None => None,
        // mango_opts: `[]` is every field
        Some(JValue::Array(a)) if a.is_empty() => None,
        Some(JValue::Array(a)) => Some(
            a.iter()
                .map(|f| f.as_str().map(String::from))
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| mango_error(400, "invalid_param", "fields must be a list of strings"))?,
        ),
        Some(_) => return Err(mango_error(400, "invalid_param", "fields must be a list of strings")),
    };
    // mango_opts:validate_use_index/1: "ddoc", "ddoc/name", [ddoc] or [ddoc, name]
    let bad_index = || mango_error(400, "invalid_param", "use_index must be a ddoc or [ddoc, name]");
    let use_index = match body.get("use_index") {
        None | Some(JValue::Null) => None,
        Some(JValue::Str(d)) => {
            let (prefix, rest) = match d.strip_prefix("_design/") {
                Some(r) => ("_design/", r),
                None => ("", &**d),
            };
            let parts: Vec<&str> = rest.split('/').collect();
            match parts.as_slice() {
                [""] => None,
                [a] => Some((format!("{prefix}{a}"), None)),
                [a, b] => Some((format!("{prefix}{a}"), Some(b.to_string()))),
                _ => return Err(bad_index()),
            }
        }
        Some(JValue::Array(a)) => match a.as_slice() {
            [] => None,
            [JValue::Str(d)] => Some((d.to_string(), None)),
            [JValue::Str(d), JValue::Str(n)] => Some((d.to_string(), Some(n.to_string()))),
            _ => return Err(bad_index()),
        },
        Some(_) => return Err(bad_index()),
    };
    let bookmark = match body.get("bookmark").and_then(JValue::as_str) {
        None | Some("nil") | Some("") => None,
        Some(b) => {
            let bad = || {
                let shown = serde_json::Value::String(b.to_string());
                mango_error(400, "invalid_bookmark", format!("Invalid bookmark value: {shown}"))
            };
            let bytes = URL_SAFE_NO_PAD.decode(b.trim_end_matches('=')).map_err(|_| bad())?;
            Some(
                serde_json::from_slice::<serde_json::Value>(&bytes)
                    .map_err(|_| bad())?
                    .into(),
            )
        }
    };
    Ok(Find {
        max_inline: req.max_inline,
        selector,
        selector_json,
        limit: uint("limit", 25)?,
        skip: uint("skip", 0)?,
        sort,
        fields,
        use_index,
        bookmark,
        stats: flag("execution_stats", false)?,
        update: flag("update", true)?,
        conflicts: flag("conflicts", false)?,
        r: match body.get("r") {
            None => 1,
            Some(JValue::Int(n)) if *n >= 1 => *n,
            Some(_) => {
                return Err(mango_error(
                    400,
                    "invalid_param",
                    "Invalid value for r: must be an integer >= 1",
                ))
            }
        },
        bookmark_text: body.get("bookmark").and_then(JValue::as_str).map(String::from),
        stable: flag("stable", false)?,
        allow_fallback: flag("allow_fallback", true)?,
        doc_filter: None,
    })
}

/// How a query will run.
#[allow(clippy::large_enum_variant)]
enum Plan {
    Index {
        ix: Index,
        eq: Vec<JValue>,
        range: Option<(Option<(JValue, bool)>, Option<(JValue, bool)>)>,
        descending: bool,
    },
    AllDocs {
        start: Option<String>,
        end: Option<(String, bool)>,
        descending: bool,
    },
    /// A text or nouveau index.
    Text(TextIndex),
}

/// Whether a condition makes a document need the field (so the index has it).
fn plan(h: &DbHandle, f: &Find) -> Result<(Plan, Option<String>), ApiError> {
    let conj = f.selector.conjuncts();
    let conds_on = |field: &str| -> Vec<&Cond> {
        let path = lounge_mango::split_field(field);
        conj.iter()
            .filter(|(p, _)| *p == path.as_slice())
            .map(|(_, c)| *c)
            .collect()
    };
    let descending = f.sort.first().is_some_and(|(_, asc)| !asc);
    let sort_fields: Vec<&str> = f.sort.iter().map(|(s, _)| s.as_str()).collect();
    let usable = |ix: &Index| -> bool {
        // mango_idx_view:is_usable/3: every column the selector requires, but the sort
        // fields (results have them) and _id/_rev (every document has them) ...
        let fields_ok = ix.fields.iter().all(|(fname, _)| {
            sort_fields.contains(&fname.as_str())
                || fname == "_id"
                || fname == "_rev"
                || f.selector.requires(&lounge_mango::split_field(fname))
        });
        // ... and the sort, can_use_sort/3: after columns the selector holds constant, the sort
        // fields are the next columns
        let sort_ok = sort_fields.is_empty() || {
            let mut cols = ix.fields.iter().map(|(c, _)| c.as_str()).peekable();
            loop {
                match cols.peek() {
                    None => break false,
                    Some(c) if *c == sort_fields[0] => {
                        let rest: Vec<&str> = cols.collect();
                        break rest.len() >= sort_fields.len() && rest[..sort_fields.len()] == sort_fields[..];
                    }
                    Some(c) if conds_on(c).iter().any(|x| matches!(x, Cond::Eq(_))) => {
                        cols.next();
                    }
                    Some(_) => break false,
                }
            }
        };
        fields_ok && sort_ok && ix.partial.as_ref().is_none_or(|_| f.use_index.is_some())
    };
    let all = indexes(h)?;
    let texts = text_indexes(h)?;
    let text_usable = |ix: &TextIndex| ix.mango.usable(&f.selector);
    // use_index naming a text or nouveau index
    if let Some((d, n)) = &f.use_index {
        let d = if d.starts_with("_design/") {
            d.clone()
        } else {
            format!("_design/{d}")
        };
        let named: Vec<&TextIndex> = texts
            .iter()
            .filter(|ix| ix.ddoc == d && n.as_ref().is_none_or(|n| *n == ix.name))
            .collect();
        let json_named = all
            .iter()
            .any(|ix| ix.ddoc == d && n.as_ref().is_none_or(|n| *n == ix.name));
        if let [ix] = named.as_slice() {
            if text_usable(ix) && !json_named {
                return Ok((Plan::Text((*ix).clone()), None));
            }
        }
    }
    let mut warning = None;
    let chosen = match &f.use_index {
        Some((d, n)) => {
            let d = if d.starts_with("_design/") {
                d.clone()
            } else {
                format!("_design/{d}")
            };
            let found = all
                .iter()
                .find(|ix| ix.ddoc == d && n.as_ref().is_none_or(|n| *n == ix.name))
                .cloned();
            match found {
                Some(ix) if usable(&ix) => Some(ix),
                _ => {
                    let msg = match n {
                        Some(n) => format!("{d}, {n} was not used because it is not a valid index for this query."),
                        None => format!("{d} was not used because it does not contain a valid index for this query."),
                    };
                    if !f.allow_fallback {
                        return Err(mango_error(400, "no_usable_index", msg));
                    }
                    warning = Some(msg);
                    None
                }
            }
        }
        None => None,
    };
    let chosen = chosen.or_else(|| {
        // mango_cursor_view:choose_best_index/1: the index whose leading columns cover most
        // of the fields the selector has ranges on, then the one with fewer columns, then by
        // design document and name
        let ranged: std::collections::HashSet<String> = conj
            .iter()
            .filter(|(_, c)| c.range().is_some() || matches!(c, Cond::Exists(true)))
            .map(|(p, _)| p.join("."))
            .collect();
        let prefix = |ix: &Index| ix.fields.iter().take_while(|(f, _)| ranged.contains(f)).count();
        let mut c: Vec<&Index> = all.iter().filter(|ix| usable(ix) && ix.partial.is_none()).collect();
        c.sort_by(|a, b| {
            (ranged.len() - prefix(a), a.fields.len(), &a.ddoc, &a.name).cmp(&(
                ranged.len() - prefix(b),
                b.fields.len(),
                &b.ddoc,
                &b.name,
            ))
        });
        c.first().map(|ix| (*ix).clone())
    });
    if let Some(ix) = chosen {
        // equalities on the leading fields, then the range of the next one
        let mut eq = Vec::new();
        let mut range = None;
        for (fname, _) in &ix.fields {
            let cs = conds_on(fname);
            if let Some(Cond::Eq(v)) = cs.iter().find(|c| matches!(c, Cond::Eq(_))) {
                eq.push(v.clone());
                continue;
            }
            let (mut lo, mut hi): (Option<(JValue, bool)>, Option<(JValue, bool)>) = (None, None);
            for c in cs {
                if let Some((l, u)) = c.range() {
                    if let Some(l) = l {
                        lo = Some(l);
                    }
                    if let Some(u) = u {
                        hi = Some(u);
                    }
                }
            }
            if lo.is_some() || hi.is_some() {
                range = Some((lo, hi));
            }
            break;
        }
        return Ok((
            Plan::Index {
                ix,
                eq,
                range,
                descending,
            },
            warning,
        ));
    }
    // no json index: a text index, then a nouveau one (mango_cursor's order), when usable;
    // two usable of a kind need use_index
    if f.use_index.is_none() || f.allow_fallback {
        for flavor in [Flavor::Search, Flavor::Nouveau] {
            let usable: Vec<&TextIndex> = texts
                .iter()
                .filter(|ix| ix.flavor == flavor && ix.mango.partial.is_none() && text_usable(ix))
                .collect();
            match usable.as_slice() {
                [] => {}
                [ix] => return Ok((Plan::Text((*ix).clone()), warning)),
                _ => {
                    return Err(mango_error(
                        400,
                        "multiple_text_indexes",
                        "You must specify an index with the `use_index` parameter.",
                    ))
                }
            }
        }
    }
    if !f.allow_fallback && f.selector.fields().iter().any(|n| n != "_id") {
        return Err(mango_error(
            400,
            "no_usable_index",
            "No index exists for this selector, try indexing by the selector fields.",
        ));
    }
    if f.sort.iter().any(|(s, _)| s != "_id") {
        return Err(mango_error(
            400,
            "no_usable_index",
            "No index exists for this sort, try indexing by the sort fields.",
        ));
    }
    // _all_docs, narrowed by conditions on _id
    let (mut start, mut end) = (None, None);
    for c in conds_on("_id") {
        match c {
            Cond::Eq(JValue::Str(v)) => {
                start = Some(v.to_string());
                end = Some((v.to_string(), true));
            }
            Cond::Gt(JValue::Str(v)) | Cond::Gte(JValue::Str(v)) => start = Some(v.to_string()),
            Cond::Lt(JValue::Str(v)) => end = Some((v.to_string(), false)),
            Cond::Lte(JValue::Str(v)) => end = Some((v.to_string(), true)),
            Cond::BeginsWith(p) => {
                start = Some(p.clone());
                end = Some((format!("{p}\u{FFFF}"), true));
            }
            _ => {}
        }
    }
    let warning = warning.or(Some(
        "No matching index found, create an index to optimize query time.".into(),
    ));
    Ok((Plan::AllDocs { start, end, descending }, warning))
}

/// The row-key bounds (after the view's prefix) of an index plan.
fn index_bounds(
    eq: &[JValue],
    range: &Option<(Option<(JValue, bool)>, Option<(JValue, bool)>)>,
) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
    // a key is the array [f1, f2, ...]: tag 0x60, then each element's sort key
    let mut base = vec![0x60u8];
    for v in eq {
        write_sort_key(v, Collation::Unicode, &mut base);
    }
    let mut top = base.clone();
    top.push(0xFF);
    let Some((lo, hi)) = range else {
        return (Bound::Included(base), Bound::Excluded(top));
    };
    let key = |v: &JValue| {
        let mut b = base.clone();
        write_sort_key(v, Collation::Unicode, &mut b);
        b
    };
    let lower = match lo {
        None => Bound::Included(base.clone()),
        Some((v, true)) => Bound::Included(key(v)),
        Some((v, false)) => {
            let mut b = key(v);
            b.push(0xFF);
            Bound::Excluded(b)
        }
    };
    let upper = match hi {
        None => Bound::Excluded(top),
        Some((v, true)) => {
            let mut b = key(v);
            b.push(0xFF);
            Bound::Excluded(b)
        }
        Some((v, false)) => Bound::Excluded(key(v)),
    };
    (lower, upper)
}

/// The `fields` of a document (dot paths), as CouchDB projects them.
fn project(doc: &Object, fields: &[String]) -> Object {
    let mut out = Object::new();
    for f in fields {
        let path = lounge_mango::split_field(f);
        // the first step in the document, the rest in its value (no copy of the document)
        let Some((first, rest)) = path.split_first() else {
            continue;
        };
        let Some(v) = doc
            .get(first.as_str())
            .and_then(|x| lounge_mango::get(x, rest))
            .cloned()
        else {
            continue;
        };
        put_nested(&mut out, &path, v);
    }
    out
}

/// Puts `v` at `path` in `out`, making the objects on the way.
fn put_nested(out: &mut Object, path: &[String], v: JValue) {
    let mut cur = out;
    for (i, p) in path.iter().enumerate() {
        if i + 1 == path.len() {
            cur.insert(p.as_str().into(), v);
            return;
        }
        let next = cur
            .entry(p.as_str().into())
            .or_insert_with(|| JValue::Object(Object::new()));
        if !matches!(next, JValue::Object(_)) {
            *next = JValue::Object(Object::new());
        }
        let JValue::Object(n) = next else { unreachable!() };
        cur = n;
    }
}

/// A value read from the stored bytes that renders as it is: no N-D arrays or array data
/// stored apart (those render as JData, which reading the document does).
fn renders_as_is(v: &JValue) -> bool {
    match v {
        JValue::NdArray(_) | JValue::Ext { .. } => false,
        JValue::Array(a) => a.iter().all(renders_as_is),
        JValue::Object(o) => o.values().all(renders_as_is),
        _ => true,
    }
}

/// `mango_idx_view:covers/2`: the fields asked for and selected on are all in the index (or
/// `_id`); no fields, or `[]`, is all of them (mango_opts).
fn covers(cols: &[String], f: &Find) -> bool {
    match &f.fields {
        Some(fields) if !fields.is_empty() => {
            let mut needed: Vec<String> = fields.clone();
            needed.extend(f.selector.fields());
            needed.iter().all(|n| n == "_id" || cols.contains(n))
        }
        _ => false,
    }
}

/// A document made of an index row (a covering index): the key's values at the index's field
/// paths, and the id.
fn doc_of_row(ix: &Index, key: &JValue, id: &str) -> JValue {
    let mut doc = Object::new();
    doc.insert("_id".into(), s(id));
    if let JValue::Array(values) = key {
        for ((field, _), v) in ix.fields.iter().zip(values) {
            let path = lounge_mango::split_field(field);
            let mut at = &mut doc;
            for (i, step) in path.iter().enumerate() {
                if i + 1 == path.len() {
                    at.insert(step.as_str().into(), v.clone());
                } else {
                    let next = at
                        .entry(step.as_str().into())
                        .or_insert_with(|| JValue::Object(Object::new()));
                    if !matches!(next, JValue::Object(_)) {
                        *next = JValue::Object(Object::new());
                    }
                    let JValue::Object(o) = next else { unreachable!() };
                    at = o;
                }
            }
        }
    }
    JValue::Object(doc)
}

struct Run {
    docs: Vec<JValue>,
    bookmark: JValue,
    /// A text index's bookmark, as the search gives it.
    text_bookmark: Option<String>,
    keys_examined: u64,
    docs_examined: u64,
}

fn text_query<'a>(f: &'a Find) -> crate::mango_text::TextQuery<'a> {
    crate::mango_text::TextQuery {
        selector: &f.selector,
        sort: &f.sort,
        limit: f.limit,
        skip: f.skip,
        bookmark: f.bookmark_text.as_deref().filter(|b| !b.is_empty() && *b != "nil"),
        update: f.update,
        conflicts: f.conflicts,
        max_inline: f.max_inline,
        filter: f.doc_filter.as_ref(),
    }
}

fn run(h: &DbHandle, f: &Find, p: &Plan) -> Result<Run, ApiError> {
    if let Plan::Text(ix) = p {
        let found = crate::mango_text::run(h, ix, &text_query(f))?;
        let o = OpenOptions {
            conflicts: f.conflicts,
            max_inline: f.max_inline,
            ..Default::default()
        };
        // `fields` of plain values are read from the stored bytes; other matches are opened
        let ro = lounge_bjdata::ReadOptions::default();
        let paths: Option<Vec<Vec<String>>> = f
            .fields
            .as_ref()
            .map(|fs| fs.iter().map(|x| lounge_mango::split_field(x)).collect());
        let simple = paths.as_ref().is_some_and(|ps| {
            ps.iter().all(|p| {
                !p.is_empty()
                    && p[0] != "_rev"
                    && p.iter().all(|s| s.is_empty() || !s.bytes().all(|c| c.is_ascii_digit()))
            })
        });
        let mut docs = Vec::with_capacity(found.matches.len());
        for m in found.matches {
            let doc = match m {
                crate::mango_text::Match::Raw(id, raw) if simple => {
                    let mut out = Object::new();
                    let mut ok = true;
                    for p in paths.as_ref().expect("fields") {
                        let v = if p.len() == 1 && p[0] == "_id" {
                            Some(s(&id))
                        } else {
                            let steps: Vec<lounge_bjdata::Step> =
                                p.iter().map(|x| lounge_bjdata::Step::Key(x)).collect();
                            lounge_bjdata::get_path(&raw, &steps, &ro).ok().flatten()
                        };
                        if let Some(v) = v {
                            ok &= renders_as_is(&v);
                            put_nested(&mut out, p, v);
                        }
                    }
                    if ok {
                        JValue::Object(out)
                    } else {
                        match h.db.open_doc(&id, &o) {
                            Ok(d) => JValue::Object(d),
                            Err(lounge_db::Error::NotFound(_)) => continue,
                            Err(e) => return Err(e.into()),
                        }
                    }
                }
                crate::mango_text::Match::Raw(id, _) => match h.db.open_doc(&id, &o) {
                    Ok(d) => JValue::Object(d),
                    Err(lounge_db::Error::NotFound(_)) => continue,
                    Err(e) => return Err(e.into()),
                },
                crate::mango_text::Match::Doc(d) => d,
            };
            docs.push(doc);
        }
        let docs = docs
            .into_iter()
            .map(|d| match (&f.fields, d) {
                (Some(fields), JValue::Object(o)) if !simple => JValue::Object(project(&o, fields)),
                (Some(fields), JValue::Object(o)) if o.contains_key("_rev") => JValue::Object(project(&o, fields)),
                (_, d) => d,
            })
            .collect();
        return Ok(Run {
            docs,
            bookmark: JValue::Null,
            text_bookmark: found.bookmark,
            keys_examined: found.examined,
            docs_examined: found.examined,
        });
    }
    const PAGE: u64 = 500;
    let want = f.skip.saturating_add(f.limit);
    let mut matched: Vec<(JValue, JValue)> = Vec::new(); // (bookmark, doc)
    let mut keys_examined = 0u64;
    let mut docs_examined = 0u64;
    let o = OpenOptions {
        conflicts: f.conflicts,
        max_inline: f.max_inline,
        ..Default::default()
    };
    match p {
        Plan::Index {
            ix,
            eq,
            range,
            descending,
        } => {
            let vi = crate::views::index_of(h, &ix.ddoc)?;
            let cols: Vec<String> = ix.fields.iter().map(|(c, _)| c.clone()).collect();
            let covering = covers(&cols, f);
            let (lo, hi) = index_bounds(eq, range);
            let (mut lo, mut hi) = (lo, hi);
            // resume after the bookmark's row
            if let Some(JValue::Array(b)) = &f.bookmark {
                if let [k, JValue::Str(id)] = b.as_slice() {
                    let mut after = Vec::new();
                    write_sort_key(k, Collation::Unicode, &mut after);
                    push_doc_id(&mut after, id);
                    if *descending {
                        hi = Bound::Excluded(after);
                    } else {
                        after.extend_from_slice(&[0xFF; 4]);
                        lo = Bound::Excluded(after);
                    }
                }
            }
            let mut update = if f.update { Update::True } else { Update::False };
            // a first page of what is wanted (and the row after), larger ones after it
            let mut lim = want.saturating_add(1).min(PAGE);
            'pages: loop {
                let q = ViewQuery {
                    raw_bounds: Some((lo.clone(), hi.clone())),
                    descending: *descending,
                    limit: Some(lim),
                    reduce: Some(false),
                    update,
                    ..Default::default()
                };
                update = Update::False;
                let ViewResult::Map { rows, .. } = crate::views::query(h, &vi, &ix.name, &q)? else {
                    break;
                };
                let n = rows.len() as u64;
                // documents are read a run of rows at a time, in one snapshot each
                let mut fetched: std::collections::VecDeque<Result<Object, lounge_db::Error>> = Default::default();
                for (i, row) in rows.iter().enumerate() {
                    keys_examined += 1;
                    if !covering && fetched.is_empty() {
                        let need = (want.saturating_sub(matched.len() as u64)).clamp(16, 256);
                        let ids: Vec<(String, Option<Rev>)> = rows[i..]
                            .iter()
                            .take(need as usize)
                            .map(|r| (r.id.clone(), None))
                            .collect();
                        fetched = h.db.open_docs(&ids, &o)?.into();
                    }
                    let opened = if covering { None } else { fetched.pop_front() };
                    if row.id.starts_with("_design/") {
                        continue;
                    }
                    let d = if covering {
                        doc_of_row(ix, &row.key, &row.id)
                    } else {
                        let Some(Ok(doc)) = opened else { continue };
                        docs_examined += 1;
                        JValue::Object(doc)
                    };
                    let readable = match (&f.doc_filter, &d) {
                        (None, _) => true,
                        (Some(x), _) if covering => x.admits_id(h, &row.id),
                        (Some(x), JValue::Object(o)) => x.admits_doc(o),
                        _ => true,
                    };
                    if readable && f.selector.matches(&d) {
                        matched.push((JValue::Array(vec![row.key.clone(), s(&row.id)]), d));
                        if matched.len() as u64 >= want {
                            // the view fold has read the next row before it stops
                            if i + 1 < rows.len() || n == lim {
                                keys_examined += 1;
                                if !covering {
                                    docs_examined += 1;
                                }
                            }
                            break 'pages;
                        }
                    }
                }
                if n < lim {
                    break;
                }
                lim = lim.saturating_mul(2).min(PAGE);
                let last = rows.last().expect("a full page");
                let mut after = Vec::new();
                write_sort_key(&last.key, Collation::Unicode, &mut after);
                push_doc_id(&mut after, &last.id);
                if *descending {
                    hi = Bound::Excluded(after);
                } else {
                    after.extend_from_slice(&[0xFF; 4]);
                    lo = Bound::Excluded(after);
                }
            }
        }
        Plan::Text(_) => unreachable!("answered above"),
        Plan::AllDocs { start, end, descending } => {
            // in listing order: descending lists from the high end
            let (mut first, last) = if *descending {
                (end.as_ref().map(|(e, _)| e.clone()), start.clone().map(|s| (s, true)))
            } else {
                (start.clone(), end.clone())
            };
            let mut skip_first = None;
            if let Some(JValue::Array(b)) = &f.bookmark {
                if let [JValue::Str(id)] = b.as_slice() {
                    first = Some(id.to_string());
                    skip_first = Some(id.to_string());
                }
            }
            // the stored fields are matched as they are; only matches are rendered
            let mut hits: Vec<(String, Option<Rev>)> = Vec::new();
            let ro = lounge_bjdata::ReadOptions::default();
            // with `fields`, the matches' fields are read from the stored bytes too, rather
            // than rendering each whole document to keep a few of its fields (a field that
            // holds array data, or a step that may index an array, is rendered as before)
            let raw_paths: Option<Vec<Vec<String>>> = f
                .fields
                .as_ref()
                .filter(|fs| !fs.is_empty())
                .map(|fs| fs.iter().map(|x| lounge_mango::split_field(x)).collect::<Vec<_>>())
                .filter(|ps: &Vec<Vec<String>>| {
                    ps.iter().all(|p| {
                        !p.is_empty() && p.iter().all(|s| s.is_empty() || !s.bytes().all(|c| c.is_ascii_digit()))
                    })
                });
            // (position among the hits, the projected document)
            let mut projected: Vec<(usize, Object)> = Vec::new();
            h.db.scan_docs_raw(
                first.as_deref(),
                last.as_ref().map(|(e, inc)| (e.as_str(), *inc)),
                *descending,
                &mut |id, rev, fields| {
                    if skip_first.take().is_some_and(|x| x == id) {
                        return true;
                    }
                    keys_examined += 1;
                    docs_examined += 1;
                    // design documents are not query results (mango_cursor)
                    if id.starts_with("_design/") {
                        return true;
                    }
                    // only the members the selector names are read from the stored bytes
                    let mut lookup = |path: &[String]| -> Option<JValue> {
                        match path {
                            [p] if p == "_id" => Some(s(&id)),
                            [p] if p == "_rev" => Some(s(rev.to_string())),
                            _ => {
                                let steps: Vec<lounge_bjdata::Step> =
                                    path.iter().map(|p| lounge_bjdata::Step::Key(p)).collect();
                                lounge_bjdata::get_path(fields, &steps, &ro).ok().flatten()
                            }
                        }
                    };
                    if !f.selector.matches_with(&mut lookup) {
                        return true;
                    }
                    if let Some(x) = &f.doc_filter {
                        if !x.admits_value(lookup(&[x.field().to_string()]).as_ref()) {
                            return true;
                        }
                    }
                    if let Some(paths) = &raw_paths {
                        let mut out = Object::new();
                        let mut ok = true;
                        for p in paths {
                            if let Some(v) = lookup(p) {
                                ok &= renders_as_is(&v);
                                put_nested(&mut out, p, v);
                            }
                        }
                        if ok {
                            projected.push((hits.len(), out));
                        }
                    }
                    hits.push((id.to_string(), None));
                    (hits.len() as u64) < want
                },
            )?;
            // the matches are rendered together, in one snapshot (those projected already
            // are not)
            let mut ready: std::collections::HashMap<usize, Object> = projected.into_iter().collect();
            let rest: Vec<(String, Option<Rev>)> = hits
                .iter()
                .enumerate()
                .filter(|(i, _)| !ready.contains_key(i))
                .map(|(_, h)| h.clone())
                .collect();
            let mut opened = h.db.open_docs(&rest, &o)?.into_iter();
            for (i, (id, _)) in hits.iter().enumerate() {
                let doc = match ready.remove(&i) {
                    Some(d) => Ok(d),
                    None => opened.next().expect("one per document opened"),
                };
                match doc {
                    Ok(doc) => matched.push((JValue::Array(vec![s(id)]), JValue::Object(doc))),
                    Err(lounge_db::Error::NotFound(_)) => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
    }
    let page: Vec<(JValue, JValue)> = matched
        .into_iter()
        .skip(f.skip as usize)
        .take(f.limit as usize)
        .collect();
    let bookmark = page
        .last()
        .map(|(b, _)| b.clone())
        .unwrap_or_else(|| f.bookmark.clone().unwrap_or(JValue::Null));
    let docs = page
        .into_iter()
        .map(|(_, d)| match (&f.fields, d) {
            (Some(fields), JValue::Object(o)) => JValue::Object(project(&o, fields)),
            (_, d) => d,
        })
        .collect();
    Ok(Run {
        docs,
        bookmark,
        text_bookmark: None,
        keys_examined,
        docs_examined,
    })
}

fn bookmark_text(b: &JValue) -> String {
    if matches!(b, JValue::Null) {
        return "nil".into();
    }
    URL_SAFE_NO_PAD.encode(serde_json::Value::from(b).to_string())
}

/// `POST /{db}/_find`.
pub fn find(h: &DbHandle, req: &Req) -> ApiResult {
    if req.method != Method::POST {
        return Err(ApiError::method_not_allowed("POST"));
    }
    Ok(req.reply(200, &find_value(h, req)?))
}

/// `_find`'s answer.
pub fn find_value(h: &DbHandle, req: &Req) -> Result<JValue, ApiError> {
    let t0 = Instant::now();
    let mut f = parse_find(req)?;
    f.doc_filter = crate::access::doc_filter(h, req)?;
    let (p, warning) = plan(h, &f)?;
    let r = run(h, &f, &p)?;
    let n = r.docs.len();
    // LoungeDB: `"sizes": true`, each document's size, in the order of `docs`
    let sizes = match req.json_object()?.get("sizes") {
        Some(JValue::Bool(true)) => Some(
            r.docs
                .iter()
                .map(|d| match d.get("_id").and_then(JValue::as_str) {
                    Some(id) => crate::sizes::total(h, id),
                    None => Ok(JValue::Null),
                })
                .collect::<Result<Vec<_>, _>>()?,
        ),
        _ => None,
    };
    let mut out = vec![
        ("docs", JValue::Array(r.docs)),
        (
            "bookmark",
            s(match &r.text_bookmark {
                Some(b) => b.clone(),
                None if matches!(p, Plan::Text(_)) => "nil".into(),
                None => bookmark_text(&r.bookmark),
            }),
        ),
    ];
    if let Some(sz) = sizes {
        out.push(("sizes", JValue::Array(sz)));
    }
    if let Some(w) = warning {
        out.push(("warning", s(w)));
    }
    if f.stats {
        out.push((
            "execution_stats",
            obj(vec![
                ("total_keys_examined", JValue::Int(r.keys_examined as i64)),
                // documents read with r > 1 are quorum reads
                (
                    "total_docs_examined",
                    JValue::Int(if f.r > 1 { 0 } else { r.docs_examined as i64 }),
                ),
                (
                    "total_quorum_docs_examined",
                    JValue::Int(if f.r > 1 { r.docs_examined as i64 } else { 0 }),
                ),
                ("results_returned", JValue::Int(n as i64)),
                ("execution_time_ms", JValue::Float(t0.elapsed().as_secs_f64() * 1000.0)),
            ]),
        ));
    }
    Ok(obj(out))
}

/// `POST /{db}/_explain`.
pub fn explain(h: &DbHandle, req: &Req) -> ApiResult {
    if req.method != Method::POST {
        return Err(ApiError::method_not_allowed("POST"));
    }
    let f = parse_find(req)?;
    let (p, _) = plan(h, &f)?;
    if let Plan::Text(ix) = &p {
        return explain_text(h, &f, ix);
    }
    // mango_cursor_view:maybe_replace_max_json/1: the open high end shows as "<MAX>"
    let max = || s("<MAX>");
    let (index, start_key, end_key, descending, columns) = match &p {
        Plan::Index {
            ix,
            eq,
            range,
            descending,
        } => {
            let mut start = eq.clone();
            let mut end = eq.clone();
            if let Some((lo, hi)) = range {
                if let Some((v, _)) = lo {
                    start.push(v.clone());
                }
                match hi {
                    // an inclusive end takes every longer key (mango_idx_view:end_key/1)
                    Some((v, true)) => {
                        end.push(v.clone());
                        end.push(max());
                    }
                    Some((v, false)) => end.push(v.clone()),
                    None => end.push(max()),
                }
            } else {
                end.push(max());
            }
            let columns: Vec<String> = ix.fields.iter().map(|(f, _)| f.clone()).collect();
            (
                ix.json(),
                JValue::Array(start),
                JValue::Array(end),
                *descending,
                Some(columns),
            )
        }
        Plan::Text(_) => unreachable!("explained above"),
        Plan::AllDocs { start, end, descending } => (
            obj(vec![
                ("ddoc", JValue::Null),
                ("name", s("_all_docs")),
                ("type", s("special")),
                (
                    "def",
                    obj(vec![("fields", JValue::Array(vec![obj(vec![("_id", s("asc"))])]))]),
                ),
            ]),
            start.as_ref().map_or(JValue::Null, s),
            end.as_ref().map_or_else(max, |(e, _)| s(e)),
            *descending,
            None,
        ),
    };
    let covering = columns.as_ref().is_some_and(|cols| covers(cols, &f));
    // a descending scan starts at the high end (mrargs as the view sees them)
    let (start_key, end_key) = if descending {
        (end_key, start_key)
    } else {
        (start_key, end_key)
    };
    let sort = {
        let mut o = Object::new();
        for (k, a) in &f.sort {
            o.insert(k.as_str().into(), s(if *a { "asc" } else { "desc" }));
        }
        JValue::Object(o)
    };
    let fields = JValue::Array(f.fields.iter().flatten().map(s).collect());
    let use_index = JValue::Array(match &f.use_index {
        None => Vec::new(),
        Some((d, None)) => vec![s(d)],
        Some((d, Some(n))) => vec![s(d), s(n)],
    });
    Ok(json(
        200,
        &obj(vec![
            ("dbname", s(h.db.name())),
            ("index", index),
            ("partitioned", JValue::Bool(false)),
            ("selector", f.selector_json.clone()),
            (
                "opts",
                obj(vec![
                    ("use_index", use_index),
                    ("bookmark", s(f.bookmark_text.as_deref().unwrap_or("nil"))),
                    ("limit", JValue::Int(f.limit as i64)),
                    ("skip", JValue::Int(f.skip as i64)),
                    ("sort", sort),
                    ("fields", fields.clone()),
                    ("partition", s("")),
                    ("r", JValue::Int(f.r)),
                    ("conflicts", JValue::Bool(f.conflicts)),
                    ("execution_stats", JValue::Bool(f.stats)),
                    ("update", JValue::Bool(f.update)),
                    ("stable", JValue::Bool(f.stable)),
                    ("stale", JValue::Bool(false)),
                    ("allow_fallback", JValue::Bool(f.allow_fallback)),
                ]),
            ),
            ("limit", JValue::Int(f.limit as i64)),
            ("skip", JValue::Int(f.skip as i64)),
            ("fields", fields),
            ("index_candidates", JValue::Array(Vec::new())),
            ("selector_hints", JValue::Array(Vec::new())),
            (
                "mrargs",
                obj(vec![
                    ("include_docs", JValue::Bool(!covering)),
                    ("view_type", s("map")),
                    ("reduce", JValue::Bool(false)),
                    ("partition", JValue::Null),
                    ("start_key", start_key),
                    ("end_key", end_key),
                    ("direction", s(if descending { "rev" } else { "fwd" })),
                    ("stable", JValue::Bool(f.stable)),
                    ("update", JValue::Bool(f.update)),
                    ("conflicts", s(if f.conflicts { "true" } else { "undefined" })),
                ]),
            ),
            ("covering", JValue::Bool(covering)),
        ]),
    ))
}

/// The options `_explain` echoes.
fn explain_opts(f: &Find) -> JValue {
    let sort = {
        let mut o = Object::new();
        for (k, a) in &f.sort {
            o.insert(k.as_str().into(), s(if *a { "asc" } else { "desc" }));
        }
        JValue::Object(o)
    };
    let use_index = JValue::Array(match &f.use_index {
        None => Vec::new(),
        Some((d, None)) => vec![s(d)],
        Some((d, Some(n))) => vec![s(d), s(n)],
    });
    obj(vec![
        ("use_index", use_index),
        ("bookmark", s(f.bookmark_text.as_deref().unwrap_or("nil"))),
        ("limit", JValue::Int(f.limit as i64)),
        ("skip", JValue::Int(f.skip as i64)),
        ("sort", sort),
        ("fields", JValue::Array(f.fields.iter().flatten().map(s).collect())),
        ("partition", s("")),
        ("r", JValue::Int(f.r)),
        ("conflicts", JValue::Bool(f.conflicts)),
        ("execution_stats", JValue::Bool(f.stats)),
        ("update", JValue::Bool(f.update)),
        ("stable", JValue::Bool(f.stable)),
        ("stale", JValue::Bool(false)),
        ("allow_fallback", JValue::Bool(f.allow_fallback)),
    ])
}

/// `_explain` of a text or nouveau index (`mango_cursor_text:explain/1`): the Lucene query and
/// sort.
fn explain_text(h: &DbHandle, f: &Find, ix: &TextIndex) -> ApiResult {
    let (query, sort) = crate::mango_text::query_of(ix, &text_query(f))?;
    let sort = match sort {
        None if ix.flavor == Flavor::Search => s("relevance"),
        None => JValue::Null,
        Some(l) => JValue::Array(l.into_iter().map(s).collect()),
    };
    Ok(json(
        200,
        &obj(vec![
            ("dbname", s(h.db.name())),
            ("index", ix.json()),
            ("partitioned", JValue::Bool(false)),
            ("selector", f.selector_json.clone()),
            ("opts", explain_opts(f)),
            ("limit", JValue::Int(f.limit.min(200) as i64)),
            ("skip", JValue::Int(f.skip as i64)),
            ("fields", JValue::Array(f.fields.iter().flatten().map(s).collect())),
            ("index_candidates", JValue::Array(Vec::new())),
            ("selector_hints", JValue::Array(Vec::new())),
            ("query", s(query)),
            ("partition", JValue::Null),
            ("sort", sort),
        ]),
    ))
}

/// Used by `_changes?filter=_selector`.
pub fn selector_of(v: &JValue) -> Result<Selector, ApiError> {
    Selector::parse(v).map_err(|e| mango_error(400, e.kind(), e.0))
}
