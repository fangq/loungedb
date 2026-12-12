//! Folders (LoungeDB): documents whose ids are paths, `study1/sub-01/T1w`, seen as a tree.
//!
//! Ids sort by their bytes, so a folder's documents are one range of ids. Under
//! `/{db}/_tree/`:
//!
//! - `/{db}/_tree/a/b/doc`: the document `a/b/doc` (GET, PUT, DELETE, HEAD, COPY), without
//!   `%2F` in the URL.
//! - `GET /{db}/_tree/a/b/` (a trailing `/`): the folder's subfolders, with their document
//!   counts (from the id index's count blocks, not by reading them), and its documents;
//!   `depth`, `limit`, `bookmark`, `include_docs`, `counts=false`.
//! - `GET /{db}/_tree/a/b/?stats=true`: the folder's usage counts, summed.
//! - `DELETE /{db}/_tree/a/b/?recursive=true`: every document under it.
//! - `POST /{db}/_tree/a/b/ {"move_to": "x/y/"}`: every document under it copied to the
//!   new path, then deleted.
//!
//! `delimiter` (default `/`) joins the URL's path steps into an id, so ids written as
//! `a--b--doc` are `/{db}/_tree/a/b/doc?delimiter=--`.

use axum::http::Method;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use lounge_db::{AllDocsQuery, Doc, UpdateOptions};
use lounge_jvalue::{JValue, Object};

use crate::couch::{Couch, DbHandle};
use crate::util::{json, obj, s, ApiError, ApiResult, Req};

const DEFAULT_LIMIT: u64 = 1000;
/// Documents read, written or deleted per step of a folder operation.
const BATCH: u64 = 200;

fn bad(reason: impl Into<String>) -> ApiError {
    ApiError::bad_request(reason)
}

/// The request's delimiter (default `/`).
pub fn delimiter(req: &Req) -> Result<String, ApiError> {
    match req.param("delimiter") {
        None => Ok("/".into()),
        Some("") => Err(bad("delimiter must not be empty")),
        Some(d) => Ok(d.to_string()),
    }
}

/// The smallest string after every string that starts with `s` (`a/b/` -> `a/b0`): the
/// end of a folder's id range, exclusive.
pub fn successor(s: &str) -> String {
    let mut chars: Vec<char> = s.chars().collect();
    while let Some(c) = chars.pop() {
        let next = (c as u32 + 1..=char::MAX as u32).find_map(char::from_u32);
        if let Some(n) = next {
            chars.push(n);
            return chars.into_iter().collect();
        }
    }
    // only char::MAX: nothing comes after
    format!("{s}\u{10FFFF}")
}

/// A folder path as an id prefix: `a/b` (or `a/b/`) -> `a/b/`; empty: the root.
pub fn folder_prefix(path: &str, delim: &str) -> String {
    let p = path.trim_end_matches(delim);
    if p.is_empty() {
        String::new()
    } else {
        format!("{p}{delim}")
    }
}

/// The ids under a folder: `[prefix, successor(prefix))` as an `_all_docs` range.
pub fn folder_range(q: &mut AllDocsQuery, prefix: &str) {
    if prefix.is_empty() {
        return;
    }
    let (lo, hi) = (prefix.to_string(), successor(prefix));
    if q.descending {
        // from the top: the last id under the folder is below hi; start at the largest id
        // with the prefix
        let top = format!("{prefix}\u{10FFFF}");
        q.start = Some(q.start.take().map_or(top.clone(), |s| s.min(top)));
        q.end = Some(q.end.take().map_or(lo.clone(), |e| e.max(lo)));
    } else {
        q.start = Some(q.start.take().map_or(lo.clone(), |s| s.max(lo)));
        match q.end.take() {
            Some(e) if e < hi => q.end = Some(e),
            _ => {
                q.end = Some(hi);
                q.inclusive_end = false;
            }
        }
    }
}

/// Live documents with ids in `[lo, hi)`, from the count blocks (sums over shards).
fn count(h: &DbHandle, lo: &str, hi: &str) -> Result<u64, ApiError> {
    let at = |k: &str| -> Result<u64, ApiError> {
        Ok(h.db
            .all_docs(&AllDocsQuery {
                start: Some(k.to_string()),
                limit: Some(0),
                ..Default::default()
            })?
            .offset)
    };
    Ok(at(hi)?.saturating_sub(at(lo)?))
}

fn bookmark_text(cursor: &str, skip: u64) -> String {
    URL_SAFE_NO_PAD.encode(JValue::Array(vec![s(cursor), JValue::UInt(skip)]).to_json_string())
}

fn bookmark_of(t: &str) -> Result<(String, u64), ApiError> {
    let invalid = || ApiError::new(400, "invalid_bookmark", format!("Invalid bookmark value: {t}"));
    let b = URL_SAFE_NO_PAD.decode(t.trim_end_matches('=')).map_err(|_| invalid())?;
    let v: serde_json::Value = serde_json::from_slice(&b).map_err(|_| invalid())?;
    match v.as_array().map(Vec::as_slice) {
        Some([serde_json::Value::String(c), n]) => Ok((c.clone(), n.as_u64().ok_or_else(invalid)?)),
        _ => Err(invalid()),
    }
}

/// `/{db}/_tree/...`: `steps` are the URL's path steps after `_tree`; a trailing empty one
/// marks a folder.
pub fn tree_req(couch: &Couch, h: &DbHandle, steps: &[&str], req: &Req) -> ApiResult {
    let delim = delimiter(req)?;
    let folder = steps.is_empty() || steps.last().is_some_and(|l| l.is_empty());
    let names: Vec<&str> = steps.iter().copied().filter(|x| !x.is_empty()).collect();
    if !folder {
        let id = names.join(&delim);
        // a document with readers the user is not among: not there
        let reads = matches!(req.method, Method::GET | Method::HEAD | Method::PATCH) || req.method.as_str() == "COPY";
        if reads {
            if let Some(f) = crate::access::doc_filter(h, req)? {
                if !f.admits_id(h, &id) {
                    return Err(crate::access::hidden());
                }
            }
        }
        if req.method == Method::PATCH {
            return crate::patch::patch_doc(couch, h, &id, req);
        }
        return crate::api::doc_req(couch, h, &id, req);
    }
    let prefix = folder_prefix(&names.join(&delim), &delim);
    match req.method {
        Method::GET | Method::HEAD if req.param("stats").is_some() => folder_stats(couch, h, &prefix, req),
        Method::GET | Method::HEAD => list(h, &prefix, &delim, req),
        Method::DELETE => delete_folder(couch, h, &prefix, req),
        Method::POST => move_folder(couch, h, &prefix, &delim, req),
        _ => Err(ApiError::method_not_allowed("GET,HEAD,DELETE,POST")),
    }
}

/// A folder's subfolders and documents, `depth` levels down, in id order.
fn list(h: &DbHandle, prefix: &str, delim: &str, req: &Req) -> ApiResult {
    let depth = match req.param("depth") {
        None => 1,
        Some(d) => d
            .parse::<usize>()
            .ok()
            .filter(|d| (1..=64).contains(d))
            .ok_or_else(|| bad("depth must be 1 to 64"))?,
    };
    let limit = req.uint("limit")?.unwrap_or(DEFAULT_LIMIT).max(1);
    // sizes=true: each document's, and each folder's total (which reads all of it)
    let sizes = req.flag_or("sizes", false)?;
    let counts = req.flag_or("counts", true)?;
    let include_docs = req.flag_or("include_docs", false)?;
    let readers = crate::access::doc_filter(h, req)?;
    let end = (!prefix.is_empty()).then(|| successor(prefix));
    let (mut cursor, mut skip) = match req.param("bookmark") {
        Some(b) if !b.is_empty() => bookmark_of(b)?,
        _ => (prefix.to_string(), 0),
    };
    let mut folders = Vec::new();
    let mut docs = Vec::new();
    let mut entries = 0u64;
    let mut bookmark = None;
    'outer: loop {
        let rows =
            h.db.all_docs(&AllDocsQuery {
                start: Some(cursor.clone()),
                end: end.clone(),
                inclusive_end: false,
                skip,
                limit: Some(BATCH),
                include_docs,
                ..Default::default()
            })?
            .rows;
        let n = rows.len() as u64;
        for row in rows {
            if entries >= limit {
                bookmark = Some(bookmark_text(&cursor, skip));
                break 'outer;
            }
            // the root leaves out the design documents
            if prefix.is_empty() && row.id.starts_with("_design/") {
                cursor = successor("_design/");
                skip = 0;
                continue 'outer;
            }
            let rest = &row.id[prefix.len()..];
            // the place of the depth-th delimiter, if there is one
            let mut at = 0;
            let mut cut = None;
            for _ in 0..depth {
                match rest[at..].find(delim) {
                    Some(i) => {
                        cut = Some(at + i);
                        at += i + delim.len();
                    }
                    None => {
                        cut = None;
                        break;
                    }
                }
            }
            match cut {
                Some(c) => {
                    let path = format!("{prefix}{}{delim}", &rest[..c]);
                    let next = successor(&path);
                    let mut f = Object::new();
                    f.insert("name".into(), s(&rest[..c]));
                    f.insert("path".into(), s(&path));
                    if counts {
                        f.insert("docs".into(), JValue::UInt(count(h, &path, &next)?));
                    }
                    if sizes {
                        f.insert("size".into(), crate::sizes::folder_json(h, &path)?);
                    }
                    folders.push(JValue::Object(f));
                    entries += 1;
                    // past the folder
                    cursor = next;
                    skip = 0;
                    continue 'outer;
                }
                None => {
                    // a document with readers the user is not among: passed over
                    let readable = readers.as_ref().is_none_or(|f| match &row.doc {
                        Some(doc) => f.admits_doc(doc),
                        None => f.admits_id(h, &row.id),
                    });
                    if !readable {
                        if cursor == row.id {
                            skip += 1;
                        } else {
                            cursor = row.id.clone();
                            skip = 1;
                        }
                        continue;
                    }
                    let mut d = Object::new();
                    d.insert("id".into(), s(&row.id));
                    d.insert("name".into(), s(rest));
                    if let Some(r) = &row.rev {
                        d.insert("rev".into(), s(r.to_string()));
                    }
                    if sizes {
                        d.insert("size".into(), crate::sizes::total(h, &row.id)?);
                    }
                    if let Some(doc) = row.doc {
                        d.insert("doc".into(), JValue::Object(doc));
                    }
                    docs.push(JValue::Object(d));
                    entries += 1;
                    if cursor == row.id {
                        skip += 1;
                    } else {
                        cursor = row.id.clone();
                        skip = 1;
                    }
                }
            }
        }
        if n < BATCH {
            break;
        }
    }
    let mut out = vec![
        ("path", s(prefix)),
        ("delimiter", s(delim)),
        ("folders", JValue::Array(folders)),
        ("docs", JValue::Array(docs)),
        ("bookmark", bookmark.map_or(JValue::Null, s)),
    ];
    if sizes && !prefix.is_empty() {
        out.push(("size", crate::sizes::folder_json(h, prefix)?));
    }
    if counts && !prefix.is_empty() {
        let end = end.as_deref().expect("a folder");
        out.insert(1, ("total_docs", JValue::UInt(count(h, prefix, end)?)));
    }
    Ok(req.reply(200, &obj(out)))
}

/// The ids (and winning revisions) under a folder, `BATCH` at a time from `after`.
fn page(h: &DbHandle, prefix: &str, after: Option<&str>) -> Result<Vec<(String, lounge_revtree::Rev)>, ApiError> {
    let end = successor(prefix);
    let rows =
        h.db.all_docs(&AllDocsQuery {
            start: Some(after.map_or(prefix.to_string(), str::to_string)),
            end: Some(end),
            inclusive_end: false,
            skip: u64::from(after.is_some()),
            limit: Some(BATCH),
            ..Default::default()
        })?
        .rows;
    Ok(rows.into_iter().filter_map(|r| Some((r.id, r.rev?))).collect())
}

fn error_row(id: &str, e: &lounge_db::Error) -> JValue {
    let e: ApiError = e.clone().into();
    obj(vec![("id", s(id)), ("error", s(&e.error)), ("reason", s(&e.reason))])
}

/// `DELETE /{db}/_tree/a/b/?recursive=true`.
fn delete_folder(couch: &Couch, h: &DbHandle, prefix: &str, req: &Req) -> ApiResult {
    if prefix.is_empty() {
        return Err(bad("the root is not deleted: delete the database instead"));
    }
    if !req.flag_or("recursive", false)? {
        return Err(bad("deleting a folder needs recursive=true"));
    }
    let (mut deleted, mut errors) = (0u64, Vec::new());
    let mut after: Option<String> = None;
    loop {
        let list = page(h, prefix, after.as_deref())?;
        let Some((last, _)) = list.last() else { break };
        after = Some(last.clone());
        let docs: Vec<Doc> = list
            .iter()
            .map(|(id, rev)| Doc {
                id: id.clone(),
                revs: lounge_db::Revs {
                    start: rev.pos,
                    ids: vec![rev.id.clone()],
                },
                deleted: true,
                ..Default::default()
            })
            .collect();
        let n = docs.len() as u64;
        for ((id, _), r) in list
            .iter()
            .zip(crate::access::update(couch, h, req, docs, UpdateOptions::default())?)
        {
            match r {
                Ok(_) => deleted += 1,
                Err(e) => errors.push(error_row(id, &e)),
            }
        }
        if n < BATCH {
            break;
        }
    }
    if let Ok(i) = h.db.info() {
        h.notify(i.update_seq);
    }
    Ok(json(
        200,
        &obj(vec![
            ("ok", JValue::Bool(errors.is_empty())),
            ("path", s(prefix)),
            ("deleted", JValue::UInt(deleted)),
            ("errors", JValue::Array(errors)),
        ]),
    ))
}

/// `POST /{db}/_tree/a/b/ {"move_to": "x/y/"}`: each document copied to the new path (its
/// attachments and arrays too), then deleted; one that cannot be written there (an id
/// already taken) stays where it was.
fn move_folder(couch: &Couch, h: &DbHandle, prefix: &str, delim: &str, req: &Req) -> ApiResult {
    let body = req.json_object()?;
    let to = body
        .get("move_to")
        .and_then(JValue::as_str)
        .ok_or_else(|| bad("move_to (the new folder path) is required"))?;
    let dest = folder_prefix(to, delim);
    if prefix.is_empty() || dest.is_empty() {
        return Err(bad("the root cannot be moved, nor moved into"));
    }
    if dest.starts_with(prefix) || prefix.starts_with(&dest) {
        return Err(bad("a folder cannot be moved into itself or into a folder above it"));
    }
    let (mut moved, mut errors) = (0u64, Vec::new());
    let mut after: Option<String> = None;
    loop {
        let list = page(h, prefix, after.as_deref())?;
        let Some((last, _)) = list.last() else { break };
        after = Some(last.clone());
        let n = list.len() as u64;
        // the copies
        let mut copies = Vec::with_capacity(list.len());
        let mut sources = Vec::with_capacity(list.len());
        for (id, rev) in &list {
            let target = format!("{dest}{}", &id[prefix.len()..]);
            match crate::api::copy_of(h, id, Some(rev), &target) {
                Ok(d) => {
                    copies.push(d);
                    sources.push((id.clone(), rev.clone()));
                }
                Err(e) => errors.push(obj(vec![
                    ("id", s(id)),
                    ("error", s(&e.error)),
                    ("reason", s(&e.reason)),
                ])),
            }
        }
        let written = crate::access::update(couch, h, req, copies, UpdateOptions::default())?;
        // the sources of the copies written
        let mut gone = Vec::new();
        let mut gone_ids = Vec::new();
        for ((id, rev), r) in sources.into_iter().zip(written) {
            match r {
                Ok(_) => {
                    gone.push(Doc {
                        id: id.clone(),
                        revs: lounge_db::Revs {
                            start: rev.pos,
                            ids: vec![rev.id],
                        },
                        deleted: true,
                        ..Default::default()
                    });
                    gone_ids.push(id);
                }
                Err(e) => errors.push(error_row(&id, &e)),
            }
        }
        for (id, r) in gone_ids
            .iter()
            .zip(crate::access::update(couch, h, req, gone, UpdateOptions::default())?)
        {
            match r {
                Ok(_) => moved += 1,
                Err(e) => errors.push(error_row(id, &e)),
            }
        }
        if n < BATCH {
            break;
        }
    }
    if let Ok(i) = h.db.info() {
        h.notify(i.update_seq);
    }
    Ok(json(
        200,
        &obj(vec![
            ("ok", JValue::Bool(errors.is_empty())),
            ("from", s(prefix)),
            ("to", s(&dest)),
            ("moved", JValue::UInt(moved)),
            ("errors", JValue::Array(errors)),
        ]),
    ))
}

/// `GET /{db}/_tree/a/b/?stats=true`: the usage counts of the folder's documents and
/// attachments, summed (who may see them: as for `/{db}/_stats`).
pub fn folder_stats(couch: &Couch, h: &DbHandle, prefix: &str, req: &Req) -> ApiResult {
    crate::usage::check_visible(couch, h, req)?;
    let db = h.db.name();
    let sum = |scope: u8| {
        let mut p = db.as_bytes().to_vec();
        p.push(0);
        p.push(scope);
        p.extend_from_slice(prefix.as_bytes());
        let mut by: std::collections::BTreeMap<String, u64> = Default::default();
        for (k, n) in couch.usage.totals(&p) {
            // the metric: after the last 0
            if let Some(i) = k.iter().rposition(|c| *c == 0) {
                *by.entry(String::from_utf8_lossy(&k[i + 1..]).into_owned()).or_insert(0) += n;
            }
        }
        JValue::Object(
            by.into_iter()
                .map(|(k, v)| (k.into_boxed_str(), JValue::UInt(v)))
                .collect(),
        )
    };
    let mut out = vec![("db", s(db)), ("path", s(prefix))];
    if !prefix.is_empty() {
        out.push(("docs", JValue::UInt(count(h, prefix, &successor(prefix))?)));
    }
    out.push(("totals", sum(b'O')));
    out.push(("attachments", sum(b'A')));
    Ok(json(200, &obj(out)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn successors() {
        assert_eq!(successor("a/b/"), "a/b0");
        assert_eq!(successor("a--"), "a-.");
        assert_eq!(successor("é"), "ê");
        // past the surrogates
        assert_eq!(successor("\u{D7FF}"), "\u{E000}");
        assert_eq!(successor("a\u{10FFFF}"), "b");
        for p in ["a/b/", "x--", "z/"] {
            let next = successor(p);
            assert!(format!("{p}\u{10FFFF}zzz").as_str() < next.as_str());
            assert!(p < next.as_str());
        }
    }

    #[test]
    fn prefixes() {
        assert_eq!(folder_prefix("a/b", "/"), "a/b/");
        assert_eq!(folder_prefix("a/b/", "/"), "a/b/");
        assert_eq!(folder_prefix("", "/"), "");
        assert_eq!(folder_prefix("a--b", "--"), "a--b--");
    }
}
