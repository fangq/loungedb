//! Folders of attachments (LoungeDB): attachment names that are paths, `func/run-1/bold.nii.gz`,
//! seen as a tree inside one document.
//!
//! - `GET /{db}/{doc}/_files/func/`: the folder's subfolders (with their file counts and
//!   bytes) and files (size, type, digest, revpos), from the document's attachment list;
//!   `depth`, `rev`, `delimiter`.
//! - `GET /{db}/{doc}?atts_under=func/`: the document with only that folder's attachments.
//! - `DELETE /{db}/{doc}/_files/func/?rev=...`: every file under it, in one revision.
//! - `POST /{db}/{doc}/_files/func/ {"move_to": "old/func/"}` (`?rev=`): renamed in one
//!   revision; the data is not copied (attachments are stored by content).
//! - `GET /{db}/{doc}/_files/func/?stats=true`: the folder's usage counts, summed.
//!
//! Attachment names may not start with `_`, so `_files` names no attachment.

use std::collections::BTreeMap;

use axum::http::Method;
use lounge_db::{Att, Doc, UpdateOptions};
use lounge_jvalue::{JValue, Object};

use crate::couch::{Couch, DbHandle};
use crate::tree::{delimiter, folder_prefix};
use crate::util::{json, obj, ok_with, s, ApiError, ApiResult, Req};

fn bad(reason: impl Into<String>) -> ApiError {
    ApiError::bad_request(reason)
}

fn digest_text(d: &[u8; 16]) -> String {
    format!(
        "md5-{}",
        base64::Engine::encode(&base64::engine::general_purpose::STANDARD, d)
    )
}

/// `/{db}/{doc}/_files/...`: `steps` are the path's steps after `_files`.
pub fn files_req(couch: &Couch, h: &DbHandle, id: &str, steps: &[&str], req: &Req) -> ApiResult {
    let delim = delimiter(req)?;
    let path: Vec<&str> = steps.iter().copied().filter(|x| !x.is_empty()).collect();
    let prefix = folder_prefix(&path.join(&delim), &delim);
    match req.method {
        Method::GET | Method::HEAD if req.param("stats").is_some() => folder_stats(couch, h, id, &prefix, req),
        Method::GET | Method::HEAD => list(h, id, &prefix, &delim, req),
        Method::DELETE => delete(couch, h, id, &prefix, req),
        Method::POST => rename(couch, h, id, &prefix, &delim, req),
        _ => Err(ApiError::method_not_allowed("GET,HEAD,DELETE,POST")),
    }
}

/// The document's revision to open: `?rev=`, else its winner.
fn open(h: &DbHandle, id: &str, req: &Req) -> Result<Doc, ApiError> {
    let rev = crate::api::explicit_rev(req)?;
    Ok(h.db.get_doc(id, rev.as_ref())?)
}

fn list(h: &DbHandle, id: &str, prefix: &str, delim: &str, req: &Req) -> ApiResult {
    let depth = match req.param("depth") {
        None => 1,
        Some(d) => d
            .parse::<usize>()
            .ok()
            .filter(|d| (1..=64).contains(d))
            .ok_or_else(|| bad("depth must be 1 to 64"))?,
    };
    let doc = open(h, id, req)?;
    let mut atts: Vec<&Att> = doc.atts.iter().filter(|a| a.name.starts_with(prefix)).collect();
    atts.sort_by(|a, b| a.name.cmp(&b.name));
    // folder path -> (files, bytes)
    let mut folders: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    let mut files = Vec::new();
    let (mut total, mut bytes) = (0u64, 0u64);
    for a in atts {
        let len = a.length.unwrap_or(0);
        total += 1;
        bytes += len;
        let rest = &a.name[prefix.len()..];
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
                let f = folders.entry(rest[..c].to_string()).or_insert((0, 0));
                f.0 += 1;
                f.1 += len;
            }
            None => {
                let mut o = Object::new();
                o.insert("name".into(), s(rest));
                o.insert("path".into(), s(&a.name));
                o.insert("content_type".into(), s(&a.content_type));
                o.insert("length".into(), JValue::UInt(len));
                if let Some(d) = &a.digest {
                    o.insert("digest".into(), s(digest_text(d)));
                }
                o.insert("revpos".into(), JValue::UInt(a.revpos.unwrap_or(0)));
                files.push(JValue::Object(o));
            }
        }
    }
    if total == 0 && !prefix.is_empty() {
        return Err(ApiError::not_found(format!("no files under {prefix}")));
    }
    let folders: Vec<JValue> = folders
        .into_iter()
        .map(|(name, (n, b))| {
            obj(vec![
                ("path", s(format!("{prefix}{name}{delim}"))),
                ("name", s(name)),
                ("files", JValue::UInt(n)),
                ("bytes", JValue::UInt(b)),
            ])
        })
        .collect();
    let rev = doc.rev().map(|r| r.to_string()).unwrap_or_default();
    Ok(req.reply(
        200,
        &obj(vec![
            ("id", s(id)),
            ("rev", s(&rev)),
            ("path", s(prefix)),
            ("delimiter", s(delim)),
            ("total_files", JValue::UInt(total)),
            ("total_bytes", JValue::UInt(bytes)),
            ("folders", JValue::Array(folders)),
            ("files", JValue::Array(files)),
        ]),
    ))
}

/// The revision a change needs: `?rev=`, `If-Match` or the body's `rev`.
fn needed_rev(req: &Req, body: Option<&Object>) -> Result<lounge_revtree::Rev, ApiError> {
    if let Some(r) = crate::api::explicit_rev(req)? {
        return Ok(r);
    }
    match body.and_then(|b| b.get("rev")).and_then(JValue::as_str) {
        Some(r) => lounge_revtree::Rev::parse(r).map_err(|_| bad("Invalid rev format")),
        None => Err(lounge_db::Error::Conflict.into()),
    }
}

/// Writes the changed document as the next revision of `rev`.
fn write(couch: &Couch, h: &DbHandle, req: &Req, mut doc: Doc, rev: &lounge_revtree::Rev) -> Result<String, ApiError> {
    doc.revs = lounge_db::Revs {
        start: rev.pos,
        ids: vec![rev.id.clone()],
    };
    doc.times = None;
    let new_rev = crate::access::update(couch, h, req, vec![doc], UpdateOptions::default())?.remove(0)?;
    h.notify(h.db.info()?.update_seq);
    Ok(new_rev.to_string())
}

fn delete(couch: &Couch, h: &DbHandle, id: &str, prefix: &str, req: &Req) -> ApiResult {
    if prefix.is_empty() {
        return Err(bad(
            "name a folder: every attachment of a document goes by deleting them one by one, or the document",
        ));
    }
    let rev = needed_rev(req, None)?;
    let mut doc = h.db.get_doc(id, Some(&rev)).map_err(|e| match e {
        lounge_db::Error::NotFound(_) => lounge_db::Error::Conflict.into(),
        e => ApiError::from(e),
    })?;
    let before = doc.atts.len();
    doc.atts.retain(|a| !a.name.starts_with(prefix));
    let removed = before - doc.atts.len();
    if removed == 0 {
        return Err(ApiError::not_found(format!("no files under {prefix}")));
    }
    let new_rev = write(couch, h, req, doc, &rev)?;
    Ok(json(
        200,
        &ok_with(vec![
            ("id", s(id)),
            ("rev", s(new_rev)),
            ("deleted", JValue::UInt(removed as u64)),
        ]),
    ))
}

fn rename(couch: &Couch, h: &DbHandle, id: &str, prefix: &str, delim: &str, req: &Req) -> ApiResult {
    let body = req.json_object()?;
    let to = body
        .get("move_to")
        .and_then(JValue::as_str)
        .ok_or_else(|| bad("move_to (the new folder path) is required"))?;
    let dest = folder_prefix(to, delim);
    if prefix.is_empty() {
        return Err(bad("name the folder to move"));
    }
    if dest.starts_with(prefix) {
        return Err(bad("a folder cannot be moved into itself"));
    }
    if dest.starts_with('_') {
        return Err(bad("attachment names may not start with '_'"));
    }
    let rev = needed_rev(req, Some(&body))?;
    let mut doc = h.db.get_doc(id, Some(&rev)).map_err(|e| match e {
        lounge_db::Error::NotFound(_) => lounge_db::Error::Conflict.into(),
        e => ApiError::from(e),
    })?;
    let taken: std::collections::HashSet<String> = doc
        .atts
        .iter()
        .filter(|a| !a.name.starts_with(prefix))
        .map(|a| a.name.clone())
        .collect();
    let mut moved = 0u64;
    let mut clashes = Vec::new();
    for a in &mut doc.atts {
        if let Some(rest) = a.name.strip_prefix(prefix) {
            let name = format!("{dest}{rest}");
            if taken.contains(&name) {
                clashes.push(s(&name));
            }
            a.name = name;
            // a new name: this revision's (so a replicator sends its data)
            a.revpos = None;
            moved += 1;
        }
    }
    if moved == 0 {
        return Err(ApiError::not_found(format!("no files under {prefix}")));
    }
    if !clashes.is_empty() {
        return Err(ApiError::new(
            409,
            "file_exists",
            format!(
                "files already there: {}",
                clashes.iter().filter_map(JValue::as_str).collect::<Vec<_>>().join(", ")
            ),
        ));
    }
    let new_rev = write(couch, h, req, doc, &rev)?;
    Ok(json(
        200,
        &ok_with(vec![
            ("id", s(id)),
            ("rev", s(new_rev)),
            ("from", s(prefix)),
            ("to", s(&dest)),
            ("moved", JValue::UInt(moved)),
        ]),
    ))
}

/// The usage counts of the files under a folder, summed (seen as `/{db}/_stats` is).
pub fn folder_stats(couch: &Couch, h: &DbHandle, id: &str, prefix: &str, req: &Req) -> ApiResult {
    crate::usage::check_visible(couch, h, req)?;
    let db = h.db.name();
    let mut p = db.as_bytes().to_vec();
    p.push(0);
    p.push(b'A');
    p.extend_from_slice(id.as_bytes());
    p.push(0);
    p.extend_from_slice(prefix.as_bytes());
    let mut by: BTreeMap<String, u64> = BTreeMap::new();
    let mut files = std::collections::HashSet::new();
    for (k, n) in couch.usage.totals(&p) {
        if let Some(i) = k.iter().rposition(|c| *c == 0) {
            files.insert(k[..i].to_vec());
            *by.entry(String::from_utf8_lossy(&k[i + 1..]).into_owned()).or_insert(0) += n;
        }
    }
    Ok(json(
        200,
        &obj(vec![
            ("db", s(db)),
            ("id", s(id)),
            ("path", s(prefix)),
            ("files_counted", JValue::UInt(files.len() as u64)),
            (
                "totals",
                JValue::Object(
                    by.into_iter()
                        .map(|(k, v)| (k.into_boxed_str(), JValue::UInt(v)))
                        .collect(),
                ),
            ),
        ]),
    ))
}
