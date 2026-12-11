//! Snapshots (LoungeDB): a document and every file it lists, frozen for citation (a DOI).
//!
//! `POST /{db}/{doc}/_snapshot {"version": "1.0.2"}` (database admins) writes, to the companion
//! database `{db}$snapshots`, a document `{doc}@{version}` with three attachments:
//!
//! - `digest.json`: the document as it was, byte for byte;
//! - `files.tsv`: every file it lists, one line each, sorted by path:
//!   `path TAB size TAB hashes TAB encodings`, the hashes of the original comma-separated
//!   (`md5:...,sha256:...`), the encodings as `enc=algo:hex` (or `-` for none);
//! - `SHA256SUMS`: `<sha256>  digest.json` and `<sha256>  files.tsv`, as `sha256sum` writes.
//!
//! The snapshot's identifier is `sha256:` and the SHA-256 of `SHA256SUMS`: it fixes the
//! document's bytes and, through the content hashes in `files.tsv`, every file's. Anyone can
//! check it: `sha256sum -c SHA256SUMS && sha256sum SHA256SUMS`.
//!
//! Snapshots are never changed: the companion database takes no edits over HTTP, only a
//! server admin's withdrawal (a deletion) or replication (`new_edits=false`, for mirrors).
//!
//! - `GET /{db}/{doc}/_snapshots`: the versions.
//! - `GET /{db}/{doc}/_snapshots/{version}`: `digest.json`; `/files.tsv`, `/SHA256SUMS`, `/_info`.
//! - `GET /{db}/{doc}/_snapshots/{version}/_raw/<path>`: a file as the snapshot lists it.
//! - `GET /{db}/{doc}/_snapshots/{version}/_verify` (`?deep=true`): whether every file is
//!   in the store with its size (and, deep, its hashes), and the snapshot itself intact.
//! - `DELETE /{db}/{doc}/_snapshots/{version}`: withdrawn (server admins).

use std::io::Read;

use axum::body::Body;
use axum::http::{header, HeaderValue, Method};
use axum::response::Response;
use lounge_db::{Att, AttData, Doc, UpdateOptions};
use lounge_jvalue::{JValue, Object};
use md5::Digest;

use crate::couch::{Couch, DbHandle};
use crate::raw::{FileEntry, FileIndex};
use crate::util::{json, obj, s, ApiError, ApiResult, Req};

/// The companion database of `db`'s snapshots.
pub fn companion(db: &str) -> String {
    format!("{db}$snapshots")
}

pub fn is_companion(db: &str) -> bool {
    db.ends_with("$snapshots")
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn sha256_hex(b: &[u8]) -> String {
    hex(&sha2::Sha256::digest(b))
}

fn valid_version(v: &str) -> bool {
    let mut c = v.chars();
    c.next().is_some_and(|f| f.is_ascii_alphanumeric())
        && v.len() <= 64
        && v.chars().all(|x| x.is_ascii_alphanumeric() || "._+-".contains(x))
}

/// `files.tsv` of an index.
pub fn files_tsv(index: &FileIndex) -> String {
    let mut out = String::new();
    for (path, e) in index {
        let hashes: Vec<String> = e.hashes.iter().map(|(a, h)| format!("{a}:{h}")).collect();
        let encs: Vec<String> = e.encs.iter().map(|(x, a, h)| format!("{x}={a}:{h}")).collect();
        out.push_str(path);
        out.push('\t');
        out.push_str(&e.size.map_or("-".to_string(), |n| n.to_string()));
        out.push('\t');
        out.push_str(if hashes.is_empty() { "-" } else { "" });
        out.push_str(&hashes.join(","));
        out.push('\t');
        out.push_str(if encs.is_empty() { "-" } else { "" });
        out.push_str(&encs.join(","));
        out.push('\n');
    }
    out
}

/// The index `files.tsv` describes.
pub fn parse_files_tsv(t: &str) -> FileIndex {
    let mut index = FileIndex::new();
    for line in t.lines() {
        let cols: Vec<&str> = line.split('\t').collect();
        let [path, size, hashes, encs] = cols.as_slice() else {
            continue;
        };
        let mut e = FileEntry {
            size: size.parse().ok(),
            ..Default::default()
        };
        for h in hashes.split(',').filter(|h| *h != "-") {
            if let Some(x) = crate::raw::parse_hash(h) {
                e.hashes.push(x);
            }
        }
        for x in encs.split(',').filter(|x| *x != "-") {
            if let Some((enc, h)) = x.split_once('=') {
                if let Some((a, hx)) = crate::raw::parse_hash(h) {
                    e.encs.push((enc.to_string(), a, hx));
                }
            }
        }
        index.insert(path.to_string(), e);
    }
    index
}

/// `SHA256SUMS` of the two files, and the identifier it gives.
fn sums(digest: &[u8], files: &[u8]) -> (String, String) {
    let sums = format!(
        "{}  digest.json\n{}  files.tsv\n",
        sha256_hex(digest),
        sha256_hex(files)
    );
    let id = format!("sha256:{}", sha256_hex(sums.as_bytes()));
    (sums, id)
}

fn att(name: &str, content_type: &str, data: Vec<u8>) -> Att {
    Att {
        name: name.into(),
        content_type: content_type.into(),
        revpos: None,
        length: Some(data.len() as u64),
        digest: None,
        gzip: false,
        encoded_length: None,
        data: AttData::Inline(data),
    }
}

/// The companion database (made on first use).
fn companion_db(couch: &Couch, db: &str) -> Result<std::sync::Arc<DbHandle>, ApiError> {
    let name = companion(db);
    match couch.get_db(&name) {
        Ok(h) => Ok(h),
        Err(e) if e.status == 404 => match couch.create_db(&name) {
            Ok(h) => Ok(h),
            // made meanwhile
            Err(e) if e.status == 412 => couch.get_db(&name),
            Err(e) => Err(e),
        },
        Err(e) => Err(e),
    }
}

/// `POST /{db}/{doc}/_snapshot`.
pub fn create(couch: &Couch, h: &DbHandle, id: &str, req: &Req) -> ApiResult {
    if req.method != Method::POST {
        return Err(ApiError::method_not_allowed("POST"));
    }
    crate::access::check_db_admin(h, req)?;
    let body = req.json_object()?;
    let version = body
        .get("version")
        .and_then(JValue::as_str)
        .filter(|v| valid_version(v))
        .ok_or_else(|| ApiError::bad_request("version: letters, digits and . _ + -, starting with a letter or digit"))?
        .to_string();
    // the document as it is now, and its files
    let text = h.db.open_doc_text(id, &Default::default())?;
    let digest = text.json;
    let index = crate::raw::file_index(h, id)?;
    if let Some((p, _)) = index.iter().find(|(_, e)| e.hashes.is_empty()) {
        return Err(ApiError::bad_request(format!(
            "{p} has no content hash of its original: give it one (a manifest.tsv line, or a link's hash) before citing it"
        )));
    }
    let files = files_tsv(&index);
    let (sums, sid) = sums(&digest, files.as_bytes());
    let total: u64 = index.values().filter_map(|e| e.size).sum();
    let mut meta = Object::new();
    meta.insert("doc".into(), s(id));
    meta.insert("version".into(), s(&version));
    meta.insert("snapshot".into(), s(&sid));
    meta.insert("source_rev".into(), s(text.rev.to_string()));
    meta.insert("created".into(), s(lounge_db::time::iso(lounge_db::time::now_ms())));
    meta.insert("files".into(), JValue::UInt(index.len() as u64));
    meta.insert("bytes".into(), JValue::UInt(total));
    if let Some(n) = body.get("note") {
        meta.insert("note".into(), n.clone());
    }
    let doc = Doc {
        id: format!("{id}@{version}"),
        body: meta.clone(),
        atts: vec![
            att("digest.json", "application/json", digest),
            att("files.tsv", "text/tab-separated-values", files.into_bytes()),
            att("SHA256SUMS", "text/plain", sums.into_bytes()),
        ],
        ..Default::default()
    };
    let comp = companion_db(couch, h.db.name())?;
    // written as the server: the companion takes no edits from requests
    match comp.db.update_docs(vec![doc], UpdateOptions::default())?.remove(0) {
        Ok(_) => {}
        Err(lounge_db::Error::Conflict) => {
            return Err(ApiError::new(
                409,
                "conflict",
                format!("{id} already has a snapshot {version}; snapshots do not change"),
            ))
        }
        Err(e) => return Err(e.into()),
    }
    if let Ok(i) = comp.db.info() {
        comp.notify(i.update_seq);
    }
    meta.insert_before(0, "ok".into(), JValue::Bool(true));
    Ok(json(201, &JValue::Object(meta)))
}

fn snapshot_doc(
    couch: &Couch,
    h: &DbHandle,
    id: &str,
    version: &str,
) -> Result<(std::sync::Arc<DbHandle>, Doc), ApiError> {
    let comp = couch
        .get_db(&companion(h.db.name()))
        .map_err(|_| ApiError::not_found(format!("{id} has no snapshot {version}")))?;
    let doc = comp
        .db
        .get_doc(&format!("{id}@{version}"), None)
        .map_err(|_| ApiError::not_found(format!("{id} has no snapshot {version}")))?;
    Ok((comp, doc))
}

fn att_bytes(comp: &DbHandle, sid: &str, name: &str) -> Result<Vec<u8>, ApiError> {
    let stored = comp.db.attachment(sid, None, name)?;
    Ok(comp.db.attachment_data(sid, &stored, None)?)
}

fn bytes_response(data: Vec<u8>, ctype: &'static str, sid: &str, head: bool) -> Response {
    let mut r = Response::new(Body::from(if head { Vec::new() } else { data }));
    let h = r.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(ctype));
    h.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=31536000, immutable"),
    );
    if let Ok(v) = HeaderValue::from_str(sid) {
        h.insert("x-snapshot-id", v);
    }
    r
}

/// `/{db}/{doc}/_snapshots[/...]`.
pub fn snapshots_req(couch: &Couch, h: &DbHandle, id: &str, rest: &[&str], req: &Req) -> ApiResult {
    let read = matches!(req.method, Method::GET | Method::HEAD);
    if let [version, "_bundle"] = rest {
        let (comp, doc) = snapshot_doc(couch, h, id, version)?;
        let files = String::from_utf8_lossy(&att_bytes(&comp, &doc.id, "files.tsv")?).into_owned();
        let index = parse_files_tsv(&files);
        let digest = att_bytes(&comp, &doc.id, "digest.json")?;
        let raw_base = format!(
            "/{}/{}/_snapshots/{}/_raw",
            crate::bundle::one_segment(h.db.name()),
            crate::bundle::one_segment(id),
            crate::bundle::one_segment(version)
        );
        return crate::bundle::bundle(
            couch,
            crate::bundle::Source {
                db: h.db.name(),
                id,
                digest,
                index: &index,
                raw_base,
                version: Some(version),
            },
            req,
        );
    }
    match rest {
        [] if read => list(couch, h, id, req),
        [version] if req.method == Method::DELETE => withdraw(couch, h, id, version, req),
        [version, more @ ..] if read => {
            let (comp, doc) = snapshot_doc(couch, h, id, version)?;
            let sid_doc = doc.id.clone();
            let snapshot = doc
                .body
                .get("snapshot")
                .and_then(JValue::as_str)
                .unwrap_or_default()
                .to_string();
            let head = req.method == Method::HEAD;
            match more {
                [] | ["digest.json"] => Ok(bytes_response(
                    att_bytes(&comp, &sid_doc, "digest.json")?,
                    "application/json",
                    &snapshot,
                    head,
                )),
                ["files.tsv"] => Ok(bytes_response(
                    att_bytes(&comp, &sid_doc, "files.tsv")?,
                    "text/tab-separated-values",
                    &snapshot,
                    head,
                )),
                ["SHA256SUMS"] => Ok(bytes_response(
                    att_bytes(&comp, &sid_doc, "SHA256SUMS")?,
                    "text/plain",
                    &snapshot,
                    head,
                )),
                ["_info"] => Ok(json(200, &JValue::Object(doc.body))),
                ["_raw", steps @ ..] => {
                    let files = String::from_utf8_lossy(&att_bytes(&comp, &sid_doc, "files.tsv")?).into_owned();
                    let index = parse_files_tsv(&files);
                    crate::raw::serve_index(couch, h.db.name(), id, &index, steps, req)
                }
                ["_verify"] => verify(couch, &comp, &sid_doc, &snapshot, req),
                _ => Err(ApiError::not_found("missing")),
            }
        }
        _ => Err(ApiError::method_not_allowed("GET,HEAD,DELETE")),
    }
}

fn list(couch: &Couch, h: &DbHandle, id: &str, req: &Req) -> ApiResult {
    let mut rows = Vec::new();
    if let Ok(comp) = couch.get_db(&companion(h.db.name())) {
        let prefix = format!("{id}@");
        let r = comp.db.all_docs(&lounge_db::AllDocsQuery {
            start: Some(prefix.clone()),
            end: Some(crate::tree::successor(&prefix)),
            inclusive_end: false,
            include_docs: true,
            ..Default::default()
        })?;
        for row in r.rows {
            if let Some(mut d) = row.doc {
                for k in ["_id", "_rev", "_attachments"] {
                    d.shift_remove(k);
                }
                rows.push(JValue::Object(d));
            }
        }
    }
    Ok(req.reply(200, &obj(vec![("doc", s(id)), ("snapshots", JValue::Array(rows))])))
}

fn withdraw(couch: &Couch, h: &DbHandle, id: &str, version: &str, req: &Req) -> ApiResult {
    crate::access::check_server_admin(req)?;
    let (comp, doc) = snapshot_doc(couch, h, id, version)?;
    let rev = doc.rev().ok_or_else(|| ApiError::not_found("missing"))?;
    let gone = Doc {
        id: doc.id.clone(),
        revs: lounge_db::Revs {
            start: rev.pos,
            ids: vec![rev.id],
        },
        deleted: true,
        ..Default::default()
    };
    comp.db.update_docs(vec![gone], UpdateOptions::default())?.remove(0)?;
    Ok(json(
        200,
        &obj(vec![("ok", JValue::Bool(true)), ("withdrawn", s(&doc.id))]),
    ))
}

/// The hash of a file's bytes, by algorithm.
fn hash_file(path: &std::path::Path, algo: &str) -> std::io::Result<Option<String>> {
    let mut f = std::fs::File::open(path)?;
    let mut buf = vec![0u8; 1 << 20];
    macro_rules! run {
        ($h:expr) => {{
            let mut h = $h;
            loop {
                let n = f.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                h.update(&buf[..n]);
            }
            Ok(Some(hex(&h.finalize())))
        }};
    }
    match algo {
        "md5" => run!(md5::Md5::new()),
        "sha1" => run!(sha1::Sha1::new()),
        "sha256" => run!(sha2::Sha256::new()),
        "sha512" => run!(sha2::Sha512::new()),
        _ => Ok(None),
    }
}

/// `_verify`: the snapshot intact (its sums and identifier), and each file it lists in the
/// store with its size, or (`deep=true`) its bytes hashing to what it lists.
fn verify(couch: &Couch, comp: &DbHandle, sid_doc: &str, snapshot: &str, req: &Req) -> ApiResult {
    let deep = req.flag_or("deep", false)?;
    let digest = att_bytes(comp, sid_doc, "digest.json")?;
    let files = att_bytes(comp, sid_doc, "files.tsv")?;
    let stored_sums = att_bytes(comp, sid_doc, "SHA256SUMS")?;
    let (sums, id) = sums(&digest, &files);
    let intact = sums.as_bytes() == stored_sums.as_slice() && id == snapshot;
    let index = parse_files_tsv(&String::from_utf8_lossy(&files));
    let (mut here, mut elsewhere, mut bad) = (0u64, Vec::new(), Vec::new());
    let mut check =
        |path: String, label: &str, found: Option<(std::path::PathBuf, String, String)>, size: Option<u64>| match found
        {
            None => elsewhere.push(s(format!("{path}{label}"))),
            Some((p, algo, hx)) => {
                let len = std::fs::metadata(&p).map(|m| m.len()).ok();
                let size_ok = size.is_none() || len == size;
                let hash_ok = !deep || hash_file(&p, &algo).ok().flatten().is_none_or(|h| h == hx);
                if size_ok && hash_ok {
                    here += 1;
                } else {
                    bad.push(s(format!("{path}{label}")));
                }
            }
        };
    for (path, e) in &index {
        let found = e
            .hashes
            .iter()
            .find_map(|(a, hx)| crate::raw::locate(couch, a, hx, None).map(|p| (p, a.clone(), hx.clone())));
        check(path.clone(), "", found, e.size);
        for (x, a, hx) in &e.encs {
            let found = crate::raw::locate(couch, a, hx, Some(x)).map(|p| (p, a.clone(), hx.clone()));
            check(path.clone(), &format!("?enc={x}"), found, None);
        }
    }
    let n = |v: &Vec<JValue>| JValue::UInt(v.len() as u64);
    Ok(json(
        200,
        &obj(vec![
            ("snapshot", s(snapshot)),
            ("intact", JValue::Bool(intact)),
            ("ok", JValue::Bool(intact && bad.is_empty())),
            ("deep", JValue::Bool(deep)),
            ("files", JValue::UInt(index.len() as u64)),
            ("stored_here", JValue::UInt(here)),
            ("not_here", n(&elsewhere)),
            ("mismatched", JValue::Array(bad)),
            (
                "not_here_list",
                JValue::Array(elsewhere.into_iter().take(1000).collect()),
            ),
        ]),
    ))
}

/// The store objects an index names: each hash of each original, and each encoding by its
/// own hash, bare and with its suffix (a store may name it either way).
fn objects_of(e: &FileEntry, out: &mut dyn FnMut(String)) {
    for (a, h) in &e.hashes {
        out(format!("{a}:{h}"));
    }
    for (x, a, h) in &e.encs {
        out(format!("{a}:{h}"));
        out(format!("{a}:{h}{x}"));
    }
}

/// `GET /_snapshots/_pinned` (server admins): every store object a snapshot cites, one per
/// line, sorted, once each: what a clean-up of the store must keep. `live=true` adds those
/// the documents link now; `db=` keeps to one database; `format=tsv` lists each object with
/// what cites it (`object TAB db/doc@version`, or `db/doc` for a document now).
pub fn pinned(couch: &Couch, req: &Req) -> ApiResult {
    if !matches!(req.method, Method::GET | Method::HEAD) {
        return Err(ApiError::method_not_allowed("GET,HEAD"));
    }
    crate::access::check_server_admin(req)?;
    let live = req.flag_or("live", false)?;
    let tsv = match req.param("format") {
        None | Some("txt") => false,
        Some("tsv") => true,
        Some(_) => return Err(ApiError::bad_request("format: txt or tsv")),
    };
    let dbs: Vec<String> = match req.param("db") {
        Some(db) => {
            couch.get_db(db)?;
            vec![db.to_string()]
        }
        None => couch
            .all_dbs()
            .into_iter()
            .filter(|n| !is_companion(n) && !n.starts_with('_'))
            .collect(),
    };
    // (object, what cites it); deduplicated by object unless the citations are asked for
    let mut cited: std::collections::BTreeSet<(String, String)> = Default::default();
    let mut add = |obj: String, by: &str| {
        cited.insert((obj, if tsv { by.to_string() } else { String::new() }));
    };
    let page = 500u64;
    for db in &dbs {
        // the snapshots: each one's files.tsv
        if let Ok(comp) = couch.get_db(&companion(db)) {
            let mut after: Option<String> = None;
            loop {
                let rows = comp
                    .db
                    .all_docs(&lounge_db::AllDocsQuery {
                        start: after.clone(),
                        skip: u64::from(after.is_some()),
                        limit: Some(page),
                        ..Default::default()
                    })?
                    .rows;
                let Some(last) = rows.last() else { break };
                after = Some(last.id.clone());
                let more = rows.len() as u64 == page;
                for row in rows {
                    let Ok(files) = att_bytes(&comp, &row.id, "files.tsv") else {
                        continue;
                    };
                    let by = format!("{db}/{}", row.id);
                    for e in parse_files_tsv(&String::from_utf8_lossy(&files)).values() {
                        objects_of(e, &mut |o| add(o, &by));
                    }
                }
                if !more {
                    break;
                }
            }
        }
        // the documents as they are now
        if live {
            let h = couch.get_db(db)?;
            let mut after: Option<String> = None;
            loop {
                let rows =
                    h.db.all_docs(&lounge_db::AllDocsQuery {
                        start: after.clone(),
                        skip: u64::from(after.is_some()),
                        limit: Some(page),
                        ..Default::default()
                    })?
                    .rows;
                let Some(last) = rows.last() else { break };
                after = Some(last.id.clone());
                let more = rows.len() as u64 == page;
                for row in rows.iter().filter(|r| !r.id.starts_with("_design/")) {
                    let Ok(index) = crate::raw::file_index(&h, &row.id) else {
                        continue;
                    };
                    let by = format!("{db}/{}", row.id);
                    for e in index.values() {
                        objects_of(e, &mut |o| add(o, &by));
                    }
                }
                if !more {
                    break;
                }
            }
        }
    }
    let mut out = String::with_capacity(cited.len() * 80);
    for (obj, by) in &cited {
        out.push_str(obj);
        if tsv {
            out.push('\t');
            out.push_str(by);
        }
        out.push('\n');
    }
    let mut r = Response::new(Body::from(if req.method == Method::HEAD { String::new() } else { out }));
    r.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    Ok(r)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_tsv_round_trip() {
        let mut idx = FileIndex::new();
        idx.insert(
            "sub-01/anat/x.nii.gz".into(),
            FileEntry {
                hashes: vec![("md5".into(), "a".repeat(32)), ("sha256".into(), "b".repeat(64))],
                size: Some(12),
                encs: vec![("_zlib.bnii".into(), "sha256".into(), "c".repeat(64))],
            },
        );
        idx.insert(
            "README".into(),
            FileEntry {
                hashes: vec![("md5".into(), "d".repeat(32))],
                size: None,
                encs: vec![],
            },
        );
        let t = files_tsv(&idx);
        assert_eq!(
            t.lines().next().unwrap(),
            format!("README\t-\tmd5:{}\t-", "d".repeat(32))
        );
        assert_eq!(parse_files_tsv(&t), idx);
        // the identifier is the sha256 of SHA256SUMS, as sha256sum writes it
        let (sums, id) = sums(b"{}", t.as_bytes());
        assert!(sums.ends_with("  files.tsv\n"));
        assert_eq!(id, format!("sha256:{}", sha256_hex(sums.as_bytes())));
        assert!(valid_version("1.0.2") && valid_version("v2-rc.1") && !valid_version(".x") && !valid_version("a/b"));
    }
}
