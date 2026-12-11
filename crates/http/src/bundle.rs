//! Selective downloads (LoungeDB): the files of a dataset digest picked by path, pattern or
//! metadata, as one zip, or as a list for a download manager.
//!
//! `POST /{db}/{doc}/_bundle` (also `GET` with query parameters, and under
//! `/_snapshots/{version}/`) takes:
//!
//! - `paths`: files or folders (`sub-01/`) of the dataset; `include`, `exclude`: patterns on
//!   the path (`*` within a folder, `**` across, `?` one character);
//! - `selector`: a Mango selector matched against each file's entry in the digest (the
//!   object at its path: `{"NIFTIHeader.Dim.0": {"$gt": 100}}`);
//! - `encodings`: also each file's derived encodings (`x.nii.gz_zlib.bnii`);
//! - `format`: `zip` (default), `manifest` (JSON) or `aria2` (an input file for `aria2c -i`,
//!   with each file's URL, path and checksum).
//!
//! A zip holds the files under their paths, the digest (`<doc>.json`), `MANIFEST.tsv` (the
//! files it holds, as a snapshot's `files.tsv` lists them) and, when the store lacks some,
//! `MISSING.tsv` (path, size, hashes and where to fetch them). Entries are stored, not
//! deflated (most data files are compressed already), streamed as they are read, in ZIP64
//! where a size or an offset needs it.

use std::io::Read;

use axum::body::Body;
use axum::http::{header, HeaderValue, Method};
use axum::response::Response;
use lounge_jvalue::{JValue, Object};

use crate::couch::{Couch, DbHandle};
use crate::raw::{FileEntry, FileIndex};
use crate::util::{obj, s, ApiError, ApiResult, Req};

/// What a bundle is made of: a document's (or a snapshot's) digest and file index.
pub struct Source<'a> {
    pub db: &'a str,
    pub id: &'a str,
    /// The digest's JSON text.
    pub digest: Vec<u8>,
    pub index: &'a FileIndex,
    /// The URL prefix of the files (`/{db}/{doc}/_raw` or the snapshot's).
    pub raw_base: String,
    /// The version, for a snapshot.
    pub version: Option<&'a str>,
}

/// A glob as a regex: `**` any path, `*` within a folder, `?` one character.
fn glob_regex(g: &str) -> Result<regex::Regex, ApiError> {
    let mut re = String::from("^");
    let mut chars = g.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '*' if chars.peek() == Some(&'*') => {
                chars.next();
                // `**/` also matches no folder at all
                if chars.peek() == Some(&'/') {
                    chars.next();
                    re.push_str("(?:.*/)?");
                } else {
                    re.push_str(".*");
                }
            }
            '*' => re.push_str("[^/]*"),
            '?' => re.push_str("[^/]"),
            c => re.push_str(&regex::escape(&c.to_string())),
        }
    }
    re.push('$');
    regex::Regex::new(&re).map_err(|e| ApiError::bad_request(format!("bad pattern {g}: {e}")))
}

/// The options of a request: from the JSON body (POST) or the query (GET; lists
/// comma-separated).
struct Opts {
    paths: Vec<String>,
    include: Vec<regex::Regex>,
    exclude: Vec<regex::Regex>,
    selector: Option<lounge_mango::Selector>,
    encodings: bool,
    format: String,
    /// `large=true`: past the zip size limit.
    large: bool,
}

fn opts(req: &Req) -> Result<Opts, ApiError> {
    let body = if req.method == Method::POST && !req.body.is_empty() {
        req.json_object()?
    } else {
        Object::new()
    };
    let list = |k: &str| -> Result<Vec<String>, ApiError> {
        if let Some(v) = req.param(k) {
            return Ok(v
                .split(',')
                .map(str::trim)
                .filter(|x| !x.is_empty())
                .map(String::from)
                .collect());
        }
        match body.get(k) {
            None => Ok(Vec::new()),
            Some(JValue::Str(x)) => Ok(vec![x.to_string()]),
            Some(JValue::Array(a)) => a
                .iter()
                .map(|x| {
                    x.as_str()
                        .map(String::from)
                        .ok_or_else(|| ApiError::bad_request(format!("{k} must be strings")))
                })
                .collect(),
            Some(_) => Err(ApiError::bad_request(format!("{k} must be a list of strings"))),
        }
    };
    let globs = |k: &str| -> Result<Vec<regex::Regex>, ApiError> { list(k)?.iter().map(|g| glob_regex(g)).collect() };
    let selector = match body.get("selector") {
        None => None,
        Some(v @ JValue::Object(_)) => Some(crate::find::selector_of(v)?),
        Some(_) => return Err(ApiError::bad_request("selector must be an object")),
    };
    let format = req
        .param("format")
        .map(String::from)
        .or_else(|| body.get("format").and_then(JValue::as_str).map(String::from))
        .unwrap_or_else(|| "zip".into());
    if !["zip", "manifest", "aria2"].contains(&format.as_str()) {
        return Err(ApiError::bad_request("format: zip, manifest or aria2"));
    }
    let encodings = match req.param("encodings") {
        Some(v) => v == "true",
        None => matches!(body.get("encodings"), Some(JValue::Bool(true))),
    };
    let large = req.param("large") == Some("true") || matches!(body.get("large"), Some(JValue::Bool(true)));
    Ok(Opts {
        large,
        paths: list("paths")?,
        include: globs("include")?,
        exclude: globs("exclude")?,
        selector,
        encodings,
        format,
    })
}

/// The digest's entry at a file's path (`a/b/c` -> doc["a"]["b"]["c"]).
fn entry_at<'a>(digest: &'a JValue, path: &str) -> Option<&'a JValue> {
    let mut cur = digest;
    for step in path.split('/') {
        cur = cur.as_object()?.get(step)?;
    }
    Some(cur)
}

/// The files picked.
fn pick<'a>(src: &'a Source<'_>, o: &Opts) -> Result<Vec<(&'a String, &'a FileEntry)>, ApiError> {
    let digest: Option<JValue> = match &o.selector {
        Some(_) => Some(
            serde_json::from_slice::<serde_json::Value>(&src.digest)
                .map(JValue::from)
                .map_err(|e| ApiError::new(500, "internal_server_error", e.to_string()))?,
        ),
        None => None,
    };
    let mut out = Vec::new();
    for (path, e) in src.index {
        let in_paths = o.paths.is_empty()
            || o.paths.iter().any(|p| {
                let p = p.trim_start_matches('/');
                path == p || (p.ends_with('/') && path.starts_with(p)) || path.starts_with(&format!("{p}/"))
            });
        let included = o.include.is_empty() || o.include.iter().any(|r| r.is_match(path));
        let excluded = o.exclude.iter().any(|r| r.is_match(path));
        let selected = match (&o.selector, &digest) {
            (Some(sel), Some(d)) => entry_at(d, path).is_some_and(|v| sel.matches(v)),
            _ => true,
        };
        if in_paths && included && !excluded && selected {
            out.push((path, e));
        }
    }
    Ok(out)
}

/// The original's file in the store, if it is there.
fn stored(couch: &Couch, e: &FileEntry) -> Option<std::path::PathBuf> {
    e.hashes.iter().find_map(|(a, h)| crate::raw::locate(couch, a, h, None))
}

/// This server's address as the request reached it (`[loungedb] public_url` overrides).
fn base_url(couch: &Couch, req: &Req) -> String {
    if let Some(u) = crate::node::setting(couch, "loungedb", "public_url") {
        return u.trim_end_matches('/').to_string();
    }
    let proto = req.header("x-forwarded-proto").unwrap_or("http");
    let host = req
        .header("x-forwarded-host")
        .or(req.header("host"))
        .unwrap_or("localhost");
    format!("{proto}://{host}")
}

/// The characters a URL path segment keeps as they are (RFC 3986's unreserved).
const SEGMENT: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

/// A name as one path segment (a `/` in it as `%2F`).
pub fn one_segment(p: &str) -> String {
    percent_encoding::utf8_percent_encode(p, SEGMENT).to_string()
}

fn url_path(p: &str) -> String {
    p.split('/')
        .map(|x| percent_encoding::utf8_percent_encode(x, SEGMENT).to_string())
        .collect::<Vec<_>>()
        .join("/")
}

/// `.../_bundle`.
pub fn bundle(couch: &Couch, src: Source<'_>, req: &Req) -> ApiResult {
    if !matches!(req.method, Method::GET | Method::POST) {
        return Err(ApiError::method_not_allowed("GET,POST"));
    }
    let o = opts(req)?;
    let files = pick(&src, &o)?;
    let base = format!("{}{}", base_url(couch, req), src.raw_base);
    // usage: a bundle, and each file in it
    let u = &couch.usage;
    u.add(src.db, crate::usage::Scope::Db, "bundles", 1);
    for (p, _) in &files {
        u.add(src.db, crate::usage::Scope::Att(src.id, p), "bundled", 1);
    }
    match o.format.as_str() {
        "manifest" => {
            let mut total = 0u64;
            let list: Vec<JValue> = files
                .iter()
                .map(|(p, e)| {
                    total += e.size.unwrap_or(0);
                    let mut m = Object::new();
                    m.insert("path".into(), s(p));
                    m.insert("size".into(), e.size.map_or(JValue::Null, JValue::UInt));
                    m.insert(
                        "hashes".into(),
                        JValue::Array(e.hashes.iter().map(|(a, h)| s(format!("{a}:{h}"))).collect()),
                    );
                    m.insert("url".into(), s(format!("{base}/{}", url_path(p))));
                    m.insert("local".into(), JValue::Bool(stored(couch, e).is_some()));
                    if o.encodings && !e.encs.is_empty() {
                        m.insert(
                            "encodings".into(),
                            JValue::Array(
                                e.encs
                                    .iter()
                                    .map(|(x, a, h)| {
                                        obj(vec![
                                            ("enc", s(x)),
                                            ("hash", s(format!("{a}:{h}"))),
                                            ("url", s(format!("{base}/{}?enc={x}", url_path(p)))),
                                        ])
                                    })
                                    .collect(),
                            ),
                        );
                    }
                    JValue::Object(m)
                })
                .collect();
            let mut out = vec![("db", s(src.db)), ("doc", s(src.id))];
            if let Some(v) = src.version {
                out.push(("version", s(v)));
            }
            out.push(("files", JValue::UInt(list.len() as u64)));
            out.push(("bytes", JValue::UInt(total)));
            out.push(("list", JValue::Array(list)));
            Ok(req.reply(200, &obj(out)))
        }
        "aria2" => {
            // aria2c -i <file> --check-integrity=true
            let mut t = String::new();
            for (p, e) in &files {
                t.push_str(&format!("{base}/{}\n  out={p}\n", url_path(p)));
                // aria2's names for the algorithms
                if let Some((a, h)) = e.hashes.iter().find(|(a, _)| a == "sha256").or(e.hashes.first()) {
                    let a = match a.as_str() {
                        "sha256" => "sha-256",
                        "sha1" => "sha-1",
                        "sha512" => "sha-512",
                        other => other,
                    };
                    t.push_str(&format!("  checksum={a}={h}\n"));
                }
                if o.encodings {
                    for (x, _, _) in &e.encs {
                        t.push_str(&format!("{base}/{}?enc={x}\n  out={p}{x}\n", url_path(p)));
                    }
                }
            }
            let mut r = Response::new(Body::from(t));
            r.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/plain; charset=utf-8"),
            );
            Ok(r)
        }
        _ => zip_response(couch, &src, &files, &o, &base),
    }
}

/// What goes in a zip: a name and its bytes, or a stored file.
enum Part {
    Bytes(Vec<u8>),
    File(std::path::PathBuf),
}

/// The most a zip may hold (`[loungedb] max_bundle_bytes`, default 4 GiB; 0: no limit), unless
/// the request says `large=true`: a whole dataset is not zipped by accident.
fn max_bundle(couch: &Couch) -> Option<u64> {
    let n = crate::node::setting(couch, "loungedb", "max_bundle_bytes")
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(4 << 30);
    (n > 0).then_some(n)
}

fn zip_response(couch: &Couch, src: &Source<'_>, files: &[(&String, &FileEntry)], o: &Opts, base: &str) -> ApiResult {
    let mut parts: Vec<(String, Part)> = Vec::new();
    let mut held = FileIndex::new();
    let mut missing = String::new();
    for (p, e) in files {
        match stored(couch, e) {
            Some(path) => {
                parts.push(((*p).clone(), Part::File(path)));
                held.insert((*p).clone(), (*e).clone());
            }
            None => {
                let hashes: Vec<String> = e.hashes.iter().map(|(a, h)| format!("{a}:{h}")).collect();
                missing.push_str(&format!(
                    "{p}\t{}\t{}\t{base}/{}\n",
                    e.size.map_or("-".into(), |n| n.to_string()),
                    hashes.join(","),
                    url_path(p)
                ));
            }
        }
        if o.encodings {
            for (x, a, h) in &e.encs {
                if let Some(path) = crate::raw::locate(couch, a, h, Some(x)) {
                    parts.push((format!("{p}{x}"), Part::File(path)));
                }
            }
        }
    }
    if let (Some(max), false) = (max_bundle(couch), o.large) {
        let total: u64 = parts
            .iter()
            .map(|(_, p)| match p {
                Part::File(f) => std::fs::metadata(f).map_or(0, |m| m.len()),
                Part::Bytes(b) => b.len() as u64,
            })
            .sum();
        if total > max {
            return Err(ApiError::new(
                413,
                "response_too_large",
                format!(
                    "that zip would hold {total} bytes, more than the {max} allowed ([loungedb] max_bundle_bytes): \
                     pick fewer files, take format=manifest or format=aria2 (a list to download from), or ask with large=true"
                ),
            ));
        }
    }
    let name = src.id.replace('/', "_");
    parts.push((format!("{name}.json"), Part::Bytes(src.digest.clone())));
    parts.push((
        "MANIFEST.tsv".into(),
        Part::Bytes(crate::snapshot::files_tsv(&held).into_bytes()),
    ));
    if !missing.is_empty() {
        parts.push((
            "MISSING.tsv".into(),
            Part::Bytes(
                format!("# not in this archive: path, size, hashes, where to fetch it\n{missing}").into_bytes(),
            ),
        ));
    }
    // written on a thread of its own as the client reads
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<axum::body::Bytes, std::io::Error>>(8);
    std::thread::spawn(move || {
        let mut z = ZipOut::new(tx);
        let _ = z.write_all(parts);
    });
    let stream = futures_util::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|c| (c, rx)) });
    let mut r = Response::new(Body::from_stream(stream));
    let h = r.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/zip"));
    let file = match src.version {
        Some(v) => format!("{name}-{v}.zip"),
        None => format!("{name}.zip"),
    };
    if let Ok(v) = HeaderValue::from_str(&format!("attachment; filename=\"{file}\"")) {
        h.insert(header::CONTENT_DISPOSITION, v);
    }
    Ok(r)
}

/// A zip written as it goes: entries stored, each followed by a data descriptor, ZIP64
/// where needed.
struct ZipOut {
    tx: tokio::sync::mpsc::Sender<Result<axum::body::Bytes, std::io::Error>>,
    buf: Vec<u8>,
    offset: u64,
    /// (name, crc, size, local header offset)
    entries: Vec<(String, u32, u64, u64)>,
}

const U32: u64 = 0xFFFF_FFFF;

impl ZipOut {
    fn new(tx: tokio::sync::mpsc::Sender<Result<axum::body::Bytes, std::io::Error>>) -> ZipOut {
        ZipOut {
            tx,
            buf: Vec::with_capacity(1 << 20),
            offset: 0,
            entries: Vec::new(),
        }
    }

    fn put(&mut self, b: &[u8]) -> Result<(), ()> {
        self.buf.extend_from_slice(b);
        self.offset += b.len() as u64;
        if self.buf.len() >= 1 << 20 {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), ()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let chunk = axum::body::Bytes::from(std::mem::take(&mut self.buf));
        self.buf.reserve(1 << 20);
        // the client left: stop
        self.tx.blocking_send(Ok(chunk)).map_err(|_| ())
    }

    fn write_all(&mut self, parts: Vec<(String, Part)>) -> Result<(), ()> {
        for (name, part) in parts {
            let start = self.offset;
            let nm = name.as_bytes();
            // local header: sizes and crc in the descriptor after the data (flag 3), UTF-8 name (11)
            let mut h = Vec::with_capacity(30 + nm.len());
            h.extend_from_slice(&0x0403_4b50u32.to_le_bytes());
            h.extend_from_slice(&45u16.to_le_bytes());
            h.extend_from_slice(&0x0808u16.to_le_bytes());
            h.extend_from_slice(&0u16.to_le_bytes()); // stored
            h.extend_from_slice(&0u16.to_le_bytes()); // time
            h.extend_from_slice(&0x0021u16.to_le_bytes()); // 1980-01-01
            h.extend_from_slice(&[0; 12]); // crc, sizes: in the descriptor
            h.extend_from_slice(&(nm.len() as u16).to_le_bytes());
            h.extend_from_slice(&0u16.to_le_bytes());
            h.extend_from_slice(nm);
            self.put(&h)?;
            let mut crc = crc32fast::Hasher::new();
            let mut size = 0u64;
            match part {
                Part::Bytes(b) => {
                    crc.update(&b);
                    size = b.len() as u64;
                    self.put(&b)?;
                }
                Part::File(p) => {
                    let mut f = match std::fs::File::open(&p) {
                        Ok(f) => f,
                        Err(e) => {
                            let _ = self.flush();
                            let _ = self.tx.blocking_send(Err(e));
                            return Err(());
                        }
                    };
                    let mut chunk = vec![0u8; 1 << 20];
                    loop {
                        let n = match f.read(&mut chunk) {
                            Ok(0) => break,
                            Ok(n) => n,
                            Err(e) => {
                                let _ = self.flush();
                                let _ = self.tx.blocking_send(Err(e));
                                return Err(());
                            }
                        };
                        crc.update(&chunk[..n]);
                        size += n as u64;
                        self.put(&chunk[..n])?;
                    }
                }
            }
            let crc = crc.finalize();
            // data descriptor: 8-byte sizes past 4 GiB
            let mut d = Vec::with_capacity(24);
            d.extend_from_slice(&0x0807_4b50u32.to_le_bytes());
            d.extend_from_slice(&crc.to_le_bytes());
            if size >= U32 {
                d.extend_from_slice(&size.to_le_bytes());
                d.extend_from_slice(&size.to_le_bytes());
            } else {
                d.extend_from_slice(&(size as u32).to_le_bytes());
                d.extend_from_slice(&(size as u32).to_le_bytes());
            }
            self.put(&d)?;
            self.entries.push((name, crc, size, start));
        }
        // the central directory
        let cd_start = self.offset;
        let entries = std::mem::take(&mut self.entries);
        for (name, crc, size, off) in &entries {
            let nm = name.as_bytes();
            let big_size = *size >= U32;
            let big_off = *off >= U32;
            let mut extra = Vec::new();
            if big_size || big_off {
                let mut fields = Vec::new();
                if big_size {
                    fields.extend_from_slice(&size.to_le_bytes());
                    fields.extend_from_slice(&size.to_le_bytes());
                }
                if big_off {
                    fields.extend_from_slice(&off.to_le_bytes());
                }
                extra.extend_from_slice(&1u16.to_le_bytes());
                extra.extend_from_slice(&(fields.len() as u16).to_le_bytes());
                extra.extend(fields);
            }
            let s32 = if big_size { U32 as u32 } else { *size as u32 };
            let mut c = Vec::with_capacity(46 + nm.len() + extra.len());
            c.extend_from_slice(&0x0201_4b50u32.to_le_bytes());
            c.extend_from_slice(&(0x0300u16 | 45).to_le_bytes()); // made by: unix, 4.5
            c.extend_from_slice(&45u16.to_le_bytes());
            c.extend_from_slice(&0x0808u16.to_le_bytes());
            c.extend_from_slice(&0u16.to_le_bytes());
            c.extend_from_slice(&0u16.to_le_bytes());
            c.extend_from_slice(&0x0021u16.to_le_bytes());
            c.extend_from_slice(&crc.to_le_bytes());
            c.extend_from_slice(&s32.to_le_bytes());
            c.extend_from_slice(&s32.to_le_bytes());
            c.extend_from_slice(&(nm.len() as u16).to_le_bytes());
            c.extend_from_slice(&(extra.len() as u16).to_le_bytes());
            c.extend_from_slice(&0u16.to_le_bytes()); // comment
            c.extend_from_slice(&0u16.to_le_bytes()); // disk
            c.extend_from_slice(&0u16.to_le_bytes()); // internal attributes
            c.extend_from_slice(&(0o100644u32 << 16).to_le_bytes()); // -rw-r--r--
            c.extend_from_slice(&(if big_off { U32 as u32 } else { *off as u32 }).to_le_bytes());
            c.extend_from_slice(nm);
            c.extend(extra);
            self.put(&c)?;
        }
        let cd_size = self.offset - cd_start;
        let n = entries.len() as u64;
        if n >= 0xFFFF || cd_size >= U32 || cd_start >= U32 {
            // ZIP64 end of central directory, and its locator
            let z64 = self.offset;
            let mut e = Vec::with_capacity(76);
            e.extend_from_slice(&0x0606_4b50u32.to_le_bytes());
            e.extend_from_slice(&44u64.to_le_bytes());
            e.extend_from_slice(&45u16.to_le_bytes());
            e.extend_from_slice(&45u16.to_le_bytes());
            e.extend_from_slice(&0u32.to_le_bytes());
            e.extend_from_slice(&0u32.to_le_bytes());
            e.extend_from_slice(&n.to_le_bytes());
            e.extend_from_slice(&n.to_le_bytes());
            e.extend_from_slice(&cd_size.to_le_bytes());
            e.extend_from_slice(&cd_start.to_le_bytes());
            e.extend_from_slice(&0x0706_4b50u32.to_le_bytes());
            e.extend_from_slice(&0u32.to_le_bytes());
            e.extend_from_slice(&z64.to_le_bytes());
            e.extend_from_slice(&1u32.to_le_bytes());
            self.put(&e)?;
        }
        let mut end = Vec::with_capacity(22);
        end.extend_from_slice(&0x0605_4b50u32.to_le_bytes());
        end.extend_from_slice(&0u16.to_le_bytes());
        end.extend_from_slice(&0u16.to_le_bytes());
        end.extend_from_slice(&(n.min(0xFFFF) as u16).to_le_bytes());
        end.extend_from_slice(&(n.min(0xFFFF) as u16).to_le_bytes());
        end.extend_from_slice(&(cd_size.min(U32) as u32).to_le_bytes());
        end.extend_from_slice(&(cd_start.min(U32) as u32).to_le_bytes());
        end.extend_from_slice(&0u16.to_le_bytes());
        self.put(&end)?;
        self.flush()
    }
}

/// `/{db}/{doc}/_bundle`: of the document as it is.
pub fn doc_bundle(couch: &Couch, h: &DbHandle, id: &str, req: &Req) -> ApiResult {
    let index = crate::raw::file_index(h, id)?;
    let digest = h.db.open_doc_text(id, &Default::default())?.json;
    let raw_base = format!("/{}/{}/_raw", one_segment(h.db.name()), one_segment(id));
    bundle(
        couch,
        Source {
            db: h.db.name(),
            id,
            digest,
            index: &index,
            raw_base,
            version: None,
        },
        req,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn globs() {
        let g = |p: &str, x: &str| glob_regex(p).unwrap().is_match(x);
        assert!(g("sub-*/anat/*T1w*", "sub-01/anat/sub-01_T1w.nii.gz"));
        assert!(!g("sub-*/anat/*T1w*", "sub-01/ses-1/anat/sub-01_T1w.nii.gz"));
        assert!(g("**/anat/*T1w*", "sub-01/ses-1/anat/sub-01_T1w.nii.gz"));
        assert!(g("**/*.tsv", "participants.tsv"));
        assert!(g("sub-0?/**", "sub-01/func/x.nii.gz"));
        assert!(!g("*.json", "sub-01/x.json"));
        assert!(g("a+b(1).txt", "a+b(1).txt"));
    }
}

#[cfg(test)]
mod zip_tests {
    use super::*;

    /// The bytes a zip of `parts` streams.
    fn zip(parts: Vec<(String, Part)>) -> Vec<u8> {
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let t = std::thread::spawn(move || {
            let mut z = ZipOut::new(tx);
            z.write_all(parts).is_ok()
        });
        let mut out = Vec::new();
        while let Some(c) = rx.blocking_recv() {
            out.extend_from_slice(&c.unwrap());
        }
        assert!(t.join().unwrap());
        out
    }

    /// Python's zipfile reads it back (skipped where there is no python3).
    fn python_reads(bytes: &[u8], check: &str) -> Option<String> {
        let dir = std::env::temp_dir().join(format!("lounge-zip-{}-{}", std::process::id(), bytes.len()));
        std::fs::write(&dir, bytes).unwrap();
        let out = std::process::Command::new("python3")
            .arg("-c")
            .arg(format!(
                "import zipfile,sys\nz=zipfile.ZipFile(sys.argv[1])\nassert z.testzip() is None\n{check}"
            ))
            .arg(&dir)
            .output()
            .ok();
        let _ = std::fs::remove_file(&dir);
        let out = out?;
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        Some(String::from_utf8_lossy(&out.stdout).into_owned())
    }

    #[test]
    fn a_zip_others_read() {
        let file = std::env::temp_dir().join(format!("lounge-zip-src-{}", std::process::id()));
        std::fs::write(&file, vec![7u8; 3 << 20]).unwrap();
        let bytes = zip(vec![
            ("sub-01/anat/x.nii.gz".into(), Part::File(file.clone())),
            ("ds.json".into(), Part::Bytes(b"{\"a\":1}".to_vec())),
            ("empty".into(), Part::Bytes(Vec::new())),
            ("ünïcode/naïve.tsv".into(), Part::Bytes(b"a\tb\n".to_vec())),
        ]);
        let _ = std::fs::remove_file(&file);
        let got = python_reads(
            &bytes,
            "print(z.namelist())\nprint(len(z.read('sub-01/anat/x.nii.gz')), z.read('ds.json').decode(), z.read('ünïcode/naïve.tsv'))",
        );
        if let Some(out) = got {
            assert!(
                out.contains("'sub-01/anat/x.nii.gz', 'ds.json', 'empty', 'ünïcode/naïve.tsv'"),
                "{out}"
            );
            assert!(out.contains("3145728 {\"a\":1} b'a\\tb\\n'"), "{out}");
        }
    }

    #[test]
    fn zip64_past_65535_entries() {
        let parts: Vec<(String, Part)> = (0..70_000)
            .map(|i| (format!("f/{i}.txt"), Part::Bytes(i.to_string().into_bytes())))
            .collect();
        let bytes = zip(parts);
        if let Some(out) = python_reads(&bytes, "print(len(z.namelist()), z.read('f/69999.txt').decode())") {
            assert_eq!(out.trim(), "70000 69999");
        }
    }
}
