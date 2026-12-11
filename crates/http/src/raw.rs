//! Original files (LoungeDB): the files a digest describes, served from a content-addressed
//! store outside the database, by their paths in the dataset.
//!
//! A digest names each data file in a `_DataLink_`:
//! `...?hash=<algo>:<hex>[&ehash=<algo>:<hex>&enc=_zlib.bnii]&size=<n>&file=<path>[:$.Key]`.
//! `hash` is the original file's content hash: its identity, which a DOI cites. A derived
//! encoding (`enc`, e.g. JData `.bnii` of a NIfTI file) is a separate object with a hash of
//! its own, `ehash`. In links written before `ehash` existed, `hash` with `enc` names the
//! encoded object (stored as `<hex><enc>`), and the original's hash comes from the manifest.
//!
//! A digest may carry the full list of its files as an attachment `manifest.tsv`
//! (`<algo>:<hex> TAB <size> TAB <path>` per line). From links and manifest, each document has
//! a file index: path -> the original's hashes, size, derived encodings ([`file_index`],
//! cached by revision).
//!
//! The store is a directory per hash algorithm, `<root>/<h0:2>/<h2:4>/<hex>` (an encoded
//! object possibly as `<hex><enc>`); set by `[loungedb] cas`, e.g.
//! `sha256:/data/store/objects, md5:/data/cas-md5/objects`. It is read, never written.
//!
//! - `GET /{db}/{doc}/_raw/sub-01/anat/x.nii.gz`: the original file (`?enc=_zlib.bnii`: the
//!   derived encoding), with byte ranges; when the store does not have it, a redirect to
//!   `[raw_fallback] <db>` (or `[loungedb] raw_fallback`), a URL template with `{db}`,
//!   `{doc}`, `{file}`, `{hash}`.
//! - `GET /{db}/{doc}/_raw/sub-01/`: the files under a folder of the dataset.
//! - `GET /_cas/<algo>:<hex>[<enc>]` and `GET /io/cas.cgi?hash=...&enc=...&db=...&doc=...`:
//!   by hash. With `db` and `doc`, allowed when the request may read that document and it
//!   lists the hash; otherwise only with `[loungedb] cas_public = true` (or to server admins).

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, OnceLock};

use axum::body::Body;
use axum::http::{header, HeaderValue, Method, StatusCode};
use axum::response::Response;
use lounge_jvalue::{JValue, Object};

use crate::couch::{Couch, DbHandle};
use crate::util::{obj, s, ApiError, ApiResult, Req};

/// One file of a dataset.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FileEntry {
    /// Its content's hashes, `(algo, hex)`: the first given first (a manifest's md5 and a
    /// link's sha256 name the same bytes, and the store may hold it under either).
    pub hashes: Vec<(String, String)>,
    pub size: Option<u64>,
    /// Derived encodings stored beside it: `(enc, algo, hex)`, the hash naming the object.
    pub encs: Vec<(String, String, String)>,
}

impl FileEntry {
    /// `<algo>:<hex>` of the first hash.
    pub fn hash(&self) -> String {
        self.hashes.first().map(|(a, h)| format!("{a}:{h}")).unwrap_or_default()
    }

    pub fn enc(&self, e: &str) -> Option<&(String, String, String)> {
        self.encs.iter().find(|(x, _, _)| x == e)
    }
}

pub type FileIndex = BTreeMap<String, FileEntry>;

const HEX_LEN: [(&str, usize); 4] = [("md5", 32), ("sha1", 40), ("sha256", 64), ("sha512", 128)];

/// `<algo>:<hex>`, checked.
pub fn parse_hash(t: &str) -> Option<(String, String)> {
    let (algo, hex) = t.split_once(':')?;
    let algo = algo.to_ascii_lowercase();
    let len = HEX_LEN.iter().find(|(a, _)| *a == algo)?.1;
    let hex = hex.to_ascii_lowercase();
    (hex.len() == len && hex.bytes().all(|c| c.is_ascii_hexdigit())).then_some((algo, hex))
}

/// An encoding suffix: `_<letters/digits>.<letters/digits>` (nothing that leaves the store).
pub fn valid_enc(e: &str) -> bool {
    let Some(rest) = e.strip_prefix('_') else { return false };
    let Some((a, b)) = rest.split_once('.') else {
        return false;
    };
    !a.is_empty() && !b.is_empty() && a.bytes().chain(b.bytes()).all(|c| c.is_ascii_alphanumeric())
}

/// What a `_DataLink_` says about a stored file.
#[derive(Debug, PartialEq)]
struct Link {
    file: String,
    /// The original's hash; None in an older link whose `hash` names the encoding.
    source: Option<(String, String)>,
    size: Option<u64>,
    /// `(enc, algo, hex)` of the encoded object.
    derived: Option<(String, String, String)>,
}

/// The parts of a `_DataLink_` that name a stored file.
fn link_parts(url: &str) -> Option<Link> {
    let (_, query) = url.split_once('?')?;
    let mut hash = None;
    let mut ehash = None;
    let mut size = None;
    let mut enc = None;
    let mut file = None;
    // `file` is last and may hold `&` or `:`: everything after `file=`
    let (head, file_part) = match query.find("file=") {
        Some(i) if i == 0 || query.as_bytes()[i - 1] == b'&' => (&query[..i], Some(&query[i + 5..])),
        _ => (query, None),
    };
    for (k, v) in form_urlencoded::parse(head.as_bytes()) {
        match &*k {
            "hash" => hash = parse_hash(&v),
            "ehash" => ehash = parse_hash(&v),
            "size" => size = v.parse().ok(),
            "enc" if valid_enc(&v) => enc = Some(v.into_owned()),
            _ => {}
        }
    }
    if let Some(f) = file_part {
        let f = percent_encoding::percent_decode_str(f).decode_utf8_lossy().into_owned();
        // a trailing `:$...` addresses a key inside the file
        let path = match f.find(":$") {
            Some(i) => f[..i].to_string(),
            None => f,
        };
        file = Some(path.trim_start_matches("./").to_string());
    }
    let hash = hash?;
    let (source, derived) = match (enc, ehash) {
        (None, _) => (Some(hash), None),
        (Some(e), Some((a, h))) => (Some(hash), Some((e, a, h))),
        // older links: the hash is the encoding's
        (Some(e), None) => (None, Some((e, hash.0, hash.1))),
    };
    Some(Link {
        file: file?,
        source,
        size,
        derived,
    })
}

fn add(
    index: &mut FileIndex,
    path: String,
    source: Option<(String, String)>,
    size: Option<u64>,
    derived: Option<(String, String, String)>,
) {
    let e = index.entry(path).or_default();
    if let Some((algo, hex)) = source {
        if !e.hashes.iter().any(|(a, h)| *a == algo && *h == hex) {
            e.hashes.push((algo, hex));
        }
    }
    if e.size.is_none() {
        e.size = size;
    }
    if let Some(d) = derived {
        if e.enc(&d.0).is_none() {
            e.encs.push(d);
        }
    }
}

fn walk(v: &JValue, index: &mut FileIndex) {
    match v {
        JValue::Object(o) => {
            if let Some(JValue::Str(url)) = o.get("_DataLink_") {
                if let Some(l) = link_parts(url) {
                    add(index, l.file, l.source, l.size, l.derived);
                }
            }
            o.values().for_each(|x| walk(x, index));
        }
        JValue::Array(a) => a.iter().for_each(|x| walk(x, index)),
        _ => {}
    }
}

/// The file index of a document's body (and its `manifest.tsv`, when given).
pub fn index_of(doc: &Object, manifest: Option<&str>) -> FileIndex {
    let mut index = FileIndex::new();
    if let Some(m) = manifest {
        for line in m.lines() {
            let mut cols = line.splitn(3, '\t');
            let (Some(h), Some(sz), Some(path)) = (cols.next(), cols.next(), cols.next()) else {
                continue;
            };
            if let Some(hash) = parse_hash(h.trim()) {
                add(
                    &mut index,
                    path.trim().to_string(),
                    Some(hash),
                    sz.trim().parse().ok(),
                    None,
                );
            }
        }
    }
    for (_, v) in doc {
        walk(v, &mut index);
    }
    index
}

type Cache = Mutex<HashMap<(String, String), (String, Arc<FileIndex>)>>;

fn cache() -> &'static Cache {
    static C: OnceLock<Cache> = OnceLock::new();
    C.get_or_init(Default::default)
}

const CACHE_MAX: usize = 256;

/// A document's file index (its winner's), cached until the document changes.
pub fn file_index(h: &DbHandle, id: &str) -> Result<Arc<FileIndex>, ApiError> {
    let info = h.db.doc_info(id)?.ok_or_else(|| ApiError::not_found("missing"))?;
    let (rev, deleted) = info.winner().ok_or_else(|| ApiError::not_found("missing"))?;
    if deleted {
        return Err(ApiError::not_found("deleted"));
    }
    let rev = rev.to_string();
    let key = (h.db.name().to_string(), id.to_string());
    if let Some((r, idx)) = cache().lock().unwrap_or_else(|e| e.into_inner()).get(&key) {
        if *r == rev {
            return Ok(idx.clone());
        }
    }
    let doc = h.db.get_doc(id, None)?;
    let manifest = match doc.atts.iter().find(|a| a.name == "manifest.tsv") {
        Some(_) => {
            let stored = h.db.attachment(id, None, "manifest.tsv")?;
            Some(String::from_utf8_lossy(&h.db.attachment_data(id, &stored, None)?).into_owned())
        }
        None => None,
    };
    let idx = Arc::new(index_of(&doc.body, manifest.as_deref()));
    let mut c = cache().lock().unwrap_or_else(|e| e.into_inner());
    if c.len() >= CACHE_MAX {
        c.clear();
    }
    c.insert(key, (rev, idx.clone()));
    Ok(idx)
}

/// The store's directory for each algorithm (`[loungedb] cas`).
fn roots(couch: &Couch) -> Vec<(String, std::path::PathBuf)> {
    crate::node::setting(couch, "loungedb", "cas")
        .unwrap_or_default()
        .split(',')
        .filter_map(|p| {
            let (algo, dir) = p.trim().split_once(':')?;
            Some((algo.trim().to_ascii_lowercase(), std::path::PathBuf::from(dir.trim())))
        })
        .collect()
}

/// Where a stored object is, if the store has it.
pub fn locate(couch: &Couch, algo: &str, hex: &str, enc: Option<&str>) -> Option<std::path::PathBuf> {
    if hex.len() < 4 || enc.is_some_and(|e| !valid_enc(e)) {
        return None;
    }
    // an encoded object by its own hash, or (older) named `<hex><enc>`
    let names: Vec<String> = match enc {
        None => vec![hex.to_string()],
        Some(e) => vec![hex.to_string(), format!("{hex}{e}")],
    };
    roots(couch)
        .into_iter()
        .filter(|(a, _)| a == algo)
        .flat_map(|(_, dir)| {
            let d = dir.join(&hex[..2]).join(&hex[2..4]);
            names.iter().map(move |n| d.join(n)).collect::<Vec<_>>()
        })
        .find(|p| p.is_file())
}

/// `bytes=a-b` (one range) of a file of `len` bytes: `[start, end)`.
fn range_of(req: &Req, len: u64) -> Result<Option<(u64, u64)>, ApiError> {
    let Some(r) = req.header("range") else { return Ok(None) };
    let bad = || {
        ApiError::new(
            416,
            "requested_range_not_satisfiable",
            "Requested range not satisfiable",
        )
    };
    let spec = r.trim().strip_prefix("bytes=").ok_or_else(bad)?;
    if spec.contains(',') {
        // several ranges: the whole file, as a server may answer
        return Ok(None);
    }
    let (a, b) = spec.split_once('-').ok_or_else(bad)?;
    let (start, end) = match (a.trim(), b.trim()) {
        ("", n) => {
            let n: u64 = n.parse().map_err(|_| bad())?;
            (len.saturating_sub(n), len)
        }
        (a, "") => (a.parse().map_err(|_| bad())?, len),
        (a, b) => {
            let (a, b): (u64, u64) = (a.parse().map_err(|_| bad())?, b.parse().map_err(|_| bad())?);
            (a, (b + 1).min(len))
        }
    };
    if start >= end || start >= len {
        return Err(bad());
    }
    Ok(Some((start, end)))
}

/// A stored file as a response: whole or a range, streamed, immutable.
pub fn serve_file(req: &Req, path: &std::path::Path, etag: &str, filename: Option<&str>) -> ApiResult {
    use std::io::{Seek, SeekFrom};
    let mut f = std::fs::File::open(path).map_err(|_| ApiError::not_found("missing"))?;
    let len = f
        .metadata()
        .map_err(|e| ApiError::new(500, "internal_server_error", e.to_string()))?
        .len();
    let quoted = format!("\"{etag}\"");
    if req
        .header("if-none-match")
        .is_some_and(|v| v.split(',').any(|t| t.trim() == quoted))
    {
        let mut r = Response::new(Body::empty());
        *r.status_mut() = StatusCode::NOT_MODIFIED;
        return Ok(r);
    }
    let range = range_of(req, len)?;
    let (start, end) = range.unwrap_or((0, len));
    let mut r = if req.method == Method::HEAD {
        Response::new(Body::empty())
    } else {
        f.seek(SeekFrom::Start(start))
            .map_err(|e| ApiError::new(500, "internal_server_error", e.to_string()))?;
        let file = tokio::fs::File::from_std(f);
        let stream = futures_util::stream::unfold((file, end - start), |(mut file, left)| async move {
            use tokio::io::AsyncReadExt;
            if left == 0 {
                return None;
            }
            let mut buf = vec![0u8; left.min(1 << 20) as usize];
            match file.read(&mut buf).await {
                Ok(0) => None,
                Ok(n) => {
                    buf.truncate(n);
                    Some((
                        Ok::<_, std::io::Error>(axum::body::Bytes::from(buf)),
                        (file, left - n as u64),
                    ))
                }
                Err(e) => Some((Err(e), (file, 0))),
            }
        });
        Response::new(Body::from_stream(stream))
    };
    let h = r.headers_mut();
    let set = |h: &mut axum::http::HeaderMap, k: header::HeaderName, v: String| {
        if let Ok(v) = HeaderValue::from_str(&v) {
            h.insert(k, v);
        }
    };
    set(h, header::CONTENT_LENGTH, (end - start).to_string());
    set(h, header::ACCEPT_RANGES, "bytes".into());
    set(h, header::ETAG, quoted);
    set(h, header::CACHE_CONTROL, "public, max-age=31536000, immutable".into());
    set(h, header::CONTENT_TYPE, "application/octet-stream".into());
    if let Some(name) = filename {
        let safe: String = name
            .chars()
            .filter(|c| !matches!(c, '"' | '\\' | '\r' | '\n'))
            .collect();
        set(
            h,
            header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"{safe}\""),
        );
    }
    if let Some((a, b)) = range {
        set(h, header::CONTENT_RANGE, format!("bytes {a}-{}/{len}", b - 1));
        *r.status_mut() = StatusCode::PARTIAL_CONTENT;
    }
    Ok(r)
}

/// Where a file the store does not have can be fetched: the fallback template filled in.
fn fallback(couch: &Couch, db: &str, doc: &str, file: &str, e: &FileEntry) -> Option<String> {
    let t = crate::node::setting(couch, "raw_fallback", db)
        .or_else(|| crate::node::setting(couch, "loungedb", "raw_fallback"))?;
    let enc = |x: &str| percent_encoding::utf8_percent_encode(x, PATH).to_string();
    Some(
        t.replace("{db}", &enc(db))
            .replace("{doc}", &enc(doc))
            .replace("{file}", &enc(file))
            .replace("{hash}", &e.hash()),
    )
}

/// Path characters kept as they are in a fallback URL (`/` included).
const PATH: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
    .remove(b'/')
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

fn redirect(to: &str) -> ApiResult {
    let mut r = Response::new(Body::empty());
    *r.status_mut() = StatusCode::FOUND;
    if let Ok(v) = HeaderValue::from_str(to) {
        r.headers_mut().insert(header::LOCATION, v);
    }
    Ok(r)
}

/// `/{db}/{doc}/_raw/...`.
pub fn raw_req(couch: &Couch, h: &DbHandle, id: &str, steps: &[&str], req: &Req) -> ApiResult {
    if !matches!(req.method, Method::GET | Method::HEAD) {
        return Err(ApiError::method_not_allowed("GET,HEAD"));
    }
    let index = file_index(h, id)?;
    serve_index(couch, h.db.name(), id, &index, steps, req)
}

/// A file (or a folder's list) of an index: a document's, or a snapshot's.
pub fn serve_index(couch: &Couch, db: &str, id: &str, index: &FileIndex, steps: &[&str], req: &Req) -> ApiResult {
    let folder = steps.is_empty() || steps.last().is_some_and(|l| l.is_empty());
    let path: Vec<&str> = steps.iter().copied().filter(|x| !x.is_empty()).collect();
    let path = path.join("/");
    if folder {
        return list(couch, db, id, index, &path, req);
    }
    let e = index
        .get(&path)
        .ok_or_else(|| ApiError::not_found(format!("{id} lists no file {path}")))?;
    let enc = req.param("enc");
    let derived = match enc {
        Some(x) => Some(
            e.enc(x)
                .ok_or_else(|| ApiError::not_found(format!("{path} has no encoding {x}")))?,
        ),
        None => None,
    };
    let name = path.rsplit('/').next().unwrap_or(&path);
    let filename = match enc {
        Some(x) => format!("{name}{x}"),
        None => name.to_string(),
    };
    let found = match derived {
        Some((x, a, hx)) => locate(couch, a, hx, Some(x)).map(|p| (p, format!("{a}:{hx}{x}"))),
        None => e
            .hashes
            .iter()
            .find_map(|(a, hx)| locate(couch, a, hx, None).map(|p| (p, format!("{a}:{hx}")))),
    };
    match found {
        // inside a JData file: one member, or a region of an array
        Some((p, _)) if req.param("jpath").is_some() || req.param("region").is_some() => inside(req, &p),
        Some((p, tag)) => serve_file(req, &p, &tag, Some(&filename)),
        None if enc.is_none() => match fallback(couch, db, id, &path, e) {
            Some(url) => redirect(&url),
            None => Err(ApiError::not_found(format!("{path} ({}) is not stored here", e.hash()))),
        },
        None => Err(ApiError::not_found(format!(
            "{path}{} is not stored here",
            enc.unwrap_or("")
        ))),
    }
}

/// Most array data `jpath=` returns whole (beyond it: read a region).
const JPATH_MAX: u64 = 64 << 20;

/// `?jpath=$.NIFTIHeader`: a member of a stored BJData file; `?region=$.NIFTIData&r=...`: a
/// region of an array in it, decoding only the tiles or zlib blocks it needs.
fn inside(req: &Req, file: &std::path::Path) -> ApiResult {
    let ferr = |e: crate::bjfile::Error| match e {
        crate::bjfile::Error::Io(e) => ApiError::new(500, "internal_server_error", e.to_string()),
        e => ApiError::bad_request(e.to_string()),
    };
    let skel = crate::bjfile::skeleton(file).map_err(ferr)?;
    let steps_of =
        |p: &str| lounge_jdata::path::parse(p).map_err(|e| ApiError::bad_request(format!("bad path {p:?}: {e}")));
    if let Some(r) = req.param("region") {
        let steps = steps_of(r)?;
        let o = match lounge_jdata::path::lookup(&skel, &steps) {
            Some(JValue::Object(o)) if o.contains_key("_ArrayType_") => o,
            _ => return Err(ApiError::not_found(format!("no JData array at {r}"))),
        };
        let l = lounge_jdata::Layout::of(o).map_err(|e| ApiError::bad_request(e.to_string()))?;
        let (lo, hi) = crate::ndarray::parse_region(req.param("r"), &l.dims)?;
        let (l, bytes, cost) = crate::bjfile::read_region(file, o, &lo, &hi).map_err(ferr)?;
        let dims: Vec<u64> = lo.iter().zip(&hi).map(|(a, b)| b - a).collect();
        let ty = o
            .get("_ArrayType_")
            .and_then(JValue::as_str)
            .unwrap_or_default()
            .to_string();
        let mut resp =
            if crate::multipart::is_type(req.header("accept").unwrap_or_default(), "application/octet-stream") {
                let mut r = Response::new(Body::from(bytes));
                let hd = r.headers_mut();
                let size: Vec<String> = dims.iter().map(u64::to_string).collect();
                for (k, v) in [
                    ("content-type", "application/octet-stream".to_string()),
                    ("x-jdata-type", ty),
                    ("x-jdata-size", size.join(",")),
                    ("x-jdata-order", if l.colmajor { "column".into() } else { "row".into() }),
                ] {
                    if let Ok(v) = HeaderValue::from_str(&v) {
                        hd.insert(k, v);
                    }
                }
                r
            } else {
                let mut v = JValue::NdArray(Box::new(lounge_jvalue::NdArray {
                    dtype: l.dtype,
                    dims,
                    order: if l.colmajor {
                        lounge_jvalue::Order::ColMajor
                    } else {
                        lounge_jvalue::Order::RowMajor
                    },
                    complex: false,
                    data: bytes,
                }));
                if !req.wants_bjdata() {
                    lounge_db::jdata::annotate(&mut v);
                }
                req.reply(200, &v)
            };
        // what it took: blocks (or tiles) decoded, of how many, and bytes read
        if let Ok(v) = HeaderValue::from_str(&format!("{}/{}; read={}", cost.decoded, cost.of, cost.read)) {
            resp.headers_mut().insert("x-region-decoded", v);
        }
        return Ok(resp);
    }
    let p = req.param("jpath").expect("checked");
    let steps = steps_of(p)?;
    let mut v = crate::bjfile::value_at(file, &skel, &steps, JPATH_MAX)
        .map_err(ferr)?
        .ok_or_else(|| ApiError::not_found(format!("no value at {p}")))?;
    if !req.wants_bjdata() {
        lounge_db::jdata::annotate(&mut v);
    }
    Ok(req.reply(200, &v))
}

/// The files under a folder of the dataset (`path` empty: all of them).
fn list(couch: &Couch, db: &str, id: &str, index: &FileIndex, path: &str, req: &Req) -> ApiResult {
    let prefix = if path.is_empty() {
        String::new()
    } else {
        format!("{path}/")
    };
    let local = req.flag_or("local", false)?;
    let mut files = Vec::new();
    let (mut n, mut bytes) = (0u64, 0u64);
    for (p, e) in index.range(prefix.clone()..) {
        if !p.starts_with(&prefix) {
            break;
        }
        n += 1;
        bytes += e.size.unwrap_or(0);
        let mut o = Object::new();
        o.insert("path".into(), s(p));
        o.insert(
            "hashes".into(),
            JValue::Array(e.hashes.iter().map(|(a, h)| s(format!("{a}:{h}"))).collect()),
        );
        o.insert("size".into(), e.size.map_or(JValue::Null, JValue::UInt));
        if !e.encs.is_empty() {
            o.insert(
                "encs".into(),
                JValue::Array(e.encs.iter().map(|(x, _, _)| s(x)).collect()),
            );
        }
        // whether the store has it (a disk lookup per file: on request)
        if local {
            let here = e.hashes.iter().any(|(a, h)| locate(couch, a, h, None).is_some());
            o.insert("local".into(), JValue::Bool(here));
        }
        files.push(JValue::Object(o));
    }
    if n == 0 && !path.is_empty() {
        return Err(ApiError::not_found(format!("{id} lists no files under {path}/")));
    }
    Ok(req.reply(
        200,
        &obj(vec![
            ("db", s(db)),
            ("id", s(id)),
            ("path", s(&prefix)),
            ("files", JValue::UInt(n)),
            ("bytes", JValue::UInt(bytes)),
            ("list", JValue::Array(files)),
        ]),
    ))
}

/// `GET /_cas/<algo>:<hex>[<enc>]` and `GET /io/cas.cgi?hash=..[&enc=..][&db=..&doc=..]`.
pub fn cas_req(couch: &Couch, req: &Req, spec: Option<&str>) -> ApiResult {
    if !matches!(req.method, Method::GET | Method::HEAD) {
        return Err(ApiError::method_not_allowed("GET,HEAD"));
    }
    let bad = || ApiError::bad_request("name a stored object: <algo>:<hex> (sha256, md5, ...)");
    let (hash, enc) = match spec {
        Some(t) => {
            // <algo>:<hex><enc>
            let (algo, rest) = t.split_once(':').ok_or_else(bad)?;
            let len = HEX_LEN
                .iter()
                .find(|(a, _)| a.eq_ignore_ascii_case(algo))
                .ok_or_else(bad)?
                .1;
            if rest.len() < len {
                return Err(bad());
            }
            let (hex, e) = rest.split_at(len);
            let h = parse_hash(&format!("{algo}:{hex}")).ok_or_else(bad)?;
            (h, (!e.is_empty()).then(|| e.to_string()))
        }
        None => (
            req.param("hash").and_then(parse_hash).ok_or_else(bad)?,
            req.param("enc").filter(|e| valid_enc(e)).map(String::from),
        ),
    };
    if enc.as_deref().is_some_and(|e| !valid_enc(e)) {
        return Err(bad());
    }
    // who may have it: a reader of a document that lists it, or anyone when the store is public
    let public = crate::node::setting(couch, "loungedb", "cas_public").as_deref() == Some("true");
    let file = req
        .param("file")
        .map(|f| f.split(":$").next().unwrap_or(f).trim_start_matches("./").to_string());
    let filename;
    match (req.param("db"), req.param("doc")) {
        (Some(db), Some(doc)) if !public && !req.user.is_admin() => {
            let h = couch.get_db(db)?;
            crate::access::check_member(couch, &h, req)?;
            let index = file_index(&h, doc)?;
            let listed = index.iter().find(|(_, e)| {
                e.hashes.iter().any(|(a, h)| *a == hash.0 && *h == hash.1)
                    || e.encs.iter().any(|(_, a, h)| *a == hash.0 && *h == hash.1)
            });
            let Some((p, _)) = listed else {
                return Err(ApiError::not_found("that document lists no such object"));
            };
            filename = Some(p.rsplit('/').next().unwrap_or(p).to_string());
        }
        _ if public || req.user.is_admin() => {
            filename = file.as_deref().map(|f| f.rsplit('/').next().unwrap_or(f).to_string());
        }
        _ => {
            return Err(ApiError::new(
                403,
                "forbidden",
                "name the database and document that list this object (db=, doc=)",
            ))
        }
    }
    let filename = filename.map(|n| format!("{n}{}", enc.as_deref().unwrap_or("")));
    match locate(couch, &hash.0, &hash.1, enc.as_deref()) {
        Some(p) => serve_file(
            req,
            &p,
            &format!("{}:{}{}", hash.0, hash.1, enc.as_deref().unwrap_or("")),
            filename.as_deref(),
        ),
        None => Err(ApiError::not_found("not stored here")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn links() {
        let a = "a".repeat(64);
        let b = "b".repeat(64);
        // the original's hash, and the encoding's own
        let l = link_parts(&format!(
            "https://neurojson.io/io/cas.cgi?action=get&db=d&doc=ds1&hash=sha256:{a}&ehash=sha256:{b}\
             &enc=_zlib.bnii&size=5855345&file=sub-01/anat/sub-01_T1w.nii.gz:$.NIFTIData"
        ))
        .unwrap();
        assert_eq!(l.file, "sub-01/anat/sub-01_T1w.nii.gz");
        assert_eq!(l.source, Some(("sha256".into(), a.clone())));
        assert_eq!(l.derived, Some(("_zlib.bnii".into(), "sha256".into(), b.clone())));
        assert_eq!(l.size, Some(5_855_345));
        // an older link: with enc and no ehash, the hash is the encoding's
        let l = link_parts(&format!("x?hash=sha256:{a}&enc=_zlib.bnii&file=f.nii.gz:$.NIFTIData")).unwrap();
        assert_eq!(l.source, None);
        assert_eq!(l.derived, Some(("_zlib.bnii".into(), "sha256".into(), a.clone())));
        // a plain file; a file name with & and = in it (file is last)
        let l = link_parts("x?hash=md5:4608ffbd6b78ce3a325eb338fa556589&file=a/b&c=d.txt").unwrap();
        assert_eq!((l.file.as_str(), l.derived), ("a/b&c=d.txt", None));
        assert_eq!(l.source.unwrap().0, "md5");
        // no hash, or a bad one: not a stored file
        assert!(link_parts("https://neurojson.org/io/stat.cgi?action=get&doc=x&size=2").is_none());
        assert!(link_parts("x?hash=sha256:zz&file=a").is_none());
        assert!(!valid_enc("_../x") && !valid_enc("zlib.bnii") && valid_enc("_zlib.bnii"));
    }

    #[test]
    fn index_from_links_and_manifest() {
        let (a, b) = ("a".repeat(64), "b".repeat(64));
        let doc: JValue = serde_json::json!({
            "sub-01": {"anat": {
                "x.nii.gz": {
                    "NIFTIHeader": {"Dim": [1]},
                    "NIFTIData": {"_DataLink_": format!("u?hash=sha256:{a}&ehash=sha256:{b}&enc=_zlib.bnii&size=9&file=sub-01/anat/x.nii.gz:$.NIFTIData")},
                    "NIFTIExtension": {"_DataLink_": format!("u?hash=sha256:{a}&ehash=sha256:{b}&enc=_zlib.bnii&size=9&file=sub-01/anat/x.nii.gz:$.NIFTIExtension")}
                },
                "old.nii.gz": {"NIFTIData": {"_DataLink_": format!("u?hash=sha256:{b}&enc=_zlib.bnii&size=4&file=sub-01/anat/old.nii.gz:$.NIFTIData")}}
            }}
        })
        .into();
        let JValue::Object(o) = doc else { unreachable!() };
        let m = "md5:4608ffbd6b78ce3a325eb338fa556589\t5663237\tsub-01/anat/x.nii.gz\n\
                 md5:c9825fe74c9a3f9b4bc163626b6f44e1\t216\tparticipants.tsv\n";
        let idx = index_of(&o, Some(m));
        // the manifest's md5 and the link's sha256 both name the original
        let x = &idx["sub-01/anat/x.nii.gz"];
        assert_eq!(x.size, Some(5_663_237));
        assert_eq!(x.hash(), "md5:4608ffbd6b78ce3a325eb338fa556589");
        assert_eq!(
            x.hashes,
            [
                ("md5".into(), "4608ffbd6b78ce3a325eb338fa556589".into()),
                ("sha256".into(), a.clone())
            ]
        );
        assert_eq!(x.enc("_zlib.bnii").unwrap().2, b);
        // an older link gives an encoding, and no hash of the original
        let old = &idx["sub-01/anat/old.nii.gz"];
        assert!(old.hashes.is_empty());
        assert_eq!(old.enc("_zlib.bnii").unwrap().2, b);
        assert_eq!(idx["participants.tsv"].size, Some(216));
        assert_eq!(index_of(&o, None).len(), 2);
    }
}
