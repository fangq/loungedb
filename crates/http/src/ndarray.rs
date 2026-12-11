//! loungedb's NeuroJSON extensions:
//!
//! - `GET /{db}/{doc}/_jpath/{path}`: one member of a document, by JSON-Mmap path (`$.a.b[2]`),
//!   without the rest (its array payloads are only read when they are in the member).
//! - `GET /{db}/{doc}/_region/{path}?r=lo:hi,...`: a block of the JData array at `path`,
//!   decoding only the tiles it meets. As a JData annotation (JSON), a typed array (BJData),
//!   or raw bytes (`application/octet-stream`, type and shape in `X-JData-*` headers).
//! - `PUT /{db}/{doc}/_region/{path}?rev=...&r=...`: writes a block (raw bytes in the array's
//!   storage order, or a BJData typed array), re-encoding only the tiles it meets, as a new
//!   revision that shares the other tiles.
//!
//! `r` gives one `lo:hi` per dimension, in index order: `:` is the whole extent, `i` is
//! `i:i+1`, and a missing `r` is the whole array.

use axum::http::{HeaderValue, Method};
use lounge_db::{Doc, UpdateOptions};
use lounge_jdata::path::{self, Step};
use lounge_jdata::Layout;
use lounge_jvalue::{JValue, NdArray, Order};

use crate::api::{explicit_rev, parse_rev, raw};
use crate::couch::{Couch, DbHandle};
use crate::util::{json, ok_with, s, ApiError, ApiResult, Req};

fn jerr(e: lounge_jdata::Error) -> ApiError {
    ApiError::bad_request(e.to_string())
}

fn steps_of(p: &str) -> Result<Vec<Step>, ApiError> {
    path::parse(p).map_err(jerr)
}

/// The document as a value to walk (`$` is the whole document, `_id` included).
fn doc_value(doc: &Doc) -> JValue {
    let mut o = doc.to_json();
    if !doc.atts.is_empty() {
        o.shift_remove("_attachments");
    }
    JValue::Object(o)
}

/// `GET .../_jpath/{path}`.
pub fn jpath(h: &DbHandle, id: &str, p: &str, req: &Req) -> ApiResult {
    if req.method != Method::GET && req.method != Method::HEAD {
        return Err(ApiError::method_not_allowed("GET,HEAD"));
    }
    let rev = req.param("rev").map(parse_rev).transpose()?;
    let steps = steps_of(p)?;
    // a member of the fields is read alone from the stored bytes (as JSON-Mmap would);
    // `$`, `_id` and `_rev` need the document
    let lazy = match steps.first() {
        Some(Step::Member(m)) => !matches!(m.as_str(), "_id" | "_rev" | "_deleted" | "_attachments"),
        _ => false,
    };
    let found = if lazy {
        let st: Vec<lounge_bjdata::Step> = steps
            .iter()
            .map(|s| match s {
                Step::Member(m) => lounge_bjdata::Step::Key(m),
                Step::Item(i) => lounge_bjdata::Step::Index(*i as usize),
            })
            .collect();
        h.db.get_path(id, rev.as_ref(), &st)?
    } else {
        let doc = h.db.get_doc(id, rev.as_ref())?;
        path::lookup(&doc_value(&doc), &steps).cloned()
    };
    let mut sub = found.ok_or_else(|| ApiError::not_found(format!("no value at {p}")))?;
    let binary = req.wants_bjdata();
    h.db.render_value(id, &mut sub, binary)?;
    Ok(req.reply(200, &sub))
}

/// One `lo:hi` per dimension.
pub(crate) fn parse_region(r: Option<&str>, dims: &[u64]) -> Result<(Vec<u64>, Vec<u64>), ApiError> {
    let Some(r) = r else {
        return Ok((vec![0; dims.len()], dims.to_vec()));
    };
    let parts: Vec<&str> = r.split(',').collect();
    if parts.len() != dims.len() {
        return Err(ApiError::bad_request(format!(
            "r needs {} ranges, one per dimension",
            dims.len()
        )));
    }
    let num = |t: &str, d: u64| -> Result<u64, ApiError> {
        if t.is_empty() {
            Ok(d)
        } else {
            t.trim()
                .parse()
                .map_err(|_| ApiError::bad_request(format!("bad range bound {t:?}")))
        }
    };
    let (mut lo, mut hi) = (Vec::new(), Vec::new());
    for (t, &d) in parts.iter().zip(dims) {
        let (a, b) = match t.split_once(':') {
            Some((a, b)) => (num(a, 0)?, num(b, d)?),
            None => {
                let i = num(t, 0)?;
                (i, i + 1)
            }
        };
        lo.push(a);
        hi.push(b);
    }
    Ok((lo, hi))
}

fn array_at<'a>(v: &'a JValue, steps: &[Step], p: &str) -> Result<&'a lounge_jvalue::Object, ApiError> {
    match path::lookup(v, steps) {
        Some(JValue::Object(o)) if o.contains_key("_ArrayZipData_") => Ok(o),
        Some(_) => Err(ApiError::bad_request(format!(
            "{p} is not a JData array with _ArrayZipData_"
        ))),
        None => Err(ApiError::not_found(format!("no value at {p}"))),
    }
}

/// A decoded tile's name: its stored bytes (by content) and how they decode.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct TileKey {
    blob: [u8; 32],
    codec: lounge_jdata::Codec,
    shuffle: usize,
    bytes: usize,
}

/// Decoded tiles, up to a byte budget; the oldest go first.
struct TileCache {
    budget: usize,
    held: usize,
    map: std::collections::HashMap<TileKey, std::sync::Arc<Vec<u8>>>,
    order: std::collections::VecDeque<TileKey>,
}

impl TileCache {
    fn get(&mut self, k: &TileKey) -> Option<std::sync::Arc<Vec<u8>>> {
        self.map.get(k).cloned()
    }

    fn put(&mut self, k: TileKey, t: std::sync::Arc<Vec<u8>>) {
        if t.len() > self.budget / 4 || self.map.contains_key(&k) {
            return;
        }
        self.held += t.len();
        self.map.insert(k, t);
        self.order.push_back(k);
        while self.held > self.budget {
            let Some(old) = self.order.pop_front() else { break };
            if let Some(t) = self.map.remove(&old) {
                self.held -= t.len();
            }
        }
    }
}

/// The server's decoded tiles (64 MiB of them).
fn tiles() -> std::sync::MutexGuard<'static, TileCache> {
    static C: std::sync::OnceLock<std::sync::Mutex<TileCache>> = std::sync::OnceLock::new();
    C.get_or_init(|| {
        std::sync::Mutex::new(TileCache {
            budget: 64 << 20,
            held: 0,
            map: Default::default(),
            order: Default::default(),
        })
    })
    .lock()
    .unwrap_or_else(|e| e.into_inner())
}

/// `GET` or `PUT .../_region/{path}`.
pub fn region(couch: &Couch, h: &DbHandle, id: &str, p: &str, req: &Req) -> ApiResult {
    match req.method {
        Method::GET | Method::HEAD => read(h, id, p, req),
        Method::PUT => write(couch, h, id, p, req),
        _ => Err(ApiError::method_not_allowed("GET,HEAD,PUT")),
    }
}

fn read(h: &DbHandle, id: &str, p: &str, req: &Req) -> ApiResult {
    let rev = req.param("rev").map(parse_rev).transpose()?;
    let doc = h.db.get_doc(id, rev.as_ref())?;
    let v = doc_value(&doc);
    let o = array_at(&v, &steps_of(p)?, p)?;
    let l = Layout::of(o).map_err(jerr)?;
    let items = lounge_jdata::array::payloads(o);
    let (lo, hi) = parse_region(req.param("r"), &l.dims)?;
    let bytes = l
        .read_region_tiles(&lo, &hi, |c| {
            let fetch = || {
                h.db.payload_data(id, items[c])
                    .map_err(|e| lounge_jdata::Error::Corrupt(e.reason()))
            };
            // a tile stored apart is named by its content: decoded once, kept a while
            match lounge_db::jdata::as_blob_ref(items[c]) {
                Some((blob, _)) => {
                    let key = TileKey {
                        blob: blob.0,
                        codec: l.codec,
                        shuffle: l.shuffle,
                        bytes: l.grid.tile_bytes(c as u64),
                    };
                    if let Some(t) = tiles().get(&key) {
                        return Ok(t);
                    }
                    let t = std::sync::Arc::new(l.decode_tile(c as u64, &fetch()?)?);
                    tiles().put(key, t.clone());
                    Ok(t)
                }
                None => Ok(std::sync::Arc::new(l.decode_tile(c as u64, &fetch()?)?)),
            }
        })
        .map_err(jerr)?;
    let dims: Vec<u64> = lo.iter().zip(&hi).map(|(a, b)| b - a).collect();
    let accept = req.header("accept").unwrap_or_default();
    if crate::multipart::is_type(accept, "application/octet-stream") {
        let mut r = raw(200, "application/octet-stream", bytes);
        let hd = r.headers_mut();
        let ty = o.get("_ArrayType_").and_then(JValue::as_str).unwrap_or_default();
        let size: Vec<String> = dims.iter().map(u64::to_string).collect();
        for (k, v) in [
            ("x-jdata-type", ty.to_string()),
            ("x-jdata-size", size.join(",")),
            ("x-jdata-order", if l.colmajor { "column".into() } else { "row".into() }),
        ] {
            if let Ok(v) = HeaderValue::from_str(&v) {
                hd.insert(k, v);
            }
        }
        return Ok(r);
    }
    let mut out = JValue::NdArray(Box::new(NdArray {
        dtype: l.dtype,
        dims,
        order: if l.colmajor { Order::ColMajor } else { Order::RowMajor },
        complex: false,
        data: bytes,
    }));
    h.db.render_value(id, &mut out, req.wants_bjdata())?;
    Ok(req.reply(200, &out))
}

fn write(couch: &Couch, h: &DbHandle, id: &str, p: &str, req: &Req) -> ApiResult {
    let rev = explicit_rev(req)?.ok_or_else(|| ApiError::from(lounge_db::Error::Conflict))?;
    let mut doc = h.db.get_doc(id, Some(&rev)).map_err(|e| match e {
        lounge_db::Error::NotFound(_) => lounge_db::Error::Conflict,
        e => e,
    })?;
    let steps = steps_of(p)?;
    // the fields (paths name members of the document; _id and _rev are not arrays)
    let mut v = JValue::Object(doc.body.clone());
    let (l, items) = {
        let o = array_at(&v, &steps, p)?;
        let l = Layout::of(o).map_err(jerr)?;
        let items: Vec<JValue> = lounge_jdata::array::payloads(o).into_iter().cloned().collect();
        (l, items)
    };
    let (lo, hi) = parse_region(req.param("r"), &l.dims)?;
    let data = if req.header("content-type").is_some_and(|c| {
        crate::util::BJDATA_TYPES
            .iter()
            .any(|t| crate::multipart::is_type(c, t))
    }) {
        match req.json_body()? {
            JValue::NdArray(a) if a.dtype == l.dtype && !a.complex => a.data,
            _ => {
                return Err(ApiError::bad_request(format!(
                    "the body must be a typed array of {:?}",
                    l.dtype
                )))
            }
        }
    } else {
        req.body.to_vec()
    };
    let changed = l
        .write_region(&lo, &hi, &data, |c| {
            h.db.payload_data(id, &items[c])
                .map_err(|e| lounge_jdata::Error::Corrupt(e.reason()))
        })
        .map_err(jerr)?;
    let mut new_items = items;
    let mut stored = Vec::new();
    for (c, bytes) in changed {
        new_items[c] = h.db.put_payload(id, &bytes)?;
        stored.push(new_items[c].clone());
    }
    let target = path::lookup_mut(&mut v, &steps).and_then(|x| match x {
        JValue::Object(o) => o.get_mut("_ArrayZipData_"),
        _ => None,
    });
    match target {
        Some(JValue::Array(a)) => *a = new_items,
        Some(one) => *one = new_items.into_iter().next().expect("one payload"),
        None => unreachable!("checked above"),
    }
    let JValue::Object(body) = v else {
        unreachable!("an object")
    };
    doc.body = body;
    doc.revs = lounge_db::Revs {
        start: rev.pos,
        ids: vec![rev.id.clone()],
    };
    let res = crate::access::update(couch, h, req, vec![doc], UpdateOptions::default());
    // committed, or not to be: compaction may treat these tiles as any others now
    h.db.settle_payloads(id, &stored);
    let new_rev = res?.remove(0)?;
    h.notify(h.db.info()?.update_seq);
    Ok(json(
        201,
        &ok_with(vec![("id", s(id)), ("rev", s(new_rev.to_string()))]),
    ))
}
