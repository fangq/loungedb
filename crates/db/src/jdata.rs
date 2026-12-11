//! JData array payloads (<https://neurojson.org/jdata/draft3>) stored as blobs.
//!
//! NeuroJSON documents carry N-D arrays as JData objects such as
//!
//! ```json
//! {"_ArrayType_": "double", "_ArraySize_": [64,64,64], "_ArrayZipType_": "zlib",
//!  "_ArrayChunks_": [32,32,32], "_ArrayZipData_": ["eJzt...", "eJzt...", ...]}
//! ```
//!
//! where `_ArrayZipData_` holds the (usually compressed) bytes of the array, or of each of its
//! tiles, in base64. On write, each such payload is decoded and stored in the blobstore as it
//! is: the client's compression is kept, the base64 is not. The document body keeps a
//! reference in its place (a BJData extension value of type [`BLOB_REF`]). On read the
//! reference becomes the same base64 text again, so a document reads back exactly as written.
//! A payload that is not canonical base64 (or is small) is left in the body as it is.
//!
//! Equal payloads are one blob, so revisions that change some tiles of an array share the
//! others.

use std::collections::HashSet;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use lounge_blobstore::BlobId;
use lounge_jvalue::{JValue, Object};
use lounge_storage::{Reader, Write};

use crate::Error;

/// The BJData extension type of a blob reference: 32 bytes of blob id, then the length (8
/// bytes, big-endian). Clients may not send values of this type.
pub const BLOB_REF: u64 = 0x6c_6f_75_6e_67_65; // "lounge"

/// Payloads smaller than this (decoded) stay in the body.
pub const MIN_PAYLOAD: usize = 256;

/// A reference to a stored blob.
pub fn blob_ref(id: &BlobId, len: u64) -> JValue {
    let mut bytes = id.0.to_vec();
    bytes.extend_from_slice(&len.to_be_bytes());
    JValue::Ext { kind: BLOB_REF, bytes }
}

/// The blob a value refers to, if it is a reference.
pub fn as_blob_ref(v: &JValue) -> Option<(BlobId, u64)> {
    match v {
        JValue::Ext { kind: BLOB_REF, bytes } if bytes.len() == 40 => {
            let id = BlobId(bytes[..32].try_into().expect("32 bytes"));
            Some((id, u64::from_be_bytes(bytes[32..].try_into().expect("8 bytes"))))
        }
        _ => None,
    }
}

/// Whether an object is a JData array whose payload could be stored apart.
fn is_jdata_array(o: &Object) -> bool {
    matches!(o.get("_ArrayType_"), Some(JValue::Str(_)))
        && matches!(o.get("_ArraySize_"), Some(JValue::Array(_) | JValue::NdArray(_)))
        && match o.get("_ArrayZipData_") {
            Some(JValue::Str(_) | JValue::NdArray(_)) => true,
            Some(JValue::Array(a)) => !a.is_empty(),
            _ => false,
        }
}

/// A payload string's bytes, when storing them apart reads back exactly.
fn canonical(s: &str) -> Option<Vec<u8>> {
    let bytes = STANDARD.decode(s).ok()?;
    (bytes.len() >= MIN_PAYLOAD && STANDARD.encode(&bytes) == s).then_some(bytes)
}

/// A payload's bytes: canonical base64 in JSON, or (from BJData) a 1-D byte array, which is
/// how JData writes `_ArrayZipData_` there.
fn payload_bytes(v: &JValue) -> Option<std::borrow::Cow<'_, [u8]>> {
    match v {
        JValue::Str(s) => canonical(s).map(std::borrow::Cow::Owned),
        JValue::NdArray(a)
            if matches!(a.dtype, lounge_jvalue::DType::UInt8 | lounge_jvalue::DType::Byte)
                && a.dims.len() == 1
                && !a.complex
                && a.data.len() >= MIN_PAYLOAD =>
        {
            Some(std::borrow::Cow::Borrowed(&a.data))
        }
        _ => None,
    }
}

/// The JData BJData form of a payload: a 1-D uint8 array.
fn byte_array(bytes: Vec<u8>) -> JValue {
    JValue::NdArray(Box::new(lounge_jvalue::NdArray {
        dtype: lounge_jvalue::DType::UInt8,
        dims: vec![bytes.len() as u64],
        order: lounge_jvalue::Order::RowMajor,
        complex: false,
        data: bytes,
    }))
}

/// Moves the JData payloads of `v` to the blobstore. References already there (a document
/// read back and written again) must name stored blobs.
pub fn externalize(w: &mut dyn Write, v: &mut JValue) -> Result<(), Error> {
    match v {
        JValue::Object(o) => {
            if is_jdata_array(o) {
                let data = o.get_mut("_ArrayZipData_").expect("checked");
                let items: Vec<&mut JValue> = match data {
                    JValue::Array(a) => a.iter_mut().collect(),
                    one => vec![one],
                };
                // all or nothing, so the object keeps one form
                let decoded: Option<Vec<Option<Vec<u8>>>> = items
                    .iter()
                    .map(|x| match &**x {
                        x if as_blob_ref(x).is_some() => Some(None),
                        x => payload_bytes(x).map(|b| Some(b.into_owned())),
                    })
                    .collect();
                if let Some(decoded) = decoded {
                    for (item, bytes) in items.into_iter().zip(decoded) {
                        match bytes {
                            Some(b) => {
                                let id = lounge_blobstore::put(w, &b)?;
                                *item = blob_ref(&id, b.len() as u64);
                            }
                            None => {
                                let (id, _) = as_blob_ref(item).expect("a reference");
                                if lounge_blobstore::len(w, &id)?.is_none() {
                                    return Err(Error::BadRequest("a reference to unknown array data".into()));
                                }
                            }
                        }
                    }
                }
            }
            for (_, x) in o.iter_mut() {
                externalize(w, x)?;
            }
            Ok(())
        }
        JValue::Array(a) => a.iter_mut().try_for_each(|x| externalize(w, x)),
        _ => Ok(()),
    }
}

/// Replaces blob references with their data: base64 text (JSON), or with `binary` byte
/// arrays (BJData).
pub fn expand(r: &(impl Reader + ?Sized), v: &mut JValue, binary: bool) -> Result<(), Error> {
    if let Some((id, _)) = as_blob_ref(v) {
        let bytes =
            lounge_blobstore::get(r, &id)?.ok_or_else(|| Error::Corrupt(format!("array data {} is gone", id.hex())))?;
        *v = if binary {
            byte_array(bytes)
        } else {
            JValue::Str(STANDARD.encode(bytes).into())
        };
        return Ok(());
    }
    match v {
        JValue::Object(o) => o.iter_mut().try_for_each(|(_, x)| expand(r, x, binary)),
        JValue::Array(a) => a.iter_mut().try_for_each(|x| expand(r, x, binary)),
        _ => Ok(()),
    }
}

/// Adds up the lengths of the array data stored apart that the members refer to.
pub fn payload_lengths(o: &Object, total: &mut u64) {
    fn walk(v: &JValue, total: &mut u64) {
        if let Some((_, len)) = as_blob_ref(v) {
            *total += len;
            return;
        }
        match v {
            JValue::Object(o) => o.values().for_each(|x| walk(x, total)),
            JValue::Array(a) => a.iter().for_each(|x| walk(x, total)),
            _ => {}
        }
    }
    o.values().for_each(|x| walk(x, total));
}

/// The blobs a value refers to.
pub fn blob_refs(v: &JValue, out: &mut HashSet<BlobId>) {
    if let Some((id, _)) = as_blob_ref(v) {
        out.insert(id);
        return;
    }
    match v {
        JValue::Object(o) => o.iter().for_each(|(_, x)| blob_refs(x, out)),
        JValue::Array(a) => a.iter().for_each(|x| blob_refs(x, out)),
        _ => {}
    }
}

/// Bytes of JSON taken by the payloads [`externalize`] stores apart (for the document size
/// limit, which applies to the rest): the same test, all of an object's payloads or none.
pub fn payload_len(v: &JValue) -> usize {
    match v {
        JValue::Object(o) => {
            let mut own = 0;
            if is_jdata_array(o) {
                let items: Vec<&JValue> = match o.get("_ArrayZipData_").expect("checked") {
                    JValue::Array(a) => a.iter().collect(),
                    one => vec![one],
                };
                let lens: Option<Vec<usize>> = items
                    .iter()
                    .map(|x| match x {
                        JValue::Str(s) => canonical(s).map(|_| s.len()),
                        x => payload_bytes(x).map(|b| b.len()),
                    })
                    .collect();
                own = lens.map_or(0, |l| l.iter().sum());
            }
            own + o
                .iter()
                .filter(|(k, _)| own == 0 || &***k != "_ArrayZipData_")
                .map(|(_, x)| payload_len(x))
                .sum::<usize>()
        }
        JValue::Array(a) => a.iter().map(payload_len).sum(),
        _ => 0,
    }
}

/// Whether a value holds a blob reference (clients may not send them).
pub fn has_blob_refs(v: &JValue) -> bool {
    let mut s = HashSet::new();
    blob_refs(v, &mut s);
    !s.is_empty()
}

/// JData's name of an element type (`dtype_name`; bytes are `uint8`).
fn type_name(t: lounge_jvalue::DType) -> &'static str {
    use lounge_jvalue::DType::*;
    match t {
        Int8 => "int8",
        UInt8 | Byte => "uint8",
        Int16 => "int16",
        UInt16 => "uint16",
        Int32 => "int32",
        UInt32 => "uint32",
        Int64 => "int64",
        UInt64 => "uint64",
        Float16 => "half",
        Float32 => "single",
        Float64 => "double",
        Bool => "logical",
        Char => "char",
    }
}

/// A number as JData's JSON writer puts it: whole floats as integers, and NaN and the
/// infinities as `_NaN_`, `_Inf_`, `-_Inf_`.
fn jdata_number(v: JValue) -> JValue {
    match v {
        JValue::Float(f) if f.is_nan() => JValue::Str("_NaN_".into()),
        JValue::Float(f) if f.is_infinite() => JValue::Str(if f > 0.0 { "_Inf_" } else { "-_Inf_" }.into()),
        JValue::Float(f) if f == f.trunc() && f.abs() < 9007199254740992.0 => JValue::Int(f as i64),
        JValue::Bool(b) => JValue::Int(b as i64),
        v => v,
    }
}

/// A typed array as a JData annotation object (jdai's `annotate()`): `_ArrayType_`,
/// `_ArraySize_`, `_ArrayOrder_` (column-major), `_ArrayIsComplex_`, then the flat
/// `_ArrayData_` in storage order (complex: a row of real parts and a row of imaginary ones).
fn annotation(a: &lounge_jvalue::NdArray) -> JValue {
    let mut m = Object::new();
    m.insert("_ArrayType_".into(), JValue::Str(type_name(a.dtype).into()));
    m.insert(
        "_ArraySize_".into(),
        JValue::Array(a.dims.iter().map(|&d| JValue::Int(d as i64)).collect()),
    );
    if a.order == lounge_jvalue::Order::ColMajor && a.dims.len() > 1 {
        m.insert("_ArrayOrder_".into(), JValue::Str("c".into()));
    }
    let n = a.len() as usize;
    let data = if a.complex {
        m.insert("_ArrayIsComplex_".into(), JValue::Bool(true));
        let plain = lounge_jvalue::NdArray {
            complex: false,
            dims: vec![2 * n as u64],
            ..a.clone()
        };
        let (re, im): (Vec<JValue>, Vec<JValue>) = (0..n)
            .map(|k| {
                let get = |i| jdata_number(plain.element(i).unwrap_or(JValue::Null));
                (get(2 * k), get(2 * k + 1))
            })
            .unzip();
        JValue::Array(vec![JValue::Array(re), JValue::Array(im)])
    } else {
        JValue::Array(
            (0..n)
                .map(|k| jdata_number(a.element(k).unwrap_or(JValue::Null)))
                .collect(),
        )
    };
    m.insert("_ArrayData_".into(), data);
    JValue::Object(m)
}

/// Whether a member name is a JData keyword (`_ArraySize_`, `_ArrayZipData_`, ...), whose
/// typed values are written as plain lists.
fn is_keyword(k: &str) -> bool {
    k.len() > 2 && k.starts_with('_') && k.ends_with('_')
}

/// Prepares a document read from BJData for JSON: typed arrays become JData annotation
/// objects (plain lists under JData keywords), and payload byte arrays left in the body
/// become base64, as jdai writes JSON.
pub fn annotate(v: &mut JValue) {
    annotate_in(v, None);
}

fn annotate_in(v: &mut JValue, key: Option<&str>) {
    match v {
        JValue::NdArray(a) => {
            *v = match key {
                Some("_ArrayZipData_")
                    if matches!(a.dtype, lounge_jvalue::DType::UInt8 | lounge_jvalue::DType::Byte) =>
                {
                    JValue::Str(STANDARD.encode(&a.data).into())
                }
                Some(k) if is_keyword(k) => a.to_nested().unwrap_or(JValue::Null),
                _ => annotation(a),
            }
        }
        JValue::Object(o) => o.iter_mut().for_each(|(k, x)| annotate_in(x, Some(k))),
        // items of a keyword's list keep the keyword's rule (tiles of _ArrayZipData_)
        JValue::Array(a) => a.iter_mut().for_each(|x| annotate_in(x, key.filter(|k| is_keyword(k)))),
        _ => {}
    }
}

impl crate::Database {
    /// Stores array data (a tile) and returns the reference to put in a document. The commit
    /// does not wait for the disk: the document update that refers to the tile follows and is
    /// durable, which makes this one durable too (a tile left alone by a crash in between is
    /// referred to by nothing, and compaction removes it).
    pub fn put_payload(&self, data: &[u8]) -> Result<JValue, Error> {
        let mut w = self.store().write()?;
        w.set_durable(false)?;
        let id = lounge_blobstore::put(&mut w, data)?;
        w.commit()?;
        self.fresh_blobs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, std::time::Instant::now());
        Ok(blob_ref(&id, data.len() as u64))
    }

    /// The payloads stored by [`Database::put_payload`] now referred to by a committed
    /// revision (or abandoned): compaction no longer needs to leave them alone.
    pub fn settle_payloads(&self, refs: &[JValue]) {
        let mut fresh = self.fresh_blobs.lock().unwrap_or_else(|e| e.into_inner());
        for r in refs {
            if let Some((id, _)) = as_blob_ref(r) {
                fresh.remove(&id);
            }
        }
    }

    /// The bytes of a payload in any of its forms: a blob reference, base64 text, or a byte
    /// array.
    pub fn payload_data(&self, v: &JValue) -> Result<Vec<u8>, Error> {
        if let Some((id, _)) = as_blob_ref(v) {
            let r = self.store().read()?;
            return lounge_blobstore::get(&r, &id)?
                .ok_or_else(|| Error::Corrupt(format!("array data {} is gone", id.hex())));
        }
        match v {
            JValue::Str(s) => STANDARD
                .decode(&**s)
                .map_err(|_| Error::BadRequest("a payload that is not base64".into())),
            JValue::NdArray(a) if matches!(a.dtype, lounge_jvalue::DType::UInt8 | lounge_jvalue::DType::Byte) => {
                Ok(a.data.clone())
            }
            _ => Err(Error::BadRequest("not an array payload".into())),
        }
    }

    /// A value from a stored document, made ready for a response: references expanded
    /// (base64, or byte arrays with `binary`), and for JSON typed arrays as JData annotations.
    pub fn render_value(&self, v: &mut JValue, binary: bool) -> Result<(), Error> {
        let r = self.store().read()?;
        expand(&r, v, binary)?;
        if !binary {
            annotate(v);
        }
        Ok(())
    }
}
