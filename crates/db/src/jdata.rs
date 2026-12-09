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
use lounge_storage::{Reader, WriteTxn};

use crate::Error;

/// The BJData extension type of a blob reference: 32 bytes of blob id, then the length (8
/// bytes, big-endian). Clients may not send values of this type.
pub const BLOB_REF: u64 = 0x6c_6f_75_6e_67_65; // "lounge"

/// Payloads smaller than this (decoded) stay in the body.
pub const MIN_PAYLOAD: usize = 256;

fn blob_ref(id: &BlobId, len: u64) -> JValue {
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
        && matches!(o.get("_ArraySize_"), Some(JValue::Array(_)))
        && match o.get("_ArrayZipData_") {
            Some(JValue::Str(_)) => true,
            Some(JValue::Array(a)) => !a.is_empty(),
            _ => false,
        }
}

/// A payload string's bytes, when storing them apart reads back exactly.
fn canonical(s: &str) -> Option<Vec<u8>> {
    let bytes = STANDARD.decode(s).ok()?;
    (bytes.len() >= MIN_PAYLOAD && STANDARD.encode(&bytes) == s).then_some(bytes)
}

/// Moves the JData payloads of `v` to the blobstore. References already there (a document
/// read back and written again) must name stored blobs.
pub fn externalize(w: &mut WriteTxn, v: &mut JValue) -> Result<(), Error> {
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
                        JValue::Str(s) => canonical(s).map(Some),
                        x if as_blob_ref(x).is_some() => Some(None),
                        _ => None,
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

/// Replaces blob references with their base64 text.
pub fn expand(r: &impl Reader, v: &mut JValue) -> Result<(), Error> {
    if let Some((id, _)) = as_blob_ref(v) {
        let bytes =
            lounge_blobstore::get(r, &id)?.ok_or_else(|| Error::Corrupt(format!("array data {} is gone", id.hex())))?;
        *v = JValue::Str(STANDARD.encode(bytes).into());
        return Ok(());
    }
    match v {
        JValue::Object(o) => o.iter_mut().try_for_each(|(_, x)| expand(r, x)),
        JValue::Array(a) => a.iter_mut().try_for_each(|x| expand(r, x)),
        _ => Ok(()),
    }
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
                        _ => None,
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
