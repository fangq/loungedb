//! Attachments: what a revision stores about each one, how they are read from JSON, and how
//! stubs are resolved against an earlier revision (`couch_att`, `couch_doc:merge_stubs`).

use std::io::Read;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use lounge_blobstore::BlobId;
use lounge_jvalue::{JValue, Object};
use lounge_storage::Write;
use md5::{Digest, Md5};

use crate::info::{put_varint, ByteReader};
use crate::Error;

/// The largest body a stored record may decompress to.
pub(crate) const MAX_BODY: usize = 1 << 30;

/// `?DEFAULT_ATTACHMENT_CONTENT_TYPE`.
pub const DEFAULT_CONTENT_TYPE: &str = "application/octet-stream";

/// Where an attachment's data is, as a document carries it.
#[derive(Clone, Debug, PartialEq)]
pub enum AttData {
    /// "Keep the one the previous revision has" (`"stub": true`).
    Stub,
    /// Comes in a later part of a `multipart/related` request (`"follows": true`); the HTTP
    /// layer replaces it with `Inline` before the update.
    Follows,
    /// The bytes themselves (from base64 `data`, or a multipart part).
    Inline(Vec<u8>),
    /// Already stored.
    Stored(BlobId),
}

/// An attachment of a document.
#[derive(Clone, Debug, PartialEq)]
pub struct Att {
    pub name: String,
    pub content_type: String,
    /// The revision position of its last change (`None`: not given, on stubs).
    pub revpos: Option<u64>,
    /// Length of the (decoded) data, when known.
    pub length: Option<u64>,
    /// MD5 digest, when given or known.
    pub digest: Option<[u8; 16]>,
    /// The data is gzip-encoded (`"encoding": "gzip"`): data that follows in a multipart
    /// request, or what is stored.
    pub gzip: bool,
    /// The length of the gzip-encoded data (`encoded_length`), when it is encoded.
    pub encoded_length: Option<u64>,
    pub data: AttData,
}

/// An attachment as a revision stores it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredAtt {
    pub name: String,
    pub content_type: String,
    pub revpos: u64,
    /// The length of the decoded data.
    pub length: u64,
    /// MD5 of the bytes stored (the gzip-encoded ones when `gzip`), as CouchDB's digest is.
    pub digest: [u8; 16],
    pub blob: BlobId,
    /// The blob holds the data gzip-encoded (CouchDB's compressible types).
    pub gzip: bool,
    /// The blob's length (`encoded_length`); `length` when not encoded.
    pub encoded_length: u64,
}

impl StoredAtt {
    /// `"md5-<base64>"`.
    pub fn digest_str(&self) -> String {
        format!("md5-{}", STANDARD.encode(self.digest))
    }

    pub fn to_att(&self) -> Att {
        Att {
            name: self.name.clone(),
            content_type: self.content_type.clone(),
            revpos: Some(self.revpos),
            length: Some(self.length),
            digest: Some(self.digest),
            gzip: self.gzip,
            encoded_length: self.gzip.then_some(self.encoded_length),
            data: AttData::Stored(self.blob),
        }
    }
}

/// `_attachments` from JSON (`couch_att:from_json/2`).
pub fn atts_from_json(v: &JValue) -> Result<Vec<Att>, Error> {
    let JValue::Object(map) = v else {
        return Err(Error::BadRequest("_attachments must be an object".into()));
    };
    let mut out = Vec::with_capacity(map.len());
    for (name, props) in map {
        let JValue::Object(p) = props else {
            return Err(Error::BadRequest(format!("Invalid attachment {name}")));
        };
        let num = |k: &str| match p.get(k) {
            Some(JValue::Int(n)) if *n >= 0 => Some(*n as u64),
            Some(JValue::UInt(n)) => Some(*n),
            _ => None,
        };
        let truthy = |k: &str| matches!(p.get(k), Some(JValue::Bool(true)));
        let digest = match p.get("digest").and_then(JValue::as_str) {
            Some(d) => d
                .strip_prefix("md5-")
                .and_then(|b| STANDARD.decode(b).ok())
                .and_then(|b| b.try_into().ok()),
            None => None,
        };
        let content_type = p
            .get("content_type")
            .and_then(JValue::as_str)
            .unwrap_or(DEFAULT_CONTENT_TYPE)
            .to_string();
        let gzip = p.get("encoding").and_then(JValue::as_str) == Some("gzip");
        let (data, revpos, length) = if truthy("stub") {
            (AttData::Stub, num("revpos"), num("length"))
        } else if truthy("follows") {
            (AttData::Follows, Some(num("revpos").unwrap_or(0)), num("length"))
        } else {
            let bytes = p
                .get("data")
                .and_then(JValue::as_str)
                .and_then(|b| STANDARD.decode(b).ok())
                .ok_or_else(|| Error::BadRequest(format!("Invalid attachment data for {name}")))?;
            let len = bytes.len() as u64;
            (AttData::Inline(bytes), Some(num("revpos").unwrap_or(0)), Some(len))
        };
        out.push(Att {
            name: name.to_string(),
            content_type,
            revpos,
            length,
            digest,
            // inline data is identity in JSON; only data that follows may come encoded
            gzip: gzip && data == AttData::Follows,
            encoded_length: num("encoded_length"),
            data,
        });
    }
    Ok(out)
}

fn gunzip(name: &str, data: &[u8]) -> Result<Vec<u8>, Error> {
    let mut out = Vec::new();
    flate2::read::GzDecoder::new(data)
        .read_to_end(&mut out)
        .map_err(|_| Error::BadRequest(format!("Invalid gzip data for attachment {name}")))?;
    Ok(out)
}

/// `[attachments] compression_level` and `compressible_types`: which attachments are stored
/// gzip-encoded, as CouchDB stores them (`couch_db:with_stream/3`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttCompression {
    /// 1 (fastest) to 9 (smallest); 0 stores everything as it comes.
    pub level: u32,
    /// MIME types, `*` matching anything (`text/*`).
    pub types: Vec<String>,
}

impl Default for AttCompression {
    fn default() -> Self {
        AttCompression {
            level: 8,
            types: [
                "text/*",
                "application/javascript",
                "application/json",
                "application/xml",
            ]
            .map(String::from)
            .to_vec(),
        }
    }
}

impl AttCompression {
    /// From the settings' text (`text/*, application/json`), CouchDB's defaults when unset.
    pub fn from_settings(level: Option<&str>, types: Option<&str>) -> AttCompression {
        let d = AttCompression::default();
        AttCompression {
            level: level
                .and_then(|l| l.trim().parse().ok())
                .map_or(d.level, |l: u32| l.min(9)),
            types: types.map_or(d.types, |t| {
                t.split(',')
                    .map(|x| x.trim().to_string())
                    .filter(|x| !x.is_empty())
                    .collect()
            }),
        }
    }

    /// `couch_db:compressible_att_type/1`: the type (parameters aside) matches one of the
    /// patterns, case aside.
    pub fn compressible(&self, content_type: &str) -> bool {
        if self.level == 0 {
            return false;
        }
        let ty = content_type
            .split(';')
            .next()
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase();
        self.types.iter().any(|pat| {
            let pat = pat.to_ascii_lowercase();
            match pat.split_once('*') {
                Some((pre, post)) => ty.len() >= pre.len() + post.len() && ty.starts_with(pre) && ty.ends_with(post),
                None => ty == pat,
            }
        })
    }

    fn gzip(&self, data: &[u8]) -> Vec<u8> {
        use std::io::Write;
        // the header zlib writes (deflateInit2 with windowBits 31, as couch_stream): no name or
        // time, OS 3 (Unix)
        let mut e = flate2::GzBuilder::new()
            .operating_system(3)
            .write(Vec::new(), flate2::Compression::new(self.level));
        e.write_all(data).expect("writing to memory");
        e.finish().expect("writing to memory")
    }
}

/// The decoded data of gzip-encoded bytes.
pub fn gunzip_data(name: &str, data: &[u8]) -> Result<Vec<u8>, Error> {
    gunzip(name, data)
}

/// Turns a document's attachments into stored ones: data is stored (in `w`), stubs take the
/// attachment of the same name from `disk` (the closest stored ancestor's), and new data gets
/// `new_revpos` when given (interactive edits) or the revpos it came with. Data of a
/// compressible type is stored gzip-encoded; encoded data that comes (a replication's) is
/// kept as it is.
pub fn resolve(
    w: &mut dyn Write,
    doc_id: &str,
    atts: &[Att],
    disk: Option<&[StoredAtt]>,
    new_revpos: Option<u64>,
    comp: &AttCompression,
) -> Result<Vec<StoredAtt>, Error> {
    let missing = |name: &str| Error::MissingStub(format!("Invalid attachment stub in {doc_id} for {name}"));
    let mut out = Vec::with_capacity(atts.len());
    for a in atts {
        let stored = match &a.data {
            AttData::Stub => {
                let d = disk
                    .and_then(|d| d.iter().find(|x| x.name == a.name))
                    .ok_or_else(|| missing(&a.name))?;
                if a.revpos.is_some_and(|p| p != d.revpos) {
                    return Err(missing(&a.name));
                }
                d.clone()
            }
            AttData::Follows => {
                return Err(Error::BadRequest(format!("attachment {} has no data", a.name)));
            }
            AttData::Inline(bytes) => {
                // (stored bytes, decoded length, digest when it is not that of the stored
                // bytes, encoded)
                let (stored, length, digest, gzip) = if a.gzip {
                    // encoded already: checked, measured and kept; the digest is the
                    // encoded data's, as the sender's is
                    let plain_len = gunzip(&a.name, bytes)?.len() as u64;
                    (bytes.clone(), plain_len, a.digest, true)
                } else if comp.compressible(&a.content_type) {
                    let z = comp.gzip(bytes);
                    // an edit's data gets the digest of what is stored, whatever digest came
                    // with it (couch_att:inline_from_json does not read one: clients send
                    // the old digest with new data); a replicated revision keeps its source's
                    let digest = if new_revpos.is_none() { a.digest } else { None };
                    (z, bytes.len() as u64, digest, true)
                } else {
                    let digest = if new_revpos.is_none() { a.digest } else { None };
                    (bytes.clone(), bytes.len() as u64, digest, false)
                };
                // the digest computed while the blob is stored
                let (digest, blob) = match digest {
                    Some(d) => (d, lounge_blobstore::put(w, &stored).map_err(Error::from)?),
                    None if stored.len() > lounge_blobstore::CHUNK => std::thread::scope(|s| {
                        let md5 = s.spawn(|| -> [u8; 16] { Md5::digest(&stored).into() });
                        let blob = lounge_blobstore::put(w, &stored);
                        let d = md5.join().expect("hashing does not panic");
                        blob.map(|b| (d, b)).map_err(Error::from)
                    })?,
                    None => (
                        Md5::digest(&stored).into(),
                        lounge_blobstore::put(w, &stored).map_err(Error::from)?,
                    ),
                };
                StoredAtt {
                    name: a.name.clone(),
                    content_type: a.content_type.clone(),
                    revpos: new_revpos.or(a.revpos).unwrap_or(0),
                    length,
                    digest,
                    blob,
                    gzip,
                    encoded_length: stored.len() as u64,
                }
            }
            // data stored already; no revpos (a renamed attachment): the new revision's
            AttData::Stored(blob) => StoredAtt {
                name: a.name.clone(),
                content_type: a.content_type.clone(),
                revpos: a.revpos.or(new_revpos).unwrap_or(0),
                length: a.length.unwrap_or(0),
                digest: a.digest.unwrap_or_default(),
                blob: *blob,
                gzip: a.gzip,
                encoded_length: a.encoded_length.or(a.length).unwrap_or(0),
            },
        };
        out.push(stored);
    }
    Ok(out)
}

/// What a revision stores: its fields and its attachments.
#[derive(Clone, Debug, PartialEq)]
pub struct StoredBody {
    pub fields: Object,
    pub atts: Vec<StoredAtt>,
}

fn put_str(out: &mut Vec<u8>, s: &str) {
    put_varint(out, s.len() as u64);
    out.extend_from_slice(s.as_bytes());
}

impl StoredBody {
    /// version 2: varint length and BJData of the fields, varint count, then each
    /// attachment: name, content type, revpos, length, 16-byte digest, 32-byte blob id.
    /// The stored form: [`StoredBody::encode_plain`], zstd-compressed (version 3) when the
    /// body is 1 KiB or more and that saves at least a tenth.
    pub fn encode(&self) -> Result<Vec<u8>, Error> {
        let plain = self.encode_plain()?;
        if plain.len() >= 1024 {
            if let Ok(z) = zstd::bulk::compress(&plain[1..], 3) {
                if z.len() * 10 <= (plain.len() - 1) * 9 {
                    let mut out = Vec::with_capacity(z.len() + 9);
                    // 3: a compressed version 2, 5: a compressed version 4
                    out.push(if plain[0] == 4 { 5u8 } else { 3u8 });
                    put_varint(&mut out, (plain.len() - 1) as u64);
                    out.extend(z);
                    return Ok(out);
                }
            }
        }
        Ok(plain)
    }

    /// The uncompressed form, which revision ids hash: version 2, or version 4 when an
    /// attachment is gzip-encoded (each attachment then ends with a flag byte, 1 for gzip, and
    /// the encoded length). Bodies without encoded attachments keep version 2's bytes.
    pub fn encode_plain(&self) -> Result<Vec<u8>, Error> {
        let fields = lounge_bjdata::encode(
            &JValue::Object(self.fields.clone()),
            &lounge_bjdata::WriteOptions::storage(),
        )
        .map_err(|e| Error::Corrupt(e.to_string()))?;
        let v4 = self.atts.iter().any(|a| a.gzip);
        let mut out = vec![if v4 { 4u8 } else { 2u8 }];
        put_varint(&mut out, fields.len() as u64);
        out.extend(fields);
        put_varint(&mut out, self.atts.len() as u64);
        for a in &self.atts {
            put_str(&mut out, &a.name);
            put_str(&mut out, &a.content_type);
            put_varint(&mut out, a.revpos);
            put_varint(&mut out, a.length);
            out.extend_from_slice(&a.digest);
            out.extend_from_slice(&a.blob.0);
            if v4 {
                out.push(u8::from(a.gzip));
                put_varint(&mut out, a.encoded_length);
            }
        }
        Ok(out)
    }

    /// The BJData of the fields, when the body has no attachments (else None).
    pub fn fields_without_atts(b: &[u8]) -> Result<Option<std::borrow::Cow<'_, [u8]>>, Error> {
        use std::borrow::Cow;
        let after = |b: &[u8]| -> Result<Option<std::ops::Range<usize>>, Error> {
            let mut r = ByteReader { b, at: 1 };
            let n = r.varint()? as usize;
            let at = r.at;
            if n > b.len() - at {
                return Err(Error::Corrupt("a short body".into()));
            }
            r.at += n;
            Ok((r.varint()? == 0).then_some(at..at + n))
        };
        match b.first() {
            Some(1) => Ok(Some(Cow::Borrowed(&b[1..]))),
            Some(2 | 4) => Ok(after(b)?.map(|range| Cow::Borrowed(&b[range]))),
            Some(3 | 5) => {
                let mut r = ByteReader { b, at: 1 };
                let n = r.varint()? as usize;
                if n > crate::atts::MAX_BODY {
                    return Err(Error::Corrupt("a compressed body too large".into()));
                }
                let mut plain = vec![2u8];
                plain.extend(zstd::bulk::decompress(&b[r.at..], n).map_err(|e| Error::Corrupt(e.to_string()))?);
                Ok(after(&plain)?.map(|range| Cow::Owned(plain[range].to_vec())))
            }
            _ => Err(Error::Corrupt("unknown body version".into())),
        }
    }

    /// The BJData of the fields alone, without decoding them (a compressed body is
    /// decompressed): for reading single members lazily.
    pub fn fields_bytes(b: &[u8]) -> Result<std::borrow::Cow<'_, [u8]>, Error> {
        use std::borrow::Cow;
        let bad = |e: &str| Error::Corrupt(e.to_string());
        match b.first() {
            Some(1) => Ok(Cow::Borrowed(&b[1..])),
            Some(2 | 4) => {
                let mut r = ByteReader { b, at: 1 };
                let n = r.varint()? as usize;
                let at = r.at;
                // n comes from the record: compared without overflowing
                if n > b.len() - at {
                    return Err(bad("a short body"));
                }
                Ok(Cow::Borrowed(&b[at..at + n]))
            }
            Some(3 | 5) => {
                let mut r = ByteReader { b, at: 1 };
                let n = r.varint()? as usize;
                if n > crate::atts::MAX_BODY {
                    return Err(bad("a compressed body too large"));
                }
                let plain = zstd::bulk::decompress(&b[r.at..], n).map_err(|e| Error::Corrupt(e.to_string()))?;
                let mut r = ByteReader { b: &plain, at: 0 };
                let n = r.varint()? as usize;
                let at = r.at;
                if n > plain.len() - at {
                    return Err(bad("a short compressed body"));
                }
                Ok(Cow::Owned(plain[at..at + n].to_vec()))
            }
            _ => Err(bad("unknown body version")),
        }
    }

    pub fn decode(b: &[u8]) -> Result<StoredBody, Error> {
        let (fields, atts) = StoredBody::split(b)?;
        let fields = match lounge_bjdata::decode(&fields) {
            Ok(JValue::Object(o)) => o,
            Ok(_) => return Err(Error::Corrupt("a stored body that is not an object".into())),
            Err(e) => return Err(Error::Corrupt(e.to_string())),
        };
        Ok(StoredBody { fields, atts })
    }

    /// The fields' BJData, not decoded (a compressed body decompressed), and the attachments.
    pub fn split(b: &[u8]) -> Result<(std::borrow::Cow<'_, [u8]>, Vec<StoredAtt>), Error> {
        use std::borrow::Cow;
        let bad = |e: String| Error::Corrupt(e);
        match b.first() {
            Some(v @ (3 | 5)) => {
                let mut r = ByteReader { b, at: 1 };
                let n = r.varint()? as usize;
                if n > crate::atts::MAX_BODY {
                    return Err(bad("a compressed body too large".into()));
                }
                let mut plain = vec![if *v == 5 { 4u8 } else { 2u8 }];
                plain.extend(zstd::bulk::decompress(&b[r.at..], n).map_err(|e| bad(e.to_string()))?);
                if plain.len() != n + 1 {
                    return Err(bad("a compressed body of the wrong size".into()));
                }
                let (fields, atts) = StoredBody::split(&plain)?;
                Ok((Cow::Owned(fields.into_owned()), atts))
            }
            Some(1) => Ok((Cow::Borrowed(&b[1..]), Vec::new())),
            Some(v @ (2 | 4)) => {
                let mut r = ByteReader { b, at: 1 };
                let n = r.varint()? as usize;
                let start = r.at;
                r.bytes(n)?;
                let fields = &b[start..start + n];
                let count = r.varint()?;
                let mut atts = Vec::new();
                for _ in 0..count {
                    let text = |r: &mut ByteReader| -> Result<String, Error> {
                        let n = r.varint()? as usize;
                        String::from_utf8(r.bytes(n)?.to_vec()).map_err(|_| bad("attachment name".into()))
                    };
                    let name = text(&mut r)?;
                    let content_type = text(&mut r)?;
                    let revpos = r.varint()?;
                    let length = r.varint()?;
                    let digest = r.bytes(16)?.try_into().expect("16 bytes");
                    let blob = BlobId(r.bytes(32)?.try_into().expect("32 bytes"));
                    let (gzip, encoded_length) = if *v == 4 {
                        let flag = r.bytes(1)?[0];
                        if flag > 1 {
                            return Err(bad("an unknown attachment encoding".into()));
                        }
                        (flag == 1, r.varint()?)
                    } else {
                        (false, length)
                    };
                    atts.push(StoredAtt {
                        name,
                        content_type,
                        revpos,
                        length,
                        digest,
                        blob,
                        gzip,
                        encoded_length,
                    });
                }
                if r.at != b.len() {
                    return Err(bad("trailing bytes in a stored body".into()));
                }
                Ok((Cow::Borrowed(fields), atts))
            }
            _ => Err(bad("unknown body version".into())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn j(t: &str) -> JValue {
        serde_json::from_str::<serde_json::Value>(t).unwrap().into()
    }

    #[test]
    fn from_json() {
        let a = atts_from_json(&j(r#"{
            "s": {"stub": true, "revpos": 2, "content_type": "text/plain", "digest": "md5-1B2M2Y8AsgTpgAmY7PhCfg=="},
            "f": {"follows": true, "length": 5, "encoding": "gzip", "encoded_length": 25},
            "i": {"data": "aGVsbG8=", "content_type": "text/plain"}
        }"#))
        .unwrap();
        assert_eq!((a[0].data.clone(), a[0].revpos), (AttData::Stub, Some(2)));
        assert_eq!(a[0].digest.unwrap()[0], 0xd4);
        assert_eq!(
            (a[1].data.clone(), a[1].gzip, a[1].length),
            (AttData::Follows, true, Some(5))
        );
        assert_eq!(a[1].content_type, DEFAULT_CONTENT_TYPE);
        assert_eq!(a[2].data, AttData::Inline(b"hello".to_vec()));
        assert!(atts_from_json(&j(r#"{"x": {"data": "!!!"}}"#)).is_err());
        assert!(atts_from_json(&j(r#"{"x": {}}"#)).is_err());
        assert!(atts_from_json(&j(r#"{"x": 1}"#)).is_err());
    }

    #[test]
    fn large_bodies_are_compressed() {
        let mut fields = Object::new();
        fields.insert("text".into(), JValue::Str("words words words ".repeat(2000).into()));
        let b = StoredBody {
            fields,
            atts: Vec::new(),
        };
        let stored = b.encode().unwrap();
        assert_eq!(stored[0], 3);
        assert!(stored.len() < 1000, "{}", stored.len());
        assert_eq!(StoredBody::decode(&stored).unwrap(), b);
        assert_eq!(b.encode_plain().unwrap()[0], 2);
        for cut in [1, 2, stored.len() / 2, stored.len() - 1] {
            assert!(StoredBody::decode(&stored[..cut]).is_err());
        }
    }

    #[test]
    fn huge_lengths_are_corrupt_not_a_panic() {
        // found by fuzzing (fuzz/fuzz_targets/stored.rs): a length near usize::MAX
        let crash = [0x02, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x0d];
        assert!(StoredBody::fields_bytes(&crash).is_err());
        assert!(StoredBody::decode(&crash).is_err());
        for v in [4u8, 1, 0, 9] {
            let mut b = crash;
            b[0] = v;
            let _ = StoredBody::fields_bytes(&b);
            let _ = StoredBody::decode(&b);
        }
    }

    #[test]
    fn stored_bodies() {
        let b = StoredBody {
            fields: j(r#"{"a":1}"#).as_object().unwrap().clone(),
            atts: vec![StoredAtt {
                name: "n".into(),
                content_type: "t/p".into(),
                revpos: 3,
                length: 9,
                digest: [7; 16],
                blob: BlobId([1; 32]),
                gzip: false,
                encoded_length: 9,
            }],
        };
        let bytes = b.encode().unwrap();
        assert_eq!(StoredBody::decode(&bytes).unwrap(), b);
        for cut in 0..bytes.len() {
            assert!(StoredBody::decode(&bytes[..cut]).is_err());
        }
    }
}
