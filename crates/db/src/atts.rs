//! Attachments: what a revision stores about each one, how they are read from JSON, and how
//! stubs are resolved against an earlier revision (`couch_att`, `couch_doc:merge_stubs`).

use std::io::Read;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use lounge_blobstore::BlobId;
use lounge_jvalue::{JValue, Object};
use lounge_storage::WriteTxn;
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
    /// The bytes that follow or are inline are gzip-encoded (`"encoding": "gzip"`).
    pub gzip: bool,
    pub data: AttData,
}

/// An attachment as a revision stores it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredAtt {
    pub name: String,
    pub content_type: String,
    pub revpos: u64,
    pub length: u64,
    pub digest: [u8; 16],
    pub blob: BlobId,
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
            gzip: false,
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

/// Turns a document's attachments into stored ones: data is stored (in `w`), stubs take the
/// attachment of the same name from `disk` (the closest stored ancestor's), and new data gets
/// `new_revpos` when given (interactive edits) or the revpos it came with.
pub fn resolve(
    w: &mut WriteTxn,
    doc_id: &str,
    atts: &[Att],
    disk: Option<&[StoredAtt]>,
    new_revpos: Option<u64>,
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
                let bytes = if a.gzip { gunzip(&a.name, bytes)? } else { bytes.clone() };
                let blob = lounge_blobstore::put(w, &bytes).map_err(Error::from)?;
                let digest = a.digest.unwrap_or_else(|| Md5::digest(&bytes).into());
                StoredAtt {
                    name: a.name.clone(),
                    content_type: a.content_type.clone(),
                    revpos: new_revpos.or(a.revpos).unwrap_or(0),
                    length: bytes.len() as u64,
                    digest,
                    blob,
                }
            }
            AttData::Stored(blob) => StoredAtt {
                name: a.name.clone(),
                content_type: a.content_type.clone(),
                revpos: a.revpos.unwrap_or(0),
                length: a.length.unwrap_or(0),
                digest: a.digest.unwrap_or_default(),
                blob: *blob,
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
                    out.push(3u8);
                    put_varint(&mut out, (plain.len() - 1) as u64);
                    out.extend(z);
                    return Ok(out);
                }
            }
        }
        Ok(plain)
    }

    /// The uncompressed form (version 2), which revision ids hash.
    pub fn encode_plain(&self) -> Result<Vec<u8>, Error> {
        let fields = lounge_bjdata::encode(
            &JValue::Object(self.fields.clone()),
            &lounge_bjdata::WriteOptions::storage(),
        )
        .map_err(|e| Error::Corrupt(e.to_string()))?;
        let mut out = vec![2u8];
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
        }
        Ok(out)
    }

    /// The BJData of the fields alone, without decoding them (a compressed body is
    /// decompressed): for reading single members lazily.
    pub fn fields_bytes(b: &[u8]) -> Result<std::borrow::Cow<'_, [u8]>, Error> {
        use std::borrow::Cow;
        let bad = |e: &str| Error::Corrupt(e.to_string());
        match b.first() {
            Some(1) => Ok(Cow::Borrowed(&b[1..])),
            Some(2) => {
                let mut r = ByteReader { b, at: 1 };
                let n = r.varint()? as usize;
                let at = r.at;
                if at + n > b.len() {
                    return Err(bad("a short body"));
                }
                Ok(Cow::Borrowed(&b[at..at + n]))
            }
            Some(3) => {
                let mut r = ByteReader { b, at: 1 };
                let n = r.varint()? as usize;
                if n > crate::atts::MAX_BODY {
                    return Err(bad("a compressed body too large"));
                }
                let plain = zstd::bulk::decompress(&b[r.at..], n).map_err(|e| Error::Corrupt(e.to_string()))?;
                let mut r = ByteReader { b: &plain, at: 0 };
                let n = r.varint()? as usize;
                let at = r.at;
                if at + n > plain.len() {
                    return Err(bad("a short compressed body"));
                }
                Ok(Cow::Owned(plain[at..at + n].to_vec()))
            }
            _ => Err(bad("unknown body version")),
        }
    }

    pub fn decode(b: &[u8]) -> Result<StoredBody, Error> {
        let bad = |e: String| Error::Corrupt(e);
        let object = |bytes: &[u8]| match lounge_bjdata::decode(bytes) {
            Ok(JValue::Object(o)) => Ok(o),
            Ok(_) => Err(bad("a stored body that is not an object".into())),
            Err(e) => Err(bad(e.to_string())),
        };
        match b.first() {
            Some(3) => {
                let mut r = ByteReader { b, at: 1 };
                let n = r.varint()? as usize;
                if n > crate::atts::MAX_BODY {
                    return Err(bad("a compressed body too large".into()));
                }
                let mut plain = vec![2u8];
                plain.extend(zstd::bulk::decompress(&b[r.at..], n).map_err(|e| bad(e.to_string()))?);
                if plain.len() != n + 1 {
                    return Err(bad("a compressed body of the wrong size".into()));
                }
                StoredBody::decode(&plain)
            }
            Some(1) => Ok(StoredBody {
                fields: object(&b[1..])?,
                atts: Vec::new(),
            }),
            Some(2) => {
                let mut r = ByteReader { b, at: 1 };
                let n = r.varint()? as usize;
                let fields = object(r.bytes(n)?)?;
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
                    atts.push(StoredAtt {
                        name,
                        content_type,
                        revpos,
                        length,
                        digest,
                        blob,
                    });
                }
                if r.at != b.len() {
                    return Err(bad("trailing bytes in a stored body".into()));
                }
                Ok(StoredBody { fields, atts })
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
            }],
        };
        let bytes = b.encode().unwrap();
        assert_eq!(StoredBody::decode(&bytes).unwrap(), b);
        for cut in 0..bytes.len() {
            assert!(StoredBody::decode(&bytes[..cut]).is_err());
        }
    }
}
