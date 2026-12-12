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

/// Bodies this large (uncompressed) are stored member by member (version 6), so that one
/// member is read without decompressing the others.
const SEGMENTED_MIN: usize = 64 << 10;

/// Members this large get a compressed segment of their own.
const SEGMENT_MEMBER: usize = 64 << 10;

/// Smaller members are compressed together, in chunks of about this many bytes (cut at the
/// end of a member): compression sees more at once, and reading one member decompresses
/// little.
const SEGMENT_CHUNK: usize = 128 << 10;

/// Version 6, a body stored in segments: the uncompressed form ([`StoredBody::encode_plain`])
/// cut at the boundaries of its large top-level members' values, each piece compressed
/// alone (when that saves a tenth), with an index of every top-level member:
///
/// `6`, varint plain length, varint segment count, per segment (varint plain length, varint
/// stored length, codec byte: 0 as is, 1 zstd), varint member count, per member (varint key
/// length, key, varint segment, varint offset, varint length of its value in the segment),
/// then the segments.
struct Segmented {
    plain_len: usize,
    /// (plain length, stored length, codec, where its bytes start)
    segs: Vec<(usize, usize, u8, usize)>,
    members: Vec<(String, usize, usize, usize)>,
}

fn segmented(plain: &[u8]) -> Option<Vec<u8>> {
    // the fields: after the version byte and their length
    let mut r = ByteReader { b: plain, at: 1 };
    let n = r.varint().ok()? as usize;
    let fa = r.at;
    let fields = plain.get(fa..fa + n)?;
    let members = lounge_bjdata::object_members(fields, &lounge_bjdata::ReadOptions::default())?;
    // cuts around each large value, and between runs of smaller ones every chunk
    let mut cuts = vec![0usize];
    let mut chunk_start = 0usize;
    for (_, range) in &members {
        let (s, e) = (fa + range.start, fa + range.end);
        if range.len() >= SEGMENT_MEMBER {
            cuts.push(s);
            cuts.push(e);
            chunk_start = e;
        } else if e - chunk_start >= SEGMENT_CHUNK {
            cuts.push(e);
            chunk_start = e;
        }
    }
    cuts.push(plain.len());
    cuts.sort_unstable();
    cuts.dedup();
    let pieces: Vec<(usize, usize)> = cuts.windows(2).map(|w| (w[0], w[1])).filter(|(a, b)| b > a).collect();
    let mut head = vec![6u8];
    put_varint(&mut head, plain.len() as u64);
    put_varint(&mut head, pieces.len() as u64);
    let mut body = Vec::new();
    for &(a, b) in &pieces {
        let raw = &plain[a..b];
        let z = if raw.len() >= 256 {
            zstd::bulk::compress(raw, 3)
                .ok()
                .filter(|z| z.len() * 10 <= raw.len() * 9)
        } else {
            None
        };
        put_varint(&mut head, raw.len() as u64);
        match z {
            Some(z) => {
                put_varint(&mut head, z.len() as u64);
                head.push(1);
                body.extend(z);
            }
            None => {
                put_varint(&mut head, raw.len() as u64);
                head.push(0);
                body.extend_from_slice(raw);
            }
        }
    }
    put_varint(&mut head, members.len() as u64);
    for (key, range) in &members {
        let (s, e) = (fa + range.start, fa + range.end);
        let seg = pieces.iter().position(|&(a, b)| a <= s && e <= b)?;
        put_varint(&mut head, key.len() as u64);
        head.extend_from_slice(key.as_bytes());
        put_varint(&mut head, seg as u64);
        put_varint(&mut head, (s - pieces[seg].0) as u64);
        put_varint(&mut head, range.len() as u64);
    }
    head.extend(body);
    Some(head)
}

/// A stored body in the older whole-body forms that is large enough to be stored in
/// segments, so stored (the same uncompressed bytes, so the same document); `None` when it
/// stays as it is.
pub(crate) fn resegmented(b: &[u8]) -> Result<Option<Vec<u8>>, Error> {
    let plain = match b.first() {
        Some(v @ (3 | 5)) => {
            let mut r = ByteReader { b, at: 1 };
            let n = r.varint()? as usize;
            if !(SEGMENTED_MIN..=MAX_BODY).contains(&n) {
                return Ok(None);
            }
            let mut plain = vec![if *v == 5 { 4u8 } else { 2u8 }];
            plain.extend(zstd::bulk::decompress(&b[r.at..], n).map_err(|e| Error::Corrupt(e.to_string()))?);
            plain
        }
        Some(2 | 4) if b.len() >= SEGMENTED_MIN => b.to_vec(),
        _ => return Ok(None),
    };
    Ok(segmented(&plain))
}

/// Whether a stored body is of a form [`resegmented`] would change (from its header only).
pub(crate) fn may_resegment(b: &[u8]) -> bool {
    match b.first() {
        Some(3 | 5) => ByteReader { b, at: 1 }
            .varint()
            .is_ok_and(|n| n as usize >= SEGMENTED_MIN),
        Some(2 | 4) => b.len() >= SEGMENTED_MIN,
        _ => false,
    }
}

impl Segmented {
    fn parse(b: &[u8]) -> Result<Segmented, Error> {
        let bad = |m: &str| Error::Corrupt(m.to_string());
        let mut r = ByteReader { b, at: 1 };
        let plain_len = r.varint()? as usize;
        if plain_len > MAX_BODY {
            return Err(bad("a segmented body too large"));
        }
        let nseg = r.varint()? as usize;
        if nseg > b.len() {
            return Err(bad("a segmented body with too many segments"));
        }
        let mut raw = Vec::with_capacity(nseg);
        for _ in 0..nseg {
            let p = r.varint()? as usize;
            let st = r.varint()? as usize;
            let codec = r.byte()?;
            raw.push((p, st, codec));
        }
        let nmem = r.varint()? as usize;
        if nmem > b.len() {
            return Err(bad("a segmented body with too many members"));
        }
        let mut members = Vec::with_capacity(nmem);
        for _ in 0..nmem {
            let kl = r.varint()? as usize;
            if kl > b.len() - r.at {
                return Err(bad("a short segmented body"));
            }
            let key = String::from_utf8(b[r.at..r.at + kl].to_vec()).map_err(|_| bad("a member name"))?;
            r.at += kl;
            let seg = r.varint()? as usize;
            let off = r.varint()? as usize;
            let len = r.varint()? as usize;
            if seg >= nseg || off.saturating_add(len) > raw[seg].0 {
                return Err(bad("a member outside its segment"));
            }
            members.push((key, seg, off, len));
        }
        let mut at = r.at;
        let mut segs = Vec::with_capacity(nseg);
        let mut total = 0usize;
        for (p, st, codec) in raw {
            if st > b.len() - at.min(b.len()) || codec > 1 {
                return Err(bad("a short segmented body"));
            }
            segs.push((p, st, codec, at));
            at += st;
            total = total.saturating_add(p);
        }
        if total != plain_len {
            return Err(bad("segments of the wrong size"));
        }
        Ok(Segmented {
            plain_len,
            segs,
            members,
        })
    }

    fn segment(&self, b: &[u8], i: usize) -> Result<std::borrow::Cow<'_, [u8]>, Error> {
        let (p, st, codec, at) = self.segs[i];
        Ok(match codec {
            0 => std::borrow::Cow::Owned(b[at..at + st].to_vec()),
            _ => {
                let out = zstd::bulk::decompress(&b[at..at + st], p).map_err(|e| Error::Corrupt(e.to_string()))?;
                if out.len() != p {
                    return Err(Error::Corrupt("a segment of the wrong size".into()));
                }
                std::borrow::Cow::Owned(out)
            }
        })
    }

    /// The uncompressed form, whole.
    fn plain(&self, b: &[u8]) -> Result<Vec<u8>, Error> {
        let mut out = Vec::with_capacity(self.plain_len);
        for i in 0..self.segs.len() {
            out.extend_from_slice(&self.segment(b, i)?);
        }
        Ok(out)
    }

    /// One top-level member's value (BJData); `None` when there is no such member.
    fn member(&self, b: &[u8], key: &str) -> Result<Option<Vec<u8>>, Error> {
        let Some((_, seg, off, len)) = self.members.iter().find(|m| m.0 == key) else {
            return Ok(None);
        };
        let s = self.segment(b, *seg)?;
        Ok(Some(s[*off..*off + *len].to_vec()))
    }
}

/// A document's stored fields, to read members from: one member of a body stored in
/// segments is read without decompressing the rest.
pub struct RawFields<'a> {
    kind: RawKind<'a>,
    full: std::cell::OnceCell<Vec<u8>>,
}

enum RawKind<'a> {
    /// The fields' BJData.
    Plain(std::borrow::Cow<'a, [u8]>),
    /// A whole stored body of version 6.
    Segmented(std::borrow::Cow<'a, [u8]>, Segmented),
}

impl<'a> RawFields<'a> {
    /// The fields of a stored body.
    pub fn from_body(body: &'a [u8]) -> Result<RawFields<'a>, Error> {
        let kind = if body.first() == Some(&6) {
            RawKind::Segmented(std::borrow::Cow::Borrowed(body), Segmented::parse(body)?)
        } else {
            RawKind::Plain(StoredBody::fields_bytes(body)?)
        };
        Ok(RawFields {
            kind,
            full: std::cell::OnceCell::new(),
        })
    }

    /// Fields given as their BJData.
    pub fn from_fields(bytes: std::borrow::Cow<'a, [u8]>) -> RawFields<'a> {
        RawFields {
            kind: RawKind::Plain(bytes),
            full: std::cell::OnceCell::new(),
        }
    }

    /// The same, owning its bytes.
    pub fn into_owned(self) -> RawFields<'static> {
        let kind = match self.kind {
            RawKind::Plain(b) => RawKind::Plain(std::borrow::Cow::Owned(b.into_owned())),
            RawKind::Segmented(b, s) => RawKind::Segmented(std::borrow::Cow::Owned(b.into_owned()), s),
        };
        RawFields { kind, full: self.full }
    }

    /// An owned copy (for keeping beyond the read it came from).
    pub fn clone_owned(&self) -> RawFields<'static> {
        let kind = match &self.kind {
            RawKind::Plain(b) => RawKind::Plain(std::borrow::Cow::Owned(b.to_vec())),
            RawKind::Segmented(b, s) => RawKind::Segmented(
                std::borrow::Cow::Owned(b.to_vec()),
                Segmented {
                    plain_len: s.plain_len,
                    segs: s.segs.clone(),
                    members: s.members.clone(),
                },
            ),
        };
        RawFields {
            kind,
            full: self.full.clone(),
        }
    }

    /// The value at a path ([`lounge_bjdata::get_path`]), reading only the member it starts
    /// in when the body allows.
    pub fn get_path(
        &self,
        path: &[lounge_bjdata::Step<'_>],
        o: &lounge_bjdata::ReadOptions,
    ) -> Result<Option<JValue>, Error> {
        let corrupt = |e: lounge_bjdata::Error| Error::Corrupt(e.to_string());
        match (&self.kind, path.split_first()) {
            (RawKind::Segmented(b, s), Some((lounge_bjdata::Step::Key(k), rest))) if self.full.get().is_none() => {
                match s.member(b, k)? {
                    None => Ok(None),
                    Some(v) => lounge_bjdata::get_path(&v, rest, o).map_err(corrupt),
                }
            }
            _ => lounge_bjdata::get_path(self.bytes()?, path, o).map_err(corrupt),
        }
    }

    /// The fields' BJData, whole.
    pub fn bytes(&self) -> Result<&[u8], Error> {
        match &self.kind {
            RawKind::Plain(b) => Ok(b),
            RawKind::Segmented(b, s) => {
                if self.full.get().is_none() {
                    let plain = s.plain(b)?;
                    let fields = StoredBody::fields_bytes(&plain)?.into_owned();
                    let _ = self.full.set(fields);
                }
                Ok(self.full.get().expect("set above"))
            }
        }
    }
}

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
        if plain.len() >= SEGMENTED_MIN {
            if let Some(s) = segmented(&plain) {
                return Ok(s);
            }
        }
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
        if b.first() == Some(&6) {
            let plain = Segmented::parse(b)?.plain(b)?;
            return Ok(StoredBody::fields_without_atts(&plain)?.map(|c| Cow::Owned(c.into_owned())));
        }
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
        if b.first() == Some(&6) {
            let plain = Segmented::parse(b)?.plain(b)?;
            return Ok(Cow::Owned(StoredBody::fields_bytes(&plain)?.into_owned()));
        }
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
            Some(6) => {
                let plain = Segmented::parse(b)?.plain(b)?;
                let (fields, atts) = StoredBody::split(&plain)?;
                Ok((Cow::Owned(fields.into_owned()), atts))
            }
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
    fn segmented_bodies() {
        // large members (each a segment), small ones between them
        let mut fields = Object::new();
        fields.insert("small".into(), j(r#"{"a": 1}"#));
        let big: Vec<serde_json::Value> = (0..3000)
            .map(|i| serde_json::json!({"file": format!("sub-{i:04}/anat/T1w.nii.gz"), "size": i}))
            .collect();
        fields.insert("files".into(), JValue::from(serde_json::Value::Array(big)));
        fields.insert(
            "dataset_description.json".into(),
            j(r#"{"Name": "BART", "License": "CC0"}"#),
        );
        let text: String = (0..20000).map(|i| char::from(b'a' + (i % 26) as u8)).collect();
        fields.insert("README".into(), JValue::Str(text.into()));
        let b = StoredBody {
            fields,
            atts: vec![StoredAtt {
                name: "a.txt".into(),
                content_type: "text/plain".into(),
                revpos: 1,
                length: 5,
                digest: [7; 16],
                blob: BlobId([9; 32]),
                gzip: false,
                encoded_length: 5,
            }],
        };
        let stored = b.encode().unwrap();
        assert_eq!(stored[0], 6, "a large body is stored in segments");
        assert!(stored.len() < b.encode_plain().unwrap().len() / 2);
        assert_eq!(StoredBody::decode(&stored).unwrap(), b);
        let plain_fields = StoredBody::fields_bytes(&b.encode_plain().unwrap())
            .unwrap()
            .into_owned();
        assert_eq!(
            StoredBody::fields_bytes(&stored).unwrap().as_ref(),
            plain_fields.as_slice()
        );
        assert!(StoredBody::fields_without_atts(&stored).unwrap().is_none());
        // a member read alone gives what the whole fields give
        let raw = RawFields::from_body(&stored).unwrap();
        let o = lounge_bjdata::ReadOptions::default();
        use lounge_bjdata::Step::{Index, Key};
        for path in [
            vec![Key("dataset_description.json"), Key("License")],
            vec![Key("files"), Index(2999), Key("file")],
            vec![Key("small")],
            vec![Key("missing")],
        ] {
            assert_eq!(
                raw.get_path(&path, &o).unwrap(),
                lounge_bjdata::get_path(&plain_fields, &path, &o).unwrap()
            );
        }
        assert_eq!(raw.bytes().unwrap(), plain_fields.as_slice());
        // damaged bodies are errors, not panics
        for cut in [1, 3, stored.len() / 3, stored.len() - 1] {
            let _ = StoredBody::decode(&stored[..cut]);
            assert!(StoredBody::decode(&stored[..cut]).is_err() || cut == stored.len());
            let _ = RawFields::from_body(&stored[..cut]).map(|r| r.get_path(&[Key("README")], &o));
        }
        // a small body keeps the whole-body form
        let mut small = Object::new();
        small.insert("x".into(), JValue::Str("y".repeat(2000).into()));
        let s = StoredBody {
            fields: small,
            atts: Vec::new(),
        }
        .encode()
        .unwrap();
        assert_eq!(s[0], 3);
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
