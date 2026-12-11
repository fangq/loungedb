//! The values shard operations exchange between nodes, as [`JValue`] trees (sent as BJData,
//! so typed arrays and bytes cross as they are). Each type has an encoder and a decoder;
//! decoders refuse what is not their form (`Error::Corrupt`).

use lounge_blobstore::BlobId;
use lounge_db::{
    AllDocs, AllDocsQuery, Att, AttCompression, AttData, Change, ChangesStyle, DbInfo, Doc, DocRow, Error, FullDocInfo,
    OpenOptions, OpenRevs, PurgeInfo, Revs, RevsDiff, StoredAtt, UpdateOptions,
};
use lounge_jvalue::{DType, JValue, NdArray, Object, Order};
use lounge_revtree::{Rev, RevId};

pub type R<T> = Result<T, Error>;

fn bad(what: &str) -> Error {
    Error::Corrupt(format!("a shard message without a valid {what}"))
}

/// An object of members.
pub fn obj(pairs: Vec<(&str, JValue)>) -> JValue {
    let mut o = Object::new();
    for (k, v) in pairs {
        o.insert(k.into(), v);
    }
    JValue::Object(o)
}

pub fn s(t: &str) -> JValue {
    JValue::Str(t.into())
}

pub fn u(n: u64) -> JValue {
    JValue::UInt(n)
}

pub fn b(x: bool) -> JValue {
    JValue::Bool(x)
}

/// Bytes, as a BJData byte array.
pub fn bytes(data: &[u8]) -> JValue {
    JValue::NdArray(Box::new(NdArray {
        dtype: DType::Byte,
        dims: vec![data.len() as u64],
        order: Order::RowMajor,
        complex: false,
        data: data.to_vec(),
    }))
}

pub fn get<'a>(v: &'a JValue, k: &str) -> R<&'a JValue> {
    v.get(k).ok_or_else(|| bad(k))
}

pub fn opt<'a>(v: &'a JValue, k: &str) -> Option<&'a JValue> {
    v.get(k).filter(|x| !matches!(x, JValue::Null))
}

pub fn get_str(v: &JValue, k: &str) -> R<String> {
    get(v, k)?.as_str().map(String::from).ok_or_else(|| bad(k))
}

pub fn as_u64(v: &JValue) -> Option<u64> {
    match v {
        JValue::UInt(n) => Some(*n),
        JValue::Int(n) if *n >= 0 => Some(*n as u64),
        _ => None,
    }
}

pub fn get_u64(v: &JValue, k: &str) -> R<u64> {
    as_u64(get(v, k)?).ok_or_else(|| bad(k))
}

pub fn get_bool(v: &JValue, k: &str) -> R<bool> {
    match v.get(k) {
        None | Some(JValue::Null) => Ok(false),
        Some(JValue::Bool(x)) => Ok(*x),
        Some(_) => Err(bad(k)),
    }
}

pub fn as_bytes(v: &JValue) -> Option<Vec<u8>> {
    match v {
        JValue::NdArray(a) if a.dims.len() == 1 && a.dtype.size() == 1 => Some(a.data.clone()),
        JValue::Str(t) => Some(t.as_bytes().to_vec()),
        _ => None,
    }
}

pub fn get_bytes(v: &JValue, k: &str) -> R<Vec<u8>> {
    as_bytes(get(v, k)?).ok_or_else(|| bad(k))
}

pub fn get_obj(v: &JValue, k: &str) -> R<Object> {
    match get(v, k)? {
        JValue::Object(o) => Ok(o.clone()),
        _ => Err(bad(k)),
    }
}

pub fn get_list<'a>(v: &'a JValue, k: &str) -> R<&'a [JValue]> {
    get(v, k)?.as_array().ok_or_else(|| bad(k))
}

// --- errors -------------------------------------------------------------------------------

pub fn error(e: &Error) -> JValue {
    obj(vec![
        ("error", s(e.error())),
        ("reason", s(&e.reason())),
        ("status", u(e.status() as u64)),
    ])
}

pub fn error_of(v: &JValue) -> Error {
    let t = |k: &str| v.get(k).and_then(JValue::as_str).unwrap_or_default().to_string();
    let status = v.get("status").and_then(as_u64).unwrap_or(500) as u16;
    Error::from_parts_status(status, &t("error"), &t("reason"))
}

// --- revisions ----------------------------------------------------------------------------

pub fn rev(r: &Rev) -> JValue {
    obj(vec![("pos", u(r.pos)), ("id", bytes(r.id.as_bytes()))])
}

pub fn rev_of(v: &JValue) -> R<Rev> {
    Ok(Rev::new(get_u64(v, "pos")?, RevId::from_bytes(&get_bytes(v, "id")?)))
}

pub fn revs_list(l: &[Rev]) -> JValue {
    JValue::Array(l.iter().map(rev).collect())
}

pub fn revs_list_of(v: &JValue) -> R<Vec<Rev>> {
    v.as_array()
        .ok_or_else(|| bad("revisions"))?
        .iter()
        .map(rev_of)
        .collect()
}

pub fn revs(r: &Revs) -> JValue {
    obj(vec![
        ("start", u(r.start)),
        (
            "ids",
            JValue::Array(r.ids.iter().map(|i| bytes(i.as_bytes())).collect()),
        ),
    ])
}

pub fn revs_of(v: &JValue) -> R<Revs> {
    Ok(Revs {
        start: get_u64(v, "start")?,
        ids: get_list(v, "ids")?
            .iter()
            .map(|i| {
                as_bytes(i)
                    .map(|b| RevId::from_bytes(&b))
                    .ok_or_else(|| bad("revision id"))
            })
            .collect::<R<_>>()?,
    })
}

// --- documents ----------------------------------------------------------------------------

fn digest(d: &[u8; 16]) -> JValue {
    bytes(d)
}

fn digest_of(v: &JValue) -> R<[u8; 16]> {
    as_bytes(v).and_then(|b| b.try_into().ok()).ok_or_else(|| bad("digest"))
}

fn blob_of(v: &JValue) -> R<BlobId> {
    as_bytes(v)
        .and_then(|b| <[u8; 32]>::try_from(b).ok())
        .map(BlobId)
        .ok_or_else(|| bad("blob"))
}

pub fn att(a: &Att) -> JValue {
    let data = match &a.data {
        AttData::Stub => obj(vec![("stub", b(true))]),
        AttData::Follows => obj(vec![("follows", b(true))]),
        AttData::Inline(d) => obj(vec![("inline", bytes(d))]),
        AttData::Stored(id) => obj(vec![("stored", bytes(&id.0))]),
    };
    obj(vec![
        ("name", s(&a.name)),
        ("content_type", s(&a.content_type)),
        ("revpos", a.revpos.map_or(JValue::Null, u)),
        ("length", a.length.map_or(JValue::Null, u)),
        ("digest", a.digest.as_ref().map_or(JValue::Null, digest)),
        ("gzip", b(a.gzip)),
        ("encoded_length", a.encoded_length.map_or(JValue::Null, u)),
        ("data", data),
    ])
}

pub fn att_of(v: &JValue) -> R<Att> {
    let d = get(v, "data")?;
    let data = if get_bool(d, "stub")? {
        AttData::Stub
    } else if get_bool(d, "follows")? {
        AttData::Follows
    } else if let Some(x) = opt(d, "inline") {
        AttData::Inline(as_bytes(x).ok_or_else(|| bad("attachment data"))?)
    } else {
        AttData::Stored(blob_of(get(d, "stored")?)?)
    };
    Ok(Att {
        name: get_str(v, "name")?,
        content_type: get_str(v, "content_type")?,
        revpos: opt(v, "revpos").and_then(as_u64),
        length: opt(v, "length").and_then(as_u64),
        digest: opt(v, "digest").map(digest_of).transpose()?,
        gzip: get_bool(v, "gzip")?,
        encoded_length: opt(v, "encoded_length").and_then(as_u64),
        data,
    })
}

pub fn doc(d: &Doc) -> JValue {
    obj(vec![
        ("id", s(&d.id)),
        ("revs", revs(&d.revs)),
        ("deleted", b(d.deleted)),
        ("body", JValue::Object(d.body.clone())),
        ("atts", JValue::Array(d.atts.iter().map(att).collect())),
        (
            "times",
            d.times
                .map_or(JValue::Null, |t| JValue::Array(vec![u(t.created), u(t.modified)])),
        ),
    ])
}

pub fn doc_of(v: &JValue) -> R<Doc> {
    Ok(Doc {
        id: get_str(v, "id")?,
        revs: revs_of(get(v, "revs")?)?,
        deleted: get_bool(v, "deleted")?,
        body: get_obj(v, "body")?,
        atts: get_list(v, "atts")?.iter().map(att_of).collect::<R<_>>()?,
        // absent from a node that keeps no times
        times: match opt(v, "times").and_then(JValue::as_array) {
            Some([c, m]) => Some(lounge_db::DocTimes {
                created: as_u64(c).unwrap_or(0),
                modified: as_u64(m).unwrap_or(0),
            }),
            _ => None,
        },
    })
}

pub fn stored_att(a: &StoredAtt) -> JValue {
    obj(vec![
        ("name", s(&a.name)),
        ("content_type", s(&a.content_type)),
        ("revpos", u(a.revpos)),
        ("length", u(a.length)),
        ("digest", digest(&a.digest)),
        ("blob", bytes(&a.blob.0)),
        ("gzip", b(a.gzip)),
        ("encoded_length", u(a.encoded_length)),
    ])
}

pub fn stored_att_of(v: &JValue) -> R<StoredAtt> {
    Ok(StoredAtt {
        name: get_str(v, "name")?,
        content_type: get_str(v, "content_type")?,
        revpos: get_u64(v, "revpos")?,
        length: get_u64(v, "length")?,
        digest: digest_of(get(v, "digest")?)?,
        blob: blob_of(get(v, "blob")?)?,
        gzip: get_bool(v, "gzip")?,
        encoded_length: get_u64(v, "encoded_length")?,
    })
}

pub fn info(i: &FullDocInfo) -> JValue {
    obj(vec![("id", s(&i.id)), ("info", bytes(&i.encode()))])
}

pub fn info_of(v: &JValue) -> R<FullDocInfo> {
    FullDocInfo::decode(&get_str(v, "id")?, &get_bytes(v, "info")?)
}

// --- options and queries ------------------------------------------------------------------

pub fn open_options(o: &OpenOptions) -> JValue {
    obj(vec![
        ("rev", o.rev.as_ref().map_or(JValue::Null, rev)),
        ("revs", b(o.revs)),
        ("revs_info", b(o.revs_info)),
        ("conflicts", b(o.conflicts)),
        ("deleted_conflicts", b(o.deleted_conflicts)),
        ("local_seq", b(o.local_seq)),
        ("attachments", b(o.attachments)),
        ("atts_since", o.atts_since.as_deref().map_or(JValue::Null, revs_list)),
        ("att_follows", b(o.att_follows)),
        ("binary", b(o.binary)),
        ("att_encoding_info", b(o.att_encoding_info)),
        ("times", b(o.times)),
        ("atts_under", o.atts_under.as_deref().map_or(JValue::Null, s)),
        ("max_inline", o.max_inline.map_or(JValue::Null, u)),
    ])
}

pub fn open_options_of(v: &JValue) -> R<OpenOptions> {
    Ok(OpenOptions {
        rev: opt(v, "rev").map(rev_of).transpose()?,
        revs: get_bool(v, "revs")?,
        revs_info: get_bool(v, "revs_info")?,
        conflicts: get_bool(v, "conflicts")?,
        deleted_conflicts: get_bool(v, "deleted_conflicts")?,
        local_seq: get_bool(v, "local_seq")?,
        attachments: get_bool(v, "attachments")?,
        atts_since: opt(v, "atts_since").map(revs_list_of).transpose()?,
        att_follows: get_bool(v, "att_follows")?,
        binary: get_bool(v, "binary")?,
        att_encoding_info: get_bool(v, "att_encoding_info")?,
        times: matches!(opt(v, "times"), Some(JValue::Bool(true))),
        atts_under: opt(v, "atts_under").and_then(JValue::as_str).map(String::from),
        max_inline: opt(v, "max_inline").and_then(as_u64),
    })
}

pub fn update_options(o: &UpdateOptions) -> JValue {
    obj(vec![
        ("new_edits", b(o.new_edits)),
        ("all_or_nothing", b(o.all_or_nothing)),
    ])
}

pub fn update_options_of(v: &JValue) -> R<UpdateOptions> {
    Ok(UpdateOptions {
        new_edits: get_bool(v, "new_edits")?,
        all_or_nothing: get_bool(v, "all_or_nothing")?,
    })
}

pub fn all_docs_query(q: &AllDocsQuery) -> JValue {
    obj(vec![
        ("start", q.start.as_deref().map_or(JValue::Null, s)),
        ("end", q.end.as_deref().map_or(JValue::Null, s)),
        ("inclusive_end", b(q.inclusive_end)),
        ("descending", b(q.descending)),
        ("skip", u(q.skip)),
        ("limit", q.limit.map_or(JValue::Null, u)),
        ("include_docs", b(q.include_docs)),
        ("conflicts", b(q.conflicts)),
        ("binary", b(q.binary)),
        ("attachments", b(q.attachments)),
        ("att_encoding_info", b(q.att_encoding_info)),
        ("times", b(q.times)),
        ("max_inline", q.max_inline.map_or(JValue::Null, u)),
    ])
}

pub fn all_docs_query_of(v: &JValue) -> R<AllDocsQuery> {
    Ok(AllDocsQuery {
        start: opt(v, "start").and_then(JValue::as_str).map(String::from),
        end: opt(v, "end").and_then(JValue::as_str).map(String::from),
        inclusive_end: get_bool(v, "inclusive_end")?,
        descending: get_bool(v, "descending")?,
        skip: get_u64(v, "skip")?,
        limit: opt(v, "limit").and_then(as_u64),
        include_docs: get_bool(v, "include_docs")?,
        conflicts: get_bool(v, "conflicts")?,
        binary: get_bool(v, "binary")?,
        attachments: get_bool(v, "attachments")?,
        att_encoding_info: get_bool(v, "att_encoding_info")?,
        times: matches!(opt(v, "times"), Some(JValue::Bool(true))),
        max_inline: opt(v, "max_inline").and_then(as_u64),
    })
}

pub fn all_docs(r: &AllDocs) -> JValue {
    obj(vec![
        ("total_rows", u(r.total_rows)),
        ("offset", u(r.offset)),
        (
            "rows",
            JValue::Array(
                r.rows
                    .iter()
                    .map(|row| {
                        obj(vec![
                            ("id", s(&row.id)),
                            ("rev", row.rev.as_ref().map_or(JValue::Null, rev)),
                            ("deleted", b(row.deleted)),
                            ("doc", row.doc.clone().map_or(JValue::Null, JValue::Object)),
                        ])
                    })
                    .collect(),
            ),
        ),
    ])
}

pub fn all_docs_of(v: &JValue) -> R<AllDocs> {
    Ok(AllDocs {
        total_rows: get_u64(v, "total_rows")?,
        offset: get_u64(v, "offset")?,
        rows: get_list(v, "rows")?
            .iter()
            .map(|r| {
                Ok(DocRow {
                    id: get_str(r, "id")?,
                    rev: opt(r, "rev").map(rev_of).transpose()?,
                    deleted: get_bool(r, "deleted")?,
                    doc: match opt(r, "doc") {
                        Some(JValue::Object(o)) => Some(o.clone()),
                        _ => None,
                    },
                })
            })
            .collect::<R<_>>()?,
    })
}

pub fn open_revs(w: &OpenRevs) -> JValue {
    match w {
        OpenRevs::All => s("all"),
        OpenRevs::Revs(l) => revs_list(l),
    }
}

pub fn open_revs_of(v: &JValue) -> R<OpenRevs> {
    match v {
        JValue::Str(t) if &**t == "all" => Ok(OpenRevs::All),
        v => Ok(OpenRevs::Revs(revs_list_of(v)?)),
    }
}

pub fn open_revs_result(l: &[Result<Object, Rev>]) -> JValue {
    JValue::Array(
        l.iter()
            .map(|r| match r {
                Ok(d) => obj(vec![("ok", JValue::Object(d.clone()))]),
                Err(r) => obj(vec![("missing", rev(r))]),
            })
            .collect(),
    )
}

pub fn open_revs_result_of(v: &JValue) -> R<Vec<Result<Object, Rev>>> {
    v.as_array()
        .ok_or_else(|| bad("open_revs"))?
        .iter()
        .map(|x| match opt(x, "ok") {
            Some(JValue::Object(o)) => Ok(Ok(o.clone())),
            _ => Ok(Err(rev_of(get(x, "missing")?)?)),
        })
        .collect()
}

pub fn update_results(l: &[Result<Rev, Error>]) -> JValue {
    JValue::Array(
        l.iter()
            .map(|r| match r {
                Ok(x) => obj(vec![("ok", rev(x))]),
                Err(e) => error(e),
            })
            .collect(),
    )
}

pub fn update_results_of(v: &JValue) -> R<Vec<Result<Rev, Error>>> {
    v.as_array()
        .ok_or_else(|| bad("update results"))?
        .iter()
        .map(|x| match opt(x, "ok") {
            Some(r) => Ok(Ok(rev_of(r)?)),
            None => Ok(Err(error_of(x))),
        })
        .collect()
}

pub fn revs_diff(d: &RevsDiff) -> JValue {
    obj(vec![
        ("missing", revs_list(&d.missing)),
        ("possible_ancestors", revs_list(&d.possible_ancestors)),
    ])
}

pub fn revs_diff_of(v: &JValue) -> R<RevsDiff> {
    Ok(RevsDiff {
        missing: revs_list_of(get(v, "missing")?)?,
        possible_ancestors: revs_list_of(get(v, "possible_ancestors")?)?,
    })
}

pub fn purge_info(p: &PurgeInfo) -> JValue {
    obj(vec![
        ("purge_seq", u(p.purge_seq)),
        ("uuid", s(&p.uuid)),
        ("id", s(&p.id)),
        ("revs", revs_list(&p.revs)),
    ])
}

pub fn purge_info_of(v: &JValue) -> R<PurgeInfo> {
    Ok(PurgeInfo {
        purge_seq: get_u64(v, "purge_seq")?,
        uuid: get_str(v, "uuid")?,
        id: get_str(v, "id")?,
        revs: revs_list_of(get(v, "revs")?)?,
    })
}

pub fn db_info(i: &DbInfo) -> JValue {
    obj(vec![
        ("update_seq", u(i.update_seq)),
        ("doc_count", u(i.doc_count)),
        ("doc_del_count", u(i.doc_del_count)),
    ])
}

pub fn db_info_of(v: &JValue) -> R<DbInfo> {
    Ok(DbInfo {
        update_seq: get_u64(v, "update_seq")?,
        doc_count: get_u64(v, "doc_count")?,
        doc_del_count: get_u64(v, "doc_del_count")?,
    })
}

pub fn change(c: &Change) -> JValue {
    obj(vec![
        ("seq", u(c.seq)),
        ("id", s(&c.id)),
        ("revs", revs_list(&c.revs)),
        ("deleted", b(c.deleted)),
        ("time", u(c.time)),
    ])
}

pub fn change_of(v: &JValue) -> R<Change> {
    Ok(Change {
        seq: get_u64(v, "seq")?,
        id: get_str(v, "id")?,
        revs: revs_list_of(get(v, "revs")?)?,
        deleted: get_bool(v, "deleted")?,
        time: opt(v, "time").and_then(as_u64).unwrap_or(0),
    })
}

pub fn style(st: ChangesStyle) -> JValue {
    s(match st {
        ChangesStyle::MainOnly => "main_only",
        ChangesStyle::AllDocs => "all_docs",
    })
}

pub fn style_of(v: &JValue) -> ChangesStyle {
    match v.as_str() {
        Some("all_docs") => ChangesStyle::AllDocs,
        _ => ChangesStyle::MainOnly,
    }
}

pub fn compression(c: &AttCompression) -> JValue {
    obj(vec![
        ("level", u(c.level as u64)),
        ("types", JValue::Array(c.types.iter().map(|t| s(t)).collect())),
    ])
}

pub fn compression_of(v: &JValue) -> R<AttCompression> {
    Ok(AttCompression {
        level: get_u64(v, "level")? as u32,
        types: get_list(v, "types")?
            .iter()
            .map(|t| t.as_str().map(String::from).ok_or_else(|| bad("type")))
            .collect::<R<_>>()?,
    })
}

/// A path into a document (`get_path`): keys and indexes.
pub fn path(p: &[lounge_bjdata::Step<'_>]) -> JValue {
    JValue::Array(
        p.iter()
            .map(|st| match st {
                lounge_bjdata::Step::Key(k) => s(k),
                lounge_bjdata::Step::Index(i) => u(*i as u64),
            })
            .collect(),
    )
}

/// A path's steps, owned; [`steps`] borrows them as `Step`s.
pub enum OwnedStep {
    Key(String),
    Index(usize),
}

pub fn path_of(v: &JValue) -> R<Vec<OwnedStep>> {
    v.as_array()
        .ok_or_else(|| bad("path"))?
        .iter()
        .map(|x| match x {
            JValue::Str(k) => Ok(OwnedStep::Key(k.to_string())),
            x => as_u64(x)
                .map(|i| OwnedStep::Index(i as usize))
                .ok_or_else(|| bad("path")),
        })
        .collect()
}

pub fn steps(p: &[OwnedStep]) -> Vec<lounge_bjdata::Step<'_>> {
    p.iter()
        .map(|x| match x {
            OwnedStep::Key(k) => lounge_bjdata::Step::Key(k),
            OwnedStep::Index(i) => lounge_bjdata::Step::Index(*i),
        })
        .collect()
}

/// A message as bytes (BJData) and back.
pub fn encode(v: &JValue) -> R<Vec<u8>> {
    lounge_bjdata::encode(v, &lounge_bjdata::WriteOptions::storage()).map_err(|e| Error::Corrupt(e.to_string()))
}

pub fn decode(b: &[u8]) -> R<JValue> {
    lounge_bjdata::decode_with(b, &lounge_bjdata::ReadOptions::default()).map_err(|e| Error::Corrupt(e.to_string()))
}
