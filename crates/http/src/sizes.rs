//! Document sizes (LoungeDB): `GET /{db}/{doc}/_size`, `sizes=true` on listings, and
//! `GET /{db}/_sizes?top=N` for the largest documents.

use lounge_db::OpenOptions;
use lounge_jvalue::{JValue, Object};

use crate::couch::DbHandle;
use crate::util::{obj, s, ApiError, ApiResult, Req};

/// `GET /{db}/{doc}/_size` (`?rev=`; `?json=true`: also the bytes of the document as JSON,
/// which takes writing it).
pub fn doc_size(h: &DbHandle, id: &str, req: &Req) -> ApiResult {
    if !matches!(req.method, axum::http::Method::GET | axum::http::Method::HEAD) {
        return Err(ApiError::method_not_allowed("GET,HEAD"));
    }
    let rev = crate::api::explicit_rev(req)?;
    let mut size = h.db.doc_size(id, rev.as_ref())?;
    if req.flag_or("json", false)? {
        let t = h.db.open_doc_text(
            id,
            &OpenOptions {
                rev,
                ..Default::default()
            },
        )?;
        if let JValue::Object(o) = &mut size {
            o.insert("json".into(), JValue::UInt(t.json.len() as u64 + 1));
        }
    }
    Ok(req.reply(200, &size))
}

/// A document's total size, `{"bytes": ..., "stored": ...}`, or null when it is gone.
pub fn total(h: &DbHandle, id: &str) -> Result<JValue, ApiError> {
    match h.db.doc_size(id, None) {
        Ok(v) => Ok(v.get("total").cloned().unwrap_or(JValue::Null)),
        Err(lounge_db::Error::NotFound(_)) => Ok(JValue::Null),
        Err(e) => Err(e.into()),
    }
}

/// Adds `"size"` to each row of a list (an object with the id at `id_field`).
pub fn add_to_rows(h: &DbHandle, rows: &mut [JValue], id_field: &str) -> Result<(), ApiError> {
    for r in rows {
        let Some(id) = r.get(id_field).and_then(JValue::as_str).map(String::from) else {
            continue;
        };
        if let JValue::Object(o) = r {
            o.insert("size".into(), total(h, &id)?);
        }
    }
    Ok(())
}

/// The total size of the documents under an id prefix: (documents, bytes, stored). Reads
/// every one.
pub fn folder_total(h: &DbHandle, prefix: &str) -> Result<(u64, u64, u64), ApiError> {
    let end = crate::tree::successor(prefix);
    let (mut n, mut bytes, mut stored) = (0u64, 0u64, 0u64);
    let mut after: Option<String> = None;
    loop {
        let rows =
            h.db.all_docs(&lounge_db::AllDocsQuery {
                start: Some(after.clone().unwrap_or_else(|| prefix.to_string())),
                end: Some(end.clone()),
                inclusive_end: false,
                skip: u64::from(after.is_some()),
                limit: Some(500),
                ..Default::default()
            })?
            .rows;
        let Some(last) = rows.last() else { break };
        after = Some(last.id.clone());
        let more = rows.len() == 500;
        for row in rows {
            let t = total(h, &row.id)?;
            let num = |k: &str| {
                t.get(k).and_then(|v| match v {
                    JValue::UInt(u) => Some(*u),
                    JValue::Int(i) => u64::try_from(*i).ok(),
                    _ => None,
                })
            };
            if let (Some(b), Some(st)) = (num("bytes"), num("stored")) {
                n += 1;
                bytes += b;
                stored += st;
            }
        }
        if !more {
            break;
        }
    }
    Ok((n, bytes, stored))
}

/// `GET /{db}/_sizes?top=N` (default 10, at most 1000; `folder=` and `delimiter=` for one
/// folder): the largest documents by bytes stored. Reads every document under the folder.
pub fn db_sizes(h: &DbHandle, req: &Req) -> ApiResult {
    if !matches!(req.method, axum::http::Method::GET | axum::http::Method::HEAD) {
        return Err(ApiError::method_not_allowed("GET,HEAD"));
    }
    let n = match req.param("top") {
        None => 10,
        Some(t) => t
            .parse::<usize>()
            .ok()
            .filter(|n| (1..=1000).contains(n))
            .ok_or_else(|| ApiError::bad_request("top must be 1 to 1000"))?,
    };
    let prefix = match req.param("folder") {
        None => String::new(),
        Some(f) => crate::tree::folder_prefix(f, &crate::tree::delimiter(req)?),
    };
    let mut docs = h.db.largest(&prefix, n)?;
    // documents with readers the user is not among: left out
    if let Some(f) = crate::access::doc_filter(h, req)? {
        docs.retain(|d| d.get("id").and_then(JValue::as_str).is_none_or(|id| f.admits_id(h, id)));
    }
    let mut out = Object::new();
    out.insert("db".into(), s(h.db.name()));
    if !prefix.is_empty() {
        out.insert("folder".into(), s(&prefix));
    }
    out.insert("docs".into(), JValue::Array(docs));
    Ok(req.reply(200, &JValue::Object(out)))
}

/// `{"docs": n, "bytes": ..., "stored": ...}` for a folder listing.
pub fn folder_json(h: &DbHandle, prefix: &str) -> Result<JValue, ApiError> {
    let (n, b, st) = folder_total(h, prefix)?;
    Ok(obj(vec![
        ("docs", JValue::UInt(n)),
        ("bytes", JValue::UInt(b)),
        ("stored", JValue::UInt(st)),
    ]))
}
