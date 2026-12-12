//! `/{db}/_design/{ddoc}/_view/{view}` (GET, POST, POST `/queries`), `_info`, and
//! `/{db}/_view_cleanup` (`couch_mrview_http`).

use axum::http::Method;
use lounge_db::OpenOptions;
use lounge_jvalue::{JValue, Object};
use lounge_views::{result_json, Update, ViewIndex, ViewQuery};

use crate::couch::DbHandle;
use crate::util::{json, obj, ok_with, s, ApiError, ApiResult, Req};

pub fn view_error(e: lounge_views::Error) -> ApiError {
    let (status, error, reason) = e.parts();
    ApiError::new(status, error, reason)
}

/// A query over the database's shards (merged when there are several).
pub fn query(h: &DbHandle, ix: &ViewIndex, view: &str, q: &ViewQuery) -> Result<lounge_views::ViewResult, ApiError> {
    let open = |id: &str, o: &OpenOptions| h.db.open_doc(id, o);
    ix.query_shards(h.db.shards(), &open, view, q).map_err(view_error)
}

/// A view's result as this request may see it: rows of documents with readers the user is
/// not among left out (`doc_readers`; the row's document, and one `include_docs` links to);
/// reductions, which would count them in, are for the database's admins.
pub(crate) fn readable(
    h: &DbHandle,
    req: &Req,
    r: lounge_views::ViewResult,
) -> Result<lounge_views::ViewResult, ApiError> {
    let Some(f) = crate::access::doc_filter(h, req)? else {
        return Ok(r);
    };
    match r {
        lounge_views::ViewResult::Map {
            total_rows,
            offset,
            mut rows,
            update_seq,
        } => {
            rows.retain(|row| {
                f.admits_id(h, &row.id)
                    && match &row.doc {
                        Some(JValue::Object(d)) => f.admits_doc(d),
                        _ => true,
                    }
            });
            Ok(lounge_views::ViewResult::Map {
                total_rows,
                offset,
                rows,
                update_seq,
            })
        }
        lounge_views::ViewResult::Reduce { .. } => Err(ApiError::new(
            403,
            "forbidden",
            "Reduced views are for database admins when documents have readers (doc_readers); query with reduce=false",
        )),
    }
}

/// The views of a design document.
pub fn index_of(h: &DbHandle, ddoc: &str) -> Result<std::sync::Arc<ViewIndex>, ApiError> {
    h.design_read(&format!("view {ddoc}"), || {
        let d = h.db.open_doc(ddoc, &OpenOptions::default())?;
        ViewIndex::from_ddoc(ddoc, &d)
            .map_err(view_error)?
            .ok_or_else(|| ApiError::not_found("missing_named_view"))
    })
}

/// A query from query parameters, then a JSON body (parameters win).
fn parse_query(req: &Req, body: &Object) -> Result<(ViewQuery, bool), ApiError> {
    let get = |names: &[&str]| -> Result<Option<JValue>, ApiError> {
        for n in names {
            // couch_mrview_http: a value that does not parse is a query_parse_error
            let v = req
                .json_param(n)
                .map_err(|e| ApiError::new(400, "query_parse_error", e.reason))?;
            if let Some(v) = v {
                return Ok(Some(v));
            }
            if let Some(v) = body.get(*n) {
                return Ok(Some(v.clone()));
            }
        }
        Ok(None)
    };
    // booleans and numbers come as JSON in the query string too
    let flag = |names: &[&str], d: bool| -> Result<bool, ApiError> {
        match get(names)? {
            None => Ok(d),
            Some(JValue::Bool(b)) => Ok(b),
            Some(_) => Err(ApiError::new(
                400,
                "query_parse_error",
                format!("Invalid boolean parameter: {}", names[0]),
            )),
        }
    };
    let uint = |names: &[&str]| -> Result<Option<u64>, ApiError> {
        match get(names)? {
            None => Ok(None),
            Some(JValue::Int(i)) if i >= 0 => Ok(Some(i as u64)),
            Some(_) => Err(ApiError::new(
                400,
                "query_parse_error",
                format!("Invalid value for positive integer: {}", names[0]),
            )),
        }
    };
    // document ids come as plain text in the query string (couch_mrview_http), as JSON
    // strings in a body
    let text = |names: &[&str]| -> Result<Option<String>, ApiError> {
        if let Some(v) = names.iter().find_map(|n| req.param(n)) {
            return Ok(Some(v.to_string()));
        }
        Ok(match names.iter().find_map(|n| body.get(*n)).cloned() {
            Some(JValue::Str(s)) => Some(s.into()),
            Some(_) => {
                return Err(ApiError::new(
                    400,
                    "query_parse_error",
                    format!("{} must be a string", names[0]),
                ))
            }
            None => None,
        })
    };
    let mut q = ViewQuery::default();
    if let Some(k) = get(&["key"])? {
        q.start_key = Some(k.clone());
        q.end_key = Some(k);
    }
    if let Some(k) = get(&["keys"])? {
        match k {
            JValue::Array(a) => q.keys = Some(a),
            // in a body it is the request that is wrong (couch_mrview_util:get_view_keys/1)
            _ if req.param("keys").is_none() => return Err(ApiError::bad_request("`keys` member must be an array.")),
            _ => {
                return Err(ApiError::new(
                    400,
                    "query_parse_error",
                    "`keys` member must be an array.",
                ))
            }
        }
    }
    if let Some(k) = get(&["startkey", "start_key"])? {
        q.start_key = Some(k);
    }
    if let Some(k) = get(&["endkey", "end_key"])? {
        q.end_key = Some(k);
    }
    q.start_docid = text(&["startkey_docid", "start_key_doc_id"])?;
    q.end_docid = text(&["endkey_docid", "end_key_doc_id"])?;
    q.inclusive_end = flag(&["inclusive_end"], true)?;
    q.descending = flag(&["descending"], false)?;
    q.skip = uint(&["skip"])?.unwrap_or(0);
    q.limit = uint(&["limit"])?;
    q.include_docs = flag(&["include_docs"], false)?;
    q.conflicts = flag(&["conflicts"], false)?;
    q.attachments = flag(&["attachments"], false)?;
    q.att_encoding_info = flag(&["att_encoding_info"], false)?;
    q.times = flag(&["times"], false)?;
    q.max_inline = req.max_inline;
    q.reduce = match get(&["reduce"])? {
        None => None,
        Some(JValue::Bool(b)) => Some(b),
        Some(_) => {
            return Err(ApiError::new(
                400,
                "query_parse_error",
                "Invalid boolean parameter: reduce",
            ))
        }
    };
    q.group = flag(&["group"], false)?;
    q.group_level = uint(&["group_level"])?;
    // update=true|false|lazy, and the older stale=ok|update_after (raw strings)
    let raw = |n: &str| {
        req.param(n)
            .map(String::from)
            .or_else(|| body.get(n).and_then(JValue::as_str).map(String::from))
    };
    q.update = match (raw("update").as_deref(), raw("stale").as_deref()) {
        (Some("false"), _) | (_, Some("ok")) => Update::False,
        (Some("lazy"), _) | (_, Some("update_after")) => Update::Lazy,
        (Some("true") | None, None) => Update::True,
        (Some(u), _) => {
            return Err(ApiError::new(
                400,
                "query_parse_error",
                format!("Invalid value for `update`: {u}"),
            ))
        }
        (None, Some(st)) => {
            return Err(ApiError::new(
                400,
                "query_parse_error",
                format!("Invalid value for `stale`: {st}"),
            ))
        }
    };
    let with_seq = flag(&["update_seq"], false)?;
    Ok((q, with_seq))
}

/// `/{db}/_design/{ddoc}/_view/{view}`.
pub fn view(h: &DbHandle, ddoc: &str, view: &str, req: &Req) -> ApiResult {
    let body = match req.method {
        Method::GET | Method::HEAD => Object::new(),
        Method::POST if req.body.is_empty() => Object::new(),
        Method::POST => match req.json_body()? {
            JValue::Object(o) => o,
            _ => return Err(ApiError::bad_request("Request body must be a JSON object")),
        },
        _ => return Err(ApiError::method_not_allowed("GET,POST,HEAD")),
    };
    let ix = index_of(h, ddoc)?;
    let (q, with_seq) = parse_query(req, &body)?;
    let r = readable(h, req, query(h, &ix, view, &q)?)?;
    if !req.wants_bjdata() {
        let seq = match &r {
            lounge_views::ViewResult::Map { update_seq, .. } | lounge_views::ViewResult::Reduce { update_seq, .. } => {
                with_seq.then(|| lounge_changes::format_seq(*update_seq))
            }
        };
        let mut out = Vec::with_capacity(256);
        lounge_views::write_result_json(&r, seq.as_deref(), &mut out);
        out.push(b'\n');
        return Ok(crate::util::json_bytes(200, out));
    }
    let mut out = result_json(&r, with_seq);
    if with_seq {
        if let JValue::Object(o) = &mut out {
            if let Some(JValue::Int(n)) = o.get("update_seq").cloned() {
                o.insert("update_seq".into(), s(lounge_changes::format_seq(n as u64)));
            }
        }
    }
    Ok(req.reply(200, &out))
}

/// A view's result as JSON (`total_rows`, `offset`, `rows`, ...), for a request's query
/// parameters (and JSON body): what a list function reads.
pub(crate) fn result_for(h: &DbHandle, ddoc: &str, view: &str, req: &Req) -> Result<JValue, ApiError> {
    let body = match req.method {
        Method::POST if !req.body.is_empty() => match req.json_body()? {
            JValue::Object(o) => o,
            _ => return Err(ApiError::bad_request("Request body must be a JSON object")),
        },
        _ => Object::new(),
    };
    let ix = index_of(h, ddoc)?;
    let (q, with_seq) = parse_query(req, &body)?;
    let r = readable(h, req, query(h, &ix, view, &q)?)?;
    let mut out = result_json(&r, with_seq);
    if with_seq {
        if let JValue::Object(o) = &mut out {
            if let Some(JValue::Int(n)) = o.get("update_seq").cloned() {
                o.insert("update_seq".into(), s(lounge_changes::format_seq(n as u64)));
            }
        }
    }
    Ok(out)
}

/// `POST .../_view/{view}/queries`: several queries, one result each.
pub fn queries(h: &DbHandle, ddoc: &str, view: &str, req: &Req) -> ApiResult {
    if req.method != Method::POST {
        return Err(ApiError::method_not_allowed("POST"));
    }
    let body = req.json_object()?;
    let Some(JValue::Array(list)) = body.get("queries") else {
        return Err(ApiError::bad_request("`queries` member must be an array"));
    };
    let ix = index_of(h, ddoc)?;
    let mut results = Vec::with_capacity(list.len());
    for qv in list {
        let JValue::Object(qo) = qv else {
            return Err(ApiError::bad_request("each query must be an object"));
        };
        // the query string does not apply to the individual queries
        let bare = Req {
            query: Vec::new(),
            ..req.clone()
        };
        let (q, with_seq) = parse_query(&bare, qo)?;
        results.push(result_json(&readable(h, req, query(h, &ix, view, &q)?)?, with_seq));
    }
    Ok(req.reply(200, &obj(vec![("results", JValue::Array(results))])))
}

/// `GET /{db}/_design/{ddoc}/_info`.
pub fn info(h: &DbHandle, ddoc: &str, req: &Req) -> ApiResult {
    if req.method != Method::GET && req.method != Method::HEAD {
        return Err(ApiError::method_not_allowed("GET"));
    }
    let ix = index_of(h, ddoc)?;
    let vi = lounge_views::info_shards(&ix, h.db.shards()).map_err(view_error)?;
    let name = ddoc.strip_prefix("_design/").unwrap_or(ddoc);
    Ok(json(200, &obj(vec![("name", s(name)), ("view_index", vi)])))
}

/// `POST /{db}/_view_cleanup`.
pub fn cleanup(h: &DbHandle, req: &Req) -> ApiResult {
    if req.method != Method::POST {
        return Err(ApiError::method_not_allowed("POST"));
    }
    // the indexes the design documents use, wherever those are stored
    let q = lounge_db::AllDocsQuery {
        start: Some("_design/".into()),
        end: Some("_design0".into()),
        inclusive_end: false,
        include_docs: true,
        ..Default::default()
    };
    let mut live = std::collections::HashSet::new();
    for row in h.db.all_docs(&q)?.rows {
        if let Some(doc) = row.doc {
            if let Ok(Some(ix)) = ViewIndex::from_ddoc(&row.id, &doc) {
                live.insert(ix.sig);
            }
        }
    }
    // every copy of every range, here or on its node
    for d in h.db.shards().iter().flat_map(|r| r.copies()) {
        match d {
            lounge_fabric::Shard::Local(d) => lounge_views::cleanup_with(d, &live).map_err(view_error)?,
            lounge_fabric::Shard::Remote(r) => {
                lounge_views::remote::remote_cleanup(r, &live).map_err(view_error)?;
                0
            }
        };
    }
    Ok(json(202, &ok_with(vec![])))
}
