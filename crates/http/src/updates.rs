//! Render functions: `/{db}/_design/{ddoc}/_update/{name}[/{docid}]`, `_show/{name}[/{docid}]`
//! and `_list/{name}[/{ddoc}]/{view}`, as `chttpd_show` runs them, with CouchDB's own
//! render.js in the JS sandbox.
//!
//! The function gets the document (or `null`) and the request object CouchDB builds
//! (`chttpd_external:json_req_obj`), and returns `[doc, response]`. A document is saved as
//! the requester (validation functions included), answering 201 with `X-Couch-Update-NewRev`
//! and `X-Couch-Id`; without one the answer is 200. The response object's `code`, `headers`
//! and `body` (`text/html`), `base64` (`application/binary`) or `json` make the answer.

use axum::http::{HeaderName, HeaderValue, Method};
use base64::Engine;
use lounge_db::{Doc, OpenOptions};
use lounge_jvalue::{JValue, Object};

use crate::api::{db_info, url_encode};
use crate::couch::{Couch, DbHandle};
use crate::util::{obj, s, ApiError, ApiResult, Req};

/// The request object a render function sees (`chttpd_external:json_req_obj/3`).
pub(crate) fn request_object(couch: &Couch, h: &DbHandle, req: &Req, id: Option<&str>) -> Result<JValue, ApiError> {
    let path = JValue::Array(req.path.iter().map(s).collect());
    let mut raw = String::new();
    for p in &req.path {
        raw.push('/');
        raw.push_str(&url_encode(p));
    }
    if !req.query.is_empty() {
        raw.push('?');
        raw.push_str(
            &form_urlencoded::Serializer::new(String::new())
                .extend_pairs(req.query.iter())
                .finish(),
        );
    }
    // json_query_keys/1: these parameters are JSON
    let mut query = Object::new();
    for (k, v) in &req.query {
        let value = match k.as_str() {
            "startkey" | "endkey" | "key" | "descending" => serde_json::from_str::<serde_json::Value>(v)
                .map(JValue::from)
                .unwrap_or_else(|_| s(v)),
            _ => s(v),
        };
        query.insert(k.as_str().into(), value);
    }
    // named as clients send them ("Accept", "X-Foo"): render.js reads req.headers["Accept"]
    let mut headers = Object::new();
    for (k, v) in &req.headers {
        if let Ok(v) = v.to_str() {
            headers.insert(header_case(k.as_str()).into(), s(v));
        }
    }
    let body = String::from_utf8_lossy(&req.body).into_owned();
    let mut form = Object::new();
    let is_form = req
        .header("content-type")
        .is_some_and(|c| c.starts_with("application/x-www-form-urlencoded"));
    if is_form && matches!(req.method, Method::POST | Method::PUT) {
        for (k, v) in form_urlencoded::parse(&req.body) {
            form.insert(k.as_ref().into(), s(v.as_ref()));
        }
    }
    let sec = h.db.security()?.unwrap_or_else(|| JValue::Object(Object::new()));
    Ok(obj(vec![
        ("info", db_info(couch, h)?),
        ("uuid", s(couch.new_uuid())),
        ("id", id.map_or(JValue::Null, s)),
        ("method", s(req.method.as_str())),
        ("requested_path", path.clone()),
        ("path", path),
        ("raw_path", s(raw)),
        ("query", JValue::Object(query)),
        ("headers", JValue::Object(headers)),
        ("body", s(body)),
        ("peer", s("127.0.0.1")),
        ("form", JValue::Object(form)),
        // [chttpd] scrub_json_request = true
        ("cookie", JValue::Object(Object::new())),
        ("userCtx", req.user.to_json(Some(h.db.name()))),
        ("secObj", sec),
    ]))
}

/// A header name with each word capitalised (`x-foo` → `X-Foo`): HTTP/1 parsing gives them in
/// lower case, where mochiweb keeps a client's spelling, which is nearly always this one.
fn header_case(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut up = true;
    for c in name.chars() {
        out.extend(if up {
            c.to_uppercase().collect::<Vec<_>>()
        } else {
            vec![c]
        });
        up = c == '-';
    }
    out
}

fn js_error(e: lounge_js::Error) -> ApiError {
    match e {
        lounge_js::Error::Thrown(error, reason) => {
            let status = match error.as_str() {
                "method_not_allowed" => 405,
                "bad_request" => 400,
                "not_found" => 404,
                "forbidden" => 403,
                "unauthorized" => 401,
                "conflict" => 409,
                _ => 500,
            };
            ApiError::new(status, &error, reason)
        }
        e => ApiError::new(500, "render_error", e.to_string()),
    }
}

/// `POST/PUT /{db}/_design/{ddoc}/_update/{name}[/{docid...}]`.
pub fn update(couch: &Couch, h: &DbHandle, ddoc_id: &str, rest: &[&str], req: &Req) -> ApiResult {
    let Some((name, id_parts)) = rest.split_first() else {
        return Err(ApiError::new(404, "update_error", "Invalid path."));
    };
    let ddoc =
        h.db.open_doc(ddoc_id, &OpenOptions::default())
            .map_err(|_| ApiError::not_found("missing"))?;
    // couch_util:get_nested_json_value/2 on [updates, name]
    let src = ddoc
        .get("updates")
        .and_then(|u| u.get(name))
        .and_then(JValue::as_str)
        .ok_or_else(|| ApiError::not_found("json_mismatch"))?
        .to_string();
    let id = (!id_parts.is_empty()).then(|| id_parts.join("/"));
    let doc = match &id {
        Some(id) => {
            h.db.open_doc(
                id,
                &OpenOptions {
                    conflicts: true,
                    ..Default::default()
                },
            )
            .map_or(JValue::Null, JValue::Object)
        }
        None => JValue::Null,
    };
    let req_obj = request_object(couch, h, req, id.as_deref())?;
    let js = lounge_js::Js::with_defaults().map_err(js_error)?;
    js.set_ddoc(&JValue::Object(ddoc).to_json_string()).map_err(js_error)?;
    let f = js.compile(&src).map_err(js_error)?;
    let (new_doc, resp) = js
        .update(f, &doc.to_json_string(), &req_obj.to_json_string())
        .map_err(js_error)?;
    let mut code = 200u16;
    let mut extra = Vec::new();
    if let serde_json::Value::Object(_) = new_doc {
        let doc = Doc::from_json(new_doc.into())?;
        lounge_db::validate_doc_id(&doc.id)?;
        let doc_id = doc.id.clone();
        let rev = crate::access::update(couch, h, req, vec![doc], Default::default())?.remove(0)?;
        h.notify(h.db.info()?.update_seq);
        code = 201;
        extra.push(("X-Couch-Update-NewRev".to_string(), rev.to_string()));
        extra.push(("X-Couch-Id".to_string(), url_encode(&doc_id)));
    }
    respond(code, &resp, &extra)
}

/// `GET/POST /{db}/_design/{ddoc}/_show/{name}[/{docid...}]`: the function gets the document
/// (`null` when there is none, or the requester may not read it) and the request object.
pub fn show(couch: &Couch, h: &DbHandle, ddoc_id: &str, rest: &[&str], req: &Req) -> ApiResult {
    if !matches!(req.method, Method::GET | Method::POST | Method::HEAD) {
        return Err(ApiError::method_not_allowed("GET,POST,HEAD"));
    }
    let Some((name, id_parts)) = rest.split_first() else {
        return Err(ApiError::new(404, "show_error", "Invalid path."));
    };
    let ddoc =
        h.db.open_doc(ddoc_id, &OpenOptions::default())
            .map_err(|_| ApiError::not_found("missing"))?;
    let src = ddoc
        .get("shows")
        .and_then(|u| u.get(name))
        .and_then(JValue::as_str)
        .ok_or_else(|| ApiError::not_found("json_mismatch"))?
        .to_string();
    let id = (!id_parts.is_empty()).then(|| id_parts.join("/"));
    let filter = crate::access::doc_filter(h, req)?;
    let doc = match &id {
        Some(id) => match h.db.open_doc(id, &OpenOptions::default()) {
            // what the requester may read of it (`_users`: their own document only; a
            // document with readers the requester is not among: none)
            Ok(_) if filter.as_ref().is_some_and(|f| !f.admits_id(h, id)) => None,
            Ok(mut d) => match crate::access::after_read(couch, h, req, &mut d) {
                Ok(()) => Some(d),
                Err(_) => None,
            },
            Err(_) => None,
        },
        None => None,
    };
    // show_etag/4: the design document, the document, Accept and the requester's roles
    let rev_of = |o: &Object| o.get("_rev").and_then(JValue::as_str).unwrap_or_default().to_string();
    let etag = {
        use md5::Digest;
        let parts = serde_json::json!([
            rev_of(&ddoc),
            doc.as_ref().map(rev_of),
            req.header("accept"),
            req.user.roles
        ]);
        format!(
            "\"{}\"",
            lounge_auth::password::hex(&md5::Md5::digest(parts.to_string()))
        )
    };
    if req.header("if-none-match") == Some(etag.as_str()) {
        let mut r = crate::util::not_modified("text/html; charset=utf-8");
        if let Ok(v) = HeaderValue::from_str(&etag) {
            r.headers_mut().insert(axum::http::header::ETAG, v);
        }
        return Ok(r);
    }
    let req_obj = request_object(couch, h, req, id.as_deref())?;
    let js = lounge_js::Js::with_defaults().map_err(js_error)?;
    js.set_ddoc(&JValue::Object(ddoc).to_json_string()).map_err(js_error)?;
    let f = js.compile(&src).map_err(js_error)?;
    let doc = doc.map_or(JValue::Null, JValue::Object);
    let resp = js
        .show(f, &doc.to_json_string(), &req_obj.to_json_string())
        .map_err(js_error)?;
    // apply_etag/2: our ETag and `Vary: Accept` replace the function's
    respond(200, &resp, &[("ETag".into(), etag), ("Vary".into(), "Accept".into())])
}

/// `GET/POST /{db}/_design/{ddoc}/_list/{name}/{view}` (or `.../{name}/{other ddoc}/{view}`):
/// the list function reads the view's rows with `getRow()`; its head is the view's
/// `total_rows`, `offset` (and `update_seq`), as `couch_mrview_show` gives it.
pub fn list(couch: &Couch, h: &DbHandle, ddoc_id: &str, rest: &[&str], req: &Req) -> ApiResult {
    if !matches!(req.method, Method::GET | Method::POST | Method::HEAD | Method::OPTIONS) {
        return Err(ApiError::method_not_allowed("GET,POST,HEAD"));
    }
    let (name, view_ddoc, view) = match rest {
        [name, view] => (*name, ddoc_id.to_string(), *view),
        [name, other, view] => (*name, format!("_design/{other}"), *view),
        _ => return Err(ApiError::new(404, "list_error", "Invalid path.")),
    };
    let ddoc =
        h.db.open_doc(ddoc_id, &OpenOptions::default())
            .map_err(|_| ApiError::not_found("missing"))?;
    let src = ddoc
        .get("lists")
        .and_then(|u| u.get(name))
        .and_then(JValue::as_str)
        .ok_or_else(|| ApiError::not_found("json_mismatch"))?
        .to_string();
    let result = if view == "_all_docs" {
        crate::api::all_docs_result(h, req)?
    } else {
        crate::views::result_for(h, &view_ddoc, view, req)?
    };
    let JValue::Object(mut head) = result else {
        return Err(ApiError::new(500, "list_error", "a view result that is not an object"));
    };
    let rows = head.shift_remove("rows").unwrap_or(JValue::Array(Vec::new()));
    let req_obj = request_object(couch, h, req, None)?;
    let js = lounge_js::Js::with_defaults().map_err(js_error)?;
    js.set_ddoc(&JValue::Object(ddoc).to_json_string()).map_err(js_error)?;
    let f = js.compile(&src).map_err(js_error)?;
    let (start, body) = js
        .list(
            f,
            &JValue::Object(head).to_json_string(),
            &rows.to_json_string(),
            &req_obj.to_json_string(),
        )
        .map_err(js_error)?;
    // the start response's code and headers, the text sent as it is; JSON unless the
    // headers say otherwise (couch_mrview_show:fixup_headers/2, extern_resp_args' default)
    let mut resp = match start {
        serde_json::Value::Object(o) => o,
        _ => serde_json::Map::new(),
    };
    resp.retain(|k, _| k == "code" || k == "headers");
    let mut r = respond(200, &serde_json::Value::Object(resp), &[])?;
    *r.body_mut() = axum::body::Body::from(body);
    Ok(r)
}

/// `chttpd_external:send_external_response/2`.
fn respond(default_code: u16, resp: &serde_json::Value, extra: &[(String, String)]) -> ApiResult {
    let mut code = default_code;
    let mut ctype = "application/json";
    let mut data = Vec::new();
    let mut headers: Vec<(String, String)> = Vec::new();
    let empty = serde_json::Map::new();
    for (k, v) in resp.as_object().unwrap_or(&empty) {
        match k.as_str() {
            "code" => {
                code = v
                    .as_u64()
                    .and_then(|c| u16::try_from(c).ok())
                    .filter(|c| (100..600).contains(c))
                    .ok_or_else(|| ApiError::new(500, "external_response_error", format!("Invalid code: {v}")))?
            }
            "stop" => {}
            "json" => {
                ctype = "application/json";
                data = v.to_string().into_bytes();
            }
            "body" => {
                ctype = "text/html; charset=utf-8";
                data = match v {
                    serde_json::Value::String(t) => t.clone().into_bytes(),
                    other => other.to_string().into_bytes(),
                };
            }
            "base64" => {
                ctype = "application/binary";
                data = base64::engine::general_purpose::STANDARD
                    .decode(v.as_str().unwrap_or_default())
                    .map_err(|_| ApiError::new(500, "external_response_error", "Invalid base64"))?;
            }
            "headers" => {
                for (hk, hv) in v.as_object().unwrap_or(&empty) {
                    let text = match hv {
                        serde_json::Value::String(t) => t.clone(),
                        other => other.to_string(),
                    };
                    headers.push((hk.clone(), text));
                }
            }
            other => {
                return Err(ApiError::new(
                    500,
                    "external_response_error",
                    format!("Invalid data from external server: {other}"),
                ))
            }
        }
    }
    // apply_headers/2: the update's headers replace the function's of the same name
    for (k, v) in extra {
        headers.retain(|(h, _)| !h.eq_ignore_ascii_case(k));
        headers.push((k.clone(), v.clone()));
    }
    if !headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("content-type")) {
        headers.push(("Content-Type".into(), ctype.into()));
    }
    let mut r = axum::response::Response::new(axum::body::Body::from(data));
    *r.status_mut() = axum::http::StatusCode::from_u16(code).expect("checked");
    for (k, v) in headers {
        if let (Ok(k), Ok(v)) = (HeaderName::from_bytes(k.as_bytes()), HeaderValue::from_str(&v)) {
            r.headers_mut().append(k, v);
        }
    }
    Ok(r)
}
