//! `/{db}/_design/{ddoc}/_update/{name}[/{docid}]`: update functions, as
//! `chttpd_show:handle_doc_update_req/3` runs them.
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
    let mut headers = Object::new();
    for (k, v) in &req.headers {
        if let Ok(v) = v.to_str() {
            headers.insert(k.as_str().into(), s(v));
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
