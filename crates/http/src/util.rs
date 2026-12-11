//! Requests and responses as CouchDB's chttpd shapes them: path segments, query parameters,
//! JSON bodies, `{"error", "reason"}` errors.

use axum::body::Body;
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use lounge_jvalue::{JValue, Object};

/// An error response.
#[derive(Debug, Clone)]
pub struct ApiError {
    pub status: u16,
    pub error: String,
    pub reason: String,
}

impl ApiError {
    pub fn new(status: u16, error: impl Into<String>, reason: impl Into<String>) -> Self {
        ApiError {
            status,
            error: error.into(),
            reason: reason.into(),
        }
    }
    pub fn bad_request(reason: impl Into<String>) -> Self {
        ApiError::new(400, "bad_request", reason)
    }
    pub fn not_found(reason: impl Into<String>) -> Self {
        ApiError::new(404, "not_found", reason)
    }
    pub fn method_not_allowed(allowed: &str) -> Self {
        ApiError::new(405, "method_not_allowed", format!("Only {allowed} allowed"))
    }
}

impl From<lounge_db::Error> for ApiError {
    fn from(e: lounge_db::Error) -> Self {
        ApiError::new(e.status(), e.error(), e.reason())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut o = Object::new();
        o.insert("error".into(), JValue::Str(self.error.into()));
        o.insert("reason".into(), JValue::Str(self.reason.into()));
        json(self.status, &JValue::Object(o))
    }
}

pub type ApiResult = Result<Response, ApiError>;

/// A JSON response (compact, newline-terminated, as CouchDB writes them).
pub fn json(status: u16, v: &JValue) -> Response {
    let mut body = Vec::with_capacity(256);
    v.write_json(&mut body);
    body.push(b'\n');
    json_bytes(status, body)
}

/// A JSON response of text already written.
pub fn json_bytes(status: u16, body: Vec<u8>) -> Response {
    let mut r = Response::new(Body::from(body));
    *r.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let h = r.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("must-revalidate"));
    r
}

/// The media types of BJData bodies (jdai defines none; these are loungedb's).
pub const BJDATA_TYPES: [&str; 2] = ["application/bjdata", "application/x-bjdata"];

fn is_bjdata(content_type: &str) -> bool {
    BJDATA_TYPES.iter().any(|t| crate::multipart::is_type(content_type, t))
}

/// A BJData response.
pub fn bjdata(status: u16, v: &JValue) -> Response {
    let body = match lounge_bjdata::encode(v, &lounge_bjdata::WriteOptions::storage()) {
        Ok(b) => b,
        Err(e) => return ApiError::new(500, "internal_server_error", e.to_string()).into_response(),
    };
    let mut r = Response::new(Body::from(body));
    *r.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    r.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static("application/bjdata"));
    r.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("must-revalidate"));
    r
}

/// `{"ok": true}` plus members.
pub fn ok_with(members: Vec<(&str, JValue)>) -> JValue {
    let mut o = Object::new();
    o.insert("ok".into(), JValue::Bool(true));
    for (k, v) in members {
        o.insert(k.into(), v);
    }
    JValue::Object(o)
}

pub fn obj(members: Vec<(&str, JValue)>) -> JValue {
    JValue::Object(members.into_iter().map(|(k, v)| (k.into(), v)).collect())
}

pub fn s(t: impl AsRef<str>) -> JValue {
    JValue::Str(t.as_ref().into())
}

/// The response budget of a request (`[loungedb] max_inline_bytes`, default 64 MiB; 0: none):
/// how much attachment and array data one document may carry out. `large=true` lifts it, and
/// replicators (which need the data) are not held to it.
pub fn max_inline(couch: &crate::couch::Couch, req: &Req) -> Option<u64> {
    if req.param("large") == Some("true") || crate::usage::is_replication(req) {
        return None;
    }
    let n = crate::node::setting(couch, "loungedb", "max_inline_bytes")
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(64 << 20);
    (n > 0).then_some(n)
}

/// A request, taken apart.
#[derive(Clone)]
pub struct Req {
    pub method: Method,
    /// Path segments, percent-decoded.
    pub path: Vec<String>,
    pub query: Vec<(String, String)>,
    pub headers: HeaderMap,
    pub body: axum::body::Bytes,
    /// Who sends it.
    pub user: lounge_auth::UserCtx,
    /// The response budget ([`max_inline`]), set once the request is authenticated.
    pub max_inline: Option<u64>,
}

impl Req {
    /// The last value of a query parameter.
    pub fn param(&self, name: &str) -> Option<&str> {
        self.query
            .iter()
            .rev()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    /// A boolean query parameter (`true`/`false`).
    pub fn flag(&self, name: &str) -> Result<Option<bool>, ApiError> {
        match self.param(name) {
            None => Ok(None),
            Some("true") => Ok(Some(true)),
            Some("false") => Ok(Some(false)),
            Some(v) => Err(ApiError::bad_request(format!(
                "Invalid boolean parameter: \"{name}\"=\"{v}\""
            ))),
        }
    }

    pub fn flag_or(&self, name: &str, default: bool) -> Result<bool, ApiError> {
        Ok(self.flag(name)?.unwrap_or(default))
    }

    /// A non-negative integer query parameter.
    pub fn uint(&self, name: &str) -> Result<Option<u64>, ApiError> {
        match self.param(name) {
            None => Ok(None),
            Some(v) => v
                .parse()
                .map(Some)
                .map_err(|_| ApiError::bad_request(format!("Invalid value for unsigned integer: \"{v}\""))),
        }
    }

    /// A JSON-valued query parameter (`startkey`, `keys`, ...).
    pub fn json_param(&self, name: &str) -> Result<Option<JValue>, ApiError> {
        match self.param(name) {
            None => Ok(None),
            Some(v) => serde_json::from_str::<JValue>(v)
                .map(Some)
                .map_err(|_| ApiError::bad_request(format!("Invalid JSON for parameter {name}"))),
        }
    }

    /// Whether the client asks for BJData responses (`Accept: application/bjdata`).
    pub fn wants_bjdata(&self) -> bool {
        self.header("accept").is_some_and(is_bjdata)
    }

    /// A response in the format the client accepts: BJData when it asks for it, else JSON.
    pub fn reply(&self, status: u16, v: &JValue) -> Response {
        if self.wants_bjdata() {
            bjdata(status, v)
        } else {
            json(status, v)
        }
    }

    /// The body as a value: BJData when its Content-Type says so, else JSON; `bad_request`
    /// when it is neither.
    pub fn json_body(&self) -> Result<JValue, ApiError> {
        if self.body.is_empty() {
            return Err(ApiError::bad_request("Request body must be a JSON object"));
        }
        // a POSTed body must say it is JSON (chttpd:validate_ctype/2); one without a
        // Content-Type is taken as JSON
        if self.method == Method::POST {
            if let Some(ct) = self.header("content-type") {
                if !is_bjdata(ct) && !crate::multipart::is_type(ct, "application/json") {
                    return Err(ApiError::new(
                        415,
                        "bad_content_type",
                        "Content-Type must be application/json",
                    ));
                }
            }
        }
        if self.header("content-type").is_some_and(is_bjdata) {
            let v = lounge_bjdata::decode(&self.body).map_err(|e| ApiError::bad_request(e.to_string()))?;
            if lounge_db::jdata::has_blob_refs(&v) {
                return Err(ApiError::bad_request("BJData extension type reserved by LoungeDB"));
            }
            return Ok(v);
        }
        serde_json::from_slice::<JValue>(&self.body).map_err(|_| ApiError::bad_request("invalid UTF-8 JSON"))
    }

    /// The body as a JSON object.
    pub fn json_object(&self) -> Result<Object, ApiError> {
        match self.json_body()? {
            JValue::Object(o) => Ok(o),
            _ => Err(ApiError::bad_request("Request body must be a JSON object")),
        }
    }

    /// `mochiweb_request:accepts_content_type/1`: `Accept` names the type, its `type/*` or
    /// `*/*` with a q above 0; no `Accept` at all is `*/*`.
    pub fn accepts(&self, ty: &str) -> bool {
        let header = self.header("accept").unwrap_or("*/*");
        let main = ty.split('/').next().unwrap_or_default();
        header.split(',').any(|item| {
            let mut parts = item.split(';').map(str::trim);
            let t = parts.next().unwrap_or_default();
            let q = parts
                .find_map(|p| p.strip_prefix("q="))
                .map_or(1.0, |q| q.parse::<f32>().unwrap_or(0.0));
            q > 0.0
                && (t.eq_ignore_ascii_case(ty)
                    || t == "*/*"
                    || t.strip_suffix("/*").is_some_and(|m| m.eq_ignore_ascii_case(main)))
        })
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }
}

/// Splits a raw path into percent-decoded segments (an empty path gives none).
/// The decoded path segments; `plus_to_space` decodes `+` as a space, as chttpd does by
/// default (`[chttpd] decode_plus_to_space`).
pub fn split_path(raw: &str, plus_to_space: bool) -> Vec<String> {
    raw.split('/')
        .filter(|s| !s.is_empty())
        .map(|s| {
            let dec = |t: &str| percent_encoding::percent_decode_str(t).decode_utf8_lossy().into_owned();
            if plus_to_space && s.contains('+') {
                dec(&s.replace('+', " "))
            } else {
                dec(s)
            }
        })
        .collect()
}

/// Adds an ETag header (a quoted revision).
pub fn with_etag(mut r: Response, rev: &str) -> Response {
    let mut tag = String::with_capacity(rev.len() + 2);
    tag.push('"');
    tag.push_str(rev);
    tag.push('"');
    if let Ok(v) = HeaderValue::from_str(&tag) {
        r.headers_mut().insert(header::ETAG, v);
    }
    r
}

/// A 304 with `Content-Length: 0`, as CouchDB answers. hyper drops that header from a
/// bodiless response whose body it knows to be empty, so the (empty) body here is a stream
/// of unknown length: hyper then writes the header as given and sends no body.
pub fn not_modified(content_type: &str) -> Response {
    let stream = futures_util::stream::empty::<Result<axum::body::Bytes, std::io::Error>>();
    let mut r = Response::new(axum::body::Body::from_stream(stream));
    *r.status_mut() = axum::http::StatusCode::NOT_MODIFIED;
    if let Ok(v) = HeaderValue::from_str(content_type) {
        r.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    r.headers_mut()
        .insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
    r
}
