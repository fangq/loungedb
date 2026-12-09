//! lounge-http: CouchDB's HTTP API (chttpd) over lounge-db, with axum.
//!
//! [`router`] gives the axum `Router` for a [`Couch`] server. Requests are taken apart by
//! path segment as chttpd does and answered on tokio's blocking pool (the storage is
//! synchronous).

mod api;
mod changes;
pub mod couch;
mod util;

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::response::{IntoResponse, Response};
use axum::Router;

pub use couch::{Config, Couch, DbHandle};
pub use util::ApiError;
use util::{split_path, Req};

/// The axum router of a server.
pub fn router(couch: Arc<Couch>) -> Router {
    Router::new().fallback(handle).with_state(couch)
}

async fn handle(State(couch): State<Arc<Couch>>, request: Request) -> Response {
    match handle_inner(couch, request).await {
        Ok(r) => r,
        Err(e) => e.into_response(),
    }
}

async fn handle_inner(couch: Arc<Couch>, request: Request) -> Result<Response, ApiError> {
    let (parts, body) = request.into_parts();
    let limit = couch.config.max_http_request_size;
    let body = axum::body::to_bytes(Body::new(body), limit)
        .await
        .map_err(|_| ApiError::new(413, "too_large", "the request entity is too large"))?;
    let query = parts
        .uri
        .query()
        .map(|q| {
            form_urlencoded::parse(q.as_bytes())
                .map(|(k, v)| (k.into_owned(), v.into_owned()))
                .collect()
        })
        .unwrap_or_default();
    let req = Req {
        method: parts.method,
        path: split_path(parts.uri.path()),
        query,
        headers: parts.headers,
        body,
    };
    let user = authenticate(&couch, &req)?;
    if req.path.len() == 1 && req.path[0] == "_session" {
        return Ok(session(user.as_deref()));
    }
    if let [db, feed] = req.path.as_slice() {
        if feed == "_changes" {
            let db = db.clone();
            return changes::changes(couch, db, req).await;
        }
    }
    tokio::task::spawn_blocking(move || api::dispatch(&couch, req))
        .await
        .map_err(|e| ApiError::new(500, "internal_server_error", e.to_string()))?
}

/// The user a request authenticates as (Basic auth against the server admins). With no admins
/// configured ("admin party") everyone is an admin. Without valid credentials only `/`, `/_up`
/// and `/_session` answer.
fn authenticate(couch: &Couch, req: &Req) -> Result<Option<String>, ApiError> {
    let unauthorized = || ApiError::new(401, "unauthorized", "Authentication required.");
    if couch.config.admins.is_empty() {
        return Ok(Some(String::new()));
    }
    let user = match req.header("authorization") {
        Some(h) => {
            let creds = h
                .strip_prefix("Basic ")
                .and_then(|b| base64::Engine::decode(&base64::engine::general_purpose::STANDARD, b.trim()).ok())
                .and_then(|b| String::from_utf8(b).ok())
                .ok_or_else(|| ApiError::new(401, "unauthorized", "Name or password is incorrect."))?;
            let (name, pass) = creds.split_once(':').unwrap_or((&creds, ""));
            if !couch.config.admins.iter().any(|(n, p)| n == name && p == pass) {
                return Err(ApiError::new(401, "unauthorized", "Name or password is incorrect."));
            }
            Some(name.to_string())
        }
        None => None,
    };
    let open = req.path.is_empty() || (req.path.len() == 1 && matches!(req.path[0].as_str(), "_up" | "_session"));
    if user.is_none() && !open {
        return Err(unauthorized());
    }
    Ok(user)
}

/// `GET /_session`: who the request authenticates as.
fn session(user: Option<&str>) -> Response {
    use lounge_jvalue::JValue;
    let (name, roles) = match user {
        Some(n) => (
            if n.is_empty() {
                JValue::Null
            } else {
                JValue::Str(n.into())
            },
            vec![JValue::Str("_admin".into())],
        ),
        None => (JValue::Null, vec![]),
    };
    let v = util::obj(vec![
        ("ok", JValue::Bool(true)),
        (
            "userCtx",
            util::obj(vec![("name", name), ("roles", JValue::Array(roles))]),
        ),
        (
            "info",
            util::obj(vec![
                ("authentication_handlers", JValue::Array(vec![util::s("default")])),
                ("authenticated", util::s("default")),
            ]),
        ),
    ]);
    util::json(200, &v)
}
