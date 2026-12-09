//! lounge-http: CouchDB's HTTP API (chttpd) over lounge-db, with axum.
//!
//! [`router`] gives the axum `Router` for a [`Couch`] server. Requests are taken apart by
//! path segment as chttpd does and answered on tokio's blocking pool (the storage is
//! synchronous).

mod access;
mod api;
mod auth;
mod changes;
pub mod couch;
mod find;
mod multipart;
mod ndarray;
mod node;
mod replicate;
mod util;
mod views;

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::response::{IntoResponse, Response};
use axum::Router;

pub use couch::{Config, Couch, DbHandle};
pub use util::ApiError;
use util::{split_path, Req};

/// Starts the jobs of the `_replicator` documents (at server start).
pub fn start_replications(couch: &Arc<Couch>) {
    replicate::sync_all(couch);
}

/// The axum router of a server.
pub fn router(couch: Arc<Couch>) -> Router {
    Router::new().fallback(handle).with_state(couch)
}

async fn handle(State(couch): State<Arc<Couch>>, request: Request) -> Response {
    let log = couch.config.log_requests.then(|| {
        (
            request.method().clone(),
            request.uri().clone(),
            std::time::Instant::now(),
        )
    });
    let resp = match handle_inner(couch, request, None).await {
        Ok(r) => r,
        Err(e) => e.into_response(),
    };
    if let Some((method, uri, t0)) = log {
        eprintln!(
            "{method} {uri} {} {}ms",
            resp.status().as_u16(),
            t0.elapsed().as_millis()
        );
    }
    resp
}

/// Answers a request as a given user, without authenticating it (the replicator's own
/// requests to this server's databases).
pub async fn handle_as(couch: Arc<Couch>, request: Request, user: lounge_auth::UserCtx) -> Response {
    match handle_inner(couch, request, Some(user)).await {
        Ok(r) => r,
        Err(e) => e.into_response(),
    }
}

async fn handle_inner(
    couch: Arc<Couch>,
    request: Request,
    as_user: Option<lounge_auth::UserCtx>,
) -> Result<Response, ApiError> {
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
        user: Default::default(),
    };
    let mut req = req;
    let via = match as_user {
        Some(u) => {
            req.user = u;
            auth::Via::Default
        }
        None => {
            let (user, via) = auth::authenticate(&couch, &req)?;
            req.user = user;
            via
        }
    };
    if let [first] = req.path.as_slice() {
        if first == "_replicate" {
            return replicate::replicate(couch, req).await;
        }
    }
    if req.path.len() == 1 && req.path[0] == "_session" {
        return auth::session(&couch, &req, via);
    }
    if let [db, feed] = req.path.as_slice() {
        if feed == "_changes" {
            let db = db.clone();
            let (c, r) = (couch.clone(), req.clone());
            let name = db.clone();
            tokio::task::spawn_blocking(move || -> Result<(), ApiError> {
                let h = c.get_db(&name)?;
                access::check_member(&h, &r)?;
                access::check_users_listing(&h, &r)
            })
            .await
            .map_err(|e| ApiError::new(500, "internal_server_error", e.to_string()))??;
            return changes::changes(couch, db, req).await;
        }
    }
    tokio::task::spawn_blocking(move || api::dispatch(&couch, req))
        .await
        .map_err(|e| ApiError::new(500, "internal_server_error", e.to_string()))?
}
