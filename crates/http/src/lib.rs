//! lounge-http: CouchDB's HTTP API (chttpd) over lounge-db, with axum.
//!
//! [`router`] gives the axum `Router` for a [`Couch`] server. Requests are taken apart by
//! path segment as chttpd does and answered on tokio's blocking pool (the storage is
//! synchronous).

mod access;
mod aggregate;
mod aggregate_search;
mod api;
mod auth;
mod bjfile;
mod bundle;
mod changes;
mod cluster;
pub mod couch;
mod crossfind;
mod db_updates;
mod files;
mod find;
mod hooks;
pub mod lenient;
mod levels;
mod mango_text;
mod multipart;
mod ndarray;
mod node;
mod patch;
mod pwrules;
mod raw;
mod replicate;
mod reshard;
mod search;
mod shardmap;
mod sizes;
mod smoosh;
mod snapshot;
mod stats;
mod tree;
mod updates;
mod usage;
mod util;
mod utils;
mod uuids;
mod viewfind;
mod views;

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::response::{IntoResponse, Response};
use axum::Router;

pub use couch::{Config, Couch, DbHandle};
pub use lenient::LenientListener;
pub use util::ApiError;
use util::{split_path, Req};

/// Starts the jobs of the `_replicator` documents (at server start).
pub fn start_replications(couch: &Arc<Couch>) {
    replicate::sync_all(couch);
}

/// Starts internal replication between the copies of shards on the cluster's nodes
/// (docs/clustering.md, step 3).
pub fn start_cluster_sync(couch: &Arc<Couch>) {
    cluster::start_sync(couch);
}

/// Starts automatic compaction (`[smoosh]`, after CouchDB's smoosh).
pub fn start_compaction(couch: &Arc<Couch>) {
    smoosh::start(couch);
}

/// Starts the change hooks' runner (`hooks` of design documents).
pub fn start_hooks(couch: &Arc<Couch>) {
    hooks::start(couch);
}

/// The axum router of a server.
pub fn router(couch: Arc<Couch>) -> Router {
    Router::new().fallback(handle).with_state(couch)
}

async fn handle(State(couch): State<Arc<Couch>>, request: Request) -> Response {
    let t0 = std::time::Instant::now();
    let method = request.method().clone();
    let log = couch.config.log_requests.then(|| request.uri().clone());
    let rid = request_id(request.headers());
    let jsonp = jsonp_callback(&couch, &request);
    let mut resp = match jsonp {
        Some(Err(e)) => e.into_response(),
        cb => {
            let r = match auth::with_upgrades(&couch, handle_inner(couch.clone(), request, None)).await {
                Ok(r) => r,
                Err(e) => e.into_response(),
            };
            match cb {
                Some(Ok(cb)) => wrap_jsonp(r, &cb).await,
                _ => r,
            }
        }
    };
    resp.headers_mut().insert("x-couch-request-id", rid);
    // as CouchDB's "CouchDB/3.x (Erlang OTP/..)": clients and tests look for the prefix
    resp.headers_mut().insert(
        axum::http::header::SERVER,
        axum::http::HeaderValue::from_static(concat!(
            "CouchDB/",
            "3.5.0",
            " (loungedb/",
            env!("CARGO_PKG_VERSION"),
            ")"
        )),
    );
    // the time spent reading the request body, in ms (chttpd's X-CouchDB-Body-Time)
    resp.headers_mut()
        .insert("x-couchdb-body-time", axum::http::HeaderValue::from_static("0"));
    couch
        .stats
        .request(method.as_str(), resp.status().as_u16(), t0.elapsed());
    if let Some(uri) = log {
        eprintln!(
            "{method} {uri} {} {}ms",
            resp.status().as_u16(),
            t0.elapsed().as_millis()
        );
    }
    resp
}

/// A GET's `?callback=` when `[chttpd] allow_jsonp` is on: the name, or 400 for one that is not
/// letters, digits and `._[]` (`couch_httpd:validate_callback/1`).
fn jsonp_callback(couch: &Couch, request: &Request) -> Option<Result<String, ApiError>> {
    if request.method() != axum::http::Method::GET {
        return None;
    }
    let query = request.uri().query()?.as_bytes();
    let cb = form_urlencoded::parse(query)
        .find(|(k, _)| k == "callback")
        .map(|(_, v)| v.into_owned())?;
    // endless feeds are not wrapped
    if form_urlencoded::parse(query).any(|(k, v)| k == "feed" && (v == "continuous" || v == "eventsource")) {
        return None;
    }
    if !node::hot(couch).allow_jsonp {
        return None;
    }
    let ok = cb
        .bytes()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'[' | b']'));
    Some(if ok {
        Ok(cb)
    } else {
        Err(ApiError::bad_request("invalid_callback"))
    })
}

/// A JSON response as `/* CouchDB */callback(...);` (`application/javascript`).
async fn wrap_jsonp(resp: Response, cb: &str) -> Response {
    use axum::http::header::{CONTENT_LENGTH, CONTENT_TYPE};
    let is_json = resp
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|t| t.starts_with("application/json"));
    if !is_json || cb.is_empty() {
        return resp;
    }
    let (mut parts, body) = resp.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, usize::MAX).await else {
        return Response::from_parts(parts, Body::empty());
    };
    let mut out = Vec::with_capacity(bytes.len() + cb.len() + 16);
    out.extend_from_slice(b"/* CouchDB */");
    out.extend_from_slice(cb.as_bytes());
    out.push(b'(');
    out.extend_from_slice(bytes.strip_suffix(b"\n").unwrap_or(&bytes));
    out.extend_from_slice(b");\n");
    parts.headers.remove(CONTENT_LENGTH);
    parts.headers.insert(
        CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/javascript"),
    );
    Response::from_parts(parts, Body::from(out))
}

/// The client's `X-Couch-Request-ID`, or a new one (10 hex digits, as chttpd makes them).
fn request_id(headers: &axum::http::HeaderMap) -> axum::http::HeaderValue {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    if let Some(v) = headers.get("x-couch-request-id") {
        return v.clone();
    }
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let x = (t ^ n.wrapping_mul(0x9E37_79B9_7F4A_7C15)) & 0xff_ffff_ffff;
    axum::http::HeaderValue::from_str(&format!("{x:010x}")).expect("hex")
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
    // a call from another node of the cluster: signed, not authenticated as a user
    if let Some(op) = parts.uri.path().strip_prefix("/_cluster/rpc/") {
        if parts.method != axum::http::Method::POST {
            return Err(ApiError::method_not_allowed("POST"));
        }
        let op = op.to_string();
        let body = axum::body::to_bytes(Body::new(body), usize::MAX)
            .await
            .map_err(|_| ApiError::bad_request("an unreadable body"))?;
        return Ok(cluster::rpc(couch, op, &parts.headers, body).await);
    }
    // Fauxton's files: public, as the page itself asks for a login
    if let Some(r) = utils::serve(&couch, &parts.method, parts.uri.path(), &parts.headers) {
        return r;
    }
    let hot = node::hot(&couch);
    let limit = hot.max_request.unwrap_or(couch.config.max_http_request_size);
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
    // `X-HTTP-Method-Override` on a POST (chttpd:handle_request_int/1)
    let method = match parts
        .headers
        .get("x-http-method-override")
        .and_then(|v| v.to_str().ok())
    {
        Some(m)
            if parts.method == axum::http::Method::POST
                && ["GET", "HEAD", "POST", "PUT", "DELETE", "TRACE", "CONNECT", "COPY"].contains(&m) =>
        {
            axum::http::Method::from_bytes(m.as_bytes()).unwrap_or(parts.method)
        }
        _ => parts.method,
    };
    let req = Req {
        method,
        path: {
            let mut p = split_path(parts.uri.path(), hot.decode_plus);
            // under /{db}/_tree/, a trailing / names a folder
            if (p.get(1).is_some_and(|s| s == "_tree") || p.get(2).is_some_and(|s| s == "_raw"))
                && parts.uri.path().ends_with('/')
            {
                p.push(String::new());
            }
            p
        },
        query,
        headers: parts.headers,
        body,
        user: Default::default(),
        max_inline: None,
    };
    let mut req = req;
    let internal = as_user.is_some();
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
    if internal {
        // the replicator's own reads count as replication
        req.headers
            .insert(usage::INTERNAL, axum::http::HeaderValue::from_static("1"));
    }
    req.max_inline = util::max_inline(&couch, &req);
    let seen = if couch.usage.enabled() { usage::seen(&req) } else { None };
    let usage = couch.usage.clone();
    let r = route(couch, req, via).await;
    if let (Some(seen), Ok(resp)) = (seen, &r) {
        let len = resp
            .headers()
            .get(axum::http::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse().ok())
            .or_else(|| axum::body::HttpBody::size_hint(resp.body()).exact());
        seen.record(&usage, resp.status().as_u16(), len);
    }
    r
}

/// Answers an authenticated request.
async fn route(couch: Arc<Couch>, req: Req, via: auth::Via) -> Result<Response, ApiError> {
    if let [first] = req.path.as_slice() {
        if first == "_replicate" {
            return replicate::replicate(couch, req).await;
        }
        if first == "_db_updates" {
            return changes::db_updates(couch, req).await;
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
                access::check_member(&c, &h, &r)?;
                access::check_users_listing(&c, &h, &r)
            })
            .await
            .map_err(|e| ApiError::new(500, "internal_server_error", e.to_string()))??;
            return changes::changes(couch, db, req).await;
        }
    }
    // on a multi-thread runtime the request runs on this worker (its other tasks move to
    // another), saving the hand-off to the blocking pool and back
    if tokio::runtime::Handle::current().runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
        return tokio::task::block_in_place(|| api::dispatch(&couch, req));
    }
    tokio::task::spawn_blocking(move || api::dispatch(&couch, req))
        .await
        .map_err(|e| ApiError::new(500, "internal_server_error", e.to_string()))?
}
