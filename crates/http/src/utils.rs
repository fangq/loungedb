//! `/_utils`: Fauxton, CouchDB's web interface, served from a directory of static files
//! (`chttpd_misc:handle_utils_dir_req/2`), and `/favicon.ico` from it.
//!
//! The directory: `COUCHDB_FAUXTON_DOCROOT` (as CouchDB reads it), else `[chttpd] docroot`,
//! else `share/www` in the working directory or beside the binary (`../share/www`,
//! `../../share/www`: a build in the repository's `target/`). `scripts/build-fauxton.sh`
//! builds Fauxton into `share/www`.

use std::path::{Component, Path, PathBuf};

use axum::body::Body;
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::Response;

use crate::couch::Couch;
use crate::util::ApiError;

/// CouchDB's default `[csp] utils_header_value`.
const CSP: &str = "child-src 'self' data: blob:; default-src 'self'; img-src 'self' data:; font-src 'self'; \
                   script-src 'self' 'unsafe-eval'; style-src 'self' 'unsafe-inline'; frame-src https://blog.couchdb.org;";

/// Where Fauxton's files are, if anywhere.
fn docroot(couch: &Couch) -> Option<PathBuf> {
    if let Some(d) = std::env::var_os("COUCHDB_FAUXTON_DOCROOT").filter(|d| !d.is_empty()) {
        return Some(PathBuf::from(d));
    }
    if let Some(d) = crate::node::setting(couch, "chttpd", "docroot").filter(|d| !d.trim().is_empty()) {
        return Some(PathBuf::from(d.trim()));
    }
    let mut candidates = vec![PathBuf::from("share/www")];
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            candidates.push(dir.join("../share/www"));
            candidates.push(dir.join("../../share/www"));
        }
    }
    candidates.into_iter().find(|d| d.join("index.html").is_file())
}

fn mime(p: &Path) -> &'static str {
    match p.extension().and_then(|e| e.to_str()).unwrap_or_default() {
        "html" | "htm" => "text/html",
        "js" | "mjs" => "application/javascript",
        "css" => "text/css",
        "json" | "map" => "application/json",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "gif" => "image/gif",
        "jpg" | "jpeg" => "image/jpeg",
        "ico" => "image/x-icon",
        "woff" => "font/woff",
        "woff2" => "font/woff2",
        "ttf" => "font/ttf",
        "eot" => "application/vnd.ms-fontobject",
        "otf" => "font/otf",
        "txt" => "text/plain",
        _ => "application/octet-stream",
    }
}

fn http_date(t: std::time::SystemTime) -> String {
    let secs = t.duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs());
    lounge_replicator::http_date(secs)
}

/// The answer to `/_utils`, `/_utils/...` and `/favicon.ico` (the path as sent); `None` for
/// any other path.
pub fn serve(
    couch: &Couch,
    method: &Method,
    raw_path: &str,
    headers: &HeaderMap,
) -> Option<Result<Response, ApiError>> {
    let (rel, favicon) = if raw_path == "/favicon.ico" {
        ("favicon.ico".to_string(), true)
    } else if raw_path == "/_utils" {
        // `/_utils` → `/_utils/`, as CouchDB redirects
        if !matches!(*method, Method::GET | Method::HEAD) {
            return Some(Err(ApiError::method_not_allowed("GET,HEAD")));
        }
        let mut r = Response::new(Body::empty());
        *r.status_mut() = StatusCode::MOVED_PERMANENTLY;
        r.headers_mut()
            .insert(header::LOCATION, HeaderValue::from_static("/_utils/"));
        r.headers_mut().insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("private, must-revalidate"),
        );
        return Some(Ok(r));
    } else {
        let rest = raw_path.strip_prefix("/_utils/")?;
        let rest = percent_encoding::percent_decode_str(rest)
            .decode_utf8_lossy()
            .into_owned();
        (
            if rest.is_empty() {
                "index.html".to_string()
            } else {
                rest
            },
            false,
        )
    };
    if !matches!(*method, Method::GET | Method::HEAD) {
        return Some(Err(ApiError::method_not_allowed("GET,HEAD")));
    }
    let Some(root) = docroot(couch) else {
        return Some(Err(ApiError::not_found(
            "Fauxton is not installed here (scripts/build-fauxton.sh builds it into share/www)",
        )));
    };
    // within the directory only
    let rel_path = Path::new(&rel);
    if rel_path.components().any(|c| !matches!(c, Component::Normal(_))) {
        return Some(Err(ApiError::not_found("missing")));
    }
    let mut path = root.join(rel_path);
    if path.is_dir() {
        path = path.join("index.html");
    }
    let Ok(meta) = std::fs::metadata(&path) else {
        return Some(Err(ApiError::not_found("missing")));
    };
    let modified = meta.modified().ok().map(http_date);
    let mut r = if modified.is_some()
        && headers.get(header::IF_MODIFIED_SINCE).and_then(|v| v.to_str().ok()) == modified.as_deref()
    {
        crate::util::not_modified(mime(&path))
    } else {
        let data = match std::fs::read(&path) {
            Ok(d) => d,
            Err(_) => return Some(Err(ApiError::not_found("missing"))),
        };
        let mut r = Response::new(Body::from(if *method == Method::HEAD { Vec::new() } else { data }));
        r.headers_mut()
            .insert(header::CONTENT_TYPE, HeaderValue::from_static(mime(&path)));
        r
    };
    let h = r.headers_mut();
    if let Some(m) = modified.and_then(|m| HeaderValue::from_str(&m).ok()) {
        h.insert(header::LAST_MODIFIED, m);
    }
    if favicon {
        h.insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("public, max-age=31536000"),
        );
    } else {
        h.insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("private, must-revalidate"),
        );
        // `[csp] utils_enable` (on by default) and `utils_header_value`
        if crate::node::setting(couch, "csp", "utils_enable").as_deref() != Some("false") {
            let v = crate::node::setting(couch, "csp", "utils_header_value").unwrap_or_else(|| CSP.into());
            if let Ok(v) = HeaderValue::from_str(&v) {
                h.insert(header::CONTENT_SECURITY_POLICY, v);
            }
        }
    }
    Some(Ok(r))
}
