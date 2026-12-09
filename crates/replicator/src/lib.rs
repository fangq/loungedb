//! lounge-replicator: CouchDB's replication protocol, as a client (`couch_replicator`).
//!
//! A replication reads the source's `_changes`, asks the target which revisions it lacks
//! (`_revs_diff`), fetches those with their history and attachments (`_bulk_get`, or
//! `open_revs` when the source has no `_bulk_get`), and writes them as replicated edits
//! (`_bulk_docs` with `new_edits: false`). Progress is checkpointed in `_local/<rep id>` on
//! both sides, so a restarted replication resumes where both agree.
//!
//! Endpoints speak HTTP through a [`Transport`]: [`Remote`] for URLs, or whatever the server
//! gives for its own databases (it calls its router in-process).

use std::future::Future;
use std::pin::Pin;

use base64::Engine;
use serde_json::Value;

mod job;
mod scheduler;

pub use job::{http_date, iso8601, replication_id, run, Progress, RepError, Spec, Stats};
pub use scheduler::{Done, JobInfo, JobState, Scheduler, Start};

/// A response: status and body.
#[derive(Clone, Debug)]
pub struct Response {
    pub status: u16,
    pub body: Vec<u8>,
}

impl Response {
    pub fn json(&self) -> Result<Value, RepError> {
        serde_json::from_slice(&self.body).map_err(|e| RepError::Protocol(format!("bad JSON: {e}")))
    }

    pub fn ok(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Sends requests to one database. `path` is relative to the database (`""` for the database
/// itself, else starting with `/`), with its query string.
pub trait Transport: Send + Sync {
    fn request<'a>(
        &'a self,
        method: &'a str,
        path: &'a str,
        body: Option<Vec<u8>>,
    ) -> BoxFuture<'a, Result<Response, RepError>>;

    /// A request with headers of its own (they replace the defaults of the same name).
    /// Transports that cannot send them send the plain request.
    fn request_with<'a>(
        &'a self,
        method: &'a str,
        path: &'a str,
        headers: Vec<(String, String)>,
        body: Option<Vec<u8>>,
    ) -> BoxFuture<'a, Result<Response, RepError>> {
        let _ = headers;
        self.request(method, path, body)
    }

    /// How the endpoint shows in ids and task lists (a URL without credentials, or a name).
    fn display(&self) -> String;
}

/// A database on another server.
pub struct Remote {
    client: reqwest::Client,
    /// The database URL, without credentials or a trailing slash.
    url: String,
    headers: Vec<(String, String)>,
}

fn encode_seg(s: &str) -> String {
    percent_encoding::utf8_percent_encode(s, percent_encoding::NON_ALPHANUMERIC).to_string()
}

impl Remote {
    /// An endpoint from a replication document's `source` or `target`: a URL string (with
    /// optional `user:password@`), or `{"url", "headers", "auth": {"basic": {...}}}`.
    pub fn from_json(client: reqwest::Client, v: &Value) -> Result<Remote, RepError> {
        let (url, mut headers) = match v {
            Value::String(u) => (u.clone(), Vec::new()),
            Value::Object(o) => {
                let url = o
                    .get("url")
                    .and_then(Value::as_str)
                    .ok_or_else(|| RepError::Bad("an endpoint object needs a url".into()))?;
                let mut h = Vec::new();
                if let Some(Value::Object(hs)) = o.get("headers") {
                    for (k, v) in hs {
                        if let Some(v) = v.as_str() {
                            h.push((k.clone(), v.to_string()));
                        }
                    }
                }
                if let Some(b) = o.get("auth").and_then(|a| a.get("basic")) {
                    let user = b.get("username").and_then(Value::as_str).unwrap_or_default();
                    let pass = b.get("password").and_then(Value::as_str).unwrap_or_default();
                    h.push(("authorization".into(), basic(user, pass)));
                }
                (url.to_string(), h)
            }
            _ => return Err(RepError::Bad("an endpoint is a URL or an object".into())),
        };
        let mut parsed = reqwest::Url::parse(&url).map_err(|e| RepError::Bad(format!("bad URL {url}: {e}")))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(RepError::Bad(format!("unsupported URL scheme in {url}")));
        }
        if !parsed.username().is_empty() {
            let user = percent_encoding::percent_decode_str(parsed.username())
                .decode_utf8_lossy()
                .to_string();
            let pass = percent_encoding::percent_decode_str(parsed.password().unwrap_or(""))
                .decode_utf8_lossy()
                .to_string();
            if !headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("authorization")) {
                headers.push(("authorization".into(), basic(&user, &pass)));
            }
            let _ = parsed.set_username("");
            let _ = parsed.set_password(None);
        }
        let url = parsed.as_str().trim_end_matches('/').to_string();
        Ok(Remote { client, url, headers })
    }

    /// A client for remote endpoints.
    pub fn client() -> reqwest::Client {
        reqwest::Client::builder()
            .tcp_nodelay(true)
            .connect_timeout(std::time::Duration::from_secs(30))
            .build()
            .expect("an HTTP client")
    }
}

fn basic(user: &str, pass: &str) -> String {
    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"))
    )
}

impl Transport for Remote {
    fn request<'a>(
        &'a self,
        method: &'a str,
        path: &'a str,
        body: Option<Vec<u8>>,
    ) -> BoxFuture<'a, Result<Response, RepError>> {
        self.request_with(method, path, Vec::new(), body)
    }

    fn request_with<'a>(
        &'a self,
        method: &'a str,
        path: &'a str,
        extra: Vec<(String, String)>,
        body: Option<Vec<u8>>,
    ) -> BoxFuture<'a, Result<Response, RepError>> {
        Box::pin(async move {
            let m = reqwest::Method::from_bytes(method.as_bytes()).map_err(|e| RepError::Bad(e.to_string()))?;
            let has = |n: &str| extra.iter().any(|(k, _)| k.eq_ignore_ascii_case(n));
            let mut rb = self.client.request(m, format!("{}{path}", self.url));
            if !has("accept") {
                rb = rb.header("accept", "application/json");
            }
            for (k, v) in self.headers.iter().chain(extra.iter()) {
                rb = rb.header(k, v);
            }
            if let Some(b) = body {
                if !has("content-type") {
                    rb = rb.header("content-type", "application/json");
                }
                rb = rb.body(b);
            }
            let resp = rb.send().await.map_err(|e| RepError::Http(e.to_string()))?;
            let status = resp.status().as_u16();
            let body = resp.bytes().await.map_err(|e| RepError::Http(e.to_string()))?.to_vec();
            Ok(Response { status, body })
        })
    }

    fn display(&self) -> String {
        format!("{}/", self.url)
    }
}

/// An attachment of a document as a path (`/{doc}/{name}`).
pub fn att_path(id: &str, name: &str) -> String {
    format!("{}/{}", doc_path(id), encode_seg(name))
}

/// A document id as a path segment (`_design/` and `_local/` keep their slash).
pub fn doc_path(id: &str) -> String {
    for p in ["_design/", "_local/"] {
        if let Some(rest) = id.strip_prefix(p) {
            return format!("/{p}{}", encode_seg(rest));
        }
    }
    format!("/{}", encode_seg(id))
}

/// A query string value.
pub fn query_value(s: &str) -> String {
    encode_seg(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_urls() {
        let c = Remote::client();
        let r = Remote::from_json(c.clone(), &Value::String("http://u:p%40ss@h:5984/db/".into())).unwrap();
        assert_eq!(r.display(), "http://h:5984/db/");
        assert_eq!(r.headers, vec![("authorization".to_string(), basic("u", "p@ss"))]);
        let r = Remote::from_json(
            c.clone(),
            &serde_json::json!({"url": "https://h/db", "headers": {"x-a": "1"},
                                "auth": {"basic": {"username": "a", "password": "b"}}}),
        )
        .unwrap();
        assert_eq!(r.url, "https://h/db");
        assert_eq!(r.headers.len(), 2);
        assert!(Remote::from_json(c.clone(), &Value::String("ftp://h/db".into())).is_err());
        assert!(Remote::from_json(c.clone(), &Value::String("nope".into())).is_err());
        assert!(Remote::from_json(c.clone(), &serde_json::json!({"x": 1})).is_err());
        assert!(Remote::from_json(c, &serde_json::json!(3)).is_err());
    }

    #[test]
    fn paths() {
        assert_eq!(doc_path("a b"), "/a%20b");
        assert_eq!(doc_path("_design/x/y"), "/_design/x%2Fy");
        assert_eq!(doc_path("_local/z"), "/_local/z");
        assert_eq!(query_value("[\"1-a\"]"), "%5B%221%2Da%22%5D");
    }
}
