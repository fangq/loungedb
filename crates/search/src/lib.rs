//! lounge-search: full-text search, CouchDB's `_search` (dreyfus/Clouseau) and `_nouveau`
//! APIs, on tantivy in-process (CouchDB runs Lucene in a separate Java service).

pub mod analyzer;
pub mod compile;
pub mod engine;
pub mod mango;
pub mod query;
pub mod search;

#[derive(Debug, Clone, thiserror::Error)]
pub enum Error {
    #[error("bad_request: {0}")]
    BadRequest(String),
    #[error("not_found: {0}")]
    NotFound(String),
    #[error("{0}")]
    Internal(String),
    #[error("{0}")]
    Js(#[from] lounge_js::Error),
    #[error("{0}")]
    Db(#[from] lounge_db::Error),
}
