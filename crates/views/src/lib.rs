//! lounge-views: CouchDB views (`couch_mrview`): design document map/reduce functions, indexed
//! incrementally from a database's changes into a file of their own ([`files`]), and queried by
//! collation order.
//! Mango's json indexes are views of language "query".

pub mod files;
pub mod index;
pub mod query;
pub mod reduce;
pub mod remote;
pub mod shards;

pub mod builtin;
mod ddoc;
pub use ddoc::validate_ddoc;
pub use index::{
    cleanup, cleanup_with, field_path, field_value, info, info_shards, live_signatures, push_doc_id, Adapt, Map, Meta,
    ViewDef, ViewIndex, Workers, LAZY_MIN,
};
pub use query::{result_json, write_result_json, Row, RowFilter, Update, ViewQuery, ViewResult};
pub use reduce::Reduce;

#[derive(Debug, Clone, thiserror::Error)]
pub enum Error {
    #[error("bad_request: {0}")]
    BadRequest(String),
    #[error("not_found: {0}")]
    NotFound(String),
    /// A built-in reduce cannot reduce these values.
    #[error("{0}")]
    Reduce(String),
    #[error("{0}")]
    Js(#[from] lounge_js::Error),
    #[error("{0}")]
    Db(#[from] lounge_db::Error),
    #[error("corrupt: {0}")]
    Corrupt(String),
    /// A design document the views cannot use (`invalid_design_doc`).
    #[error("invalid_design_doc: {0}")]
    InvalidDdoc(String),
}

impl From<lounge_storage::Error> for Error {
    fn from(e: lounge_storage::Error) -> Self {
        Error::Db(e.into())
    }
}

impl Error {
    /// CouchDB's status, error and reason.
    pub fn parts(&self) -> (u16, String, String) {
        match self {
            Error::BadRequest(m) => (400, "query_parse_error".into(), m.clone()),
            Error::NotFound(m) => {
                let reason = m
                    .strip_prefix("missing_named_view: ")
                    .map_or(m.clone(), |_| "missing_named_view".into());
                (404, "not_found".into(), reason)
            }
            Error::Reduce(m) => (500, "builtin_reduce_error".into(), m.clone()),
            Error::Js(e) => (500, "os_process_error".into(), e.to_string()),
            Error::Db(e) => (e.status(), e.error().into(), e.reason()),
            Error::Corrupt(m) => (500, "internal_server_error".into(), m.clone()),
            Error::InvalidDdoc(m) => (400, "invalid_design_doc".into(), m.clone()),
        }
    }
}
