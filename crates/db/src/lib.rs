//! lounge-db: the database engine, CouchDB's `couch_db` and `couch_db_updater` over
//! lounge-storage: documents and their revision trees, interactive and replicated updates,
//! update sequences, and reads of any stored revision.

mod db;
pub mod doc;
pub mod info;
mod maint;
mod reads;

pub use db::{Database, DbInfo, OpenOptions, UpdateOptions, DEFAULT_REVS_LIMIT};
pub use doc::{validate_doc_id, Doc, Revs};
pub use info::{FullDocInfo, Leaf, RevValue};
pub use maint::PurgeInfo;
pub use reads::{AllDocs, AllDocsQuery, Change, ChangesStyle, DocRow, OpenRevs, RevsDiff};

/// An error, with the `error` and `reason` CouchDB would report and its HTTP status.
#[derive(Debug, Clone, thiserror::Error)]
pub enum Error {
    #[error("bad_request: {0}")]
    BadRequest(String),
    #[error("illegal_docid: {0}")]
    IllegalDocId(String),
    #[error("doc_validation: {0}")]
    DocValidation(String),
    #[error("bad_request: Invalid rev format")]
    InvalidRev,
    #[error("conflict: Document update conflict.")]
    Conflict,
    /// `missing` or `deleted`.
    #[error("not_found: {0}")]
    NotFound(&'static str),
    /// all_or_nothing: not applied because another document was rejected.
    #[error("aborted")]
    Aborted,
    #[error("corrupt: {0}")]
    Corrupt(String),
    #[error("{0}")]
    Storage(std::sync::Arc<lounge_storage::Error>),
}

impl From<lounge_storage::Error> for Error {
    fn from(e: lounge_storage::Error) -> Self {
        Error::Storage(std::sync::Arc::new(e))
    }
}

impl Error {
    /// CouchDB's `error` member.
    pub fn error(&self) -> &'static str {
        match self {
            Error::BadRequest(_) | Error::InvalidRev => "bad_request",
            Error::IllegalDocId(_) => "illegal_docid",
            Error::DocValidation(_) => "doc_validation",
            Error::Conflict => "conflict",
            Error::NotFound(_) => "not_found",
            Error::Aborted => "aborted",
            Error::Corrupt(_) | Error::Storage(_) => "internal_server_error",
        }
    }

    /// CouchDB's `reason` member.
    pub fn reason(&self) -> String {
        match self {
            Error::BadRequest(m) | Error::IllegalDocId(m) | Error::DocValidation(m) | Error::Corrupt(m) => m.clone(),
            Error::InvalidRev => "Invalid rev format".into(),
            Error::Conflict => "Document update conflict.".into(),
            Error::NotFound(r) => (*r).into(),
            Error::Aborted => "Aborted".into(),
            Error::Storage(e) => e.to_string(),
        }
    }

    /// The HTTP status.
    pub fn status(&self) -> u16 {
        match self {
            Error::BadRequest(_) | Error::InvalidRev | Error::IllegalDocId(_) | Error::DocValidation(_) => 400,
            Error::Conflict => 409,
            Error::NotFound(_) => 404,
            Error::Aborted => 417,
            Error::Corrupt(_) | Error::Storage(_) => 500,
        }
    }
}
