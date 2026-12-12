//! lounge-db: the database engine, CouchDB's `couch_db` and `couch_db_updater` over
//! lounge-storage: documents and their revision trees, interactive and replicated updates,
//! update sequences, and reads of any stored revision.

pub mod atts;
mod batch;
mod db;
pub mod doc;
pub mod info;
pub mod jdata;
mod maint;
mod reads;
pub mod sizes;
pub mod time;

pub use atts::{Att, AttCompression, AttData, RawFields, StoredAtt};
pub use db::{
    Database, DbInfo, DocMembers, DocText, NoValidation, OpenOptions, UpdateOptions, Validator, DEFAULT_REVS_LIMIT,
};
pub use doc::{validate_doc_id, Doc, DocTimes, Revs};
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
    /// A design document that cannot be used (`invalid_design_doc`).
    #[error("invalid_design_doc: {0}")]
    InvalidDesignDoc(String),
    #[error("bad_request: Invalid rev format")]
    InvalidRev,
    /// Rejected by a validation function (`{"forbidden": ...}`) or by access rules.
    #[error("forbidden: {0}")]
    Forbidden(String),
    /// A validation function's `{"unauthorized": ...}`.
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    #[error("conflict: Document update conflict.")]
    Conflict,
    /// A stub names an attachment the parent revision does not have.
    #[error("missing_stub: {0}")]
    MissingStub(String),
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
    /// The node holding a shard did not answer (a database of shards on several nodes).
    #[error("unavailable: {0}")]
    Unavailable(String),
    /// An error of another kind, as another node answered it (a view's `os_process_error`...).
    #[error("{error}: {reason}")]
    Other {
        status: u16,
        error: &'static str,
        reason: String,
    },
}

/// An error name kept for the life of the process (there are few).
fn intern(name: &str) -> &'static str {
    use std::collections::HashSet;
    use std::sync::{Mutex, OnceLock};
    static NAMES: OnceLock<Mutex<HashSet<&'static str>>> = OnceLock::new();
    let mut set = NAMES
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if let Some(n) = set.get(name) {
        return n;
    }
    let n: &'static str = Box::leak(name.to_string().into_boxed_str());
    set.insert(n);
    n
}

impl From<lounge_storage::Error> for Error {
    fn from(e: lounge_storage::Error) -> Self {
        Error::Storage(std::sync::Arc::new(e))
    }
}

impl From<lounge_blobstore::Error> for Error {
    fn from(e: lounge_blobstore::Error) -> Self {
        match e {
            lounge_blobstore::Error::Storage(s) => s.into(),
            lounge_blobstore::Error::Corrupt(m) => Error::Corrupt(m),
        }
    }
}

impl Error {
    /// CouchDB's `error` member.
    pub fn error(&self) -> &'static str {
        match self {
            Error::BadRequest(_) | Error::InvalidRev => "bad_request",
            Error::IllegalDocId(_) => "illegal_docid",
            Error::DocValidation(_) => "doc_validation",
            Error::InvalidDesignDoc(_) => "invalid_design_doc",
            Error::Conflict => "conflict",
            Error::Forbidden(_) => "forbidden",
            Error::Unauthorized(_) => "unauthorized",
            Error::MissingStub(_) => "missing_stub",
            Error::NotFound(_) => "not_found",
            Error::Aborted => "aborted",
            Error::Corrupt(_) | Error::Storage(_) => "internal_server_error",
            Error::Unavailable(_) => "unavailable",
            Error::Other { error, .. } => error,
        }
    }

    /// [`Error::from_parts`], an error of another kind keeping its status.
    pub fn from_parts_status(status: u16, error: &str, reason: &str) -> Error {
        match Error::from_parts(error, reason) {
            Error::Corrupt(r) if error != "internal_server_error" && error != "corrupt" => Error::Other {
                status: if (400..600).contains(&status) { status } else { 500 },
                error: intern(error),
                reason: r,
            },
            e => e,
        }
    }

    /// The error of a name and a reason, as [`Error::error`] and [`Error::reason`] give them
    /// (an error sent by another node).
    pub fn from_parts(error: &str, reason: &str) -> Error {
        let r = reason.to_string();
        match error {
            "bad_request" if reason == "Invalid rev format" => Error::InvalidRev,
            "bad_request" => Error::BadRequest(r),
            "illegal_docid" => Error::IllegalDocId(r),
            "doc_validation" => Error::DocValidation(r),
            "invalid_design_doc" => Error::InvalidDesignDoc(r),
            "conflict" => Error::Conflict,
            "forbidden" => Error::Forbidden(r),
            "unauthorized" => Error::Unauthorized(r),
            "missing_stub" => Error::MissingStub(r),
            "not_found" => Error::NotFound(if reason == "deleted" { "deleted" } else { "missing" }),
            "aborted" => Error::Aborted,
            "unavailable" => Error::Unavailable(r),
            _ => Error::Corrupt(r),
        }
    }

    /// CouchDB's `reason` member.
    pub fn reason(&self) -> String {
        match self {
            Error::BadRequest(m)
            | Error::IllegalDocId(m)
            | Error::DocValidation(m)
            | Error::InvalidDesignDoc(m)
            | Error::Corrupt(m)
            | Error::Forbidden(m)
            | Error::Unauthorized(m)
            | Error::MissingStub(m) => m.clone(),
            Error::InvalidRev => "Invalid rev format".into(),
            Error::Conflict => "Document update conflict.".into(),
            Error::NotFound(r) => (*r).into(),
            Error::Aborted => "Aborted".into(),
            Error::Storage(e) => e.to_string(),
            Error::Unavailable(m) => m.clone(),
            Error::Other { reason, .. } => reason.clone(),
        }
    }

    /// An error about one document (reported in its result), not one of the database.
    pub fn is_document_error(&self) -> bool {
        !matches!(self, Error::Corrupt(_) | Error::Storage(_) | Error::Unavailable(_))
    }

    /// The HTTP status.
    pub fn status(&self) -> u16 {
        match self {
            Error::BadRequest(_)
            | Error::InvalidRev
            | Error::IllegalDocId(_)
            | Error::DocValidation(_)
            | Error::InvalidDesignDoc(_) => 400,
            Error::Conflict => 409,
            Error::Forbidden(_) => 403,
            Error::Unauthorized(_) => 401,
            Error::MissingStub(_) => 412,
            Error::NotFound(_) => 404,
            Error::Aborted => 417,
            Error::Corrupt(_) | Error::Storage(_) => 500,
            Error::Unavailable(_) => 503,
            Error::Other { status, .. } => *status,
        }
    }
}
