//! Documents as clients send and receive them: CouchDB's `couch_doc:from_json_obj/1`
//! (`transfer_fields`) and `to_json_obj/2`.

use lounge_jvalue::{JValue, Object};
use lounge_revtree::{Rev, RevId};

use crate::atts::{atts_from_json, Att};
use crate::Error;

/// A document's revision history as given: the position of its newest revision and the ids,
/// newest first (`_revisions`, or just `_rev`). `start == 0` with no ids: a new document.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Revs {
    pub start: u64,
    pub ids: Vec<RevId>,
}

impl Revs {
    /// The newest revision, if any.
    pub fn rev(&self) -> Option<Rev> {
        self.ids.first().map(|id| Rev::new(self.start, id.clone()))
    }
}

/// A document.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Doc {
    pub id: String,
    pub revs: Revs,
    pub deleted: bool,
    /// The fields, without the special ones CouchDB keeps apart (`_id`, `_rev`, `_deleted`, ...).
    pub body: Object,
    /// `_attachments`, in the order given.
    pub atts: Vec<Att>,
    /// `_times` as given (LoungeDB): when the document was created and this revision written
    /// (ms since 1970, 0 unknown). Kept for replicated revisions (`new_edits=false`); a new
    /// edit is timed when it is written.
    pub times: Option<DocTimes>,
}

/// When a document was created and a revision of it written (ms since 1970; 0: unknown).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DocTimes {
    pub created: u64,
    pub modified: u64,
}

impl DocTimes {
    /// `{"created": "2026-...Z", "modified": ...}`, null for an unknown time.
    pub fn to_json(&self) -> JValue {
        let t = |ms: u64| {
            if ms == 0 {
                JValue::Null
            } else {
                JValue::Str(crate::time::iso(ms).into())
            }
        };
        let mut o = Object::new();
        o.insert("created".into(), t(self.created));
        o.insert("modified".into(), t(self.modified));
        JValue::Object(o)
    }

    /// `_times` from a document: an object of ISO 8601 times (or nulls).
    pub fn from_json(v: &JValue) -> Result<DocTimes, Error> {
        let bad = || Error::DocValidation("Bad special document member: _times".into());
        let JValue::Object(o) = v else { return Err(bad()) };
        let t = |k: &str| match o.get(k) {
            None | Some(JValue::Null) => Ok(0),
            Some(JValue::Str(s)) => crate::time::parse(s).ok_or_else(bad),
            Some(_) => Err(bad()),
        };
        Ok(DocTimes {
            created: t("created")?,
            modified: t("modified")?,
        })
    }
}

/// `couch_doc:validate_docid/1`.
pub fn validate_doc_id(id: &str) -> Result<(), Error> {
    let bad = |m: &str| Err(Error::IllegalDocId(m.into()));
    match id {
        "" => bad("Document id must not be empty"),
        "_design/" => bad("Illegal document id `_design/`"),
        "_local/" => bad("Illegal document id `_local/`"),
        _ if id.starts_with("_design/") || id.starts_with("_local/") => Ok(()),
        _ if id.starts_with('_') => bad("Only reserved document ids may start with underscore."),
        _ => Ok(()),
    }
}

/// Special members that are kept in the body (per-document access, replicator state).
const KEPT_SPECIALS: [&str; 6] = [
    "_access",
    "_replication_state",
    "_replication_state_time",
    "_replication_state_reason",
    "_replication_id",
    "_replication_stats",
];

/// Special members that are accepted and ignored.
const IGNORED_SPECIALS: [&str; 4] = ["_revs_info", "_local_seq", "_conflicts", "_deleted_conflicts"];

impl Doc {
    /// A document from its JSON object, as `couch_doc:from_json_obj/1` reads it. The id may be
    /// absent (empty): the caller assigns one or rejects the document.
    pub fn from_json(v: JValue) -> Result<Doc, Error> {
        let JValue::Object(members) = v else {
            return Err(Error::BadRequest("Document must be a JSON object".into()));
        };
        let mut doc = Doc::default();
        let mut have_revisions = false;
        for (k, v) in members {
            match &*k {
                "_id" => {
                    let JValue::Str(id) = v else {
                        return Err(Error::IllegalDocId("Document id must be a string".into()));
                    };
                    validate_doc_id(&id)?;
                    doc.id = id.into();
                }
                "_rev" => {
                    // a _rev after _revisions is ignored
                    if !have_revisions && doc.revs.ids.is_empty() {
                        let JValue::Str(r) = v else {
                            return Err(Error::InvalidRev);
                        };
                        let rev = Rev::parse(&r).map_err(|_| Error::InvalidRev)?;
                        doc.revs = Revs {
                            start: rev.pos,
                            ids: vec![rev.id],
                        };
                    }
                }
                "_revisions" => {
                    doc.revs = parse_revisions(&v)?;
                    have_revisions = true;
                }
                "_deleted" => match v {
                    JValue::Bool(b) => doc.deleted = b,
                    _ => return Err(Error::DocValidation("Bad special document member: _deleted".into())),
                },
                "_attachments" => doc.atts = atts_from_json(&v)?,
                "_times" => doc.times = Some(DocTimes::from_json(&v)?),
                s if IGNORED_SPECIALS.contains(&s) => {}
                s if KEPT_SPECIALS.contains(&s) => {
                    doc.body.insert(k, v);
                }
                s if s.starts_with('_') => {
                    return Err(Error::DocValidation(format!("Bad special document member: {s}")));
                }
                _ => {
                    doc.body.insert(k, v);
                }
            }
        }
        Ok(doc)
    }

    /// The newest revision, if any.
    pub fn rev(&self) -> Option<Rev> {
        self.revs.rev()
    }

    /// `_id`, `_rev`, the fields, and `_deleted` when deleted (`couch_doc:to_json_obj/2` before
    /// the optional members, which the caller appends).
    /// [`Doc::to_json`], the fields moved out rather than copied (the body is left empty).
    pub fn take_json(&mut self) -> Object {
        let body = std::mem::take(&mut self.body);
        let mut o = Object::with_capacity(body.len() + 3);
        o.insert("_id".into(), JValue::Str(self.id.as_str().into()));
        if let Some(rev) = self.rev() {
            o.insert("_rev".into(), JValue::Str(rev.to_string().into()));
        }
        o.extend(body);
        if self.deleted {
            o.insert("_deleted".into(), JValue::Bool(true));
        }
        o
    }

    pub fn to_json(&self) -> Object {
        let mut o = Object::with_capacity(self.body.len() + 3);
        o.insert("_id".into(), JValue::Str(self.id.as_str().into()));
        if let Some(rev) = self.rev() {
            o.insert("_rev".into(), JValue::Str(rev.to_string().into()));
        }
        for (k, v) in &self.body {
            o.insert(k.clone(), v.clone());
        }
        if self.deleted {
            o.insert("_deleted".into(), JValue::Bool(true));
        }
        o
    }
}

fn parse_revisions(v: &JValue) -> Result<Revs, Error> {
    let JValue::Object(p) = v else {
        return Err(Error::DocValidation("_revisions isn't an object.".into()));
    };
    let start = match p.get("start") {
        Some(JValue::Int(i)) if *i >= 0 => *i as u64,
        Some(JValue::UInt(u)) => *u,
        _ => return Err(Error::DocValidation("_revisions.start isn't an integer.".into())),
    };
    let Some(JValue::Array(ids)) = p.get("ids") else {
        return Err(Error::DocValidation("_revisions.ids isn't a array.".into()));
    };
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        let JValue::Str(s) = id else {
            return Err(Error::DocValidation("RevId isn't a string".into()));
        };
        out.push(Rev::parse_id(start, s).map_err(|_| Error::DocValidation("RevId isn't a valid hexadecimal".into()))?);
    }
    // CouchDB would fail later on these; say why now
    if out.is_empty() {
        return Err(Error::DocValidation("_revisions.ids is empty.".into()));
    }
    // _local documents have start 0 with one id: update_docs checks start against the ids
    Ok(Revs { start, ids: out })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn j(t: &str) -> JValue {
        serde_json::from_str::<serde_json::Value>(t).unwrap().into()
    }

    #[test]
    fn reads_special_members() {
        let d = Doc::from_json(j(r#"{"_id":"x","a":1,"_rev":"2-917fa2381192822767f010b95b45325b","_deleted":true,"_conflicts":[],"_access":["u"],"b":[2]}"#)).unwrap();
        assert_eq!(d.id, "x");
        assert_eq!(d.rev().unwrap().to_string(), "2-917fa2381192822767f010b95b45325b");
        assert!(d.deleted);
        let keys: Vec<&str> = d.body.keys().map(|k| &**k).collect();
        assert_eq!(keys, ["a", "_access", "b"]);
        let out = serde_json::Value::from(&JValue::Object(d.to_json()));
        assert_eq!(
            out.to_string(),
            r#"{"_id":"x","_rev":"2-917fa2381192822767f010b95b45325b","a":1,"_access":["u"],"b":[2],"_deleted":true}"#
        );
    }

    #[test]
    fn revisions_win_over_rev() {
        let d = Doc::from_json(j(r#"{"_revisions":{"start":3,"ids":["c","b","a"]},"_rev":"9-zzz"}"#)).unwrap();
        assert_eq!(d.revs.start, 3);
        assert_eq!(d.revs.ids.len(), 3);
        assert_eq!(d.rev().unwrap().to_string(), "3-c");
    }

    #[test]
    fn rejects_what_couchdb_rejects() {
        let cases = [
            ("[]", "bad_request"),
            (r#"{"_id":1}"#, "illegal_docid"),
            (r#"{"_id":""}"#, "illegal_docid"),
            (r#"{"_id":"_foo"}"#, "illegal_docid"),
            (r#"{"_id":"_design/"}"#, "illegal_docid"),
            (r#"{"_rev":"x"}"#, "bad_request"),
            (r#"{"_rev":5}"#, "bad_request"),
            (r#"{"_foo":1}"#, "doc_validation"),
            (r#"{"_deleted":"yes"}"#, "doc_validation"),
            (r#"{"_revisions":{"start":"1","ids":["a"]}}"#, "doc_validation"),
            (r#"{"_revisions":{"start":1,"ids":"a"}}"#, "doc_validation"),
            (r#"{"_revisions":{"start":1,"ids":[1]}}"#, "doc_validation"),
            (
                r#"{"_revisions":{"start":1,"ids":["zz7fa2381192822767f010b95b45325b"]}}"#,
                "doc_validation",
            ),
        ];
        for (t, err) in cases {
            assert_eq!(Doc::from_json(j(t)).unwrap_err().error(), err, "{t}");
        }
        for ok in [
            r#"{"_id":"_design/x"}"#,
            r#"{"_id":"_local/x"}"#,
            r#"{"_id":"a_b"}"#,
            "{}",
        ] {
            assert!(Doc::from_json(j(ok)).is_ok(), "{ok}");
        }
    }
}
