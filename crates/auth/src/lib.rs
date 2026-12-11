//! lounge-auth: who a request is and what it may do. Following CouchDB:
//!
//! - [`UserCtx`]: a name and roles (`_admin` for server admins), as the `userCtx` of
//!   validation functions and `/_session` sees it.
//! - [`password`]: the `_users` password schemes (`couch_passwords`): pbkdf2 with sha256 or
//!   sha1, the legacy `simple` sha1, and hashed admin passwords (`-pbkdf2:...`).
//! - [`users`]: the `_users` database rules (`couch_users_db`): hashing passwords on save,
//!   who may write and read which user document, and its validation function.
//! - [`Security`]: a database's `_security` object: its admins and members.
//! - [`DdocValidator`]: the design documents' `validate_doc_update` functions, run in QuickJS.

use std::cell::RefCell;
use std::collections::HashMap;

use lounge_db::{Doc, Error, Validator};
use lounge_js::{FnId, Js};
use lounge_jvalue::{JValue, Object};

pub mod jwt;
pub mod password;
pub mod users;

/// Who a request is.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UserCtx {
    /// `None`: anonymous.
    pub name: Option<String>,
    pub roles: Vec<String>,
}

impl UserCtx {
    /// A server admin (`""`: the anonymous admin of admin party).
    pub fn admin(name: &str) -> UserCtx {
        UserCtx {
            name: (!name.is_empty()).then(|| name.to_string()),
            roles: vec!["_admin".into()],
        }
    }

    pub fn is_admin(&self) -> bool {
        self.roles.iter().any(|r| r == "_admin")
    }

    /// `{"db": ..., "name": ..., "roles": [...]}`, the `userCtx` of validation functions.
    pub fn to_json(&self, db: Option<&str>) -> JValue {
        let mut o = Object::new();
        if let Some(db) = db {
            o.insert("db".into(), JValue::Str(db.into()));
        }
        o.insert(
            "name".into(),
            self.name.as_deref().map_or(JValue::Null, |n| JValue::Str(n.into())),
        );
        o.insert(
            "roles".into(),
            JValue::Array(self.roles.iter().map(|r| JValue::Str(r.as_str().into())).collect()),
        );
        JValue::Object(o)
    }
}

/// Names and roles, one half of a `_security` object.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Access {
    pub names: Vec<String>,
    pub roles: Vec<String>,
    /// Everyone, anonymous requests included (`"public": true`; LoungeDB's `readers` only).
    pub public: bool,
}

impl Access {
    fn from_json(v: Option<&JValue>, may_be_public: bool) -> Access {
        let list = |k: &str| -> Vec<String> {
            v.and_then(|v| v.get(k))
                .and_then(JValue::as_array)
                .map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect())
                .unwrap_or_default()
        };
        Access {
            names: list("names"),
            roles: list("roles"),
            public: may_be_public && matches!(v.and_then(|v| v.get("public")), Some(JValue::Bool(true))),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.names.is_empty() && self.roles.is_empty() && !self.public
    }

    fn admits(&self, u: &UserCtx) -> bool {
        self.public
            || u.name.as_ref().is_some_and(|n| self.names.contains(n))
            || u.roles.iter().any(|r| self.roles.contains(r))
    }
}

/// A database's `_security`: `couch_db:check_is_admin/1` and `check_is_member/1`.
///
/// LoungeDB adds `readers`: who may read but not write. With it, members are the writers
/// (they read too), and no members means only admins write, not everyone.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Security {
    pub admins: Access,
    pub members: Access,
    pub readers: Option<Access>,
}

impl Security {
    pub fn from_json(v: &JValue) -> Security {
        Security {
            admins: Access::from_json(v.get("admins"), false),
            members: Access::from_json(v.get("members"), false),
            readers: v.get("readers").map(|r| Access::from_json(Some(r), true)),
        }
    }

    /// Server admins, and the database's admins by name or role.
    pub fn is_admin(&self, u: &UserCtx) -> bool {
        u.is_admin() || self.admins.admits(u)
    }

    /// Who may read: admins; members, or everyone when there are no members (and no
    /// `readers`); and readers.
    pub fn is_member(&self, u: &UserCtx) -> bool {
        self.can_write(u) || self.readers.as_ref().is_some_and(|r| r.admits(u))
    }

    /// Who may write documents: admins; members, or everyone when there are no members and
    /// no `readers`.
    pub fn can_write(&self, u: &UserCtx) -> bool {
        self.is_admin(u) || (self.members.is_empty() && self.readers.is_none()) || self.members.admits(u)
    }

    /// [`Security::can_write`] as an error.
    pub fn check_write(&self, u: &UserCtx) -> Result<(), Error> {
        if self.can_write(u) {
            Ok(())
        } else if u.name.is_none() {
            Err(Error::Unauthorized(
                "This database is read-only for you: log in to write.".into(),
            ))
        } else {
            Err(Error::Forbidden(
                "You may read this database but not write to it.".into(),
            ))
        }
    }

    /// `check_is_admin` as an error: 401 for anonymous requests, 403 otherwise.
    pub fn check_admin(&self, u: &UserCtx) -> Result<(), Error> {
        if self.is_admin(u) {
            Ok(())
        } else if u.name.is_none() {
            Err(Error::Unauthorized("You are not a db or server admin.".into()))
        } else {
            Err(Error::Forbidden("You are not a db or server admin.".into()))
        }
    }

    /// `check_is_member` as an error.
    pub fn check_member(&self, u: &UserCtx) -> Result<(), Error> {
        if self.is_member(u) {
            Ok(())
        } else if u.name.is_none() {
            Err(Error::Unauthorized("You are not authorized to access this db.".into()))
        } else {
            Err(Error::Forbidden("You are not allowed to access this db.".into()))
        }
    }
}

thread_local! {
    /// One QuickJS context per thread, with its compiled validation functions by source.
    static JS: RefCell<Option<(Js, HashMap<String, FnId>)>> = const { RefCell::new(None) };
}

fn js_error(e: lounge_js::Error) -> Error {
    match e {
        lounge_js::Error::Forbidden(m) => Error::Forbidden(m),
        lounge_js::Error::Unauthorized(m) => Error::Unauthorized(m),
        other => Error::Forbidden(format!("validate_doc_update failed: {other}")),
    }
}

/// Runs a validation function source with the thread's context, compiling it once.
fn run_validate(src: &str, new: &str, old: &str, ctx: &str, sec: &str) -> Result<(), Error> {
    JS.with(|cell| {
        let mut slot = cell.borrow_mut();
        if slot.is_none() {
            *slot = Some((Js::with_defaults().map_err(js_error)?, HashMap::new()));
        }
        let (js, fns) = slot.as_mut().expect("set");
        let f = match fns.get(src) {
            Some(f) => *f,
            None => {
                let f = js.compile(src).map_err(js_error)?;
                fns.insert(src.to_string(), f);
                f
            }
        };
        match js.validate(f, new, old, ctx, sec) {
            Err(lounge_js::Error::Timeout) => {
                // the context may be broken: start afresh next time
                *slot = None;
                Err(Error::Forbidden("validate_doc_update failed: timed out".into()))
            }
            r => r.map_err(js_error),
        }
    })
}

/// A document as a validation function sees it.
pub fn doc_json(doc: &Doc) -> JValue {
    let mut o = doc.to_json();
    if !doc.atts.is_empty() {
        let mut atts = Object::new();
        for a in &doc.atts {
            let mut m = Object::new();
            m.insert("content_type".into(), JValue::Str(a.content_type.as_str().into()));
            if let Some(len) = a.length {
                m.insert("length".into(), JValue::UInt(len));
            }
            m.insert("stub".into(), JValue::Bool(true));
            atts.insert(a.name.as_str().into(), JValue::Object(m));
        }
        o.insert("_attachments".into(), JValue::Object(atts));
    }
    JValue::Object(o)
}

fn text(v: &JValue) -> String {
    v.to_json_string()
}

/// The design documents' validation functions, for one request: CouchDB's
/// `couch_db:validate_doc_update/3`. Design documents need a db admin and skip the functions;
/// other documents must pass every function.
pub struct DdocValidator {
    /// `(design doc id, source)`.
    pub funcs: Vec<(String, String)>,
    pub user: UserCtx,
    pub security: Security,
    /// The `_security` object as stored, for the functions' `secObj`.
    pub sec_json: JValue,
    pub db: String,
    /// Query-language design documents' `validate_doc_update` selectors, matched against
    /// `{"newDoc": ..., "oldDoc": ...}` (`mango_native_proc`).
    pub selectors: Vec<(String, lounge_mango::Selector)>,
}

impl DdocValidator {
    /// The functions of the design documents (`(id, body)`) that have one.
    pub fn new(db: &str, ddocs: &[(String, Object)], user: UserCtx, sec_json: JValue) -> DdocValidator {
        let funcs = ddocs
            .iter()
            .filter_map(|(id, body)| match body.get("validate_doc_update") {
                Some(JValue::Str(src)) => Some((id.clone(), src.to_string())),
                _ => None,
            })
            .collect();
        let selectors = ddocs
            .iter()
            .filter(|(_, body)| body.get("language").and_then(JValue::as_str) == Some("query"))
            .filter_map(|(id, body)| match body.get("validate_doc_update") {
                Some(v @ JValue::Object(_)) => lounge_mango::Selector::parse(v).ok().map(|s| (id.clone(), s)),
                _ => None,
            })
            .collect();
        DdocValidator {
            funcs,
            selectors,
            user,
            security: Security::from_json(&sec_json),
            sec_json,
            db: db.to_string(),
        }
    }

    /// Adds a function that is not in a design document (the `_users` one).
    pub fn with(mut self, id: &str, src: &str) -> DdocValidator {
        self.funcs.insert(0, (id.to_string(), src.to_string()));
        self
    }
}

impl Validator for DdocValidator {
    fn validate(&self, new: &Doc, old: Option<&Doc>) -> Result<(), Error> {
        if new.id.starts_with("_design/") {
            return self.security.check_admin(&self.user);
        }
        if !self.selectors.is_empty() {
            let mut o = Object::new();
            o.insert("newDoc".into(), doc_json(new));
            o.insert("oldDoc".into(), old.map_or(JValue::Null, doc_json));
            let both = JValue::Object(o);
            if self.selectors.iter().any(|(_, s)| !s.matches(&both)) {
                return Err(Error::Forbidden("document is not valid".into()));
            }
        }
        if self.funcs.is_empty() {
            return Ok(());
        }
        let new_text = text(&doc_json(new));
        let old_text = old.map_or_else(|| "null".to_string(), |d| text(&doc_json(d)));
        let ctx = text(&self.user.to_json(Some(&self.db)));
        let sec = text(&self.sec_json);
        for (_, src) in &self.funcs {
            run_validate(src, &new_text, &old_text, &ctx, &sec)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(crate) fn user(name: &str, roles: &[&str]) -> UserCtx {
        UserCtx {
            name: Some(name.into()),
            roles: roles.iter().map(|r| r.to_string()).collect(),
        }
    }

    #[test]
    fn security() {
        let sec: JValue = serde_json::json!({
            "admins": {"names": ["boss"], "roles": ["ops"]},
            "members": {"names": ["bob"], "roles": ["staff"]}
        })
        .into();
        let s = Security::from_json(&sec);
        assert!(s.is_admin(&user("boss", &[])));
        assert!(s.is_admin(&user("x", &["ops"])));
        assert!(s.is_admin(&UserCtx::admin("root")));
        assert!(!s.is_admin(&user("bob", &[])));
        assert!(s.is_member(&user("bob", &[])));
        assert!(s.is_member(&user("y", &["staff"])));
        assert!(!s.is_member(&user("z", &[])));
        assert!(!s.is_member(&UserCtx::default()));
        assert_eq!(s.check_member(&UserCtx::default()).unwrap_err().status(), 401);
        assert_eq!(s.check_member(&user("z", &[])).unwrap_err().status(), 403);
        s.check_member(&user("bob", &[])).unwrap();
        assert_eq!(s.check_admin(&UserCtx::default()).unwrap_err().status(), 401);
        assert_eq!(s.check_admin(&user("bob", &[])).unwrap_err().status(), 403);
        s.check_admin(&user("boss", &[])).unwrap();
        let open = Security::default();
        assert!(open.is_member(&UserCtx::default()));
        assert!(!open.is_admin(&UserCtx::default()));
    }

    #[test]
    fn user_ctx_json() {
        let j = serde_json::Value::from(&user("a", &["r"]).to_json(Some("db")));
        assert_eq!(j.to_string(), r#"{"db":"db","name":"a","roles":["r"]}"#);
        let j = serde_json::Value::from(&UserCtx::default().to_json(None));
        assert_eq!(j.to_string(), r#"{"name":null,"roles":[]}"#);
        assert_eq!(UserCtx::admin("").name, None);
    }

    pub(crate) fn doc(id: &str, body: serde_json::Value) -> Doc {
        let mut v = body;
        v["_id"] = id.into();
        Doc::from_json(v.into()).unwrap()
    }

    #[test]
    fn ddoc_validator() {
        let vdu = r#"function(newDoc, oldDoc, userCtx, secObj) {
            if (!newDoc.author) throw({forbidden: "needs an author"});
            if (newDoc.author !== userCtx.name) throw({unauthorized: "not you"});
            if (oldDoc && oldDoc.locked) throw({forbidden: "locked"});
        }"#;
        let ddoc: JValue = serde_json::json!({ "validate_doc_update": vdu }).into();
        let ddocs = vec![("_design/v".to_string(), ddoc.as_object().unwrap().clone())];
        let v = DdocValidator::new("db", &ddocs, user("ann", &[]), JValue::Object(Object::new()));
        assert_eq!(v.funcs.len(), 1);
        let e = v.validate(&doc("a", serde_json::json!({})), None).unwrap_err();
        assert_eq!((e.status(), e.reason()), (403, "needs an author".to_string()));
        let e = v
            .validate(&doc("a", serde_json::json!({"author": "bob"})), None)
            .unwrap_err();
        assert_eq!(e.status(), 401);
        let ok = doc("a", serde_json::json!({"author": "ann"}));
        v.validate(&ok, None).unwrap();
        let locked = doc("a", serde_json::json!({"locked": true}));
        assert_eq!(v.validate(&ok, Some(&locked)).unwrap_err().reason(), "locked");
        // design documents need an admin
        let e = v.validate(&doc("_design/x", serde_json::json!({})), None).unwrap_err();
        assert_eq!(e.status(), 403);
        let a = DdocValidator::new("db", &ddocs, UserCtx::admin("root"), JValue::Object(Object::new()));
        a.validate(&doc("_design/x", serde_json::json!({})), None).unwrap();
        // a broken function rejects
        let bad: JValue = serde_json::json!({ "validate_doc_update": "function(" }).into();
        let b = DdocValidator::new(
            "db",
            &[("_design/b".into(), bad.as_object().unwrap().clone())],
            user("ann", &[]),
            JValue::Object(Object::new()),
        );
        assert_eq!(b.validate(&ok, None).unwrap_err().status(), 403);
        // no functions: anything goes
        let none = DdocValidator::new("db", &[], user("ann", &[]), JValue::Null);
        none.validate(&doc("a", serde_json::json!({})), None).unwrap();
    }

    #[test]
    fn mango_validation() {
        let ddoc = |v: serde_json::Value| -> Object {
            match JValue::from(v) {
                JValue::Object(o) => o,
                _ => unreachable!(),
            }
        };
        let ddocs = vec![
            (
                "_design/q".to_string(),
                ddoc(
                    serde_json::json!({"language": "query", "validate_doc_update": {"newDoc": {"year": {"$lt": 2026}}, "oldDoc": {"$or": [{"locked": {"$exists": false}}]}}}),
                ),
            ),
            // a selector in a javascript design document is not a validation
            (
                "_design/js".to_string(),
                ddoc(serde_json::json!({"validate_doc_update": {"newDoc": {"never": true}}})),
            ),
        ];
        let v = DdocValidator::new("db", &ddocs, user("u", &[]), JValue::Object(Object::new()));
        assert_eq!(v.selectors.len(), 1);
        v.validate(&doc("a", serde_json::json!({"year": 1994})), None).unwrap();
        let e = v
            .validate(&doc("a", serde_json::json!({"year": 2094})), None)
            .unwrap_err();
        assert_eq!((e.status(), e.reason()), (403, "document is not valid".to_string()));
        let locked = doc("a", serde_json::json!({"year": 1, "locked": true}));
        assert!(v
            .validate(&doc("a", serde_json::json!({"year": 2})), Some(&locked))
            .is_err());
    }

    #[test]
    fn doc_json_has_stubs() {
        let d = doc(
            "a",
            serde_json::json!({"_attachments": {"t.txt": {"content_type": "text/plain", "data": "aGk="}}}),
        );
        let j = serde_json::Value::from(&doc_json(&d));
        assert_eq!(j["_attachments"]["t.txt"]["stub"], true);
        assert_eq!(j["_attachments"]["t.txt"]["content_type"], "text/plain");
    }
}
