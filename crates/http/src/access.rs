//! Who may do what: `_security` per database (`couch_db:check_is_member/1`,
//! `check_is_admin/1`), the validation functions of design documents on every write, and the
//! `_users` database's own rules.

use std::sync::Arc;

use lounge_auth::{users, DdocValidator, Security};
use lounge_db::{AllDocsQuery, Doc, UpdateOptions};
use lounge_jvalue::{JValue, Object};
use lounge_revtree::Rev;

use crate::couch::{Couch, DbHandle};
use crate::util::{obj, s, ApiError, Req};

/// `[couchdb] default_security = admin_only`: what a database without `_security` has.
pub fn default_security() -> JValue {
    let admin_only = || obj(vec![("roles", JValue::Array(vec![s("_admin")]))]);
    obj(vec![("members", admin_only()), ("admins", admin_only())])
}

/// The `_security` object in effect.
pub fn sec_json(h: &DbHandle) -> Result<JValue, ApiError> {
    Ok(h.db.security()?.unwrap_or_else(default_security))
}

fn err(e: lounge_db::Error) -> ApiError {
    e.into()
}

/// Only server admins.
pub fn check_server_admin(req: &Req) -> Result<(), ApiError> {
    if req.user.is_admin() {
        return Ok(());
    }
    Err(if req.user.name.is_none() {
        ApiError::new(401, "unauthorized", "You are not a server admin.")
    } else {
        ApiError::new(403, "forbidden", "You are not a server admin.")
    })
}

/// Readers of a database: its members. Everyone may reach `_users` (its documents guard
/// themselves), but only admins may list it.
pub fn check_member(couch: &Couch, h: &DbHandle, req: &Req) -> Result<(), ApiError> {
    if req.user.is_admin() {
        return Ok(());
    }
    if couch.is_users_db(h.db.name()) {
        return Ok(());
    }
    Security::from_json(&sec_json(h)?).check_member(&req.user).map_err(err)
}

/// Whether the request is a database admin's.
pub fn is_db_admin(h: &DbHandle, req: &Req) -> Result<bool, ApiError> {
    Ok(req.user.is_admin() || Security::from_json(&sec_json(h)?).is_admin(&req.user))
}

/// Only database admins.
pub fn check_db_admin(h: &DbHandle, req: &Req) -> Result<(), ApiError> {
    if req.user.is_admin() {
        return Ok(());
    }
    Security::from_json(&sec_json(h)?).check_admin(&req.user).map_err(err)
}

/// `_all_docs` and `_changes` of `_users`: server admins only, everyone else 401, as
/// chttpd_auth_request:require_admin/1 answers.
/// That rule matches the name `_users` (or `.../_users`); another authentication database
/// is guarded as other system databases are ([`check_users_reading`]).
pub fn check_users_listing(couch: &Couch, h: &DbHandle, req: &Req) -> Result<(), ApiError> {
    let name = h.db.name();
    if name != "_users" && !name.ends_with("/_users") {
        return check_users_reading(couch, h, req, false);
    }
    if !req.user.is_admin() {
        return Err(ApiError::new(401, "unauthorized", "You are not a server admin."));
    }
    Ok(())
}

/// Other requests on `_users` that read many documents (`_find`, `_bulk_get`, ...): its
/// admins only. Its views read its design documents, which only its admins may
/// (couch_users_db:after_doc_read/2).
pub fn check_users_reading(couch: &Couch, h: &DbHandle, req: &Req, view: bool) -> Result<(), ApiError> {
    if !couch.is_users_db(h.db.name()) || is_db_admin(h, req)? {
        return Ok(());
    }
    Err(if view {
        ApiError::new(
            403,
            "forbidden",
            "Only administrators can view design docs in the users database.",
        )
    } else if req.user.name.is_none() {
        // anonymous: log in first (401); a user: not allowed (403)
        ApiError::new(401, "unauthorized", "You are not a db or server admin.")
    } else {
        ApiError::new(
            403,
            "forbidden",
            "Only admins can access _all_docs of system databases.",
        )
    })
}

/// The design documents of a database (id and body), cached until one changes.
pub fn design_docs(couch: &Couch, h: &DbHandle) -> Result<Arc<Vec<(String, Object)>>, ApiError> {
    let range = |include_docs| AllDocsQuery {
        start: Some("_design/".into()),
        end: Some("_design0".into()),
        inclusive_end: false,
        include_docs,
        ..Default::default()
    };
    let revs: Vec<(String, String)> =
        h.db.all_docs(&range(false))?
            .rows
            .into_iter()
            .map(|r| (r.id, r.rev.map(|r| r.to_string()).unwrap_or_default()))
            .collect();
    let key = h.db.name().to_string();
    if let Some((cached, docs)) = couch.vdus.lock().expect("lock").get(&key) {
        if *cached == revs {
            return Ok(docs.clone());
        }
    }
    let docs: Vec<(String, Object)> =
        h.db.all_docs(&range(true))?
            .rows
            .into_iter()
            .filter_map(|r| Some((r.id, r.doc?)))
            .collect();
    let docs = Arc::new(docs);
    couch.vdus.lock().expect("lock").insert(key, (revs, docs.clone()));
    Ok(docs)
}

/// The validator of a write by this request.
pub fn validator(couch: &Couch, h: &DbHandle, req: &Req) -> Result<DdocValidator, ApiError> {
    let ddocs = design_docs(couch, h)?;
    // the users rules are _design/_auth's (Couch::ensure_auth_ddoc)
    let _ = couch;
    Ok(DdocValidator::new(h.db.name(), &ddocs, req.user.clone(), sec_json(h)?))
}

/// The validation functions, after the checks a design document gets (`couch_mrview:validate/2`:
/// views the indexer can use).
struct Checked(DdocValidator);

impl lounge_db::Validator for Checked {
    fn validate(&self, new: &Doc, old: Option<&Doc>) -> Result<(), lounge_db::Error> {
        if new.id.starts_with("_design/") && !new.deleted {
            lounge_views::validate_ddoc(&new.body).map_err(|e| {
                let (_, _, reason) = e.parts();
                lounge_db::Error::InvalidDesignDoc(reason)
            })?;
        }
        self.0.validate(new, old)
    }

    /// Its parts, for the node of a shard to rebuild ([`validator_of`]).
    fn wire(&self) -> Option<JValue> {
        let v = &self.0;
        let pair = |a: &str, b: JValue| JValue::Array(vec![s(a), b]);
        Some(obj(vec![
            ("kind", s("checked")),
            ("db", s(&v.db)),
            ("user", v.user.to_json(None)),
            ("sec", v.sec_json.clone()),
            (
                "funcs",
                JValue::Array(v.funcs.iter().map(|(id, src)| pair(id, s(src))).collect()),
            ),
            (
                "selectors",
                JValue::Array(v.selectors.iter().map(|(id, sel)| pair(id, sel.to_json())).collect()),
            ),
        ]))
    }
}

/// A validator a write came with from another node ([`lounge_db::Validator::wire`]).
pub fn validator_of(v: &JValue) -> Result<Box<dyn lounge_db::Validator>, lounge_db::Error> {
    if matches!(v, JValue::Null) {
        return Ok(Box::new(lounge_db::NoValidation));
    }
    let bad = || lounge_db::Error::Corrupt("a validator this node cannot rebuild".into());
    if v.get("kind").and_then(JValue::as_str) != Some("checked") {
        return Err(bad());
    }
    let pairs = |k: &str| -> Vec<(String, JValue)> {
        v.get(k)
            .and_then(JValue::as_array)
            .unwrap_or_default()
            .iter()
            .filter_map(|p| match p.as_array() {
                Some([id, x]) => Some((id.as_str()?.to_string(), x.clone())),
                _ => None,
            })
            .collect()
    };
    let user = v.get("user").ok_or_else(bad)?;
    let user = lounge_auth::UserCtx {
        name: user.get("name").and_then(JValue::as_str).map(String::from),
        roles: user
            .get("roles")
            .and_then(JValue::as_array)
            .unwrap_or_default()
            .iter()
            .filter_map(|r| r.as_str().map(String::from))
            .collect(),
    };
    let sec_json = v.get("sec").cloned().unwrap_or(JValue::Null);
    let selectors = pairs("selectors")
        .into_iter()
        .map(|(id, sel)| lounge_mango::Selector::parse(&sel).map(|s| (id, s)).map_err(|_| bad()))
        .collect::<Result<_, _>>()?;
    Ok(Box::new(Checked(DdocValidator {
        funcs: pairs("funcs")
            .into_iter()
            .filter_map(|(id, src)| src.as_str().map(|t| (id, t.to_string())))
            .collect(),
        user,
        security: Security::from_json(&sec_json),
        sec_json,
        db: v.get("db").and_then(JValue::as_str).unwrap_or_default().to_string(),
        selectors,
    })))
}

/// `update_docs` as this request: the `_users` rules first, then every validation function.
/// The documents stored are counted ([`crate::usage`]).
pub fn update(
    couch: &Couch,
    h: &DbHandle,
    req: &Req,
    docs: Vec<Doc>,
    opts: UpdateOptions,
) -> Result<Vec<Result<Rev, lounge_db::Error>>, ApiError> {
    // snapshots do not change: a server admin may withdraw one, or replicate them to a mirror
    if crate::snapshot::is_companion(h.db.name())
        && !(req.user.is_admin() && (!opts.new_edits || docs.iter().all(|d| d.deleted)))
    {
        return Err(ApiError::new(
            403,
            "forbidden",
            "Snapshots do not change: make a new one with POST /{db}/{doc}/_snapshot.",
        ));
    }
    if !couch.usage.enabled() {
        return update_inner(couch, h, req, docs, opts);
    }
    let ids: Vec<(String, bool)> = docs.iter().map(|d| (d.id.clone(), d.deleted)).collect();
    let r = update_inner(couch, h, req, docs, opts)?;
    let stored: Vec<(String, bool)> = ids
        .into_iter()
        .zip(&r)
        .filter(|((id, _), res)| res.is_ok() && !id.starts_with("_local/"))
        .map(|(x, _)| x)
        .collect();
    crate::usage::count_writes(&couch.usage, h.db.name(), &stored, !opts.new_edits);
    Ok(r)
}

fn update_inner(
    couch: &Couch,
    h: &DbHandle,
    req: &Req,
    mut docs: Vec<Doc>,
    opts: UpdateOptions,
) -> Result<Vec<Result<Rev, lounge_db::Error>>, ApiError> {
    let v = Checked(validator(couch, h, req)?);
    // who may write: members (LoungeDB's readers only read); `_users` has its own rules
    if !couch.is_users_db(h.db.name()) {
        if let Err(e) = v.0.security.check_write(&req.user) {
            // each document refused (design documents: their own check, for admins)
            let refused = |d: &Doc| !d.id.starts_with("_local/") && !d.id.starts_with("_design/");
            if docs.iter().any(refused) {
                let errs: Vec<Option<lounge_db::Error>> = docs.iter().map(|d| refused(d).then(|| e.clone())).collect();
                if opts.all_or_nothing {
                    return Ok(errs
                        .into_iter()
                        .map(|e| Err(e.unwrap_or(lounge_db::Error::Aborted)))
                        .collect());
                }
                let keep: Vec<Doc> = docs.into_iter().filter(|d| !refused(d)).collect();
                let mut done = if keep.is_empty() {
                    Vec::new().into_iter()
                } else {
                    h.db.update_docs_with(keep, opts, &v)?.into_iter()
                };
                return Ok(errs
                    .into_iter()
                    .map(|e| match e {
                        Some(e) => Err(e),
                        None => done.next().expect("one result per document"),
                    })
                    .collect());
            }
        }
    }
    // [attachments]: which attachments are stored gzip-encoded
    h.db.set_att_compression(lounge_db::AttCompression::from_settings(
        crate::node::setting(couch, "attachments", "compression_level").as_deref(),
        crate::node::setting(couch, "attachments", "compressible_types").as_deref(),
    ));
    if crate::replicate::is_replicator_db(h.db.name()) {
        let ids: Vec<String> = docs.iter().map(|d| d.id.clone()).collect();
        let r = h.db.update_docs_with(docs, opts, &v)?;
        if let Ok(i) = h.db.info() {
            h.notify(i.update_seq);
        }
        crate::replicate::after_update(couch, h.db.name(), &ids);
        return Ok(r);
    }
    if !couch.is_users_db(h.db.name()) {
        return Ok(h.db.update_docs_with(docs, opts, &v)?);
    }
    // couch_users_db:before_doc_update; a rejected document keeps its slot
    let admin = is_db_admin(h, req)?;
    let mut early: Vec<Option<lounge_db::Error>> = Vec::with_capacity(docs.len());
    let rules = crate::node::setting(couch, "couch_httpd_auth", "password_regexp")
        .or_else(|| crate::node::setting(couch, "chttpd_auth", "password_regexp"));
    for d in &mut docs {
        // couch_users_db:validate_password/1, before the password is hashed
        let weak = match d.body.get("password").and_then(JValue::as_str) {
            Some(p) => crate::pwrules::check(rules.as_deref(), p).err(),
            None => None,
        };
        early.push(match weak {
            Some((403, _, m)) => Some(lounge_db::Error::Forbidden(m)),
            Some((_, _, m)) => Some(lounge_db::Error::BadRequest(m)),
            None => users::before_update(
                d,
                &req.user,
                admin,
                !opts.new_edits,
                couch.iterations(),
                couch.pbkdf2_prf(),
            )
            .err(),
        });
    }
    if early.iter().all(Option::is_none) {
        return Ok(h.db.update_docs_with(docs, opts, &v)?);
    }
    if opts.all_or_nothing {
        return Ok(early
            .into_iter()
            .map(|e| Err(e.unwrap_or(lounge_db::Error::Aborted)))
            .collect());
    }
    let keep: Vec<Doc> = docs
        .into_iter()
        .zip(&early)
        .filter_map(|(d, e)| e.is_none().then_some(d))
        .collect();
    let mut done = h.db.update_docs_with(keep, opts, &v)?.into_iter();
    Ok(early
        .into_iter()
        .map(|e| match e {
            Some(e) => Err(e),
            None => done.next().expect("one result per document"),
        })
        .collect())
}

/// Who may read a document of a database with document readers (LoungeDB:
/// `"doc_readers": "<field>"` in `_security`): a document whose field holds names (a list),
/// or `{"names": [...], "roles": [...]}`, is for those users and the database's admins only;
/// a document without the field (or with `null`) is for every reader of the database.
#[derive(Debug)]
pub struct DocFilter {
    field: String,
    user: lounge_auth::UserCtx,
}

impl DocFilter {
    /// Whether a document's readers field lets the user in.
    pub fn admits_value(&self, v: Option<&JValue>) -> bool {
        let name = self.user.name.as_deref();
        let has = |list: Option<&JValue>, want: &dyn Fn(&str) -> bool| {
            list.and_then(JValue::as_array)
                .is_some_and(|a| a.iter().filter_map(JValue::as_str).any(want))
        };
        match v {
            None | Some(JValue::Null) => true,
            Some(a @ JValue::Array(_)) => has(Some(a), &|n| Some(n) == name),
            Some(o @ JValue::Object(_)) => {
                has(o.get("names"), &|n| Some(n) == name)
                    || has(o.get("roles"), &|r| self.user.roles.iter().any(|x| x == r))
            }
            // anything else restricts the document to its database's admins
            Some(_) => false,
        }
    }

    pub fn admits_doc(&self, doc: &Object) -> bool {
        self.admits_value(doc.get(self.field.as_str()))
    }

    /// Whether the user may read a document, by its id (only the readers field is read);
    /// design and local documents, and documents not there, are not restricted here.
    pub fn admits_id(&self, h: &DbHandle, id: &str) -> bool {
        if id.starts_with("_design/") || id.starts_with("_local/") {
            return true;
        }
        match h.db.get_path(id, None, &[lounge_bjdata::Step::Key(&self.field)]) {
            Ok(v) => self.admits_value(v.as_ref()),
            Err(_) => true,
        }
    }

    /// The readers field's name, for reading it from stored bytes.
    pub fn field(&self) -> &str {
        &self.field
    }
}

/// The document filter of a request: none for database admins, or a database without
/// document readers.
pub fn doc_filter(h: &DbHandle, req: &Req) -> Result<Option<DocFilter>, ApiError> {
    let sec = sec_json(h)?;
    let field = match sec.get("doc_readers") {
        Some(JValue::Str(f)) if !f.is_empty() => f.to_string(),
        Some(JValue::Object(o)) => match o.get("field") {
            Some(JValue::Str(f)) if !f.is_empty() => f.to_string(),
            _ => return Ok(None),
        },
        _ => return Ok(None),
    };
    if is_db_admin(h, req)? {
        return Ok(None);
    }
    Ok(Some(DocFilter {
        field,
        user: req.user.clone(),
    }))
}

/// A document this request may not read, as one not there.
pub fn hidden() -> ApiError {
    ApiError::new(404, "not_found", "missing")
}

/// A document read from `_users`, as this request may see it.
pub fn after_read(couch: &Couch, h: &DbHandle, req: &Req, doc: &mut Object) -> Result<(), ApiError> {
    if !couch.is_users_db(h.db.name()) {
        return Ok(());
    }
    let admin = is_db_admin(h, req)?;
    users::after_read(doc, &req.user, admin, &couch.config.public_fields).map_err(err)
}
