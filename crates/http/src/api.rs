//! The endpoints, dispatched by path as `chttpd` does (`chttpd_db:db_req/2`,
//! `db_doc_req/3`, `chttpd_misc`).

use axum::http::{header, HeaderValue, Method};
use lounge_changes::format_seq;
use lounge_db::{AllDocs, AllDocsQuery, Doc, OpenOptions, OpenRevs, UpdateOptions};
use lounge_jvalue::{JValue, Object};
use lounge_revtree::Rev;

use crate::couch::{validate_db_name, Couch, DbHandle};
use crate::util::{json, obj, ok_with, s, with_etag, ApiError, ApiResult, Req};

const VERSION: &str = "3.5.0";

/// Answers every request but the streaming `_changes` feeds.
pub fn dispatch(couch: &Couch, req: Req) -> ApiResult {
    let path: Vec<&str> = req.path.iter().map(String::as_str).collect();
    match path.as_slice() {
        [] => welcome(couch, &req),
        ["_up"] => only(&req, &[Method::GET], || Ok(json(200, &obj(vec![("status", s("ok"))])))),
        ["_uuids"] => uuids(couch, &req),
        ["_all_dbs"] => only(&req, &[Method::GET], || {
            Ok(json(200, &JValue::Array(couch.all_dbs().into_iter().map(s).collect())))
        }),
        [first, ..] if first.starts_with('_') && validate_db_name(first).is_err() => {
            Err(ApiError::new(400, "illegal_database_name", format!("Name: '{first}'. Only lowercase characters (a-z), digits (0-9), and any of the characters _, $, (, ), +, -, and / are allowed. Must begin with a letter.")))
        }
        [db] => db_req(couch, db, &req),
        [db, rest @ ..] => {
            let h = couch.get_db(db)?;
            match rest {
                ["_all_docs"] => all_docs(&h, &req, Listing::All),
                ["_design_docs"] => all_docs(&h, &req, Listing::Design),
                ["_local_docs"] => all_docs(&h, &req, Listing::Local),
                ["_bulk_docs"] => only(&req, &[Method::POST], || bulk_docs(couch, &h, &req)),
                ["_revs_diff"] => only(&req, &[Method::POST], || revs_diff(&h, &req, false)),
                ["_missing_revs"] => only(&req, &[Method::POST], || revs_diff(&h, &req, true)),
                ["_bulk_get"] => only(&req, &[Method::POST], || bulk_get(&h, &req)),
                ["_security"] => security(&h, &req),
                ["_revs_limit"] => revs_limit(&h, &req),
                ["_ensure_full_commit"] => only(&req, &[Method::POST], || {
                    Ok(json(201, &ok_with(vec![("instance_start_time", s("0"))])))
                }),
                ["_compact", ..] => only(&req, &[Method::POST], || {
                    let h2 = h.clone();
                    std::thread::spawn(move || h2.db.compact());
                    Ok(json(202, &ok_with(vec![])))
                }),
                ["_view_cleanup"] => only(&req, &[Method::POST], || Ok(json(202, &ok_with(vec![])))),
                ["_purge"] => only(&req, &[Method::POST], || purge(&h, &req)),
                ["_purged_infos"] => only(&req, &[Method::GET], || purged_infos(&h)),
                ["_design", name] => doc_req(couch, &h, &format!("_design/{name}"), &req),
                ["_local", name] => doc_req(couch, &h, &format!("_local/{name}"), &req),
                // an id sent as one encoded segment (_design%2Ffoo) is a document
                [special, ..]
                    if special.starts_with('_')
                        && !matches!(*special, "_design" | "_local")
                        && !special.starts_with("_design/")
                        && !special.starts_with("_local/") =>
                {
                    Err(ApiError::not_found(format!("unsupported endpoint {special}")))
                }
                [id] => doc_req(couch, &h, id, &req),
                _ => Err(ApiError::not_found("attachments and design document handlers are not supported yet")),
            }
        }
    }
}

fn only(req: &Req, methods: &[Method], f: impl FnOnce() -> ApiResult) -> ApiResult {
    let m = if req.method == Method::HEAD {
        Method::GET
    } else {
        req.method.clone()
    };
    if methods.contains(&m) {
        f()
    } else {
        let names: Vec<&str> = methods.iter().map(Method::as_str).collect();
        Err(ApiError::method_not_allowed(&names.join(",")))
    }
}

fn welcome(couch: &Couch, req: &Req) -> ApiResult {
    only(req, &[Method::GET], || {
        Ok(json(
            200,
            &obj(vec![
                ("couchdb", s("Welcome")),
                ("version", s(VERSION)),
                ("git_sha", s("loungedb")),
                ("uuid", s(&couch.uuid)),
                ("features", JValue::Array(vec![])),
                (
                    "vendor",
                    obj(vec![("name", s("loungedb")), ("version", s(env!("CARGO_PKG_VERSION")))]),
                ),
            ]),
        ))
    })
}

fn uuids(couch: &Couch, req: &Req) -> ApiResult {
    only(req, &[Method::GET], || {
        let n = req.uint("count")?.unwrap_or(1);
        if n > 1000 {
            return Err(ApiError::bad_request("count parameter too large"));
        }
        let list = (0..n).map(|_| s(couch.new_uuid())).collect();
        let mut r = json(200, &obj(vec![("uuids", JValue::Array(list))]));
        r.headers_mut().insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("must-revalidate, no-cache"),
        );
        Ok(r)
    })
}

// ---- databases --------------------------------------------------------------------------------

fn db_info(couch: &Couch, h: &DbHandle) -> Result<JValue, ApiError> {
    let info = h.db.info()?;
    let file = couch.file_size(h.db.name()) as i64;
    let purge_seq = h.db.purge_seq()?;
    Ok(obj(vec![
        ("instance_start_time", s("0")),
        ("db_name", s(h.db.name())),
        ("purge_seq", s(format_seq(purge_seq))),
        ("update_seq", s(format_seq(info.update_seq))),
        (
            "sizes",
            obj(vec![
                ("file", JValue::Int(file)),
                ("external", JValue::Int(file)),
                ("active", JValue::Int(file)),
            ]),
        ),
        ("props", obj(vec![])),
        ("doc_del_count", JValue::Int(info.doc_del_count as i64)),
        ("doc_count", JValue::Int(info.doc_count as i64)),
        ("disk_format_version", JValue::Int(8)),
        ("compact_running", JValue::Bool(false)),
        (
            "cluster",
            obj(vec![
                ("q", JValue::Int(1)),
                ("n", JValue::Int(1)),
                ("w", JValue::Int(1)),
                ("r", JValue::Int(1)),
            ]),
        ),
    ]))
}

fn db_req(couch: &Couch, db: &str, req: &Req) -> ApiResult {
    match req.method {
        Method::GET | Method::HEAD => Ok(json(200, &db_info(couch, &*couch.get_db(db)?)?)),
        Method::PUT => {
            couch.create_db(db)?;
            let mut r = json(201, &ok_with(vec![]));
            if let Ok(v) = HeaderValue::from_str(&format!("/{db}")) {
                r.headers_mut().insert(header::LOCATION, v);
            }
            Ok(r)
        }
        Method::DELETE => {
            if req.param("rev").is_some() {
                return Err(ApiError::bad_request(
                    "You tried to DELETE a database with a ?=rev parameter. Did you mean to DELETE a document instead?",
                ));
            }
            couch.delete_db(db)?;
            Ok(json(200, &ok_with(vec![])))
        }
        Method::POST => {
            let h = couch.get_db(db)?;
            let mut body = req.json_object()?;
            if !body.contains_key("_id") {
                body.insert("_id".into(), s(couch.new_uuid()));
            }
            let id = body.get("_id").and_then(JValue::as_str).unwrap_or_default().to_string();
            put_doc(couch, &h, &id, JValue::Object(body), req, None)
        }
        _ => Err(ApiError::method_not_allowed("DELETE,GET,HEAD,POST,PUT")),
    }
}

fn security(h: &DbHandle, req: &Req) -> ApiResult {
    match req.method {
        Method::GET | Method::HEAD => {
            let sec = h.db.security()?.unwrap_or_else(default_security);
            Ok(json(200, &sec))
        }
        Method::PUT => {
            h.db.set_security(&req.json_body()?)?;
            Ok(json(200, &ok_with(vec![])))
        }
        _ => Err(ApiError::method_not_allowed("GET,PUT")),
    }
}

/// `[couchdb] default_security = admin_only`.
fn default_security() -> JValue {
    let admin_only = || obj(vec![("roles", JValue::Array(vec![s("_admin")]))]);
    obj(vec![("members", admin_only()), ("admins", admin_only())])
}

fn revs_limit(h: &DbHandle, req: &Req) -> ApiResult {
    match req.method {
        Method::GET | Method::HEAD => Ok(json(200, &JValue::Int(h.db.revs_limit()? as i64))),
        Method::PUT => match req.json_body()? {
            JValue::Int(n) if n > 0 => {
                h.db.set_revs_limit(n as u64)?;
                Ok(json(200, &ok_with(vec![])))
            }
            _ => Err(ApiError::bad_request("Rev limit has to be an integer")),
        },
        _ => Err(ApiError::method_not_allowed("GET,PUT")),
    }
}

fn parse_rev(text: &str) -> Result<Rev, ApiError> {
    Rev::parse(text).map_err(|_| ApiError::bad_request("Invalid rev format"))
}

fn purge(h: &DbHandle, req: &Req) -> ApiResult {
    let body = req.json_object()?;
    let mut reqs = Vec::new();
    for (id, revs) in &body {
        let JValue::Array(revs) = revs else {
            return Err(ApiError::bad_request("revs must be a list"));
        };
        let revs: Result<Vec<Rev>, ApiError> = revs
            .iter()
            .map(|r| {
                r.as_str()
                    .ok_or_else(|| ApiError::bad_request("Invalid rev format"))
                    .and_then(parse_rev)
            })
            .collect();
        reqs.push((id.to_string(), revs?));
    }
    let purged = h.db.purge(&reqs)?;
    h.notifier.notify(h.db.info()?.update_seq);
    let mut out = Object::new();
    for ((id, _), revs) in reqs.iter().zip(purged) {
        out.insert(
            id.as_str().into(),
            JValue::Array(revs.iter().map(|r| s(r.to_string())).collect()),
        );
    }
    Ok(json(
        201,
        &obj(vec![("purge_seq", JValue::Null), ("purged", JValue::Object(out))]),
    ))
}

fn purged_infos(h: &DbHandle) -> ApiResult {
    let infos = h.db.purged_infos(0)?;
    let list = infos
        .iter()
        .map(|p| {
            obj(vec![
                ("id", s(&p.id)),
                ("revs", JValue::Array(p.revs.iter().map(|r| s(r.to_string())).collect())),
            ])
        })
        .collect();
    Ok(json(
        200,
        &obj(vec![
            ("purge_seq", s(format_seq(h.db.purge_seq()?))),
            ("purged_infos", JValue::Array(list)),
        ]),
    ))
}

// ---- documents --------------------------------------------------------------------------------

fn doc_req(couch: &Couch, h: &DbHandle, id: &str, req: &Req) -> ApiResult {
    let local = id.starts_with("_local/");
    match req.method {
        Method::GET | Method::HEAD if local => {
            let d = h.db.get_local(id)?;
            Ok(json(200, &JValue::Object(d)))
        }
        Method::GET | Method::HEAD => get_doc(h, id, req),
        Method::PUT => {
            let body = req.json_body()?;
            put_doc(couch, h, id, body, req, explicit_rev(req)?)
        }
        Method::DELETE => {
            let rev = explicit_rev(req)?;
            let mut o = Object::new();
            o.insert("_id".into(), s(id));
            if let Some(r) = &rev {
                o.insert("_rev".into(), s(r.to_string()));
            }
            o.insert("_deleted".into(), JValue::Bool(true));
            if rev.is_none() && !local {
                return Err(lounge_db::Error::Conflict.into());
            }
            put_doc(couch, h, id, JValue::Object(o), req, None).map(|r| {
                let mut r = r;
                *r.status_mut() = axum::http::StatusCode::OK;
                r
            })
        }
        _ => Err(ApiError::method_not_allowed("DELETE,GET,HEAD,PUT")),
    }
}

/// The revision a request names outside its body: `?rev=`, or an `If-Match` ETag.
fn explicit_rev(req: &Req) -> Result<Option<Rev>, ApiError> {
    let q = req.param("rev").map(parse_rev).transpose()?;
    let h = req
        .header("if-match")
        .map(|v| parse_rev(v.trim_matches('"')))
        .transpose()?;
    match (q, h) {
        (Some(a), Some(b)) if a != b => Err(ApiError::bad_request("Document rev and etag have different values")),
        (q, h) => Ok(q.or(h)),
    }
}

/// A query parameter holding a JSON list of revisions (`atts_since`).
fn rev_list_param(req: &Req, name: &str) -> Result<Option<Vec<Rev>>, ApiError> {
    match req.json_param(name)? {
        None => Ok(None),
        Some(JValue::Array(list)) => list
            .iter()
            .map(|r| {
                r.as_str()
                    .ok_or_else(|| ApiError::bad_request("Invalid rev format"))
                    .and_then(parse_rev)
            })
            .collect::<Result<Vec<Rev>, ApiError>>()
            .map(Some),
        Some(_) => Err(ApiError::bad_request(format!(
            "`{name}` must be a JSON list of revisions"
        ))),
    }
}

fn get_doc(h: &DbHandle, id: &str, req: &Req) -> ApiResult {
    let meta = req.flag_or("meta", false)?;
    let mut o = OpenOptions {
        rev: req.param("rev").map(parse_rev).transpose()?,
        revs: req.flag_or("revs", false)?,
        revs_info: req.flag_or("revs_info", false)? || meta,
        conflicts: req.flag_or("conflicts", false)? || meta,
        deleted_conflicts: req.flag_or("deleted_conflicts", false)? || meta,
        local_seq: req.flag_or("local_seq", false)?,
        attachments: req.flag_or("attachments", false)?,
        atts_since: rev_list_param(req, "atts_since")?,
        att_follows: false,
    };
    if let Some(open_revs) = req.param("open_revs") {
        let which = if open_revs == "all" {
            OpenRevs::All
        } else {
            let JValue::Array(list) = req.json_param("open_revs")?.unwrap_or(JValue::Null) else {
                return Err(ApiError::bad_request(
                    "open_revs must be \"all\" or a JSON list of revisions",
                ));
            };
            let revs: Result<Vec<Rev>, ApiError> = list
                .iter()
                .map(|r| {
                    r.as_str()
                        .ok_or_else(|| ApiError::bad_request("Invalid rev format"))
                        .and_then(parse_rev)
                })
                .collect();
            OpenRevs::Revs(revs?)
        };
        o.rev = None;
        let latest = req.flag_or("latest", false)?;
        let found = h.db.open_revs(id, &which, latest, &o)?;
        let list = found
            .into_iter()
            .map(|r| match r {
                Ok(d) => obj(vec![("ok", JValue::Object(d))]),
                Err(rev) => obj(vec![("missing", s(rev.to_string()))]),
            })
            .collect();
        return Ok(json(200, &JValue::Array(list)));
    }
    let d = h.db.open_doc(id, &o)?;
    let rev = d.get("_rev").and_then(JValue::as_str).unwrap_or_default().to_string();
    Ok(with_etag(json(200, &JValue::Object(d)), &rev))
}

/// Writes one document from a request body (PUT /db/doc, POST /db, DELETE).
fn put_doc(couch: &Couch, h: &DbHandle, id: &str, body: JValue, req: &Req, rev: Option<Rev>) -> ApiResult {
    if req.body.len() > couch.config.max_document_size {
        return Err(ApiError::new(413, "document_too_large", id));
    }
    let mut doc = Doc::from_json(body)?;
    doc.id = id.to_string();
    lounge_db::validate_doc_id(id)?;
    match (&rev, doc.rev()) {
        (Some(a), Some(b)) if *a != b => {
            return Err(ApiError::bad_request(
                "Document rev from request body and query string have different values",
            ));
        }
        (Some(a), None) => {
            doc.revs = lounge_db::Revs {
                start: a.pos,
                ids: vec![a.id.clone()],
            }
        }
        _ => {}
    }
    let new_rev = if id.starts_with("_local/") {
        h.db.put_local(&doc)?
    } else {
        let new_edits = req.flag_or("new_edits", true)?;
        let r =
            h.db.update_docs(
                vec![doc],
                UpdateOptions {
                    new_edits,
                    all_or_nothing: false,
                },
            )?
            .remove(0)?;
        h.notifier.notify(h.db.info()?.update_seq);
        r
    };
    let rev = new_rev.to_string();
    let batch = req.param("batch") == Some("ok");
    let resp = if batch {
        json(202, &ok_with(vec![("id", s(id))]))
    } else {
        json(201, &ok_with(vec![("id", s(id)), ("rev", s(&rev))]))
    };
    let mut resp = with_etag(resp, &rev);
    if let Ok(v) = HeaderValue::from_str(&format!("/{}/{}", h.db.name(), id)) {
        resp.headers_mut().insert(header::LOCATION, v);
    }
    Ok(resp)
}

fn bulk_docs(couch: &Couch, h: &DbHandle, req: &Req) -> ApiResult {
    let body = req.json_object()?;
    let Some(JValue::Array(list)) = body.get("docs") else {
        return Err(ApiError::bad_request("POST body must include `docs` parameter."));
    };
    let flag = |k: &str, d: bool| match body.get(k) {
        None => Ok(d),
        Some(JValue::Bool(b)) => Ok(*b),
        Some(_) => Err(ApiError::bad_request(format!("`{k}` parameter must be a boolean."))),
    };
    let new_edits = flag("new_edits", true)?;
    let all_or_nothing = flag("all_or_nothing", false)?;
    // documents in order; _local ones apart
    let mut docs = Vec::new();
    let mut slots: Vec<Result<usize, Doc>> = Vec::new();
    for d in list {
        let mut d = Doc::from_json(d.clone())?;
        if d.id.is_empty() {
            if !new_edits {
                return Err(ApiError::bad_request("Document id must not be empty"));
            }
            d.id = couch.new_uuid();
        }
        if d.id.starts_with("_local/") {
            slots.push(Err(d));
        } else {
            slots.push(Ok(docs.len()));
            docs.push(d);
        }
    }
    let ids: Vec<String> = docs.iter().map(|d| d.id.clone()).collect();
    let results = h.db.update_docs(
        docs,
        UpdateOptions {
            new_edits,
            all_or_nothing,
        },
    )?;
    h.notifier.notify(h.db.info()?.update_seq);
    if all_or_nothing && results.iter().any(|r| matches!(r, Err(lounge_db::Error::Aborted))) {
        let errors = results
            .iter()
            .zip(&ids)
            .filter_map(|(r, id)| match r {
                Err(e) if !matches!(e, lounge_db::Error::Aborted) => Some(error_row(id, e)),
                _ => None,
            })
            .collect();
        return Ok(json(417, &JValue::Array(errors)));
    }
    let mut out = Vec::new();
    for slot in slots {
        let row = match slot {
            Ok(i) => match &results[i] {
                Ok(_) if !new_edits => continue,
                Ok(rev) => ok_with(vec![("id", s(&ids[i])), ("rev", s(rev.to_string()))]),
                Err(e) => error_row(&ids[i], e),
            },
            Err(local) => match h.db.put_local(&local) {
                Ok(rev) => ok_with(vec![("id", s(&local.id)), ("rev", s(rev.to_string()))]),
                Err(e) => error_row(&local.id, &e),
            },
        };
        out.push(row);
    }
    Ok(json(201, &JValue::Array(out)))
}

fn error_row(id: &str, e: &lounge_db::Error) -> JValue {
    obj(vec![("id", s(id)), ("error", s(e.error())), ("reason", s(e.reason()))])
}

// ---- replication ------------------------------------------------------------------------------

/// `{id: [rev, ...]}` from a request body.
fn id_revs(req: &Req) -> Result<Vec<(String, Vec<Rev>)>, ApiError> {
    let body = req.json_object()?;
    let mut out = Vec::with_capacity(body.len());
    for (id, revs) in body {
        let JValue::Array(revs) = revs else {
            return Err(ApiError::bad_request("revs must be a list"));
        };
        let revs: Result<Vec<Rev>, ApiError> = revs
            .iter()
            .map(|r| {
                r.as_str()
                    .ok_or_else(|| ApiError::bad_request("Invalid rev format"))
                    .and_then(parse_rev)
            })
            .collect();
        out.push((id.to_string(), revs?));
    }
    Ok(out)
}

/// `_revs_diff` (and the older `_missing_revs`): the revisions this database lacks. Documents
/// missing none are left out.
fn revs_diff(h: &DbHandle, req: &Req, missing_revs_form: bool) -> ApiResult {
    let mut out = Object::new();
    for (id, revs) in id_revs(req)? {
        let d = h.db.revs_diff(&id, &revs)?;
        if d.missing.is_empty() {
            continue;
        }
        let list = |v: &[Rev]| JValue::Array(v.iter().map(|r| s(r.to_string())).collect());
        let entry = if missing_revs_form {
            list(&d.missing)
        } else {
            let mut m = vec![("missing", list(&d.missing))];
            if !d.possible_ancestors.is_empty() {
                m.push(("possible_ancestors", list(&d.possible_ancestors)));
            }
            obj(m)
        };
        out.insert(id.as_str().into(), entry);
    }
    let body = if missing_revs_form {
        obj(vec![("missing_revs", JValue::Object(out))])
    } else {
        JValue::Object(out)
    };
    Ok(json(200, &body))
}

/// `_bulk_get`: each `{id, rev}` as `{"ok": doc}` or `{"error": ...}`, grouped by request.
fn bulk_get(h: &DbHandle, req: &Req) -> ApiResult {
    let body = req.json_object()?;
    let Some(JValue::Array(docs)) = body.get("docs") else {
        return Err(ApiError::bad_request("Missing JSON list of 'docs'."));
    };
    let o = OpenOptions {
        revs: req.flag_or("revs", false)?,
        ..Default::default()
    };
    let latest = req.flag_or("latest", false)?;
    let mut results = Vec::with_capacity(docs.len());
    for d in docs {
        let id = d.get("id").and_then(JValue::as_str);
        let rev = d.get("rev").and_then(JValue::as_str);
        let err = |id: &str, rev: Option<&str>, e: &str, reason: &str| {
            obj(vec![(
                "error",
                obj(vec![
                    ("id", s(id)),
                    ("rev", rev.map_or(JValue::Null, s)),
                    ("error", s(e)),
                    ("reason", s(reason)),
                ]),
            )])
        };
        let Some(id) = id else {
            results.push(obj(vec![
                ("id", JValue::Null),
                (
                    "docs",
                    JValue::Array(vec![err("", rev, "bad_request", "document id missed")]),
                ),
            ]));
            continue;
        };
        let found = match rev {
            None => match h.db.open_doc(id, &o) {
                Ok(doc) => vec![obj(vec![("ok", JValue::Object(doc))])],
                Err(e) => vec![err(id, None, e.error(), &e.reason())],
            },
            Some(r) => match Rev::parse(r) {
                Err(_) => vec![err(id, Some(r), "bad_request", "Invalid rev format")],
                Ok(rev) => {
                    h.db.open_revs(id, &OpenRevs::Revs(vec![rev]), latest, &o)?
                        .into_iter()
                        .map(|x| match x {
                            Ok(doc) => obj(vec![("ok", JValue::Object(doc))]),
                            Err(missing) => err(id, Some(&missing.to_string()), "not_found", "missing"),
                        })
                        .collect()
                }
            },
        };
        results.push(obj(vec![("id", s(id)), ("docs", JValue::Array(found))]));
    }
    Ok(json(200, &obj(vec![("results", JValue::Array(results))])))
}

// ---- _all_docs --------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum Listing {
    All,
    Design,
    Local,
}

/// A string-valued key parameter, from the query or a POST body.
fn key_param(req: &Req, body: &Object, names: &[&str]) -> Result<Option<String>, ApiError> {
    for n in names {
        let v = match req.json_param(n)? {
            Some(v) => Some(v),
            None => body.get(*n).cloned(),
        };
        match v {
            None => continue,
            Some(JValue::Str(t)) => return Ok(Some(t.into())),
            Some(_) => {
                return Err(ApiError::bad_request(format!(
                    "Invalid `{n}`: _all_docs keys are document ids (strings)"
                )))
            }
        }
    }
    Ok(None)
}

fn all_docs(h: &DbHandle, req: &Req, listing: Listing) -> ApiResult {
    let body = match req.method {
        Method::GET | Method::HEAD => Object::new(),
        Method::POST => {
            if req.body.is_empty() {
                Object::new()
            } else {
                req.json_object()?
            }
        }
        _ => return Err(ApiError::method_not_allowed("GET,HEAD,POST")),
    };
    // a query parameter wins over the same one in the body
    let bool_of = |name: &str, d: bool| -> Result<bool, ApiError> {
        match req.flag(name)? {
            Some(b) => Ok(b),
            None => match body.get(name) {
                Some(JValue::Bool(b)) => Ok(*b),
                None => Ok(d),
                Some(_) => Err(ApiError::bad_request(format!("Invalid boolean parameter: {name}"))),
            },
        }
    };
    let uint_of = |name: &str| -> Result<Option<u64>, ApiError> {
        match req.uint(name)? {
            Some(n) => Ok(Some(n)),
            None => match body.get(name) {
                Some(JValue::Int(n)) if *n >= 0 => Ok(Some(*n as u64)),
                None => Ok(None),
                Some(_) => Err(ApiError::bad_request(format!(
                    "Invalid value for unsigned integer: {name}"
                ))),
            },
        }
    };
    let include_docs = bool_of("include_docs", false)?;
    let conflicts = bool_of("conflicts", false)?;
    let limit = uint_of("limit")?;
    let keys = match req.json_param("keys")? {
        Some(k) => Some(k),
        None => body.get("keys").cloned(),
    };
    if let Some(keys) = keys {
        let JValue::Array(keys) = keys else {
            return Err(ApiError::bad_request("`keys` member must be an array."));
        };
        let ids: Vec<String> = keys.iter().map(|k| k.as_str().unwrap_or("").to_string()).collect();
        let mut res = if listing == Listing::Local {
            let mut rows = Vec::new();
            for id in &ids {
                let d = h.db.get_local(id).ok();
                rows.push(lounge_db::DocRow {
                    id: id.clone(),
                    rev: d
                        .as_ref()
                        .and_then(|d| d.get("_rev"))
                        .and_then(JValue::as_str)
                        .and_then(|r| Rev::parse(r).ok()),
                    deleted: false,
                    doc: if include_docs { d } else { None },
                });
            }
            AllDocs {
                total_rows: 0,
                offset: 0,
                rows,
            }
        } else {
            h.db.all_docs_keys(&ids, include_docs, conflicts)?
        };
        if let Some(l) = limit {
            res.rows.truncate(l as usize);
        }
        return Ok(json(
            200,
            &all_docs_json(h, &res, Some(&keys), include_docs, listing, false)?,
        ));
    }
    let key = key_param(req, &body, &["key"])?;
    let mut q = AllDocsQuery {
        start: key.clone().or(key_param(req, &body, &["startkey", "start_key"])?),
        end: key.or(key_param(req, &body, &["endkey", "end_key"])?),
        inclusive_end: bool_of("inclusive_end", true)?,
        descending: bool_of("descending", false)?,
        skip: uint_of("skip")?.unwrap_or(0),
        limit,
        include_docs,
        conflicts,
    };
    if listing == Listing::Design {
        // _design_docs: the range within _design/...
        let (lo, hi) = ("_design/".to_string(), "_design0".to_string());
        let clamp_lo = |k: Option<String>| Some(k.map_or(lo.clone(), |k| k.max(lo.clone())));
        let clamp_hi = |k: Option<String>| Some(k.map_or(hi.clone(), |k| k.min(hi.clone())));
        if q.descending {
            q.start = clamp_hi(q.start);
            q.end = clamp_lo(q.end);
        } else {
            q.start = clamp_lo(q.start);
            q.end = clamp_hi(q.end);
        }
    }
    let res = if listing == Listing::Local {
        h.db.local_docs(&q)?
    } else {
        h.db.all_docs(&q)?
    };
    let with_seq = bool_of("update_seq", false)?;
    Ok(json(
        200,
        &all_docs_json(h, &res, None, include_docs, listing, with_seq)?,
    ))
}

fn all_docs_json(
    h: &DbHandle,
    res: &AllDocs,
    keys: Option<&[JValue]>,
    include_docs: bool,
    listing: Listing,
    with_seq: bool,
) -> Result<JValue, ApiError> {
    let mut rows = Vec::with_capacity(res.rows.len());
    for (i, r) in res.rows.iter().enumerate() {
        let key = keys.map_or_else(|| s(&r.id), |k| k[i].clone());
        let Some(rev) = &r.rev else {
            rows.push(obj(vec![("key", key), ("error", s("not_found"))]));
            continue;
        };
        let mut value = vec![("rev", s(rev.to_string()))];
        if r.deleted {
            value.push(("deleted", JValue::Bool(true)));
        }
        let mut row = vec![("id", s(&r.id)), ("key", key), ("value", obj(value))];
        if include_docs {
            row.push(("doc", r.doc.clone().map_or(JValue::Null, JValue::Object)));
        }
        rows.push(obj(row));
    }
    let (total, offset) = if listing == Listing::Local {
        (JValue::Null, JValue::Null)
    } else {
        (JValue::Int(res.total_rows as i64), JValue::Int(res.offset as i64))
    };
    let mut out = vec![("total_rows", total), ("offset", offset), ("rows", JValue::Array(rows))];
    if with_seq {
        out.push(("update_seq", s(format_seq(h.db.info()?.update_seq))));
    }
    Ok(obj(out))
}
