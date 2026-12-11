//! Access levels: LoungeDB's plain-language view of a database's `_security`.
//!
//! `GET /{db}/_access` names the level in effect, `PUT /{db}/_access` sets one, and
//! `GET /_access` lists the databases the request administers (server admins: all). A browser
//! asking `/_access` for HTML gets a page that does the same ([`PAGE`]).
//!
//! | level        | read                        | write                            |
//! |--------------|-----------------------------|----------------------------------|
//! | `open`       | everyone                    | everyone (CouchDB, no members)   |
//! | `public`     | everyone, anonymous too     | admins, plus the `write` list    |
//! | `readers`    | the `read` list             | admins, plus the `write` list    |
//! | `members`    | the `write` list            | the `write` list (CouchDB)       |
//! | `admin_only` | admins                      | admins (CouchDB's default)       |
//!
//! "Admins" are server admins and the database's own admins. Everything is stored in
//! `_security`: `public` and `readers` add a `readers` object there
//! ([`lounge_auth::Security`]), which plain CouchDB ignores.

use axum::body::Body;
use axum::http::{header, HeaderValue, Method};
use axum::response::Response;
use lounge_jvalue::{JValue, Object};

use crate::access::{self, sec_json};
use crate::couch::{Couch, DbHandle};
use crate::util::{json, obj, ok_with, s, ApiError, ApiResult, Req};

const LEVELS: [&str; 5] = ["open", "public", "readers", "members", "admin_only"];

fn bad(reason: impl Into<String>) -> ApiError {
    ApiError::new(400, "bad_request", reason)
}

fn strings(v: Option<&JValue>) -> Vec<String> {
    v.and_then(JValue::as_array)
        .unwrap_or_default()
        .iter()
        .filter_map(|x| x.as_str().map(String::from))
        .collect()
}

fn list(names: Vec<String>, roles: Vec<String>) -> JValue {
    obj(vec![
        ("names", JValue::Array(names.into_iter().map(s).collect())),
        ("roles", JValue::Array(roles.into_iter().map(s).collect())),
    ])
}

/// A `{"names": [...], "roles": [...]}` list from a request, checked.
fn parse_list(v: Option<&JValue>, what: &str) -> Result<(Vec<String>, Vec<String>), ApiError> {
    let Some(v) = v else {
        return Ok((Vec::new(), Vec::new()));
    };
    if matches!(v, JValue::Null) {
        return Ok((Vec::new(), Vec::new()));
    }
    let Some(o) = v.as_object() else {
        return Err(bad(format!("{what} must be an object of names and roles")));
    };
    for k in ["names", "roles"] {
        match o.get(k) {
            None => {}
            Some(JValue::Array(a)) if a.iter().all(|x| x.as_str().is_some_and(|t| !t.is_empty())) => {}
            Some(_) => return Err(bad(format!("{what}.{k} must be a list of non-empty strings"))),
        }
    }
    Ok((strings(o.get("names")), strings(o.get("roles"))))
}

/// The level a `_security` object amounts to.
pub fn describe(sec: &JValue) -> JValue {
    let names = |part: &str, k: &str| strings(sec.get(part).and_then(|p| p.get(k)));
    let (mnames, mroles) = (names("members", "names"), names("members", "roles"));
    // `_admin` among the members only says "admins", which every level includes
    let wroles: Vec<String> = mroles.iter().filter(|r| *r != "_admin").cloned().collect();
    let readers = sec.get("readers");
    let (level, read, write) = match readers {
        Some(r) => {
            let public = matches!(r.get("public"), Some(JValue::Bool(true)));
            let read = obj(vec![
                ("public", JValue::Bool(public)),
                (
                    "names",
                    JValue::Array(names("readers", "names").into_iter().map(s).collect()),
                ),
                (
                    "roles",
                    JValue::Array(names("readers", "roles").into_iter().map(s).collect()),
                ),
            ]);
            (if public { "public" } else { "readers" }, read, list(mnames, wroles))
        }
        None if mnames.is_empty() && mroles.is_empty() => {
            let all = obj(vec![("public", JValue::Bool(true))]);
            ("open", all.clone(), all)
        }
        None if mnames.is_empty() && wroles.is_empty() => ("admin_only", list(vec![], vec![]), list(vec![], vec![])),
        None => {
            let w = list(mnames, wroles);
            ("members", w.clone(), w)
        }
    };
    obj(vec![
        ("level", s(level)),
        ("read", read),
        ("write", write),
        ("admins", list(names("admins", "names"), names("admins", "roles"))),
        ("stats", s(crate::usage::visibility(sec))),
    ])
}

/// The `_security` object for a level, keeping what else `current` holds.
pub fn security_for(body: &JValue, current: &JValue) -> Result<JValue, ApiError> {
    // only who sees the counts
    if body.get("level").is_none() && body.get("stats").is_some() {
        let mut sec: Object = current.as_object().cloned().unwrap_or_default();
        set_stats(&mut sec, body)?;
        return Ok(JValue::Object(sec));
    }
    let level = body
        .get("level")
        .and_then(JValue::as_str)
        .ok_or_else(|| bad(format!("level must be one of {}", LEVELS.join(", "))))?;
    if !LEVELS.contains(&level) {
        return Err(bad(format!(
            "unknown level {level:?}: use one of {}",
            LEVELS.join(", ")
        )));
    }
    let (rnames, rroles) = parse_list(body.get("read"), "read")?;
    let (wnames, wroles) = parse_list(body.get("write"), "write")?;
    let read_given = !(rnames.is_empty() && rroles.is_empty());
    let write_given = !(wnames.is_empty() && wroles.is_empty());
    let admin_role = || list(vec![], vec!["_admin".into()]);
    // writers; with none, the `_admin` role keeps "no members" from meaning everyone
    let writers = || {
        if write_given {
            list(wnames.clone(), wroles.clone())
        } else {
            admin_role()
        }
    };
    let (members, readers) = match level {
        "open" | "admin_only" if read_given || write_given => {
            return Err(bad(format!("the {level} level takes no read or write list")));
        }
        "open" => (list(vec![], vec![]), None),
        "admin_only" => (admin_role(), None),
        "public" if read_given => {
            return Err(bad("the public level is readable by everyone: it takes no read list"));
        }
        "public" => (writers(), Some(obj(vec![("public", JValue::Bool(true))]))),
        "readers" if !read_given => return Err(bad("the readers level needs a read list")),
        "readers" => (writers(), Some(list(rnames, rroles))),
        // members
        _ if !write_given => return Err(bad("the members level needs a write list")),
        _ if read_given => {
            return Err(bad(
                "members read and write alike: give a write list, or use the readers level for read-only users",
            ));
        }
        _ => (writers(), None),
    };
    let mut sec: Object = current.as_object().cloned().unwrap_or_default();
    sec.shift_remove("readers");
    sec.insert("members".into(), members);
    if let Some(r) = readers {
        sec.insert("readers".into(), r);
    }
    match body.get("admins") {
        None => {
            sec.entry("admins".into()).or_insert_with(|| list(vec![], vec![]));
        }
        Some(a) => {
            let (n, r) = parse_list(Some(a), "admins")?;
            sec.insert("admins".into(), list(n, r));
        }
    }
    set_stats(&mut sec, body)?;
    Ok(JValue::Object(sec))
}

/// `"stats"`: who may see the usage counts (`public`, `readers`, `admins`).
fn set_stats(sec: &mut Object, body: &JValue) -> Result<(), ApiError> {
    match body.get("stats") {
        None => Ok(()),
        Some(JValue::Str(v)) if ["public", "readers", "admins"].contains(&v.as_ref()) => {
            sec.insert("stats".into(), JValue::Str(v.clone()));
            Ok(())
        }
        Some(_) => Err(bad("stats must be \"public\", \"readers\" or \"admins\"")),
    }
}

/// `/{db}/_access`.
pub fn db_access(couch: &Couch, h: &DbHandle, req: &Req) -> ApiResult {
    match req.method {
        Method::GET | Method::HEAD => {
            let mut d = describe(&sec_json(h)?);
            if let JValue::Object(o) = &mut d {
                o.insert_before(0, "db".into(), s(h.db.name()));
            }
            Ok(json(200, &d))
        }
        Method::PUT => {
            if couch.is_users_db(h.db.name()) {
                return Err(ApiError::new(
                    403,
                    "forbidden",
                    "The users database guards its documents itself: its access level is fixed.",
                ));
            }
            access::check_db_admin(h, req)?;
            let sec = security_for(&req.json_body()?, &sec_json(h)?)?;
            h.db.set_security(&sec)?;
            let mut d = describe(&sec);
            if let JValue::Object(o) = &mut d {
                o.insert_before(0, "ok".into(), JValue::Bool(true));
            }
            Ok(json(200, &d))
        }
        _ => Err(ApiError::method_not_allowed("GET,HEAD,PUT")),
    }
}

/// `GET /_access`: the databases this request administers, with their levels; or, to a
/// browser, the page.
pub fn server_access(couch: &Couch, req: &Req) -> ApiResult {
    if !matches!(req.method, Method::GET | Method::HEAD) {
        return Err(ApiError::method_not_allowed("GET,HEAD"));
    }
    let wants_html = req
        .header("accept")
        .is_some_and(|a| a.split(',').next().is_some_and(|t| t.trim().starts_with("text/html")));
    if wants_html || req.param("page").is_some() {
        let mut r = Response::new(Body::from(if req.method == Method::HEAD { "" } else { PAGE }));
        r.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        );
        r.headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        return Ok(r);
    }
    if req.user.name.is_none() && !req.user.is_admin() {
        return Err(ApiError::new(
            401,
            "unauthorized",
            "Log in to see the databases you administer.",
        ));
    }
    let mut rows = Vec::new();
    for name in couch.all_dbs() {
        let Ok(h) = couch.get_db(&name) else { continue };
        if !access::is_db_admin(&h, req)? {
            continue;
        }
        let mut d = describe(&sec_json(&h)?);
        if let JValue::Object(o) = &mut d {
            o.insert_before(0, "db".into(), s(&name));
            o.insert("fixed".into(), JValue::Bool(couch.is_users_db(&name)));
        }
        rows.push(d);
    }
    Ok(json(
        200,
        &ok_with(vec![("user", req.user.to_json(None)), ("dbs", JValue::Array(rows))]),
    ))
}

/// The access page: log in, pick a database, choose a level, list users and roles.
pub const PAGE: &str = include_str!("access.html");
