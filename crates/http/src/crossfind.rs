//! `POST /_find` (LoungeDB): one Mango query over many databases, or a view `_find` over the
//! view of the same name in each.
//!
//! `dbs` lists names and patterns (`*` any run of characters, `?` one); none means every
//! database. A database matched only by a pattern is passed over when the request may not
//! read it, or (with `view`) when it has no such view; one named outright is an error then.
//! Databases whose names begin with `_`, and snapshot companions (`{db}$snapshots`), are only
//! searched when named.
//!
//! Without `sort`, databases are searched in name order and a page is filled from the first
//! with matches on; its `bookmark` says where the next page starts. With `sort`, every
//! database is searched at once and the answers merged; `skip` pages through those.

use std::cmp::Ordering;

use axum::http::Method;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use lounge_jvalue::{JValue, Object};

use crate::access;
use crate::couch::Couch;
use crate::util::{json, obj, s, ApiError, ApiResult, Req};

const DEFAULT_LIMIT: u64 = 25;

fn bad(reason: impl Into<String>) -> ApiError {
    ApiError::new(400, "bad_request", reason)
}

/// `*` and `?` globbing.
fn glob(pattern: &str, name: &str) -> bool {
    let (p, n): (Vec<char>, Vec<char>) = (pattern.chars().collect(), name.chars().collect());
    let (mut pi, mut ni) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while ni < n.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == n[ni]) {
            pi += 1;
            ni += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some((pi, ni));
            pi += 1;
        } else if let Some((sp, sn)) = star {
            pi = sp + 1;
            ni = sn + 1;
            star = Some((sp, sn + 1));
        } else {
            return false;
        }
    }
    p[pi..].iter().all(|c| *c == '*')
}

/// The databases a `dbs` list names: (name, named outright), in name order.
fn databases(couch: &Couch, dbs: Option<&JValue>) -> Result<Vec<(String, bool)>, ApiError> {
    let patterns: Vec<String> = match dbs {
        None | Some(JValue::Null) => vec!["*".into()],
        Some(JValue::Str(p)) => vec![p.to_string()],
        Some(JValue::Array(a)) => a
            .iter()
            .map(|x| {
                x.as_str()
                    .map(String::from)
                    .ok_or_else(|| bad("dbs must be a list of names and patterns"))
            })
            .collect::<Result<_, _>>()?,
        Some(_) => return Err(bad("dbs must be a list of names and patterns")),
    };
    if patterns.is_empty() {
        return Err(bad("dbs is empty"));
    }
    let all = couch.all_dbs();
    let mut out: Vec<(String, bool)> = Vec::new();
    for name in all {
        let named = patterns.contains(&name);
        // system databases and snapshot companions only when named
        let matched = named
            || (!name.starts_with('_')
                && !crate::snapshot::is_companion(&name)
                && patterns.iter().any(|p| glob(p, &name)));
        if matched {
            out.push((name, named));
        }
    }
    // a name that is no database
    for p in &patterns {
        if !p.contains(['*', '?']) && !out.iter().any(|(n, _)| n == p) {
            return Err(ApiError::not_found(format!("Database does not exist: {p}")));
        }
    }
    Ok(out)
}

/// One database's answer, as rows with the database's name.
struct Part {
    db: String,
    rows: Vec<JValue>,
    bookmark: Option<String>,
    warning: Option<String>,
}

/// Runs the query on one database: `None` when it is passed over (not readable, no view).
fn on_db(
    couch: &Couch,
    req: &Req,
    name: &str,
    named: bool,
    view: Option<(&str, &str)>,
    body: &Object,
) -> Result<Option<Part>, ApiError> {
    let h = couch.get_db(name)?;
    let sub = Req {
        method: Method::POST,
        path: vec![name.to_string(), "_find".into()],
        query: Vec::new(),
        headers: Default::default(),
        body: JValue::Object(body.clone()).to_json_string().into_bytes().into(),
        user: req.user.clone(),
        max_inline: req.max_inline,
    };
    let allowed = access::check_member(couch, &h, &sub)
        .and_then(|_| access::check_users_reading(couch, &h, &sub, view.is_some()));
    if let Err(e) = allowed {
        return if named { Err(e) } else { Ok(None) };
    }
    couch.usage.add(
        name,
        crate::usage::Scope::Db,
        if view.is_some() {
            "view_find_queries"
        } else {
            "find_queries"
        },
        1,
    );
    let answer = match view {
        Some((ddoc, v)) => match crate::viewfind::view_find_value(&h, &format!("_design/{ddoc}"), v, &sub) {
            Err(e) if e.status == 404 && !named => return Ok(None),
            r => r,
        },
        None => crate::find::find_value(&h, &sub),
    };
    let answer = answer.map_err(|mut e| {
        e.reason = format!("{name}: {}", e.reason);
        e
    })?;
    let list = if view.is_some() { "rows" } else { "docs" };
    let rows = answer
        .get(list)
        .and_then(JValue::as_array)
        .unwrap_or_default()
        .iter()
        .map(|r| match (view, r) {
            // a view row with its database first
            (Some(_), JValue::Object(o)) => {
                let mut row = Object::with_capacity(o.len() + 1);
                row.insert("db".into(), s(name));
                row.extend(o.clone());
                JValue::Object(row)
            }
            _ => obj(vec![("db", s(name)), ("doc", r.clone())]),
        })
        .collect();
    Ok(Some(Part {
        db: name.to_string(),
        rows,
        bookmark: answer.get("bookmark").and_then(JValue::as_str).map(String::from),
        warning: answer.get("warning").and_then(JValue::as_str).map(String::from),
    }))
}

fn bookmark_text(db: &str, inner: Option<&str>) -> String {
    let b = JValue::Array(vec![s(db), inner.map_or(JValue::Null, s)]);
    URL_SAFE_NO_PAD.encode(b.to_json_string())
}

fn bookmark_of(t: &str) -> Result<(String, Option<String>), ApiError> {
    let invalid = || ApiError::new(400, "invalid_bookmark", format!("Invalid bookmark value: {t}"));
    let bytes = URL_SAFE_NO_PAD.decode(t.trim_end_matches('=')).map_err(|_| invalid())?;
    let v: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
    match v.as_array().map(Vec::as_slice) {
        Some([serde_json::Value::String(db), inner]) => Ok((db.clone(), inner.as_str().map(String::from))),
        _ => Err(invalid()),
    }
}

/// `POST /_find`.
pub fn cross_find(couch: &Couch, req: &Req) -> ApiResult {
    if req.method != Method::POST {
        return Err(ApiError::method_not_allowed("POST"));
    }
    let mut body = req.json_object()?;
    let dbs = databases(couch, body.get("dbs"))?;
    let view = match body.shift_remove("view") {
        None => None,
        Some(JValue::Str(v)) => match v.split_once('/') {
            Some((d, n)) if !d.is_empty() && !n.is_empty() => Some((d.to_string(), n.to_string())),
            _ => return Err(bad("view must be \"ddoc/view\"")),
        },
        Some(_) => return Err(bad("view must be \"ddoc/view\"")),
    };
    body.shift_remove("dbs");
    let uint = |k: &str, d: u64| -> Result<u64, ApiError> {
        match body.get(k) {
            None => Ok(d),
            Some(JValue::Int(i)) if *i >= 0 => Ok(*i as u64),
            Some(JValue::UInt(u)) => Ok(*u),
            Some(_) => Err(bad(format!("{k} must be a non-negative integer"))),
        }
    };
    let limit = uint("limit", DEFAULT_LIMIT)?;
    let skip = uint("skip", 0)?;
    let sort: Vec<(Vec<String>, bool)> = match body.get("sort") {
        None => Vec::new(),
        Some(JValue::Array(a)) => a
            .iter()
            .map(|x| match x {
                JValue::Str(f) => Ok((lounge_mango::split_field(f), false)),
                JValue::Object(o) if o.len() == 1 => {
                    let (f, d) = o.iter().next().expect("one");
                    Ok((lounge_mango::split_field(f), d.as_str() == Some("desc")))
                }
                _ => Err(bad("sort must be a list of fields or {field: direction}")),
            })
            .collect::<Result<_, _>>()?,
        Some(_) => return Err(bad("sort must be a list")),
    };
    let resume = match body.shift_remove("bookmark") {
        None | Some(JValue::Null) => None,
        Some(JValue::Str(b)) if b.is_empty() || b.as_ref() == "nil" => None,
        Some(JValue::Str(b)) if sort.is_empty() => Some(bookmark_of(&b)?),
        Some(JValue::Str(_)) => return Err(bad("with sort, page with skip: there is no bookmark")),
        Some(_) => return Err(bad("bookmark must be a string")),
    };
    let view_ref = view.as_ref().map(|(d, v)| (d.as_str(), v.as_str()));
    let want = skip.saturating_add(limit);
    let mut rows: Vec<JValue> = Vec::new();
    let mut warnings = Object::new();
    let mut searched = Vec::new();
    let mut bookmark = None;
    if sort.is_empty() {
        // database after database, each from where the last page stopped
        let mut inner = None;
        let mut started = resume.is_none();
        for (name, named) in &dbs {
            if !started {
                let (bdb, b) = resume.as_ref().expect("resuming");
                match name.as_str().cmp(bdb.as_str()) {
                    Ordering::Less => continue,
                    Ordering::Equal => inner = b.clone(),
                    Ordering::Greater => {}
                }
                started = true;
            }
            let mut q = body.clone();
            q.insert("limit".into(), JValue::UInt(want - rows.len() as u64));
            q.insert("skip".into(), JValue::UInt(0));
            if let Some(b) = inner.take() {
                q.insert("bookmark".into(), s(b));
            }
            let Some(part) = on_db(couch, req, name, *named, view_ref, &q)? else {
                continue;
            };
            searched.push(s(&part.db));
            if let Some(w) = part.warning {
                warnings.insert(part.db.as_str().into(), s(w));
            }
            rows.extend(part.rows);
            if rows.len() as u64 >= want {
                bookmark = Some(bookmark_text(&part.db, part.bookmark.as_deref()));
                break;
            }
        }
        rows.drain(..(skip as usize).min(rows.len()));
    } else {
        // every database at once, then merged in order
        let mut q = body.clone();
        q.insert("limit".into(), JValue::UInt(want));
        q.insert("skip".into(), JValue::UInt(0));
        let parts: Vec<Result<Option<Part>, ApiError>> = std::thread::scope(|sc| {
            let handles: Vec<_> = dbs
                .iter()
                .map(|(name, named)| {
                    let q = &q;
                    sc.spawn(move || on_db(couch, req, name, *named, view_ref, q))
                })
                .collect();
            handles
                .into_iter()
                .map(|h| {
                    h.join()
                        .unwrap_or_else(|_| Err(ApiError::new(500, "internal_server_error", "a search failed")))
                })
                .collect()
        });
        for p in parts {
            let Some(part) = p? else { continue };
            searched.push(s(&part.db));
            if let Some(w) = part.warning {
                warnings.insert(part.db.as_str().into(), s(w));
            }
            rows.extend(part.rows);
        }
        // the fields sorted on: of the document (a _find), or of the row (a view's)
        let field = |r: &JValue, path: &[String]| -> Option<JValue> {
            let base = if view.is_some() { Some(r) } else { r.get("doc") };
            base.and_then(|b| lounge_mango::get(b, path)).cloned()
        };
        rows.sort_by(|a, b| {
            for (path, desc) in &sort {
                let o = match (field(a, path), field(b, path)) {
                    (Some(x), Some(y)) => lounge_collate::compare(&x, &y),
                    (None, Some(_)) => Ordering::Less,
                    (Some(_), None) => Ordering::Greater,
                    (None, None) => Ordering::Equal,
                };
                let o = if *desc { o.reverse() } else { o };
                if o != Ordering::Equal {
                    return o;
                }
            }
            // ties: by database
            a.get("db")
                .and_then(JValue::as_str)
                .cmp(&b.get("db").and_then(JValue::as_str))
        });
        rows = rows.into_iter().skip(skip as usize).take(limit as usize).collect();
    }
    let mut out = vec![
        ("rows", JValue::Array(rows)),
        ("bookmark", bookmark.map_or(JValue::Null, s)),
        ("dbs", JValue::Array(searched)),
    ];
    if !warnings.is_empty() {
        out.push(("warnings", JValue::Object(warnings)));
    }
    let out = obj(out);
    Ok(if req.wants_bjdata() {
        crate::util::bjdata(200, &out)
    } else {
        json(200, &out)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn globs() {
        assert!(glob("*", "a"));
        assert!(glob("study*", "study12"));
        assert!(glob("study?", "study1"));
        assert!(!glob("study?", "study12"));
        assert!(glob("*-raw", "s1-raw"));
        assert!(glob("a*b*c", "axxbyyc"));
        assert!(!glob("a*b*c", "axxbyy"));
        assert!(glob("exact", "exact"));
        assert!(!glob("exact", "exactly"));
    }

    #[test]
    fn bookmarks() {
        let t = bookmark_text("db1", Some("abc"));
        assert_eq!(bookmark_of(&t).unwrap(), ("db1".to_string(), Some("abc".to_string())));
        let t = bookmark_text("db1", None);
        assert_eq!(bookmark_of(&t).unwrap(), ("db1".to_string(), None));
        assert!(bookmark_of("!").is_err());
    }
}
