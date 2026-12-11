//! Views of shards on other nodes: the queries and answers that cross ([`serve`] answers them
//! on the node holding the shard). The design document travels with each call, so the node
//! builds the same index from it.

use std::ops::Bound;

use lounge_db::{Database, Error as DbError};
use lounge_fabric::wire::{as_bytes, as_u64, b, bytes, get, get_bool, get_list, get_str, get_u64, obj, opt, s, u};
use lounge_fabric::Remote;
use lounge_jvalue::{JValue, Object};

use crate::query::{Row, Update, ViewQuery, ViewResult};
use crate::{Error, ViewIndex};

fn bad(what: &str) -> Error {
    Error::Corrupt(format!("a view message without a valid {what}"))
}

/// An optional value: `[v]` or null (so that a `null` key stays a key).
fn some(v: &Option<JValue>) -> JValue {
    v.as_ref().map_or(JValue::Null, |x| JValue::Array(vec![x.clone()]))
}

fn some_of(v: Option<&JValue>) -> Option<JValue> {
    match v {
        Some(JValue::Array(a)) if a.len() == 1 => Some(a[0].clone()),
        _ => None,
    }
}

fn bound(x: &Bound<Vec<u8>>) -> JValue {
    match x {
        Bound::Unbounded => JValue::Null,
        Bound::Included(k) => obj(vec![("in", bytes(k))]),
        Bound::Excluded(k) => obj(vec![("ex", bytes(k))]),
    }
}

fn bound_of(v: &JValue) -> Bound<Vec<u8>> {
    if let Some(k) = opt(v, "in").and_then(as_bytes) {
        Bound::Included(k)
    } else if let Some(k) = opt(v, "ex").and_then(as_bytes) {
        Bound::Excluded(k)
    } else {
        Bound::Unbounded
    }
}

pub fn query(q: &ViewQuery) -> JValue {
    obj(vec![
        (
            "keys",
            q.keys.as_ref().map_or(JValue::Null, |k| JValue::Array(k.clone())),
        ),
        ("start_key", some(&q.start_key)),
        ("start_docid", q.start_docid.as_deref().map_or(JValue::Null, s)),
        ("end_key", some(&q.end_key)),
        ("end_docid", q.end_docid.as_deref().map_or(JValue::Null, s)),
        ("inclusive_end", b(q.inclusive_end)),
        ("descending", b(q.descending)),
        ("skip", u(q.skip)),
        ("limit", q.limit.map_or(JValue::Null, u)),
        ("include_docs", b(q.include_docs)),
        ("conflicts", b(q.conflicts)),
        ("attachments", b(q.attachments)),
        ("att_encoding_info", b(q.att_encoding_info)),
        ("times", b(q.times)),
        ("max_inline", q.max_inline.map_or(JValue::Null, u)),
        ("reduce", q.reduce.map_or(JValue::Null, b)),
        ("group", b(q.group)),
        ("group_level", q.group_level.map_or(JValue::Null, u)),
        (
            "update",
            s(match q.update {
                Update::True => "true",
                Update::False => "false",
                Update::Lazy => "lazy",
            }),
        ),
        (
            "raw_bounds",
            q.raw_bounds
                .as_ref()
                .map_or(JValue::Null, |(lo, hi)| JValue::Array(vec![bound(lo), bound(hi)])),
        ),
        ("unfinalized", b(q.unfinalized)),
        (
            "filter",
            q.filter.as_ref().map_or(JValue::Null, |f| {
                obj(vec![
                    ("selector", f.selector.to_json()),
                    ("key_names", JValue::Array(f.key_names.iter().map(|n| s(n)).collect())),
                    ("needs_doc", b(f.needs_doc)),
                    (
                        "resume",
                        f.resume
                            .as_ref()
                            .map_or(JValue::Null, |(k, id, n)| JValue::Array(vec![k.clone(), s(id), u(*n)])),
                    ),
                ])
            }),
        ),
    ])
}

pub fn query_of(v: &JValue) -> Result<ViewQuery, Error> {
    let flag = |k: &str| get_bool(v, k).map_err(|_| bad(k));
    Ok(ViewQuery {
        keys: opt(v, "keys").and_then(JValue::as_array).map(<[JValue]>::to_vec),
        start_key: some_of(v.get("start_key")),
        start_docid: opt(v, "start_docid").and_then(JValue::as_str).map(String::from),
        end_key: some_of(v.get("end_key")),
        end_docid: opt(v, "end_docid").and_then(JValue::as_str).map(String::from),
        inclusive_end: flag("inclusive_end")?,
        descending: flag("descending")?,
        skip: get_u64(v, "skip").map_err(|_| bad("skip"))?,
        limit: opt(v, "limit").and_then(as_u64),
        include_docs: flag("include_docs")?,
        conflicts: flag("conflicts")?,
        attachments: flag("attachments")?,
        att_encoding_info: flag("att_encoding_info")?,
        times: matches!(v.get("times"), Some(JValue::Bool(true))),
        max_inline: opt(v, "max_inline").and_then(as_u64),
        reduce: match opt(v, "reduce") {
            Some(JValue::Bool(x)) => Some(*x),
            _ => None,
        },
        group: flag("group")?,
        group_level: opt(v, "group_level").and_then(as_u64),
        update: match v.get("update").and_then(JValue::as_str) {
            Some("false") => Update::False,
            Some("lazy") => Update::Lazy,
            _ => Update::True,
        },
        raw_bounds: match opt(v, "raw_bounds").and_then(JValue::as_array) {
            Some([lo, hi]) => Some((bound_of(lo), bound_of(hi))),
            _ => None,
        },
        unfinalized: flag("unfinalized")?,
        filter: match opt(v, "filter") {
            None | Some(JValue::Null) => None,
            Some(f) => Some(crate::RowFilter {
                selector: lounge_mango::Selector::parse(f.get("selector").ok_or_else(|| bad("filter"))?)
                    .map_err(|_| bad("filter"))?,
                key_names: f
                    .get("key_names")
                    .and_then(JValue::as_array)
                    .unwrap_or_default()
                    .iter()
                    .filter_map(|x| x.as_str().map(String::from))
                    .collect(),
                needs_doc: matches!(f.get("needs_doc"), Some(JValue::Bool(true))),
                resume: match f.get("resume").and_then(JValue::as_array) {
                    Some([k, id, n]) => Some((
                        k.clone(),
                        id.as_str().unwrap_or_default().to_string(),
                        as_u64(n).unwrap_or(0),
                    )),
                    _ => None,
                },
            }),
        },
    })
}

pub fn result(r: &ViewResult) -> JValue {
    match r {
        ViewResult::Map {
            total_rows,
            offset,
            rows,
            update_seq,
        } => obj(vec![
            ("total_rows", u(*total_rows)),
            ("offset", u(*offset)),
            ("update_seq", u(*update_seq)),
            (
                "rows",
                JValue::Array(
                    rows.iter()
                        .map(|r| {
                            obj(vec![
                                ("id", s(&r.id)),
                                ("key", r.key.clone()),
                                ("value", r.value.clone()),
                                ("doc", some(&r.doc)),
                            ])
                        })
                        .collect(),
                ),
            ),
        ]),
        ViewResult::Reduce { rows, update_seq } => obj(vec![
            ("update_seq", u(*update_seq)),
            (
                "groups",
                JValue::Array(
                    rows.iter()
                        .map(|(k, v)| JValue::Array(vec![k.clone(), v.clone()]))
                        .collect(),
                ),
            ),
        ]),
    }
}

pub fn result_of(v: &JValue) -> Result<ViewResult, Error> {
    let update_seq = get_u64(v, "update_seq").map_err(|_| bad("update_seq"))?;
    if let Some(groups) = opt(v, "groups").and_then(JValue::as_array) {
        let rows = groups
            .iter()
            .map(|g| match g.as_array() {
                Some([k, x]) => Ok((k.clone(), x.clone())),
                _ => Err(bad("group")),
            })
            .collect::<Result<_, _>>()?;
        return Ok(ViewResult::Reduce { rows, update_seq });
    }
    let rows = get_list(v, "rows")
        .map_err(|_| bad("rows"))?
        .iter()
        .map(|r| {
            Ok(Row {
                id: get_str(r, "id").map_err(|_| bad("id"))?,
                key: get(r, "key").map_err(|_| bad("key"))?.clone(),
                value: get(r, "value").map_err(|_| bad("value"))?.clone(),
                doc: some_of(r.get("doc")),
            })
        })
        .collect::<Result<_, Error>>()?;
    Ok(ViewResult::Map {
        total_rows: get_u64(v, "total_rows").map_err(|_| bad("total_rows"))?,
        offset: get_u64(v, "offset").map_err(|_| bad("offset"))?,
        rows,
        update_seq,
    })
}

fn ddoc_args(ix: &ViewIndex) -> Vec<(&'static str, JValue)> {
    vec![("ddoc_id", s(&ix.ddoc_id)), ("ddoc", JValue::Object(ix.ddoc_body()))]
}

fn call(r: &Remote, op: &str, mut args: Vec<(&str, JValue)>) -> Result<JValue, Error> {
    args.push(("db", s(&r.db)));
    args.push(("range", s(&r.range)));
    Ok(r.rpc.call(op, obj(args))?)
}

/// A query on a remote shard's index.
pub fn remote_query(r: &Remote, ix: &ViewIndex, view: &str, q: &ViewQuery) -> Result<ViewResult, Error> {
    let mut args = ddoc_args(ix);
    args.push(("view", s(view)));
    args.push(("query", query(q)));
    result_of(&call(r, "view_query", args)?)
}

/// `_info` of a remote shard's index.
pub fn remote_info(r: &Remote, ix: &ViewIndex) -> Result<JValue, Error> {
    call(r, "view_info", ddoc_args(ix))
}

/// Compacts a remote shard's index.
pub fn remote_compact(r: &Remote, ix: &ViewIndex) -> Result<(), Error> {
    call(r, "view_compact", ddoc_args(ix)).map(|_| ())
}

/// Deletes the indexes of a remote shard no design document uses.
pub fn remote_cleanup(r: &Remote, live: &std::collections::HashSet<[u8; 16]>) -> Result<(), Error> {
    let list = live.iter().map(|s| bytes(s)).collect();
    call(r, "view_cleanup", vec![("live", JValue::Array(list))]).map(|_| ())
}

fn index_of(a: &JValue) -> Result<ViewIndex, Error> {
    let id = get_str(a, "ddoc_id").map_err(|_| bad("ddoc_id"))?;
    let body: Object = match get(a, "ddoc").map_err(|_| bad("ddoc"))? {
        JValue::Object(o) => o.clone(),
        _ => return Err(bad("ddoc")),
    };
    ViewIndex::from_ddoc(&id, &body)?.ok_or_else(|| Error::NotFound("missing_named_view".into()))
}

/// Answers a view operation on a shard of this node.
pub fn serve(db: &Database, op: &str, a: &JValue) -> Result<JValue, DbError> {
    let to_db = |e: Error| {
        let (status, error, reason) = e.parts();
        DbError::from_parts_status(status, &error, &reason)
    };
    let r = || -> Result<JValue, Error> {
        Ok(match op {
            "view_query" => {
                let ix = index_of(a)?;
                let q = query_of(get(a, "query").map_err(|_| bad("query"))?)?;
                result(&ix.query(db, &get_str(a, "view").map_err(|_| bad("view"))?, &q)?)
            }
            "view_info" => crate::index::info(&index_of(a)?, db)?,
            "view_compact" => {
                index_of(a)?.file(db)?.compact()?;
                JValue::Null
            }
            "view_cleanup" => {
                let live = get_list(a, "live")
                    .map_err(|_| bad("live"))?
                    .iter()
                    .filter_map(|x| as_bytes(x).and_then(|b| <[u8; 16]>::try_from(b).ok()))
                    .collect();
                crate::index::cleanup_with(db, &live)?;
                JValue::Null
            }
            _ => return Err(Error::BadRequest(format!("unknown view operation {op}"))),
        })
    };
    r().map_err(to_db)
}
