//! Full-text search: CouchDB's `_search` (dreyfus, Lucene in Clouseau) and `_nouveau` APIs,
//! answered by [`lounge_search`] in-process.
//!
//! - `GET|POST /{db}/_design/{ddoc}/_search/{index}`, `.../_search_info/{index}`,
//!   `.../_search_disk_size/{index}`, `POST /{db}/_search_cleanup`, `/_search_analyze`;
//! - `GET|POST /{db}/_design/{ddoc}/_nouveau/{index}`, `.../_nouveau_info/{index}`,
//!   `POST /{db}/_nouveau_cleanup`, `POST /_nouveau_analyze`;
//! - `GET /{db}/_index_info` (`type=view|search|nouveau`): every index of the database.

use std::sync::Arc;
use std::time::Instant;

use axum::http::Method;
use lounge_db::OpenOptions;
use lounge_jvalue::{JValue, Object};
use lounge_search::analyzer::Flavor;
use lounge_search::engine::{Engine, SearchDef};
use lounge_search::search::{self, Request};

use crate::couch::{Couch, DbHandle};
use crate::util::{json, obj, ok_with, s, ApiError, ApiResult, Req};

pub fn search_error(e: lounge_search::Error) -> ApiError {
    match e {
        lounge_search::Error::BadRequest(m) => ApiError::new(400, "bad_request", m),
        lounge_search::Error::NotFound(m) => ApiError::new(404, "not_found", m),
        lounge_search::Error::Internal(m) => ApiError::new(500, "search_error", m),
        lounge_search::Error::Js(e) => ApiError::new(500, "os_process_error", e.to_string()),
        lounge_search::Error::Db(e) => ApiError::new(e.status(), e.error(), e.reason()),
    }
}

fn qp(m: &str) -> ApiError {
    ApiError::new(400, "query_parse_error", m.to_string())
}

/// An index of a design document.
fn def_of(h: &DbHandle, ddoc: &str, name: &str, flavor: Flavor) -> Result<Arc<SearchDef>, ApiError> {
    h.design_read(&format!("search {flavor:?} {ddoc} {name}"), || {
        let d = h.db.open_doc(ddoc, &OpenOptions::default())?;
        SearchDef::from_ddoc(ddoc, &d, flavor, name).map_err(search_error)
    })
}

/// The index of each local shard, brought up to date unless `update` is false.
fn engines(h: &DbHandle, def: &SearchDef, update: bool) -> Result<(Vec<Arc<Engine>>, u64), ApiError> {
    let mut out = Vec::new();
    let t0 = Instant::now();
    for r in h.db.shards() {
        let d = r
            .copies()
            .iter()
            .find_map(|c| c.local())
            .ok_or_else(|| ApiError::new(501, "not_implemented", "search over shards of other nodes"))?;
        let e = Engine::open(d, def).map_err(search_error)?;
        if update {
            e.update(d).map_err(search_error)?;
        }
        out.push(e);
    }
    Ok((out, t0.elapsed().as_micros().max(1) as u64))
}

fn str_list(v: &JValue, what: &str) -> Result<Vec<String>, ApiError> {
    match v {
        JValue::Str(s) => Ok(vec![s.to_string()]),
        JValue::Array(a) => a
            .iter()
            .map(|x| match x {
                JValue::Str(s) => Ok(s.to_string()),
                _ => Err(qp(&format!("all items in {what} parameter must be strings"))),
            })
            .collect(),
        _ => Err(qp(&format!("{what} parameter must be a list of strings"))),
    }
}

fn int(v: &JValue, what: &str) -> Result<i64, ApiError> {
    match v {
        JValue::Int(i) => Ok(*i),
        JValue::UInt(u) => Ok(*u as i64),
        JValue::Str(s) => s
            .trim()
            .parse()
            .map_err(|_| qp(&format!("Invalid value for {what}: {s}"))),
        _ => Err(qp(&format!("Invalid value for {what}"))),
    }
}

fn boolean(v: &JValue, what: &str) -> Result<bool, ApiError> {
    match v {
        JValue::Bool(b) => Ok(*b),
        JValue::Str(s) if &**s == "true" => Ok(true),
        JValue::Str(s) if &**s == "false" => Ok(false),
        _ => Err(qp(&format!("Invalid value for {what}"))),
    }
}

/// A request's parameters: from the query string (values JSON where CouchDB decodes them)
/// for GET, from the JSON body for POST.
struct Params {
    vals: Vec<(String, JValue)>,
}

impl Params {
    fn of(req: &Req, flavor: Flavor) -> Result<Params, ApiError> {
        let mut vals = Vec::new();
        // parameters whose query-string values are JSON
        let json_names: &[&str] = match flavor {
            Flavor::Search => &[
                "sort",
                "limit",
                "group_sort",
                "include_fields",
                "counts",
                "ranges",
                "drilldown",
                "highlight_fields",
                "highlight_pre_tag",
                "highlight_post_tag",
            ],
            Flavor::Nouveau => &["sort", "ranges", "counts"],
        };
        if req.method == Method::POST {
            for (k, v) in req.json_object()? {
                vals.push((k.to_string(), v));
            }
            if let Some(p) = req.param("partition") {
                vals.push(("partition".into(), s(p)));
            }
        } else {
            for (k, v) in &req.query {
                let val = if json_names.contains(&k.as_str()) {
                    match serde_json::from_str::<serde_json::Value>(v) {
                        Ok(j) => JValue::from(j),
                        // Nouveau's sort may be a bare field name
                        Err(_) if flavor == Flavor::Nouveau && k == "sort" => s(v),
                        Err(_) => return Err(qp(&format!("Invalid value for {k}: {v}"))),
                    }
                } else {
                    s(v)
                };
                vals.push((k.clone(), val));
            }
        }
        Ok(Params { vals })
    }

    fn get(&self, k: &str) -> Option<&JValue> {
        self.vals.iter().rev().find(|(n, _)| n == k).map(|(_, v)| v)
    }

    fn all<'a>(&'a self, k: &'a str) -> impl Iterator<Item = &'a JValue> + 'a {
        self.vals.iter().filter(move |(n, _)| n == k).map(|(_, v)| v)
    }
}

/// `_search`'s parameters (dreyfus_httpd), checked.
fn search_request(p: &Params, max_limit: i64) -> Result<(Request, bool, bool), ApiError> {
    let mut r = Request {
        limit: 25,
        group_limit: 1,
        top_n: usize::MAX,
        ..Default::default()
    };
    let q = p.get("q").or_else(|| p.get("query"));
    r.q = match q {
        Some(JValue::Str(s)) => s.to_string(),
        Some(_) => return Err(qp("q must be a string")),
        None => return Err(qp("Query must include a 'q' or 'query' argument")),
    };
    if let Some(v) = p.get("limit") {
        let n = int(v, "limit")?;
        if n > max_limit {
            return Err(qp(&format!(
                "Value for limit is too large, must not exceed {max_limit}"
            )));
        }
        if n < 0 {
            return Err(qp("limit must be greater than or equal to zero"));
        }
        r.limit = n as usize;
    }
    if let Some(v) = p.get("sort") {
        r.sort = Some(str_list(v, "sort")?);
    }
    if let Some(JValue::Str(b)) = p.get("bookmark") {
        r.bookmark = Some(b.to_string());
    }
    let mut include_docs = false;
    if let Some(v) = p.get("include_docs") {
        include_docs = boolean(v, "include_docs")?;
    }
    let mut stale = false;
    if let Some(v) = p.get("stale") {
        match v {
            JValue::Str(s) if &**s == "ok" => stale = true,
            _ => return Err(qp("stale only available as stale=ok")),
        }
    }
    if let Some(v) = p.get("include_fields") {
        r.include_fields = Some(str_list(v, "include_fields")?);
    }
    if let Some(v) = p.get("counts") {
        r.counts = Some(str_list(v, "counts")?);
    }
    r.ranges = p.get("ranges").cloned();
    // drill-down: one dimension per parameter, or a list of them in one
    for v in p.all("drilldown") {
        match v {
            JValue::Array(a) if a.first().is_some_and(|x| matches!(x, JValue::Array(_))) => {
                r.drilldown = a.iter().map(|d| str_list(d, "drilldown")).collect::<Result<_, _>>()?;
            }
            v => r.drilldown.push(str_list(v, "drilldown")?),
        }
    }
    for (name, field) in [("group_by", true), ("group_field", true)] {
        if let (Some(JValue::Str(g)), true) = (p.get(name), field) {
            r.group_field = Some(g.to_string());
        }
    }
    if let Some(v) = p.get("group_sort") {
        r.group_sort = Some(str_list(v, "group_sort")?);
    }
    if let Some(v) = p.get("group_limit") {
        let n = int(v, "group_limit")?;
        if n <= 0 {
            return Err(qp("group_limit must be greater than zero"));
        }
        if n > 200 {
            return Err(qp("Value for group_limit is too large, must not exceed 200"));
        }
        r.group_limit = n as usize;
    }
    if let Some(v) = p.get("highlight_fields") {
        r.highlight_fields = Some(str_list(v, "highlight_fields")?);
    }
    let tag = |k: &str| match p.get(k) {
        Some(JValue::Str(s)) => Some(s.to_string()),
        _ => None,
    };
    r.highlight_pre_tag = tag("highlight_pre_tag");
    r.highlight_post_tag = tag("highlight_post_tag");
    for (k, slot) in [
        ("highlight_number", &mut r.highlight_number),
        ("highlight_size", &mut r.highlight_size),
    ] {
        if let Some(v) = p.get(k) {
            let n = int(v, k)?;
            if n <= 0 {
                return Err(qp(&format!("{k} must be greater than zero")));
            }
            *slot = Some(n as usize);
        }
    }
    if p.get("partition").is_some() {
        return Err(ApiError::bad_request("`partition` not supported on this index"));
    }
    Ok((r, include_docs, !stale))
}

/// `_nouveau`'s parameters (nouveau_httpd), checked.
fn nouveau_request(p: &Params) -> Result<(Request, bool, bool), ApiError> {
    let mut r = Request {
        limit: 25,
        group_limit: 1,
        top_n: 10,
        ..Default::default()
    };
    r.q = match p.get("q") {
        Some(JValue::Str(s)) => s.to_string(),
        _ => return Err(qp("q parameter is mandatory")),
    };
    if let Some(JValue::Str(l)) = p.get("locale") {
        r.locale = Some(l.to_string());
    }
    if let Some(v) = p.get("limit") {
        let n = int(v, "limit").map_err(|_| qp("limit parameter must be an integer"))?;
        if n <= 0 {
            return Err(qp("limit parameter must be greater than zero"));
        }
        r.limit = n as usize;
    }
    if let Some(v) = p.get("top_n") {
        let n = int(v, "top_n").map_err(|_| qp("top_n parameter must be an integer"))?;
        if n <= 0 {
            return Err(qp("top_n parameter must be greater than zero"));
        }
        r.top_n = n as usize;
    }
    if let Some(v) = p.get("sort") {
        r.sort = Some(str_list(v, "sort")?);
    }
    if let Some(v) = p.get("counts") {
        r.counts = Some(str_list(v, "counts")?);
    }
    if let Some(v) = p.get("ranges") {
        if !matches!(v, JValue::Object(_)) {
            return Err(qp("ranges must be an object"));
        }
        r.ranges = Some(v.clone());
    }
    if let Some(JValue::Str(b)) = p.get("bookmark") {
        r.bookmark = Some(b.to_string());
    }
    let update = match p.get("update") {
        None => true,
        Some(v) => boolean(v, "update")?,
    };
    let include_docs = match p.get("include_docs") {
        None => false,
        Some(v) => boolean(v, "include_docs")?,
    };
    if p.get("partition").is_some() {
        return Err(ApiError::bad_request("`partition` not supported on this index"));
    }
    Ok((r, include_docs, update))
}

fn timeout() -> ApiError {
    ApiError::new(
        500,
        "timeout",
        "The request could not be processed in a reasonable amount of time.",
    )
}

/// `GET|POST /{db}/_design/{ddoc}/_search/{index}` and `.../_nouveau/{index}`.
pub fn search_req(couch: &Couch, h: &DbHandle, ddoc: &str, name: &str, flavor: Flavor, req: &Req) -> ApiResult {
    if req.method != Method::GET && req.method != Method::POST {
        return Err(ApiError::method_not_allowed("GET,POST"));
    }
    let started = Instant::now();
    let deadline = crate::node::setting(couch, "fabric", "search_timeout").and_then(|v| v.trim().parse::<u64>().ok());
    let p = Params::of(req, flavor)?;
    let max_limit = crate::node::setting(couch, "dreyfus", "max_limit")
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(200);
    let (r, include_docs, update) = match flavor {
        Flavor::Search => search_request(&p, max_limit)?,
        Flavor::Nouveau => nouveau_request(&p)?,
    };
    let def = def_of(h, ddoc, name, flavor)?;
    let filter = crate::access::doc_filter(h, req)?;
    if filter.is_some() && (r.counts.is_some() || r.ranges.is_some() || r.group_field.is_some()) {
        return Err(ApiError::new(
            403,
            "forbidden",
            "counts, ranges and groups are for database admins when documents have readers (doc_readers)",
        ));
    }
    let (mut merged, latency) = run_search(h, &def, &r, update)?;
    if let Some(f) = &filter {
        merged.hits.retain(|hit| f.admits_id(h, &hit.id));
    }
    if deadline.is_some_and(|ms| started.elapsed().as_millis() as u64 >= ms) {
        return Err(timeout());
    }
    let open = |id: &str| h.db.open_doc(id, &OpenOptions::default()).ok().map(JValue::Object);
    let body = search::respond(&merged, &r, flavor, include_docs, &open, latency);
    Ok(req.reply(200, &body))
}

/// A search over every shard of the database, merged; and how long bringing the indexes up
/// to date took (µs). With `update` false, an index never built is not found.
pub(crate) fn run_search(
    h: &DbHandle,
    def: &SearchDef,
    r: &Request,
    update: bool,
) -> Result<(search::Partial, u64), ApiError> {
    let (engines, latency) = engines(h, def, update)?;
    if !update && engines.iter().all(|e| !e.built()) {
        return Err(ApiError::not_found(format!("index {} has not been built", def.name)));
    }
    let mut parts = Vec::new();
    for e in &engines {
        parts.push(search::run(e, r).map_err(search_error)?);
    }
    let merged = match engines.first() {
        Some(e) => search::merge(parts, r, e).map_err(search_error)?,
        None => search::Partial::default(),
    };
    Ok((merged, latency))
}

/// `GET|POST /{db}/_design/{ddoc}/_view/{view}/_search?q=...` (LoungeDB): full-text search
/// over a view's rows. Each row is indexed by its key (`key`, `key.0`, ...), value (`value`,
/// `value.name`, ...) and document id (`id`), every string also in the default field; the
/// query, sort, bookmarks, counts and ranges are `_search`'s. Rows answer as a view's do,
/// `{"id", "key", "value"}`, with their score (`order`).
pub fn view_search_req(couch: &Couch, h: &DbHandle, ddoc: &str, view: &str, req: &Req) -> ApiResult {
    if req.method != Method::GET && req.method != Method::POST {
        return Err(ApiError::method_not_allowed("GET,POST"));
    }
    let p = Params::of(req, Flavor::Search)?;
    let max_limit = crate::node::setting(couch, "dreyfus", "max_limit")
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(200);
    let (r, include_docs, update) = search_request(&p, max_limit)?;
    let def = h.design_read(&format!("view search {ddoc} {view}"), || {
        let d = h.db.open_doc(ddoc, &OpenOptions::default())?;
        SearchDef::for_view(ddoc, &d, view).map_err(search_error)
    })?;
    let filter = crate::access::doc_filter(h, req)?;
    if filter.is_some() && (r.counts.is_some() || r.ranges.is_some() || r.group_field.is_some()) {
        return Err(ApiError::new(
            403,
            "forbidden",
            "counts, ranges and groups are for database admins when documents have readers (doc_readers)",
        ));
    }
    let (mut merged, _) = run_search(h, &def, &r, update)?;
    if let Some(f) = &filter {
        merged.hits.retain(|hit| f.admits_id(h, &hit.id));
    }
    let open = |id: &str| h.db.open_doc(id, &OpenOptions::default()).ok().map(JValue::Object);
    let body = search::respond(&merged, &r, Flavor::Search, false, &open, 0);
    // rows as a view's: id, key, value (the stored fields), and the score
    let JValue::Object(mut o) = body else {
        return Ok(req.reply(200, &body));
    };
    if let Some(JValue::Array(rows)) = o.get_mut("rows") {
        for (row, hit) in rows.iter_mut().zip(&merged.hits) {
            let mut n = Object::new();
            n.insert("id".into(), s(&hit.id));
            n.insert(
                "key".into(),
                hit.fields.get("key").map_or(JValue::Null, |v| JValue::from(v.clone())),
            );
            n.insert(
                "value".into(),
                hit.fields
                    .get("value")
                    .map_or(JValue::Null, |v| JValue::from(v.clone())),
            );
            if let Some(order) = row.get("order") {
                n.insert("order".into(), order.clone());
            }
            if include_docs {
                n.insert("doc".into(), open(&hit.id).unwrap_or(JValue::Null));
            }
            *row = JValue::Object(n);
        }
    }
    Ok(req.reply(200, &JValue::Object(o)))
}

/// The ids and keys of a view's rows that a full-text query finds (for `$text` in a view's
/// `_find`): `(doc id, key as JSON)`.
pub(crate) fn view_text_rows(
    h: &DbHandle,
    req: &Req,
    ddoc: &str,
    view: &str,
    q: &str,
) -> Result<std::collections::HashSet<(String, String)>, ApiError> {
    let def = h.design_read(&format!("view search {ddoc} {view}"), || {
        let d = h.db.open_doc(ddoc, &OpenOptions::default())?;
        SearchDef::for_view(ddoc, &d, view).map_err(search_error)
    })?;
    let r = Request {
        q: q.to_string(),
        limit: 1_000_000,
        group_limit: 1,
        top_n: usize::MAX,
        ..Default::default()
    };
    let _ = req;
    let (part, _) = run_search(h, &def, &r, true)?;
    Ok(part
        .hits
        .iter()
        .map(|hit| {
            let key = hit.fields.get("key").map_or(JValue::Null, |v| JValue::from(v.clone()));
            (hit.id.clone(), key.to_json_string())
        })
        .collect())
}

/// The numbers of an index, its shards' summed, as `_search_info` and `_nouveau_info` give
/// them.
fn info_of(h: &DbHandle, def: &SearchDef) -> Result<JValue, ApiError> {
    let mut seq = 0u64;
    let mut purge_seq = 0u64;
    let mut docs = 0u64;
    let mut disk = 0u64;
    let mut pending: Vec<u64> = Vec::new();
    for r in h.db.shards() {
        for c in r.copies() {
            let Some(d) = c.local() else { continue };
            let e = Engine::open(d, def).map_err(search_error)?;
            let m = e.meta();
            seq += m.seq;
            purge_seq += m.purge_seq;
            docs += e.doc_count();
            disk += e.disk_size();
            pending.push(d.pending_changes(m.seq).unwrap_or(0));
        }
    }
    let mut up = Object::new();
    let total: u64 = pending.iter().sum();
    up.insert(
        "minimum".into(),
        JValue::UInt(pending.iter().copied().min().unwrap_or(0)),
    );
    up.insert("preferred".into(), JValue::UInt(total));
    up.insert("total".into(), JValue::UInt(total));
    up.insert(
        "maximum".into(),
        JValue::UInt(pending.iter().copied().max().unwrap_or(0)),
    );
    up.insert("copies".into(), JValue::UInt(pending.len() as u64));
    up.insert("copies_expected".into(), JValue::UInt(pending.len() as u64));
    let mut o = Object::new();
    match def.flavor {
        Flavor::Search => {
            o.insert("pending_seq".into(), JValue::UInt(seq));
            o.insert("doc_del_count".into(), JValue::UInt(0));
            o.insert("doc_count".into(), JValue::UInt(docs));
            o.insert("disk_size".into(), JValue::UInt(disk));
            o.insert("committed_seq".into(), JValue::UInt(seq));
            o.insert("purge_seq".into(), JValue::UInt(purge_seq));
        }
        Flavor::Nouveau => {
            o.insert("update_seq".into(), JValue::UInt(seq));
            o.insert("purge_seq".into(), JValue::UInt(purge_seq));
            o.insert("num_docs".into(), JValue::UInt(docs));
            o.insert("disk_size".into(), JValue::UInt(disk));
        }
    }
    o.insert("signature".into(), s(def.signature()));
    o.insert("updates_pending".into(), JValue::Object(up));
    Ok(JValue::Object(o))
}

/// `GET .../_search_info/{index}`, `.../_search_disk_size/{index}`, `.../_nouveau_info/{index}`.
pub fn info_req(h: &DbHandle, ddoc: &str, name: &str, flavor: Flavor, disk_only: bool, req: &Req) -> ApiResult {
    if req.method != Method::GET {
        return Err(ApiError::method_not_allowed("GET"));
    }
    let def = def_of(h, ddoc, name, flavor)?;
    let mut info = info_of(h, &def)?;
    if disk_only {
        if let JValue::Object(o) = &info {
            info = obj(vec![(
                "disk_size",
                o.get("disk_size").cloned().unwrap_or(JValue::UInt(0)),
            )]);
        }
    }
    Ok(json(
        200,
        &obj(vec![("name", s(format!("{ddoc}/{name}"))), ("search_index", info)]),
    ))
}

/// The design documents of a database.
fn ddocs(h: &DbHandle) -> Result<Vec<(String, Object)>, ApiError> {
    let q = lounge_db::AllDocsQuery {
        start: Some("_design/".into()),
        end: Some("_design0".into()),
        inclusive_end: false,
        include_docs: true,
        ..Default::default()
    };
    Ok(h.db
        .all_docs(&q)?
        .rows
        .into_iter()
        .filter_map(|r| r.doc.map(|d| (r.id, d)))
        .collect())
}

/// `POST /{db}/_search_cleanup` and `/{db}/_nouveau_cleanup`: removes the indexes no design
/// document defines.
pub fn cleanup_req(h: &DbHandle, flavor: Flavor, req: &Req) -> ApiResult {
    if req.method != Method::POST {
        return Err(ApiError::method_not_allowed("POST"));
    }
    let live: Vec<String> = ddocs(h)?
        .iter()
        .flat_map(|(id, d)| SearchDef::all(id, d, flavor))
        .map(|d| d.signature())
        .collect();
    for d in h.db.local_shards() {
        lounge_search::engine::cleanup(d, flavor, &live);
    }
    Ok(json(202, &ok_with(vec![])))
}

/// `GET /{db}/_index_info?type=view|search|nouveau`: each index of each design document,
/// with its info.
pub fn index_info_req(h: &DbHandle, req: &Req) -> ApiResult {
    if req.method != Method::GET {
        return Err(ApiError::method_not_allowed("GET"));
    }
    let want = |t: &str| req.param("type").is_none_or(|x| x.split(',').any(|y| y == t));
    let mut views = Vec::new();
    let mut search = Vec::new();
    let mut nouveau = Vec::new();
    for (id, d) in ddocs(h)? {
        if want("view") {
            if let Ok(Some(ix)) = lounge_views::ViewIndex::from_ddoc(&id, &d) {
                let info = lounge_views::info_shards(&ix, h.db.shards()).map_err(crate::views::view_error)?;
                views.push(obj(vec![("ddoc", s(&id)), ("ok", JValue::Bool(true)), ("info", info)]));
            }
        }
        for (flavor, list) in [(Flavor::Search, &mut search), (Flavor::Nouveau, &mut nouveau)] {
            if !want(match flavor {
                Flavor::Search => "search",
                Flavor::Nouveau => "nouveau",
            }) {
                continue;
            }
            for def in SearchDef::all(&id, &d, flavor) {
                let info = info_of(h, &def)?;
                list.push(obj(vec![
                    ("ddoc", s(&id)),
                    ("name", s(&def.name)),
                    ("ok", JValue::Bool(true)),
                    ("info", info),
                ]));
            }
        }
    }
    Ok(json(
        200,
        &obj(vec![
            ("bookmark", JValue::Null),
            ("view_indexes", JValue::Array(views)),
            ("search_indexes", JValue::Array(search)),
            ("nouveau_indexes", JValue::Array(nouveau)),
        ]),
    ))
}

/// `GET|POST /_search_analyze` and `POST /_nouveau_analyze`.
pub fn analyze_req(flavor: Flavor, req: &Req) -> ApiResult {
    let (analyzer, text) = match req.method {
        Method::POST => {
            let o = req.json_object()?;
            (o.get("analyzer").cloned(), o.get("text").cloned())
        }
        Method::GET if flavor == Flavor::Search => (req.param("analyzer").map(s), req.param("text").map(s)),
        _ => {
            return Err(ApiError::method_not_allowed(match flavor {
                Flavor::Search => "GET,POST",
                Flavor::Nouveau => "POST",
            }))
        }
    };
    let analyzer = analyzer.ok_or_else(|| ApiError::bad_request("analyzer parameter is mandatory"))?;
    let text = match text {
        Some(JValue::Str(t)) => t.to_string(),
        Some(_) => return Err(ApiError::bad_request("text parameter must be a string")),
        None => return Err(ApiError::bad_request("text parameter is mandatory")),
    };
    let terms = lounge_search::analyzer::analyze(&analyzer, &text, flavor).map_err(search_error)?;
    Ok(json(
        200,
        &obj(vec![("tokens", JValue::Array(terms.into_iter().map(s).collect()))]),
    ))
}
