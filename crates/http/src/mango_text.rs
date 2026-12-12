//! Mango's `text` and `nouveau` indexes (`mango_idx_text`, `mango_idx_nouveau`,
//! `mango_cursor_text`, `mango_cursor_nouveau`): made with `_index`, kept in "query" design
//! documents beside json indexes (`indexes` and `nouveau` members), and used by `_find`
//! when no json index can answer. The selector becomes a Lucene query on the index, and every
//! document found is matched against the selector too.

use lounge_db::{OpenOptions, UpdateOptions};
use lounge_jvalue::{JValue, Object};
use lounge_mango::Selector;
use lounge_search::analyzer::Flavor;
use lounge_search::engine::SearchDef;
use lounge_search::mango::{self, MangoDef};
use lounge_search::search::Request;
use md5::{Digest, Md5};

use crate::couch::{Couch, DbHandle};
use crate::util::{json, obj, s, ApiError, ApiResult, Req};

fn mango_error(status: u16, error: &str, reason: impl Into<String>) -> ApiError {
    ApiError::new(status, error, reason)
}

/// A text or nouveau index.
#[derive(Clone, Debug)]
pub(crate) struct TextIndex {
    pub ddoc: String,
    pub name: String,
    pub flavor: Flavor,
    /// The definition as stored.
    pub def: Object,
    pub mango: MangoDef,
}

pub(crate) fn kind_name(f: Flavor) -> &'static str {
    match f {
        Flavor::Search => "text",
        Flavor::Nouveau => "nouveau",
    }
}

impl TextIndex {
    /// `mango_idx_text:to_json/1`.
    pub fn json(&self) -> JValue {
        obj(vec![
            ("ddoc", s(&self.ddoc)),
            ("name", s(&self.name)),
            ("type", s(kind_name(self.flavor))),
            ("partitioned", JValue::Bool(false)),
            ("def", def_to_json(&self.def)),
        ])
    }

    pub fn search_def(&self, h: &DbHandle) -> Result<SearchDef, ApiError> {
        let d = h.db.open_doc(&self.ddoc, &OpenOptions::default())?;
        SearchDef::from_ddoc(&self.ddoc, &d, self.flavor, &self.name).map_err(crate::search::search_error)
    }
}

/// `def_to_json`: fields as `{name: type}`, all fields as `[]`, an empty partial filter
/// selector left out.
fn def_to_json(def: &Object) -> JValue {
    let mut o = Object::new();
    for (k, v) in def {
        match (&**k, v) {
            ("fields", JValue::Str(_)) => {
                o.insert(k.clone(), JValue::Array(Vec::new()));
            }
            ("fields", JValue::Array(list)) => {
                let l = list
                    .iter()
                    .filter_map(|f| {
                        let name = f.get("name")?.as_str()?;
                        let ty = f.get("type")?.as_str()?;
                        Some(obj(vec![(name, s(ty))]))
                    })
                    .collect();
                o.insert(k.clone(), JValue::Array(l));
            }
            ("partial_filter_selector", JValue::Object(p)) if p.is_empty() => {}
            _ => {
                o.insert(k.clone(), v.clone());
            }
        }
    }
    JValue::Object(o)
}

/// The text and nouveau indexes of a "query" design document (invalid ones left out, as
/// `validate_ddoc` leaves them).
pub(crate) fn of_ddoc(id: &str, doc: &Object) -> Vec<TextIndex> {
    let mut out = Vec::new();
    for flavor in [Flavor::Search, Flavor::Nouveau] {
        let Some(JValue::Object(all)) = doc.get(lounge_search::engine::member(flavor)) else {
            continue;
        };
        for (name, v) in all {
            let Some(JValue::Object(def)) = v.get("index") else {
                continue;
            };
            if validate(def, flavor).is_err() {
                continue;
            }
            let Ok(mango) = MangoDef::from_json(def) else { continue };
            out.push(TextIndex {
                ddoc: id.to_string(),
                name: name.to_string(),
                flavor,
                def: def.clone(),
                mango,
            });
        }
    }
    out
}

fn bad_fields(flavor: Flavor, def: &JValue) -> ApiError {
    let types = match flavor {
        Flavor::Search => "boolean,number, or string",
        Flavor::Nouveau => "boolean,number,string or text",
    };
    mango_error(
        400,
        "invalid_index_fields_definition",
        format!(
            "Text Index field definitions must be of the form {{\"name\": \"non-empty fieldname\", \"type\": \"{types}\"}}. Def: {}",
            def.to_json_string()
        ),
    )
}

/// `do_validate` with `opts()`: the definition with its defaults, checked.
fn validate(index: &Object, flavor: Flavor) -> Result<Object, ApiError> {
    let mut def = Object::new();
    let bad = |k: &str| mango_error(400, "invalid_param", format!("Invalid value for {k}"));
    match index.get("default_analyzer") {
        None => {
            def.insert("default_analyzer".into(), s("keyword"));
        }
        Some(v @ (JValue::Str(_) | JValue::Object(_))) => {
            def.insert("default_analyzer".into(), v.clone());
        }
        Some(_) => return Err(bad("default_analyzer")),
    }
    match index.get("default_field") {
        None => {
            def.insert("default_field".into(), JValue::Object(Object::new()));
        }
        Some(v @ (JValue::Bool(_) | JValue::Object(_))) => {
            def.insert("default_field".into(), v.clone());
        }
        Some(_) => return Err(bad("default_field")),
    }
    for k in ["partial_filter_selector", "selector"] {
        match index.get(k) {
            None => {
                def.insert(k.into(), JValue::Object(Object::new()));
            }
            Some(v @ JValue::Object(_)) => {
                let sel = Selector::parse(v).map_err(|e| mango_error(400, e.kind(), e.0))?;
                let norm = if matches!(v, JValue::Object(o) if o.is_empty()) {
                    v.clone()
                } else {
                    sel.to_json()
                };
                def.insert(k.into(), norm);
            }
            Some(_) => return Err(bad(k)),
        }
    }
    let types: &[&str] = match flavor {
        Flavor::Search => &["string", "number", "boolean"],
        Flavor::Nouveau => &["string", "number", "boolean", "text"],
    };
    match index.get("fields") {
        None => {
            def.insert("fields".into(), s("all_fields"));
        }
        Some(JValue::Str(a)) if &**a == "all_fields" => {
            def.insert("fields".into(), s("all_fields"));
        }
        Some(JValue::Array(list)) if list.is_empty() => {
            def.insert("fields".into(), s("all_fields"));
        }
        Some(f @ JValue::Array(list)) => {
            for x in list {
                // exactly a name and a type
                let ok = matches!(x, JValue::Object(o) if o.len() == 2
                    && matches!(o.get("name"), Some(JValue::Str(n)) if !n.is_empty())
                    && matches!(o.get("type"), Some(JValue::Str(t)) if types.contains(&&**t)));
                if !ok {
                    return Err(bad_fields(flavor, f));
                }
            }
            def.insert("fields".into(), f.clone());
        }
        Some(f) => return Err(bad_fields(flavor, f)),
    }
    match index.get("index_array_lengths") {
        None => {
            def.insert("index_array_lengths".into(), JValue::Bool(true));
        }
        Some(JValue::Bool(b)) => {
            def.insert("index_array_lengths".into(), JValue::Bool(*b));
        }
        Some(_) => return Err(bad("index_array_lengths")),
    }
    Ok(def)
}

/// `construct_analyzer`: the default analyzer, with `$default`'s when the default field is on.
fn analyzer_of(def: &Object) -> JValue {
    let default = def.get("default_analyzer").cloned().unwrap_or_else(|| s("keyword"));
    let (enabled, field_analyzer) = match def.get("default_field") {
        Some(JValue::Bool(b)) => (*b, s("standard")),
        Some(JValue::Object(o)) => (
            !matches!(o.get("enabled"), Some(JValue::Bool(false))),
            o.get("analyzer").cloned().unwrap_or_else(|| s("standard")),
        ),
        _ => (true, s("standard")),
    };
    if !enabled {
        return s("keyword");
    }
    obj(vec![
        ("name", s("perfield")),
        ("default", default),
        ("fields", obj(vec![("$default", field_analyzer)])),
    ])
}

/// `POST /{db}/_index` of type `text` or `nouveau`.
pub(crate) fn create(couch: &Couch, h: &DbHandle, req: &Req, body: &Object, flavor: Flavor) -> ApiResult {
    let index = match body.get("index") {
        Some(JValue::Object(o)) => o,
        Some(other) => {
            return Err(mango_error(
                400,
                "invalid_index",
                format!("Text indexes must be an object, not: {}", other.to_json_string()),
            ))
        }
        None => return Err(mango_error(400, "missing_required_key", "Missing required key: index")),
    };
    let def = validate(index, flavor)?;
    // the name and design document as `mango_idx:gen_name/2` makes them
    let options = serde_json::json!([
        serde_json::Value::from(&JValue::Object(def.clone())),
        body.get("name").map(serde_json::Value::from),
        kind_name(flavor)
    ]);
    let digest = lounge_revtree::rev::hex(&Md5::digest(options.to_string()));
    let ddoc = body
        .get("ddoc")
        .and_then(JValue::as_str)
        .map_or(digest.clone(), String::from);
    let ddoc = if ddoc.starts_with("_design/") {
        ddoc
    } else {
        format!("_design/{ddoc}")
    };
    let name = body.get("name").and_then(JValue::as_str).map_or(digest, String::from);
    let mut doc = match h.db.get_doc(&ddoc, None) {
        Ok(d) => d,
        Err(_) => lounge_db::Doc {
            id: ddoc.clone(),
            ..Default::default()
        },
    };
    if doc.rev().is_some() && doc.body.get("language").and_then(JValue::as_str) != Some("query") {
        return Err(mango_error(
            400,
            "invalid_design_doc",
            format!("{ddoc} is not a query design document"),
        ));
    }
    doc.body.insert("language".into(), s("query"));
    let member = lounge_search::engine::member(flavor);
    let entry = doc
        .body
        .entry(member.into())
        .or_insert_with(|| JValue::Object(Object::new()));
    if !matches!(entry, JValue::Object(_)) {
        *entry = JValue::Object(Object::new());
    }
    let JValue::Object(all) = entry else { unreachable!() };
    if let Some(existing) = all.get(name.as_str()) {
        if existing.get("index") == Some(&JValue::Object(def.clone())) {
            return Ok(json(
                200,
                &obj(vec![("result", s("exists")), ("id", s(&ddoc)), ("name", s(&name))]),
            ));
        }
    }
    let analyzer = analyzer_of(&def);
    all.insert(
        name.as_str().into(),
        obj(vec![("index", JValue::Object(def)), ("analyzer", analyzer)]),
    );
    if let Some(rev) = doc.rev() {
        doc.revs = lounge_db::Revs {
            start: rev.pos,
            ids: vec![rev.id],
        };
    }
    crate::access::update(couch, h, req, vec![doc], UpdateOptions::default())?.remove(0)?;
    h.notify(h.db.info()?.update_seq);
    Ok(json(
        200,
        &obj(vec![("result", s("created")), ("id", s(&ddoc)), ("name", s(&name))]),
    ))
}

/// What `_find` asks of a text index.
pub(crate) struct TextQuery<'a> {
    pub selector: &'a Selector,
    pub sort: &'a [(String, bool)],
    pub limit: u64,
    pub skip: u64,
    pub bookmark: Option<&'a str>,
    pub update: bool,
    pub conflicts: bool,
    pub max_inline: Option<u64>,
    /// Documents with readers the user is not among are left out.
    pub filter: Option<&'a crate::access::DocFilter>,
}

/// The Lucene query and sort a text index gets (`_explain` shows them).
pub(crate) fn query_of(ix: &TextIndex, q: &TextQuery<'_>) -> Result<(String, Option<Vec<String>>), ApiError> {
    let text = mango::convert(q.selector).map_err(|e| mango_error(400, "invalid_operator", e.to_string()))?;
    if q.sort.is_empty() {
        return Ok((text, None));
    }
    let mut sort = Vec::new();
    for (f, asc) in q.sort {
        let field = match ix.flavor {
            Flavor::Search => mango::sort_field(f, q.selector).map_err(|e| {
                let m = e.to_string();
                let reason = m
                    .split_once("text_sort_error: ")
                    .map_or(m.clone(), |(_, r)| r.to_string());
                mango_error(400, "text_sort_error", reason)
            })?,
            Flavor::Nouveau => mango::escape_user(f),
        };
        sort.push(if *asc { field } else { format!("-{field}") });
    }
    Ok((text, Some(sort)))
}

/// A document a text index's `_find` matched: its id and its stored fields (`_id`, `_rev`
/// and attachments apart), unless it was opened whole.
pub(crate) enum Match {
    Raw(String, lounge_db::RawFields<'static>),
    Doc(JValue),
}

/// What a text index's `_find` found: the matches, the bookmark, the documents read.
pub(crate) struct Found {
    pub matches: Vec<Match>,
    pub bookmark: Option<String>,
    pub examined: u64,
}

/// Whether a selector can be matched on a document's stored fields: it looks at no field
/// kept apart (`_rev`, `_conflicts`, ...) and at no array item by position.
fn raw_matchable(sel: &Selector) -> bool {
    sel.fields().iter().all(|f| {
        let path = lounge_mango::split_field(f);
        let special = path.first().is_some_and(|p| p.starts_with('_') && p != "_id");
        !special
            && !path
                .iter()
                .any(|p| !p.is_empty() && p.bytes().all(|c| c.is_ascii_digit()))
    })
}

/// `mango_cursor_text:execute/3`: pages of hits, each document matched against the selector
/// (read from its stored bytes, only the members the selector names, when it can be), until
/// `skip + limit` match.
pub(crate) fn run(h: &DbHandle, ix: &TextIndex, q: &TextQuery<'_>) -> Result<Found, ApiError> {
    let (text, sort) = query_of(ix, q)?;
    let mut found = Found {
        matches: Vec::new(),
        bookmark: q.bookmark.map(str::to_string),
        examined: 0,
    };
    if text.is_empty() || q.limit == 0 {
        return Ok(found);
    }
    let def = ix.search_def(h)?;
    let o = OpenOptions {
        conflicts: q.conflicts,
        max_inline: q.max_inline,
        ..Default::default()
    };
    let raw_ok = raw_matchable(q.selector) && !q.conflicts;
    let ro = lounge_bjdata::ReadOptions::default();
    let mut skip = q.skip;
    let mut seen = std::collections::HashSet::new();
    let mut update = q.update;
    // the search service's limit per page (`dreyfus max_limit`)
    let page = q.limit.saturating_add(q.skip).clamp(1, 200) as usize;
    loop {
        let r = Request {
            q: text.clone(),
            limit: page,
            bookmark: found.bookmark.clone(),
            sort: sort.clone(),
            group_limit: 1,
            top_n: 10,
            ..Default::default()
        };
        let (part, _) = crate::search::run_search(h, &def, &r, update)?;
        update = false;
        if part.hits.is_empty() {
            return Ok(found);
        }
        for hit in &part.hits {
            found.bookmark = Some(lounge_search::search::bookmark_of(&hit.key));
            let m = if raw_ok {
                let Some(raw) = h.db.fields_of(&hit.id)? else { continue };
                found.examined += 1;
                let id = hit.id.as_str();
                let mut lookup = |path: &[String]| -> Option<JValue> {
                    match path {
                        [p] if p == "_id" => Some(s(id)),
                        _ => {
                            let steps: Vec<lounge_bjdata::Step> =
                                path.iter().map(|p| lounge_bjdata::Step::Key(p)).collect();
                            raw.get_path(&steps, &ro).ok().flatten()
                        }
                    }
                };
                if !q.selector.matches_with(&mut lookup) {
                    continue;
                }
                if let Some(x) = q.filter {
                    if !x.admits_value(lookup(&[x.field().to_string()]).as_ref()) {
                        continue;
                    }
                }
                Match::Raw(hit.id.clone(), raw)
            } else {
                let doc = match h.db.open_doc(&hit.id, &o) {
                    Ok(d) => JValue::Object(d),
                    Err(lounge_db::Error::NotFound(_)) => continue,
                    Err(e) => return Err(e.into()),
                };
                found.examined += 1;
                let readable = match (q.filter, &doc) {
                    (Some(x), JValue::Object(o)) => x.admits_doc(o),
                    _ => true,
                };
                if !readable || !q.selector.matches(&doc) {
                    continue;
                }
                Match::Doc(doc)
            };
            if !seen.insert(hit.id.clone()) {
                continue;
            }
            if skip > 0 {
                skip -= 1;
                continue;
            }
            found.matches.push(m);
            if found.matches.len() as u64 >= q.limit {
                return Ok(found);
            }
        }
    }
}

/// `DELETE /{db}/_index/{ddoc}/text|nouveau/{name}`: true when the design document holds no
/// index after.
pub(crate) fn remove(doc: &mut Object, flavor: Flavor, name: &str) -> Result<(), ApiError> {
    let missing = || ApiError::not_found("missing");
    let member = lounge_search::engine::member(flavor);
    let Some(JValue::Object(all)) = doc.get_mut(member) else {
        return Err(missing());
    };
    if all.shift_remove(name).is_none() {
        return Err(missing());
    }
    if all.is_empty() {
        doc.shift_remove(member);
    }
    Ok(())
}

/// Whether a design document still holds any index.
pub(crate) fn holds_indexes(doc: &Object) -> bool {
    let nonempty = |k: &str| matches!(doc.get(k), Some(JValue::Object(o)) if !o.is_empty());
    nonempty("views") || nonempty("indexes") || nonempty("nouveau")
}
