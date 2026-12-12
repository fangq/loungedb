//! `$search` and `$searchMeta`, the first stage of a pipeline (MongoDB Atlas Search's
//! syntax): full-text search over one of the database's search indexes (`_search`,
//! `_nouveau`, or a Mango `text`/`nouveau` index), or over a view's rows.
//!
//! ```json
//! {"$search": {"index": "s/ds", "text": {"query": "working memory", "path": "name"}}}
//! {"$search": {"index": "s/ds", "compound": {
//!     "must": [{"text": {"query": "memory", "path": {"wildcard": "*"}}}],
//!     "filter": [{"range": {"path": "subjects", "gte": 20}}],
//!     "mustNot": [{"equals": {"path": "license", "value": "PDDL"}}]}}}
//! {"$search": {"view": "app/by_title", "text": {"query": "balloon", "path": "key"}}}
//! {"$searchMeta": {"index": "s/ds", "facet": {"operator": {"text": {...}},
//!     "facets": {"lic": {"type": "string", "path": "license", "numBuckets": 5},
//!                "size": {"type": "number", "path": "subjects", "boundaries": [0, 20, 100]}}}}}
//! ```
//!
//! Operators: `text` (`fuzzy`), `phrase` (`slop`), `wildcard`, `regex`, `range`, `equals`,
//! `in`, `exists`, `queryString` and `lucene` (Lucene's syntax, as `_search` takes), and
//! `compound` (`must`, `filter`, `should`, `mustNot`). `path` names the index's fields (of a
//! Mango index: the document's fields), or `{"wildcard": "*"}` for the default field. Each
//! hit is a document (a view's: `{_id, key, value}`) with its score for `{"$meta":
//! "searchScore"}`, in the order of the search (best first, or `sort`); only the fields
//! later stages read are read.

use lounge_jvalue::{JValue, Object};
use lounge_search::analyzer::Flavor;
use lounge_search::engine::SearchDef;
use lounge_search::mango;
use lounge_search::search::{KeyVal, Request};

use crate::aggregate::{bad, field_path, Ctx, SCORE};
use crate::util::{obj, s, ApiError};

/// The most hits a `$search` hands on.
const MAX_HITS: usize = 100_000;

/// How fields are named in the index searched.
struct Naming {
    /// A Mango index: `path:type`, escaped.
    mango: bool,
    default: &'static str,
}

impl Naming {
    fn field(&self, path: &JValue, ty: &str) -> Result<Vec<String>, ApiError> {
        let one = |p: &str| -> String {
            if self.mango {
                if p == "$default" {
                    "$default".into()
                } else {
                    mango::escape_user(&format!("{p}:{ty}"))
                }
            } else {
                escape_field(p)
            }
        };
        match path {
            JValue::Str(p) => Ok(vec![one(p)]),
            JValue::Array(l) => l
                .iter()
                .map(|x| match x {
                    JValue::Str(p) => Ok(one(p)),
                    JValue::Object(o) if o.contains_key("wildcard") => Ok(self.default.to_string()),
                    _ => Err(bad("a path is a field name, a list of them, or {\"wildcard\": \"*\"}")),
                })
                .collect(),
            JValue::Object(o) if o.contains_key("wildcard") => Ok(vec![self.default.to_string()]),
            _ => Err(bad("a path is a field name, a list of them, or {\"wildcard\": \"*\"}")),
        }
    }
}

/// A field name in Lucene's query syntax (special characters escaped).
fn escape_field(p: &str) -> String {
    let mut out = String::new();
    for c in p.chars() {
        if "+-&|!(){}[]^\"~*?:\\/ ".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

fn strings(v: &JValue, what: &str) -> Result<Vec<String>, ApiError> {
    match v {
        JValue::Str(t) => Ok(vec![t.to_string()]),
        JValue::Array(l) => l
            .iter()
            .map(|x| {
                x.as_str()
                    .map(String::from)
                    .ok_or_else(|| bad(format!("{what} takes strings")))
            })
            .collect(),
        _ => Err(bad(format!("{what} takes a string or a list of them"))),
    }
}

fn num(v: &JValue) -> Option<f64> {
    match v {
        JValue::Int(i) => Some(*i as f64),
        JValue::UInt(u) => Some(*u as f64),
        JValue::Float(f) => Some(*f),
        JValue::BigNum(t) => t.parse().ok(),
        _ => None,
    }
}

fn any_of(parts: Vec<String>) -> String {
    match parts.len() {
        0 => String::new(),
        1 => parts.into_iter().next().expect("one"),
        _ => format!("({})", parts.join(" OR ")),
    }
}

/// A value in Lucene's query syntax.
fn value(v: &JValue) -> Result<(String, &'static str), ApiError> {
    Ok(match v {
        JValue::Bool(b) => (b.to_string(), "boolean"),
        JValue::Str(t) => (format!("\"{}\"", mango::escape_value(t)), "string"),
        v if num(v).is_some() => (v.to_json_string(), "number"),
        JValue::Null => ("true".into(), "null"),
        _ => return Err(bad("equals takes a string, number, boolean or null")),
    })
}

/// An Atlas Search operator as a Lucene query.
fn query_of(op: &str, spec: &JValue, n: &Naming) -> Result<String, ApiError> {
    let o = match spec {
        JValue::Object(o) => o,
        _ => return Err(bad(format!("{op} takes an object"))),
    };
    let path = || o.get("path").ok_or_else(|| bad(format!("{op} needs a path")));
    let need = |k: &str| o.get(k).ok_or_else(|| bad(format!("{op} needs {k}")));
    Ok(match op {
        "text" => {
            let edits = o
                .get("fuzzy")
                .map(|f| f.get("maxEdits").and_then(num).unwrap_or(2.0) as u8)
                .map(|e| format!("~{}", e.min(2)));
            let words: Vec<String> = strings(need("query")?, "query")?
                .iter()
                .flat_map(|q| q.split_whitespace().map(String::from).collect::<Vec<_>>())
                .map(|w| format!("{}{}", mango::escape_value(&w), edits.clone().unwrap_or_default()))
                .collect();
            if words.is_empty() {
                return Err(bad("text needs words to search"));
            }
            let fields = n.field(path()?, "string")?;
            any_of(fields.iter().map(|f| format!("{f}:({})", words.join(" "))).collect())
        }
        "phrase" => {
            let slop = o
                .get("slop")
                .and_then(num)
                .map_or(String::new(), |s| format!("~{}", s as u32));
            let qs = strings(need("query")?, "query")?;
            let fields = n.field(path()?, "string")?;
            any_of(
                fields
                    .iter()
                    .flat_map(|f| {
                        let slop = slop.clone();
                        qs.iter()
                            .map(move |q| format!("{f}:\"{}\"{slop}", q.replace('\\', "\\\\").replace('"', "\\\"")))
                    })
                    .collect(),
            )
        }
        "wildcard" | "regex" => {
            let qs = strings(need("query")?, "query")?;
            let fields = n.field(path()?, "string")?;
            any_of(
                fields
                    .iter()
                    .flat_map(|f| {
                        qs.iter().map(move |q| {
                            if op == "regex" {
                                format!("{f}:/{}/", q.replace('/', "\\/"))
                            } else {
                                // the pattern's * and ? stay; other special characters escaped
                                let mut p = String::new();
                                for c in q.chars() {
                                    if c != '*' && c != '?' && "+-&|!(){}[]^\"~:\\/ ".contains(c) {
                                        p.push('\\');
                                    }
                                    p.push(c);
                                }
                                format!("{f}:{p}")
                            }
                        })
                    })
                    .collect(),
            )
        }
        "range" => {
            let bound = |k: &str| o.get(k);
            let (lo, lo_inc) = match (bound("gte"), bound("gt")) {
                (Some(v), _) => (Some(v), true),
                (None, Some(v)) => (Some(v), false),
                _ => (None, true),
            };
            let (hi, hi_inc) = match (bound("lte"), bound("lt")) {
                (Some(v), _) => (Some(v), true),
                (None, Some(v)) => (Some(v), false),
                _ => (None, true),
            };
            let numeric = lo.or(hi).is_some_and(|v| num(v).is_some());
            let show = |v: Option<&JValue>| -> String {
                match v {
                    None => "*".into(),
                    Some(JValue::Str(t)) => format!("\"{}\"", mango::escape_value(t)),
                    Some(v) => v.to_json_string(),
                }
            };
            let fields = n.field(path()?, if numeric { "number" } else { "string" })?;
            let r = format!(
                "{}{} TO {}{}",
                if lo_inc { '[' } else { '{' },
                show(lo),
                show(hi),
                if hi_inc { ']' } else { '}' }
            );
            any_of(fields.iter().map(|f| format!("{f}:{r}")).collect())
        }
        "equals" => {
            let (v, ty) = value(need("value")?)?;
            any_of(n.field(path()?, ty)?.iter().map(|f| format!("{f}:{v}")).collect())
        }
        "in" => {
            let JValue::Array(vals) = need("value")? else {
                return Err(bad("in takes a list of values"));
            };
            let mut parts = Vec::new();
            for x in vals {
                let (v, ty) = value(x)?;
                for f in n.field(path()?, ty)? {
                    parts.push(format!("{f}:{v}"));
                }
            }
            any_of(parts)
        }
        "exists" => {
            let p = path()?.as_str().ok_or_else(|| bad("exists takes one path"))?;
            if n.mango {
                let steps = field_path(p);
                let mut colon = steps.clone();
                if let Some(l) = colon.last_mut() {
                    l.push(':');
                }
                let esc = |v: &[String]| v.iter().map(|x| mango::escape_field(x)).collect::<Vec<_>>().join(".");
                format!("($fieldnames:{}* OR $fieldnames:{}.*)", esc(&colon), esc(&steps))
            } else {
                format!("{}:*", escape_field(p))
            }
        }
        "queryString" | "lucene" => match spec {
            JValue::Str(q) => q.to_string(),
            _ => o
                .get("query")
                .and_then(JValue::as_str)
                .ok_or_else(|| bad(format!("{op} needs a query")))?
                .to_string(),
        },
        "compound" => {
            let list = |k: &str| -> Result<Vec<String>, ApiError> {
                match o.get(k) {
                    None => Ok(Vec::new()),
                    Some(JValue::Array(l)) => l.iter().map(|x| operator_query(x, n)).collect(),
                    Some(one) => Ok(vec![operator_query(one, n)?]),
                }
            };
            let (must, filter, should, not) = (list("must")?, list("filter")?, list("should")?, list("mustNot")?);
            let mut parts: Vec<String> = Vec::new();
            for q in must.iter().chain(&filter) {
                parts.push(format!("+({q})"));
            }
            let required = !parts.is_empty();
            if !required && !should.is_empty() && not.is_empty() {
                return Ok(any_of(should.into_iter().map(|q| format!("({q})")).collect()));
            }
            for q in &should {
                parts.push(if required { format!("({q})") } else { format!("+({q})") });
            }
            if parts.is_empty() {
                parts.push("*:*".into());
            }
            for q in &not {
                parts.push(format!("-({q})"));
            }
            parts.join(" ")
        }
        other => return Err(bad(format!("unsupported search operator {other}"))),
    })
}

/// The one operator of an object (`{"text": {...}}`), as a Lucene query.
fn operator_query(v: &JValue, n: &Naming) -> Result<String, ApiError> {
    let JValue::Object(o) = v else {
        return Err(bad("an operator is an object"));
    };
    let (op, spec) = o
        .iter()
        .find(|(k, _)| OPERATORS.contains(&&***k))
        .ok_or_else(|| bad("an operator is one of text, phrase, wildcard, regex, range, equals, in, exists, queryString, lucene, compound"))?;
    query_of(op, spec, n)
}

const OPERATORS: &[&str] = &[
    "text",
    "phrase",
    "wildcard",
    "regex",
    "range",
    "equals",
    "in",
    "exists",
    "queryString",
    "lucene",
    "compound",
];

/// The search index a stage names (`ddoc/name`, or a name), or the only one.
fn index_def(ctx: &Ctx, name: Option<&str>) -> Result<SearchDef, ApiError> {
    let q = lounge_db::AllDocsQuery {
        start: Some("_design/".into()),
        end: Some("_design0".into()),
        inclusive_end: false,
        include_docs: true,
        ..Default::default()
    };
    let mut all = Vec::new();
    for row in ctx.h.db.all_docs(&q)?.rows {
        if let Some(d) = row.doc {
            for flavor in [Flavor::Search, Flavor::Nouveau] {
                all.extend(SearchDef::all(&row.id, &d, flavor));
            }
        }
    }
    let matches: Vec<SearchDef> = match name {
        None | Some("default") if all.len() == 1 => all,
        None => return Err(bad("$search needs index: the database has several, or none")),
        Some(n) => {
            let (ddoc, ix) = match n.split_once('/') {
                Some((d, i)) => (Some(format!("_design/{}", d.trim_start_matches("_design/"))), i),
                None => (None, n),
            };
            all.into_iter()
                .filter(|d| d.name == ix && ddoc.as_ref().is_none_or(|x| *x == d.ddoc_id))
                .collect()
        }
    };
    match matches.len() {
        1 => Ok(matches.into_iter().next().expect("one")),
        0 => Err(ApiError::not_found(format!(
            "no search index {}",
            name.unwrap_or("default")
        ))),
        _ => Err(bad(format!(
            "several search indexes are named {}: give ddoc/name",
            name.unwrap_or("")
        ))),
    }
}

/// Sort keys of `$search`'s `sort` (`{field: 1|-1}`; `{"$meta": "searchScore"}`).
fn sort_of(v: &JValue, n: &Naming) -> Result<Vec<String>, ApiError> {
    let JValue::Object(o) = v else {
        return Err(bad("sort takes an object"));
    };
    let mut out = Vec::new();
    for (k, d) in o {
        let desc = match (num(d), d) {
            (Some(x), _) => x < 0.0,
            (_, JValue::Object(m)) if m.contains_key("$meta") => {
                out.push("<score>".into());
                continue;
            }
            _ => return Err(bad("sort takes 1 or -1 per field")),
        };
        let field = if n.mango {
            let (name, ty) = match k.rsplit_once(':') {
                Some((nm, t @ ("string" | "number"))) => (nm.to_string(), t),
                _ => (k.to_string(), "string"),
            };
            format!("{}<{ty}>", mango::escape_user(&format!("{name}:{ty}")))
        } else {
            escape_field(k)
        };
        out.push(if desc { format!("-{field}") } else { field });
    }
    Ok(out)
}

/// The facets of `$searchMeta`: string fields to count, number ranges.
type Facets = Vec<(String, String, Option<usize>, Option<(Vec<JValue>, Option<JValue>)>)>;

fn facets_of(v: &JValue, n: &Naming) -> Result<Facets, ApiError> {
    let JValue::Object(o) = v else {
        return Err(bad("facets takes an object"));
    };
    let mut out = Vec::new();
    for (name, f) in o {
        let JValue::Object(f) = f else {
            return Err(bad("a facet is an object"));
        };
        let path = f.get("path").ok_or_else(|| bad("a facet needs a path"))?;
        match f.get("type").and_then(JValue::as_str) {
            Some("string") => {
                let field = n.field(path, "string")?.remove(0);
                let k = f.get("numBuckets").and_then(num).map(|x| x as usize);
                out.push((name.to_string(), field, k, None));
            }
            Some("number") => {
                let field = n.field(path, "number")?.remove(0);
                let bounds = match f.get("boundaries") {
                    Some(JValue::Array(b)) if b.len() >= 2 => b.clone(),
                    _ => return Err(bad("a number facet needs boundaries")),
                };
                out.push((name.to_string(), field, None, Some((bounds, f.get("default").cloned()))));
            }
            _ => return Err(bad("a facet's type is string or number")),
        }
    }
    Ok(out)
}

/// Runs a `$search`/`$searchMeta` stage: the documents it gives, and what `execution_stats`
/// and `_explain` show of it.
pub(crate) fn search_stage(
    ctx: &Ctx,
    stage: &JValue,
    fields: Option<&[Vec<String>]>,
    explain: bool,
) -> Result<(Vec<JValue>, Vec<(&'static str, JValue)>), ApiError> {
    let JValue::Object(st) = stage else {
        return Err(bad("a stage is an object"));
    };
    let (kind, spec) = st.iter().next().ok_or_else(|| bad("an empty stage"))?;
    let JValue::Object(o) = spec else {
        return Err(bad(format!("{kind} takes an object")));
    };
    let meta = &**kind == "$searchMeta";
    // a view's rows, or a search index
    let (def, naming) = match o.get("view").and_then(JValue::as_str) {
        Some(v) => {
            let (ddoc, view) = v.split_once('/').ok_or_else(|| bad("view is ddoc/view"))?;
            let ddoc = format!("_design/{}", ddoc.trim_start_matches("_design/"));
            let d = ctx.h.db.open_doc(&ddoc, &lounge_db::OpenOptions::default())?;
            (
                SearchDef::for_view(&ddoc, &d, view).map_err(crate::search::search_error)?,
                Naming {
                    mango: false,
                    default: "default",
                },
            )
        }
        None => {
            let def = index_def(ctx, o.get("index").and_then(JValue::as_str))?;
            let mango = def.mango.is_some();
            (
                def,
                Naming {
                    mango,
                    default: if mango { "$default" } else { "default" },
                },
            )
        }
    };
    let filter = crate::access::doc_filter(ctx.h, ctx.req)?;
    // the query: the operator (for $searchMeta: the facet's operator, or the count's)
    let facet = o.get("facet");
    let op_holder = match facet {
        Some(JValue::Object(f)) => f.get("operator").cloned(),
        _ => None,
    };
    let q = match op_holder.as_ref() {
        Some(op) => operator_query(op, &naming)?,
        None if o.keys().any(|k| OPERATORS.contains(&&**k)) => operator_query(spec, &naming)?,
        None => "*:*".into(),
    };
    let mut info: Vec<(&'static str, JValue)> = vec![
        ("input", s(&**kind)),
        ("index", s(format!("{}/{}", def.ddoc_id, def.name))),
        ("query", s(&q)),
    ];
    if explain {
        return Ok((Vec::new(), info));
    }
    let mut r = Request {
        q,
        limit: if meta { 0 } else { MAX_HITS },
        group_limit: 1,
        top_n: usize::MAX,
        ..Default::default()
    };
    if let Some(sv) = o.get("sort") {
        r.sort = Some(sort_of(sv, &naming)?);
    }
    let facets = match facet {
        Some(JValue::Object(f)) => match f.get("facets") {
            Some(fs) => facets_of(fs, &naming)?,
            None => Vec::new(),
        },
        _ => Vec::new(),
    };
    if !facets.is_empty() {
        if filter.is_some() {
            return Err(ApiError::new(
                403,
                "forbidden",
                "facets are for database admins when documents have readers (doc_readers)",
            ));
        }
        let counts: Vec<String> = facets.iter().filter(|f| f.3.is_none()).map(|f| f.1.clone()).collect();
        if !counts.is_empty() {
            r.counts = Some(counts);
        }
        let mut ranges = Object::new();
        for (_, field, _, rng) in &facets {
            if let Some((bounds, _)) = rng {
                let mut labels = Object::new();
                for (i, w) in bounds.windows(2).enumerate() {
                    labels.insert(
                        i.to_string().into(),
                        s(format!("[{} TO {}}}", w[0].to_json_string(), w[1].to_json_string())),
                    );
                }
                ranges.insert(field.as_str().into(), JValue::Object(labels));
            }
        }
        if !ranges.is_empty() {
            r.ranges = Some(JValue::Object(ranges));
        }
    }
    let (part, _) = crate::search::run_search(ctx.h, &def, &r, true)?;
    info.push(("hits", JValue::UInt(part.total)));
    if meta {
        let mut out = Object::new();
        out.insert("count".into(), obj(vec![("total", JValue::UInt(part.total))]));
        if !facets.is_empty() {
            let mut fo = Object::new();
            for (name, field, k, rng) in &facets {
                let mut buckets: Vec<JValue> = Vec::new();
                match rng {
                    None => {
                        let mut list: Vec<(String, u64)> = part
                            .counts
                            .get(field)
                            .map(|m| m.iter().map(|(a, b)| (a.clone(), *b)).collect())
                            .unwrap_or_default();
                        list.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                        if let Some(k) = k {
                            list.truncate(*k);
                        }
                        buckets = list
                            .into_iter()
                            .map(|(v, c)| obj(vec![("_id", s(v)), ("count", JValue::UInt(c))]))
                            .collect();
                    }
                    Some((bounds, default)) => {
                        let got = part
                            .ranges
                            .iter()
                            .find(|(f, _)| f == field)
                            .map(|x| x.1.clone())
                            .unwrap_or_default();
                        let mut inside = 0;
                        for (i, b) in bounds.iter().take(bounds.len() - 1).enumerate() {
                            let c = got.get(i).map_or(0, |x| x.1);
                            inside += c;
                            buckets.push(obj(vec![("_id", b.clone()), ("count", JValue::UInt(c))]));
                        }
                        if let Some(d) = default {
                            buckets.push(obj(vec![
                                ("_id", d.clone()),
                                ("count", JValue::UInt(part.total.saturating_sub(inside))),
                            ]));
                        }
                    }
                }
                fo.insert(name.as_str().into(), obj(vec![("buckets", JValue::Array(buckets))]));
            }
            out.insert("facet".into(), JValue::Object(fo));
        }
        return Ok((vec![JValue::Object(out)], info));
    }
    let ro = lounge_bjdata::ReadOptions::default();
    let mut docs = Vec::with_capacity(part.hits.len());
    for hit in part.hits {
        if filter.as_ref().is_some_and(|f| !f.admits_id(ctx.h, &hit.id)) {
            continue;
        }
        let score = hit.key.iter().find_map(|k| match k {
            KeyVal::Score(x) => Some(JValue::Float(*x as f64)),
            _ => None,
        });
        let mut d = if def.view.is_some() {
            // a view's row, as the search stored it
            let mut o = Object::new();
            o.insert("_id".into(), s(&hit.id));
            o.insert(
                "key".into(),
                hit.fields.get("key").map_or(JValue::Null, |v| JValue::from(v.clone())),
            );
            o.insert(
                "value".into(),
                hit.fields
                    .get("value")
                    .map_or(JValue::Null, |v| JValue::from(v.clone())),
            );
            o
        } else {
            match fields {
                Some(paths) => {
                    let Some(raw) = ctx.h.db.fields_of(&hit.id)? else {
                        continue;
                    };
                    let mut o = Object::new();
                    o.insert("_id".into(), s(&hit.id));
                    for p in paths {
                        if p.len() == 1 && p[0] == "_id" {
                            continue;
                        }
                        let steps: Vec<lounge_bjdata::Step> = p.iter().map(|x| lounge_bjdata::Step::Key(x)).collect();
                        if let Ok(Some(v)) = raw.get_path(&steps, &ro) {
                            let mut v = v;
                            ctx.h.db.render_value(&hit.id, &mut v, false)?;
                            put(&mut o, p, v);
                        }
                    }
                    o
                }
                None => match ctx.h.db.open_doc(&hit.id, &lounge_db::OpenOptions::default()) {
                    Ok(d) => d,
                    Err(lounge_db::Error::NotFound(_)) => continue,
                    Err(e) => return Err(e.into()),
                },
            }
        };
        if let Some(sc) = score {
            d.insert(SCORE.into(), sc);
        }
        docs.push(JValue::Object(d));
    }
    ctx.check_docs(&docs)?;
    Ok((docs, info))
}

fn put(o: &mut Object, path: &[String], v: JValue) {
    let Some((first, rest)) = path.split_first() else {
        return;
    };
    if rest.is_empty() {
        o.insert(first.as_str().into(), v);
        return;
    }
    let slot = o
        .entry(first.as_str().into())
        .or_insert_with(|| JValue::Object(Object::new()));
    if !matches!(slot, JValue::Object(_)) {
        *slot = JValue::Object(Object::new());
    }
    if let JValue::Object(inner) = slot {
        put(inner, rest, v);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn j(t: &str) -> JValue {
        JValue::from(serde_json::from_str::<serde_json::Value>(t).unwrap())
    }

    #[test]
    fn operators() {
        let n = Naming {
            mango: false,
            default: "default",
        };
        assert_eq!(
            operator_query(&j(r#"{"text": {"query": "working memory", "path": "name"}}"#), &n).unwrap(),
            "name:(working memory)"
        );
        assert_eq!(
            operator_query(&j(r#"{"compound": {"must": [{"text": {"query": "x", "path": {"wildcard": "*"}}}], "mustNot": [{"equals": {"path": "lic", "value": "PDDL"}}]}}"#), &n).unwrap(),
            "+(default:(x)) -(lic:\"PDDL\")"
        );
        assert_eq!(
            operator_query(&j(r#"{"range": {"path": "n", "gte": 2, "lt": 9}}"#), &n).unwrap(),
            "n:[2 TO 9}"
        );
        assert_eq!(
            operator_query(&j(r#"{"phrase": {"query": "a b", "path": "t", "slop": 1}}"#), &n).unwrap(),
            "t:\"a b\"~1"
        );
        let m = Naming {
            mango: true,
            default: "$default",
        };
        assert_eq!(
            operator_query(&j(r#"{"equals": {"path": "age", "value": 3}}"#), &m).unwrap(),
            "age_3anumber:3"
        );
        assert_eq!(
            operator_query(&j(r#"{"text": {"query": "x", "path": "a.b"}}"#), &m).unwrap(),
            "a.b_3astring:(x)"
        );
    }
}
