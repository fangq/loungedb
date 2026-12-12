//! Running a search on an index, merging the results of several shards, and the responses of
//! `_search` and `_nouveau`.
//!
//! One collector computes each match's sort key (the sort's values, then the document id, so
//! the order is total), keeps the best `limit` after the bookmark's key, and counts what
//! `counts` and `ranges` ask for (or gathers groups). Shards' results merge by the same keys.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use lounge_jvalue::{JValue, Object};
use tantivy::collector::{Collector, SegmentCollector};
use tantivy::columnar::{Column, StrColumn};
use tantivy::query::{BooleanQuery, EmptyQuery, Occur, Query, TermQuery};
use tantivy::schema::{IndexRecordOption, Value};
use tantivy::{DocAddress, DocId, Score, SegmentReader, TantivyDocument};

use crate::analyzer::Flavor;
use crate::compile::Ctx;
use crate::engine::{enc, Engine, Kind, Meta};
use crate::query::{self, Node};
use crate::Error;

/// A search's parameters (both APIs').
#[derive(Clone, Debug, Default)]
pub struct Request {
    pub q: String,
    pub limit: usize,
    pub bookmark: Option<String>,
    pub sort: Option<Vec<String>>,
    pub counts: Option<Vec<String>>,
    pub ranges: Option<JValue>,
    /// `[dimension, value, value, ...]`, each to match one of its values.
    pub drilldown: Vec<Vec<String>>,
    pub group_field: Option<String>,
    pub group_sort: Option<Vec<String>>,
    pub group_limit: usize,
    pub include_fields: Option<Vec<String>>,
    pub highlight_fields: Option<Vec<String>>,
    pub highlight_pre_tag: Option<String>,
    pub highlight_post_tag: Option<String>,
    pub highlight_number: Option<usize>,
    pub highlight_size: Option<usize>,
    pub locale: Option<String>,
    /// Nouveau: the most counts and ranges kept per field.
    pub top_n: usize,
}

/// One part of a sort.
#[derive(Clone, Debug, PartialEq)]
pub enum SortPart {
    Score { desc: bool },
    Field { name: String, num: bool, desc: bool },
    Id { desc: bool },
}

impl SortPart {
    fn desc(&self) -> bool {
        match self {
            SortPart::Score { desc } | SortPart::Field { desc, .. } | SortPart::Id { desc } => *desc,
        }
    }
}

/// A sort as given (`["-price<number>", "name"]`), with the document id last.
pub fn parse_sort(
    list: Option<&[String]>,
    flavor: Flavor,
    kind: &dyn Fn(&str) -> Option<Kind>,
) -> Result<Vec<SortPart>, Error> {
    let mut out = Vec::new();
    for s in list.unwrap_or(&[]) {
        let (desc_mark, rest) = match s.strip_prefix('-') {
            Some(r) => (true, r),
            None => (false, s.strip_prefix('+').unwrap_or(s)),
        };
        let part = match rest {
            // relevance: `_search`'s best first unless reversed; Nouveau's as written
            "<score>" => SortPart::Score {
                desc: match flavor {
                    Flavor::Search => !desc_mark,
                    Flavor::Nouveau => desc_mark,
                },
            },
            "<doc>" => SortPart::Id { desc: desc_mark },
            _ => {
                let (name, ty) = match rest.rfind('<') {
                    Some(i) if rest.ends_with('>') => (&rest[..i], Some(&rest[i + 1..rest.len() - 1])),
                    _ => (rest, None),
                };
                if name.is_empty() {
                    return Err(Error::BadRequest(format!("bad sort field: {s}")));
                }
                let num = match ty {
                    Some("number") | Some("double") => true,
                    Some("string") => false,
                    Some(t) => return Err(Error::BadRequest(format!("unknown sort type {t} in {s}"))),
                    None => kind(name) == Some(Kind::Num),
                };
                SortPart::Field {
                    name: name.to_string(),
                    num,
                    desc: desc_mark,
                }
            }
        };
        out.push(part);
    }
    if out.is_empty() {
        out.push(SortPart::Score { desc: true });
    }
    if !out.iter().any(|p| matches!(p, SortPart::Id { .. })) {
        out.push(SortPart::Id { desc: false });
    }
    Ok(out)
}

/// A value of a sort key.
#[derive(Clone, Debug, PartialEq)]
pub enum KeyVal {
    Score(f32),
    Num(Option<f64>),
    Str(Option<String>),
    Id(String),
}

fn cmp_val(a: &KeyVal, b: &KeyVal) -> Ordering {
    match (a, b) {
        (KeyVal::Score(x), KeyVal::Score(y)) => x.total_cmp(y),
        (KeyVal::Num(x), KeyVal::Num(y)) => match (x, y) {
            (Some(x), Some(y)) => x.total_cmp(y),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        },
        (KeyVal::Str(x), KeyVal::Str(y)) => match (x, y) {
            (Some(x), Some(y)) => x.as_bytes().cmp(y.as_bytes()),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        },
        (KeyVal::Id(x), KeyVal::Id(y)) => x.as_bytes().cmp(y.as_bytes()),
        _ => Ordering::Equal,
    }
}

/// Sort keys in a sort's order (missing values last either way).
pub fn cmp_keys(a: &[KeyVal], b: &[KeyVal], parts: &[SortPart]) -> Ordering {
    for ((x, y), p) in a.iter().zip(b).zip(parts) {
        let missing = |v: &KeyVal| matches!(v, KeyVal::Num(None) | KeyVal::Str(None));
        let o = match (missing(x), missing(y)) {
            (true, false) => Ordering::Greater,
            (false, true) => Ordering::Less,
            _ if p.desc() => cmp_val(y, x),
            _ => cmp_val(x, y),
        };
        if o != Ordering::Equal {
            return o;
        }
    }
    Ordering::Equal
}

fn key_json(k: &[KeyVal]) -> serde_json::Value {
    serde_json::Value::Array(
        k.iter()
            .map(|v| match v {
                KeyVal::Score(x) => serde_json::json!(["f", *x as f64]),
                KeyVal::Num(Some(x)) => serde_json::json!(["n", x]),
                KeyVal::Num(None) => serde_json::json!(["n"]),
                KeyVal::Str(Some(s)) => serde_json::json!(["s", s]),
                KeyVal::Str(None) => serde_json::json!(["s"]),
                KeyVal::Id(s) => serde_json::json!(["i", s]),
            })
            .collect(),
    )
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn b64(data: &[u8]) -> String {
    let mut s = String::new();
    for c in data.chunks(3) {
        let n = (c[0] as u32) << 16 | (*c.get(1).unwrap_or(&0) as u32) << 8 | *c.get(2).unwrap_or(&0) as u32;
        for i in 0..=c.len() {
            s.push(B64[(n >> (18 - 6 * i) & 63) as usize] as char);
        }
    }
    s
}

fn unb64(s: &str) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let (mut acc, mut bits) = (0u32, 0);
    for c in s.bytes() {
        let v = B64.iter().position(|&x| x == c)? as u32;
        acc = acc << 6 | v;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    Some(out)
}

/// A bookmark: the last hit's key.
pub fn bookmark_of(k: &[KeyVal]) -> String {
    b64(key_json(k).to_string().as_bytes())
}

fn key_of_bookmark(s: &str) -> Result<Vec<KeyVal>, Error> {
    let bad = || Error::BadRequest("Invalid bookmark".into());
    let v: serde_json::Value = serde_json::from_slice(&unb64(s).ok_or_else(bad)?).map_err(|_| bad())?;
    let list = v.as_array().ok_or_else(bad)?;
    list.iter()
        .map(|e| {
            let a = e.as_array().ok_or_else(bad)?;
            let tag = a.first().and_then(|t| t.as_str()).ok_or_else(bad)?;
            let val = a.get(1);
            Ok(match tag {
                "f" => KeyVal::Score(val.and_then(|x| x.as_f64()).ok_or_else(bad)? as f32),
                "n" => KeyVal::Num(val.and_then(|x| x.as_f64())),
                "s" => KeyVal::Str(val.and_then(|x| x.as_str()).map(str::to_string)),
                "i" => KeyVal::Id(val.and_then(|x| x.as_str()).ok_or_else(bad)?.to_string()),
                _ => return Err(bad()),
            })
        })
        .collect()
}

/// A match.
#[derive(Clone, Debug)]
pub struct Hit {
    pub id: String,
    pub key: Vec<KeyVal>,
    pub fields: serde_json::Map<String, serde_json::Value>,
    pub highlights: Option<serde_json::Map<String, serde_json::Value>>,
}

/// A range to count.
#[derive(Clone, Debug)]
struct RangeSpec {
    label: String,
    lo: Option<(f64, bool)>,
    hi: Option<(f64, bool)>,
}

impl RangeSpec {
    fn holds(&self, v: f64) -> bool {
        let above = match self.lo {
            None => true,
            Some((l, true)) => v >= l,
            Some((l, false)) => v > l,
        };
        let below = match self.hi {
            None => true,
            Some((h, true)) => v <= h,
            Some((h, false)) => v < h,
        };
        above && below
    }
}

/// A shard's results (or several merged).
#[derive(Clone, Debug, Default)]
pub struct Partial {
    pub total: u64,
    pub hits: Vec<Hit>,
    pub counts: BTreeMap<String, HashMap<String, u64>>,
    /// Per field, its ranges' counts in the request's order.
    pub ranges: Vec<(String, Vec<(String, u64)>)>,
    /// `group_field`: per value, its matches and best hits.
    pub groups: Option<Vec<(Option<String>, u64, Vec<Hit>)>>,
}

/// What the collector keeps of a match before its document is read.
#[derive(Clone)]
struct Found {
    addr: DocAddress,
    key: Vec<KeyVal>,
    group: Option<Option<String>>,
}

/// What a search collects, shared by its segments' collectors.
struct Settings {
    parts: Vec<SortPart>,
    after: Option<Vec<KeyVal>>,
    keep: usize,
    counts: Vec<String>,
    ranges: Vec<(String, Vec<RangeSpec>)>,
    group: Option<String>,
}

struct Collect(Arc<Settings>);

struct Fruit {
    total: u64,
    found: Vec<Found>,
    counts: BTreeMap<String, HashMap<String, u64>>,
    ranges: Vec<Vec<u64>>,
}

enum Col {
    Num(Option<Column<f64>>),
    Str(Option<StrColumn>),
    Score,
    Id,
}

struct SegCollect {
    s: Arc<Settings>,
    seg: u32,
    id: Option<StrColumn>,
    cols: Vec<Col>,
    count_cols: Vec<(Option<StrColumn>, HashMap<u64, u64>)>,
    range_cols: Vec<Option<Column<f64>>>,
    range_counts: Vec<Vec<u64>>,
    group_col: Option<StrColumn>,
    total: u64,
    found: Vec<Found>,
    buf: String,
}

fn str_col(r: &SegmentReader, path: &str) -> Option<StrColumn> {
    r.fast_fields().str(path).ok().flatten()
}

fn num_col(r: &SegmentReader, path: &str) -> Option<Column<f64>> {
    r.fast_fields().column_opt::<f64>(path).ok().flatten()
}

fn first_str(c: &Option<StrColumn>, doc: DocId, buf: &mut String) -> Option<String> {
    let c = c.as_ref()?;
    let ord = c.term_ords(doc).next()?;
    buf.clear();
    c.ord_to_str(ord, buf).ok()?;
    Some(buf.clone())
}

impl Collector for Collect {
    type Fruit = Fruit;
    type Child = SegCollect;

    fn for_segment(&self, seg: u32, r: &SegmentReader) -> tantivy::Result<SegCollect> {
        let s = &self.0;
        let cols = s
            .parts
            .iter()
            .map(|p| match p {
                SortPart::Score { .. } => Col::Score,
                SortPart::Id { .. } => Col::Id,
                SortPart::Field { name, num: true, .. } => Col::Num(num_col(r, &format!("n.{}", enc(name)))),
                SortPart::Field { name, num: false, .. } => Col::Str(str_col(r, &format!("s.{}", enc(name)))),
            })
            .collect();
        Ok(SegCollect {
            s: s.clone(),
            seg,
            id: str_col(r, "_id"),
            cols,
            count_cols: s
                .counts
                .iter()
                .map(|f| (str_col(r, &format!("s.{}", enc(f))), HashMap::new()))
                .collect(),
            range_cols: s
                .ranges
                .iter()
                .map(|(f, _)| num_col(r, &format!("n.{}", enc(f))))
                .collect(),
            range_counts: s.ranges.iter().map(|(_, l)| vec![0; l.len()]).collect(),
            group_col: s.group.as_ref().and_then(|g| str_col(r, &format!("s.{}", enc(g)))),
            total: 0,
            found: Vec::new(),
            buf: String::new(),
        })
    }

    fn requires_scoring(&self) -> bool {
        true
    }

    fn merge_fruits(&self, fruits: Vec<Fruit>) -> tantivy::Result<Fruit> {
        let s = &self.0;
        let mut out = Fruit {
            total: 0,
            found: Vec::new(),
            counts: BTreeMap::new(),
            ranges: s.ranges.iter().map(|(_, l)| vec![0; l.len()]).collect(),
        };
        for f in fruits {
            out.total += f.total;
            out.found.extend(f.found);
            for (k, m) in f.counts {
                let into = out.counts.entry(k).or_default();
                for (v, n) in m {
                    *into.entry(v).or_default() += n;
                }
            }
            for (i, r) in f.ranges.into_iter().enumerate() {
                for (j, n) in r.into_iter().enumerate() {
                    out.ranges[i][j] += n;
                }
            }
        }
        if s.group.is_none() {
            out.found.sort_by(|a, b| cmp_keys(&a.key, &b.key, &s.parts));
            out.found.truncate(s.keep);
        }
        Ok(out)
    }
}

impl SegmentCollector for SegCollect {
    type Fruit = Fruit;

    fn collect(&mut self, doc: DocId, score: Score) {
        self.total += 1;
        // counts and ranges see every match
        for (col, m) in self.count_cols.iter_mut() {
            if let Some(c) = col {
                for ord in c.term_ords(doc) {
                    *m.entry(ord).or_default() += 1;
                }
            }
        }
        for (i, col) in self.range_cols.iter().enumerate() {
            let Some(c) = col else { continue };
            for (j, r) in self.s.ranges[i].1.iter().enumerate() {
                if c.values_for_doc(doc).any(|v| r.holds(v)) {
                    self.range_counts[i][j] += 1;
                }
            }
        }
        let id = first_str(&self.id, doc, &mut self.buf).unwrap_or_default();
        let key: Vec<KeyVal> = self
            .cols
            .iter()
            .map(|c| match c {
                Col::Score => KeyVal::Score(score),
                Col::Id => KeyVal::Id(id.clone()),
                Col::Num(c) => KeyVal::Num(c.as_ref().and_then(|c| c.first(doc))),
                Col::Str(c) => KeyVal::Str(first_str(c, doc, &mut self.buf)),
            })
            .collect();
        if let Some(after) = &self.s.after {
            if cmp_keys(&key, after, &self.s.parts) != Ordering::Greater {
                return;
            }
        }
        let group = self
            .s
            .group
            .as_ref()
            .map(|_| first_str(&self.group_col, doc, &mut self.buf));
        self.found.push(Found {
            addr: DocAddress::new(self.seg, doc),
            key,
            group,
        });
        // the best `keep`, trimmed now and then
        if self.s.group.is_none() && self.found.len() >= 2 * self.s.keep.max(64) {
            let parts = &self.s.parts;
            self.found.sort_by(|a, b| cmp_keys(&a.key, &b.key, parts));
            self.found.truncate(self.s.keep);
        }
    }

    fn harvest(mut self) -> Fruit {
        let mut counts = BTreeMap::new();
        for (i, (col, m)) in self.count_cols.into_iter().enumerate() {
            let mut named: HashMap<String, u64> = HashMap::new();
            if let Some(c) = col {
                for (ord, n) in m {
                    let mut s = String::new();
                    if c.ord_to_str(ord, &mut s).unwrap_or(false) {
                        *named.entry(s).or_default() += n;
                    }
                }
            }
            counts.insert(self.s.counts[i].clone(), named);
        }
        if self.s.group.is_none() {
            let parts = &self.s.parts;
            self.found.sort_by(|a, b| cmp_keys(&a.key, &b.key, parts));
            self.found.truncate(self.s.keep);
        }
        Fruit {
            total: self.total,
            found: self.found,
            counts,
            ranges: self.range_counts,
        }
    }
}

/// The ranges a request asks to count: `_search`'s `{"field": {"label": "[a TO b]"}}` or
/// Nouveau's `{"field": [{"label", "min", "max", "min_inclusive", "max_inclusive"}]}`.
fn range_specs(v: &JValue, flavor: Flavor) -> Result<Vec<(String, Vec<RangeSpec>)>, Error> {
    let JValue::Object(o) = v else {
        return Err(Error::BadRequest("ranges must be an object".into()));
    };
    let num = |v: &JValue| match v {
        JValue::Int(i) => Some(*i as f64),
        JValue::UInt(u) => Some(*u as f64),
        JValue::Float(f) => Some(*f),
        JValue::BigNum(s) => s.parse().ok(),
        _ => None,
    };
    let mut out = Vec::new();
    for (field, spec) in o {
        let mut list = Vec::new();
        match (flavor, spec) {
            (Flavor::Search, JValue::Object(labels)) => {
                for (label, r) in labels {
                    let JValue::Str(text) = r else {
                        return Err(Error::BadRequest(format!("range {label} must be a string")));
                    };
                    let node = query::parse(&format!("x:{text}"))?;
                    let Node::Range {
                        lo, hi, lo_inc, hi_inc, ..
                    } = node
                    else {
                        return Err(Error::BadRequest(format!("bad range: {text}")));
                    };
                    let n = |s: Option<String>, inc: bool| -> Result<Option<(f64, bool)>, Error> {
                        match s {
                            None => Ok(None),
                            Some(x) => crate::compile::parse_number(&x, None)
                                .map(|v| Some((v, inc)))
                                .ok_or_else(|| Error::BadRequest(format!("bad range: {text}"))),
                        }
                    };
                    list.push(RangeSpec {
                        label: label.to_string(),
                        lo: n(lo, lo_inc)?,
                        hi: n(hi, hi_inc)?,
                    });
                }
            }
            (Flavor::Nouveau, JValue::Array(items)) => {
                for it in items {
                    let JValue::Object(r) = it else {
                        return Err(Error::BadRequest(
                            "all values in ranges parameter must be objects".into(),
                        ));
                    };
                    let label = match r.get("label") {
                        Some(JValue::Str(s)) => s.to_string(),
                        _ => return Err(Error::BadRequest("a range needs a label".into())),
                    };
                    let inc = |k: &str| !matches!(r.get(k), Some(JValue::Bool(false)));
                    list.push(RangeSpec {
                        label,
                        lo: r.get("min").and_then(num).map(|v| (v, inc("min_inclusive"))),
                        hi: r.get("max").and_then(num).map(|v| (v, inc("max_inclusive"))),
                    });
                }
            }
            _ => return Err(Error::BadRequest("range values must be lists of objects".into())),
        }
        out.push((field.to_string(), list));
    }
    Ok(out)
}

/// Searches one index (one shard's).
pub fn run(e: &Engine, req: &Request) -> Result<Partial, Error> {
    let meta = e.meta();
    let searcher = e.reader.searcher();
    let node = query::parse(&req.q)?;
    let ctx = Ctx {
        e,
        meta: &meta,
        searcher: &searcher,
        locale: req.locale.as_deref(),
    };
    let mut q: Box<dyn Query> = ctx.compile(&node)?.unwrap_or_else(|| Box::new(EmptyQuery));
    if !req.drilldown.is_empty() {
        let mut must: Vec<(Occur, Box<dyn Query>)> = vec![(Occur::Must, q)];
        for dim in &req.drilldown {
            let Some((field, values)) = dim.split_first() else {
                continue;
            };
            let any: Vec<(Occur, Box<dyn Query>)> = values
                .iter()
                .map(|v| {
                    let mut t = tantivy::Term::from_field_json_path(e.f.s, &enc(field), false);
                    t.append_type_and_str(v);
                    (
                        Occur::Should,
                        Box::new(TermQuery::new(t, IndexRecordOption::Basic)) as Box<dyn Query>,
                    )
                })
                .collect();
            must.push((Occur::Must, Box::new(BooleanQuery::new(any))));
        }
        q = Box::new(BooleanQuery::new(must));
    }
    let grouping = req.group_field.is_some();
    let sort = if grouping {
        req.group_sort.as_deref()
    } else {
        req.sort.as_deref()
    };
    let parts = parse_sort(sort, e.def.flavor, &|n| e.kind_of(&meta, n))?;
    let after = match (&req.bookmark, grouping) {
        (Some(b), false) if !b.is_empty() => Some(key_of_bookmark(b)?),
        _ => None,
    };
    let settings = Arc::new(Settings {
        parts: parts.clone(),
        after,
        keep: req.limit,
        counts: req.counts.clone().unwrap_or_default(),
        ranges: match &req.ranges {
            Some(r) => range_specs(r, e.def.flavor)?,
            None => Vec::new(),
        },
        group: req.group_field.clone(),
    });
    let fruit = searcher
        .search(&*q, &Collect(settings.clone()))
        .map_err(|x| Error::Internal(x.to_string()))?;
    let terms = highlight_terms(&node, e, &meta);
    let hit = |f: &Found| -> Result<Hit, Error> {
        let d: TantivyDocument = searcher.doc(f.addr).map_err(|x| Error::Internal(x.to_string()))?;
        let id = d
            .get_first(e.f.id)
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        let mut fields = serde_json::Map::new();
        if let Some(b) = d.get_first(e.f.st).and_then(|v| v.as_bytes()) {
            if let Ok(serde_json::Value::Object(o)) = serde_json::from_slice(b) {
                fields = o;
            }
        }
        let highlights = req
            .highlight_fields
            .as_ref()
            .map(|hf| highlight(e, req, hf, &fields, &terms));
        if let Some(inc) = &req.include_fields {
            fields.retain(|k, _| inc.contains(k));
        }
        Ok(Hit {
            id,
            key: f.key.clone(),
            fields,
            highlights,
        })
    };
    let mut part = Partial {
        total: fruit.total,
        counts: fruit.counts,
        ranges: settings
            .ranges
            .iter()
            .zip(fruit.ranges)
            .map(|((f, specs), ns)| (f.clone(), specs.iter().map(|s| s.label.clone()).zip(ns).collect()))
            .collect(),
        ..Default::default()
    };
    if grouping {
        // per value, its matches and its best `group_limit`
        let mut groups: Vec<(Option<String>, Vec<Found>)> = Vec::new();
        let mut at: HashMap<Option<String>, usize> = HashMap::new();
        for f in fruit.found {
            let g = f.group.clone().flatten();
            let i = *at.entry(g.clone()).or_insert_with(|| {
                groups.push((g, Vec::new()));
                groups.len() - 1
            });
            groups[i].1.push(f);
        }
        let mut out = Vec::new();
        for (g, mut list) in groups {
            list.sort_by(|a, b| cmp_keys(&a.key, &b.key, &parts));
            let n = list.len() as u64;
            list.truncate(req.group_limit.max(1));
            let hits = list.iter().map(hit).collect::<Result<Vec<_>, _>>()?;
            out.push((g, n, hits));
        }
        part.groups = Some(out);
    } else {
        part.hits = fruit.found.iter().map(hit).collect::<Result<Vec<_>, _>>()?;
    }
    Ok(part)
}

/// Merges shards' results (of `e`'s index): hits by key, counts summed.
pub fn merge(parts: Vec<Partial>, req: &Request, e: &Engine) -> Result<Partial, Error> {
    let meta = e.meta();
    let flavor = e.def.flavor;
    let mut it = parts.into_iter();
    let Some(mut out) = it.next() else {
        return Ok(Partial::default());
    };
    let grouping = req.group_field.is_some();
    let sort = if grouping {
        req.group_sort.as_deref()
    } else {
        req.sort.as_deref()
    };
    let keys = parse_sort(sort, flavor, &|n| e.kind_of(&meta, n))?;
    for p in it {
        out.total += p.total;
        out.hits.extend(p.hits);
        for (k, m) in p.counts {
            let into = out.counts.entry(k).or_default();
            for (v, n) in m {
                *into.entry(v).or_default() += n;
            }
        }
        for (i, (_, list)) in p.ranges.into_iter().enumerate() {
            if let Some((_, into)) = out.ranges.get_mut(i) {
                for (j, (_, n)) in list.into_iter().enumerate() {
                    if let Some(x) = into.get_mut(j) {
                        x.1 += n;
                    }
                }
            }
        }
        if let (Some(into), Some(more)) = (&mut out.groups, p.groups) {
            for (g, n, hits) in more {
                match into.iter_mut().find(|x| x.0 == g) {
                    Some(x) => {
                        x.1 += n;
                        x.2.extend(hits);
                    }
                    None => into.push((g, n, hits)),
                }
            }
        }
    }
    out.hits.sort_by(|a, b| cmp_keys(&a.key, &b.key, &keys));
    out.hits.truncate(req.limit);
    if let Some(groups) = &mut out.groups {
        for g in groups.iter_mut() {
            g.2.sort_by(|a, b| cmp_keys(&a.key, &b.key, &keys));
            g.2.truncate(req.group_limit.max(1));
        }
    }
    Ok(out)
}

/// The analyzed terms a query searches, per field (for highlights).
fn highlight_terms(n: &Node, e: &Engine, meta: &Meta) -> HashMap<String, Vec<String>> {
    fn walk(n: &Node, e: &Engine, meta: &Meta, out: &mut HashMap<String, Vec<String>>) {
        let field = |f: &Option<String>| f.clone().unwrap_or_else(|| crate::compile::DEFAULT_FIELD.into());
        match n {
            Node::Bool(cs) => {
                for (o, c) in cs {
                    if *o != query::Occur::MustNot {
                        walk(c, e, meta, out);
                    }
                }
            }
            Node::Boost(c, _) => walk(c, e, meta, out),
            Node::Term { field: f, text } | Node::Phrase { field: f, text, .. } => {
                let name = field(f);
                let terms = match e.kind_of(meta, &name) {
                    Some(Kind::Text) | None => e.analyzer(&name).terms(text),
                    _ => vec![text.clone()],
                };
                out.entry(name).or_default().extend(terms);
            }
            Node::Prefix { field: f, text } => {
                out.entry(field(f))
                    .or_default()
                    .push(format!("{}*", text.to_lowercase()));
            }
            _ => {}
        }
    }
    let mut out = HashMap::new();
    walk(n, e, meta, &mut out);
    out
}

/// `_search`'s highlights: per field, fragments of its stored text around the terms searched,
/// the terms wrapped in tags.
fn highlight(
    e: &Engine,
    req: &Request,
    fields: &[String],
    stored: &serde_json::Map<String, serde_json::Value>,
    terms: &HashMap<String, Vec<String>>,
) -> serde_json::Map<String, serde_json::Value> {
    let pre = req.highlight_pre_tag.as_deref().unwrap_or("<em>");
    let post = req.highlight_post_tag.as_deref().unwrap_or("</em>");
    let number = req.highlight_number.unwrap_or(1).max(1);
    let size = req.highlight_size.unwrap_or(100).max(1);
    let mut out = serde_json::Map::new();
    for f in fields {
        let texts: Vec<&str> = match stored.get(f) {
            Some(serde_json::Value::String(s)) => vec![s.as_str()],
            Some(serde_json::Value::Array(a)) => a.iter().filter_map(|v| v.as_str()).collect(),
            _ => Vec::new(),
        };
        let want = terms.get(f).cloned().unwrap_or_default();
        let matches = |t: &str| {
            want.iter()
                .any(|w| w == t || w.strip_suffix('*').is_some_and(|p| t.starts_with(p)))
        };
        let mut frags = Vec::new();
        for text in texts {
            let marks: Vec<(usize, usize)> = e
                .analyzer(f)
                .terms_at(text)
                .into_iter()
                .filter(|(t, _, _)| matches(t))
                .map(|(_, _, o)| o)
                .collect();
            let mut i = 0;
            while i < marks.len() && frags.len() < number {
                // a fragment of about `size` characters starting a little before the term
                let (start, end) = if text.len() <= size {
                    (0, text.len())
                } else {
                    // starting at a word before the term
                    let from = floor_char(text, marks[i].0.saturating_sub(size / 4));
                    let from = if from == 0 {
                        0
                    } else {
                        text[from..marks[i].0].find(' ').map_or(marks[i].0, |k| from + k + 1)
                    };
                    (from, floor_char(text, (from + size).min(text.len())).max(marks[i].1))
                };
                let mut s = String::new();
                let mut at = start;
                while i < marks.len() && marks[i].1 <= end {
                    s.push_str(&text[at..marks[i].0]);
                    s.push_str(pre);
                    s.push_str(&text[marks[i].0..marks[i].1]);
                    s.push_str(post);
                    at = marks[i].1;
                    i += 1;
                }
                s.push_str(&text[at..end]);
                frags.push(serde_json::Value::String(s));
            }
        }
        out.insert(f.clone(), serde_json::Value::Array(frags));
    }
    out
}

fn floor_char(s: &str, mut i: usize) -> usize {
    while i > 0 && !s.is_char_boundary(i) {
        i -= 1;
    }
    i
}

fn jv(v: serde_json::Value) -> JValue {
    JValue::from(v)
}

/// The facet counts as `_search` and Nouveau give them: per field, values by count.
fn counts_json(counts: &BTreeMap<String, HashMap<String, u64>>, order: &[String], top: Option<usize>) -> JValue {
    let mut o = Object::new();
    for f in order {
        let mut list: Vec<(&String, &u64)> = counts.get(f).map(|m| m.iter().collect()).unwrap_or_default();
        list.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
        if let Some(n) = top {
            list.truncate(n);
        }
        let mut m = Object::new();
        for (k, v) in list {
            m.insert(k.as_str().into(), JValue::UInt(*v));
        }
        o.insert(f.as_str().into(), JValue::Object(m));
    }
    JValue::Object(o)
}

fn ranges_json(ranges: &[(String, Vec<(String, u64)>)], flavor: Flavor, top: usize) -> JValue {
    let mut o = Object::new();
    for (f, list) in ranges {
        let mut m = Object::new();
        match flavor {
            // dreyfus_httpd's facet_to_json: a zero count is written as an empty object
            Flavor::Search => {
                for (label, n) in list {
                    let v = if *n == 0 {
                        JValue::Object(Object::new())
                    } else {
                        JValue::UInt(*n)
                    };
                    m.insert(label.as_str().into(), v);
                }
            }
            // Lucene's top children: by count, none of zero
            Flavor::Nouveau => {
                let mut l: Vec<&(String, u64)> = list.iter().filter(|(_, n)| *n > 0).collect();
                l.sort_by(|a, b| b.1.cmp(&a.1));
                l.truncate(top);
                for (label, n) in l {
                    m.insert(label.as_str().into(), JValue::UInt(*n));
                }
            }
        }
        o.insert(f.as_str().into(), JValue::Object(m));
    }
    JValue::Object(o)
}

/// A document, as `include_docs` adds it.
pub type OpenDoc<'a> = &'a dyn Fn(&str) -> Option<JValue>;

fn order_search(k: &[KeyVal]) -> JValue {
    JValue::Array(
        k.iter()
            .filter(|v| !matches!(v, KeyVal::Id(_)))
            .map(|v| match v {
                KeyVal::Score(x) => JValue::Float(*x as f64),
                KeyVal::Num(Some(x)) => JValue::Float(*x),
                KeyVal::Str(Some(s)) => JValue::Str(s.as_str().into()),
                KeyVal::Id(s) => JValue::Str(s.as_str().into()),
                _ => JValue::Null,
            })
            .chain(std::iter::once(JValue::Int(0)))
            .collect(),
    )
}

fn order_nouveau(k: &[KeyVal]) -> JValue {
    JValue::Array(
        k.iter()
            .map(|v| {
                let (t, val) = match v {
                    KeyVal::Score(x) => ("float", JValue::Float(*x as f64)),
                    KeyVal::Num(x) => ("double", x.map_or(JValue::Null, JValue::Float)),
                    KeyVal::Str(s) => ("string", s.as_deref().map_or(JValue::Null, |s| JValue::Str(s.into()))),
                    KeyVal::Id(s) => ("string", JValue::Str(s.as_str().into())),
                };
                let mut o = Object::new();
                o.insert("@type".into(), JValue::Str(t.into()));
                o.insert("value".into(), val);
                JValue::Object(o)
            })
            .collect(),
    )
}

fn hit_json(h: &Hit, flavor: Flavor, include_docs: bool, open: OpenDoc<'_>) -> JValue {
    let mut o = Object::new();
    match flavor {
        Flavor::Search => {
            o.insert("id".into(), JValue::Str(h.id.as_str().into()));
            o.insert("order".into(), order_search(&h.key));
            o.insert("fields".into(), jv(serde_json::Value::Object(h.fields.clone())));
            if let Some(hl) = &h.highlights {
                o.insert("highlights".into(), jv(serde_json::Value::Object(hl.clone())));
            }
        }
        Flavor::Nouveau => {
            o.insert("order".into(), order_nouveau(&h.key));
            o.insert("id".into(), JValue::Str(h.id.as_str().into()));
            o.insert("fields".into(), jv(serde_json::Value::Object(h.fields.clone())));
        }
    }
    if include_docs {
        o.insert("doc".into(), open(&h.id).unwrap_or(JValue::Null));
    }
    JValue::Object(o)
}

/// The response body.
pub fn respond(
    p: &Partial,
    req: &Request,
    flavor: Flavor,
    include_docs: bool,
    open: OpenDoc<'_>,
    update_latency: u64,
) -> JValue {
    let mut o = Object::new();
    let rows: Vec<JValue> = p.hits.iter().map(|h| hit_json(h, flavor, include_docs, open)).collect();
    let bookmark = p.hits.last().map(|h| bookmark_of(&h.key)).unwrap_or_else(|| {
        // past the last page: the request's bookmark again
        req.bookmark.clone().unwrap_or_else(|| bookmark_of(&[]))
    });
    match flavor {
        Flavor::Search => {
            if let Some(groups) = &p.groups {
                o.insert("total_rows".into(), JValue::UInt(p.total));
                let list = groups
                    .iter()
                    .take(req.limit.max(1))
                    .map(|(g, n, hits)| {
                        let mut m = Object::new();
                        m.insert(
                            "by".into(),
                            g.as_deref().map_or(JValue::Null, |s| JValue::Str(s.into())),
                        );
                        m.insert("total_rows".into(), JValue::UInt(*n));
                        m.insert(
                            "rows".into(),
                            JValue::Array(hits.iter().map(|h| hit_json(h, flavor, include_docs, open)).collect()),
                        );
                        JValue::Object(m)
                    })
                    .collect();
                o.insert("groups".into(), JValue::Array(list));
                return JValue::Object(o);
            }
            o.insert("total_rows".into(), JValue::UInt(p.total));
            o.insert("bookmark".into(), JValue::Str(bookmark.into()));
            o.insert("rows".into(), JValue::Array(rows));
            if let Some(c) = &req.counts {
                o.insert("counts".into(), counts_json(&p.counts, c, None));
            }
            if req.ranges.is_some() {
                o.insert("ranges".into(), ranges_json(&p.ranges, flavor, usize::MAX));
            }
        }
        Flavor::Nouveau => {
            o.insert("total_hits_relation".into(), JValue::Str("EQUAL_TO".into()));
            o.insert("total_hits".into(), JValue::UInt(p.total));
            o.insert(
                "ranges".into(),
                if req.ranges.is_some() {
                    ranges_json(&p.ranges, flavor, req.top_n)
                } else {
                    JValue::Null
                },
            );
            o.insert("hits".into(), JValue::Array(rows));
            o.insert(
                "counts".into(),
                match &req.counts {
                    Some(c) => counts_json(&p.counts, c, Some(req.top_n)),
                    None => JValue::Null,
                },
            );
            o.insert("bookmark".into(), JValue::Str(bookmark.into()));
            o.insert("update_latency".into(), JValue::UInt(update_latency));
        }
    }
    JValue::Object(o)
}
