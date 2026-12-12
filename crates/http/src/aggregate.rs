//! `POST /{db}/_aggregate` (LoungeDB): MongoDB's aggregation pipeline over a database's
//! documents.
//!
//! ```json
//! {"pipeline": [
//!   {"$match": {"status": "released"}},
//!   {"$unwind": "$modalities"},
//!   {"$group": {"_id": "$modalities", "n": {"$count": {}}, "subjects": {"$sum": "$n_subjects"}}},
//!   {"$sort": {"n": -1}}, {"$limit": 10}
//! ]}
//! ```
//!
//! - **Stages**: `$match` (a Mango selector), `$project`, `$addFields`/`$set`, `$unset`,
//!   `$group` (`$count`, `$sum`, `$avg`, `$min`, `$max`, `$first`, `$last`, `$push`,
//!   `$addToSet`), `$unwind`, `$sort`, `$skip`, `$limit`, `$count`, `$sortByCount`, `$facet`.
//! - **Expressions**: `"$a.b"` (through arrays as MongoDB goes: `"$authors.name"` is the list
//!   of names), `$$ROOT`, `$getField` (a name with dots), `$literal`, arithmetic, strings,
//!   comparisons, `$cond`, `$ifNull`, `$size`, `$arrayElemAt`, `$in`, conversions.
//! - **Reading**: the documents come from `_find` (the leading `$match` as its selector, so
//!   with the index `_find` would use, per-document readers applied, every shard), and only
//!   the fields the pipeline names are read, from the stored bytes, unless its output is
//!   whole documents.
//! - Values compare and sort in CouchDB's collation, not BSON's. Stages that hold data
//!   (`$group`, `$sort`, `$facet`) are limited to `[aggregate] max_memory` bytes (100 MiB).

use std::cmp::Ordering;
use std::collections::HashMap;

use axum::http::Method;
use lounge_jvalue::{JValue, Object};
use lounge_mango::Selector;

use crate::couch::DbHandle;
use crate::util::{obj, s, ApiError, ApiResult, Req};

fn bad(m: impl Into<String>) -> ApiError {
    ApiError::new(400, "invalid_pipeline", m.into())
}

fn compare(a: &JValue, b: &JValue) -> Ordering {
    lounge_collate::compare(a, b)
}

fn truthy(v: &JValue) -> bool {
    !matches!(v, JValue::Null | JValue::Bool(false)) && !matches!(v, JValue::Int(0)) && num(v) != Some(0.0)
}

fn num(v: &JValue) -> Option<f64> {
    match v {
        JValue::Int(i) => Some(*i as f64),
        JValue::UInt(u) => Some(*u as f64),
        JValue::Float(f) => Some(*f),
        JValue::BigNum(s) => s.parse().ok(),
        _ => None,
    }
}

fn is_int(v: &JValue) -> bool {
    matches!(v, JValue::Int(_) | JValue::UInt(_))
}

/// A number, an integer when it is one and its inputs were.
fn number(x: f64, ints: bool) -> JValue {
    if ints && x.fract() == 0.0 && x.abs() < 9.0e15 {
        JValue::Int(x as i64)
    } else {
        JValue::Float(x)
    }
}

fn text(v: &JValue) -> String {
    match v {
        JValue::Str(s) => s.to_string(),
        JValue::Null => String::new(),
        v => v.to_json_string(),
    }
}

/// The value at a path, as MongoDB reads `"$a.b"`: an array on the way gives the values of
/// its items' members.
fn get_path(v: &JValue, path: &[String]) -> Option<JValue> {
    let Some((first, rest)) = path.split_first() else {
        return Some(v.clone());
    };
    match v {
        JValue::Object(o) => o.get(first.as_str()).and_then(|x| get_path(x, rest)),
        JValue::Array(items) => {
            let out: Vec<JValue> = items.iter().filter_map(|x| get_path(x, path)).collect();
            Some(JValue::Array(out))
        }
        _ => None,
    }
}

/// Sets a value at a dotted path, making the objects on the way.
fn set_path(o: &mut Object, path: &[String], v: JValue) {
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
        set_path(inner, rest, v);
    }
}

fn remove_path(o: &mut Object, path: &[String]) {
    match path {
        [] => {}
        [one] => {
            o.shift_remove(one.as_str());
        }
        [first, rest @ ..] => {
            if let Some(JValue::Object(inner)) = o.get_mut(first.as_str()) {
                remove_path(inner, rest);
            }
        }
    }
}

fn field_path(p: &str) -> Vec<String> {
    lounge_mango::split_field(p)
}

/// An expression's value for a document (`None`: missing, as MongoDB's "missing" differs
/// from null in a few places).
fn eval(e: &JValue, doc: &JValue) -> Result<Option<JValue>, ApiError> {
    match e {
        JValue::Str(s) if s.starts_with("$$") => match &s[2..] {
            "ROOT" | "CURRENT" => Ok(Some(doc.clone())),
            "REMOVE" => Ok(None),
            v if v.starts_with("ROOT.") || v.starts_with("CURRENT.") => {
                let rest = v.split_once('.').map(|x| x.1).unwrap_or("");
                Ok(get_path(doc, &field_path(rest)))
            }
            v => Err(bad(format!("unknown variable $${v}"))),
        },
        JValue::Str(s) if s.starts_with('$') => Ok(get_path(doc, &field_path(&s[1..]))),
        JValue::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for x in items {
                out.push(eval(x, doc)?.unwrap_or(JValue::Null));
            }
            Ok(Some(JValue::Array(out)))
        }
        JValue::Object(o) if o.len() == 1 && o.keys().next().is_some_and(|k| k.starts_with('$')) => {
            let (op, arg) = o.iter().next().expect("one");
            operator(op, arg, doc)
        }
        JValue::Object(o) => {
            let mut out = Object::new();
            for (k, v) in o {
                if let Some(x) = eval(v, doc)? {
                    out.insert(k.clone(), x);
                }
            }
            Ok(Some(JValue::Object(out)))
        }
        v => Ok(Some(v.clone())),
    }
}

fn args(arg: &JValue, doc: &JValue) -> Result<Vec<JValue>, ApiError> {
    match arg {
        JValue::Array(items) => items
            .iter()
            .map(|x| Ok(eval(x, doc)?.unwrap_or(JValue::Null)))
            .collect(),
        one => Ok(vec![eval(one, doc)?.unwrap_or(JValue::Null)]),
    }
}

fn operator(op: &str, arg: &JValue, doc: &JValue) -> Result<Option<JValue>, ApiError> {
    let a = || args(arg, doc);
    let some = |v: JValue| Ok(Some(v));
    let two = |op: &str| -> Result<(JValue, JValue), ApiError> {
        let v = args(arg, doc)?;
        match <[JValue; 2]>::try_from(v) {
            Ok([x, y]) => Ok((x, y)),
            Err(_) => Err(bad(format!("{op} takes two arguments"))),
        }
    };
    let arith = |f: &dyn Fn(f64, f64) -> f64, start: Option<f64>| -> Result<Option<JValue>, ApiError> {
        let v = args(arg, doc)?;
        if v.iter().any(|x| matches!(x, JValue::Null)) {
            return Ok(Some(JValue::Null));
        }
        let ints = v.iter().all(is_int);
        let mut it = v.iter();
        let mut acc = match start {
            Some(s) => s,
            None => match it.next().and_then(num) {
                Some(x) => x,
                None => return Ok(Some(JValue::Null)),
            },
        };
        for x in it {
            acc = f(
                acc,
                num(x).ok_or_else(|| bad("arithmetic on a value that is not a number"))?,
            );
        }
        Ok(Some(number(acc, ints)))
    };
    match op {
        "$literal" => some(arg.clone()),
        "$getField" => {
            let (field, input) = match arg {
                JValue::Str(f) => (f.to_string(), doc.clone()),
                JValue::Object(o) => {
                    let f = o
                        .get("field")
                        .and_then(JValue::as_str)
                        .ok_or_else(|| bad("$getField needs field"))?;
                    let input = match o.get("input") {
                        Some(i) => eval(i, doc)?.unwrap_or(JValue::Null),
                        None => doc.clone(),
                    };
                    (f.to_string(), input)
                }
                _ => return Err(bad("$getField takes a field name")),
            };
            Ok(input.get(field.as_str()).cloned())
        }
        "$add" => arith(&|x, y| x + y, Some(0.0)),
        "$multiply" => arith(&|x, y| x * y, Some(1.0)),
        "$subtract" => arith(&|x, y| x - y, None),
        "$divide" => {
            let (x, y) = two(op)?;
            match (num(&x), num(&y)) {
                (Some(_), Some(0.0)) => Err(bad("can't $divide by zero")),
                (Some(n), Some(d)) => some(JValue::Float(n / d)),
                _ => some(JValue::Null),
            }
        }
        "$mod" => {
            let (x, y) = two(op)?;
            match (num(&x), num(&y)) {
                (Some(n), Some(d)) if d != 0.0 => some(number(n % d, is_int(&x) && is_int(&y))),
                _ => some(JValue::Null),
            }
        }
        "$abs" | "$floor" | "$ceil" | "$sqrt" | "$round" | "$trunc" => {
            let v = a()?;
            let Some(x) = v.first().and_then(num) else {
                return some(JValue::Null);
            };
            let ints = v.first().is_some_and(is_int);
            let r = match op {
                "$abs" => x.abs(),
                "$floor" => x.floor(),
                "$ceil" => x.ceil(),
                "$sqrt" => x.sqrt(),
                "$trunc" => x.trunc(),
                _ => {
                    let places = v.get(1).and_then(num).unwrap_or(0.0) as i32;
                    let m = 10f64.powi(places);
                    (x * m).round() / m
                }
            };
            some(number(
                r,
                ints || matches!(op, "$floor" | "$ceil" | "$trunc") || (op == "$round" && v.get(1).is_none()),
            ))
        }
        "$concat" => {
            let v = a()?;
            if v.iter().any(|x| matches!(x, JValue::Null)) {
                return some(JValue::Null);
            }
            some(JValue::Str(v.iter().map(text).collect::<String>().into()))
        }
        "$toLower" | "$toUpper" => {
            let t = a()?.first().map(text).unwrap_or_default();
            some(JValue::Str(
                if op == "$toLower" {
                    t.to_lowercase()
                } else {
                    t.to_uppercase()
                }
                .into(),
            ))
        }
        "$substr" | "$substrCP" | "$substrBytes" => {
            let v = a()?;
            let t = v.first().map(text).unwrap_or_default();
            let start = v.get(1).and_then(num).unwrap_or(0.0).max(0.0) as usize;
            let len = v.get(2).and_then(num).unwrap_or(-1.0);
            let out: String = if op == "$substrBytes" {
                let b = t.as_bytes();
                let end = if len < 0.0 {
                    b.len()
                } else {
                    (start + len as usize).min(b.len())
                };
                String::from_utf8_lossy(b.get(start.min(b.len())..end).unwrap_or(&[])).into_owned()
            } else {
                let cs = t.chars().skip(start);
                if len < 0.0 {
                    cs.collect()
                } else {
                    cs.take(len as usize).collect()
                }
            };
            some(JValue::Str(out.into()))
        }
        "$strLenCP" => some(JValue::Int(
            a()?.first().map(text).unwrap_or_default().chars().count() as i64
        )),
        "$split" => {
            let (x, y) = two(op)?;
            match (x, y) {
                (JValue::Str(t), JValue::Str(d)) if !d.is_empty() => {
                    some(JValue::Array(t.split(&*d).map(|p| JValue::Str(p.into())).collect()))
                }
                _ => some(JValue::Null),
            }
        }
        "$toString" => some(match a()?.into_iter().next().unwrap_or(JValue::Null) {
            JValue::Null => JValue::Null,
            v => JValue::Str(text(&v).into()),
        }),
        "$toInt" | "$toLong" | "$toDouble" | "$toDecimal" => {
            let v = a()?.into_iter().next().unwrap_or(JValue::Null);
            let x = match &v {
                JValue::Str(t) => t.trim().parse::<f64>().ok(),
                JValue::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
                v => num(v),
            };
            some(match x {
                None => JValue::Null,
                Some(x) if matches!(op, "$toInt" | "$toLong") => JValue::Int(x.trunc() as i64),
                Some(x) => JValue::Float(x),
            })
        }
        "$type" => some(JValue::Str(
            match eval(arg, doc)? {
                None => "missing",
                Some(JValue::Null) => "null",
                Some(JValue::Bool(_)) => "bool",
                Some(JValue::Int(_) | JValue::UInt(_)) => "long",
                Some(JValue::Float(_) | JValue::BigNum(_)) => "double",
                Some(JValue::Str(_)) => "string",
                Some(JValue::Array(_) | JValue::NdArray(_)) => "array",
                Some(JValue::Object(_)) => "object",
                Some(JValue::Ext { .. }) => "binData",
            }
            .into(),
        )),
        "$size" => match a()?.into_iter().next() {
            Some(JValue::Array(items)) => some(JValue::Int(items.len() as i64)),
            _ => Err(bad("$size needs an array")),
        },
        "$arrayElemAt" => {
            let (x, i) = two(op)?;
            match (x, num(&i)) {
                (JValue::Array(items), Some(i)) => {
                    let i = i as i64;
                    let at = if i < 0 { items.len() as i64 + i } else { i };
                    Ok(usize::try_from(at).ok().and_then(|k| items.get(k).cloned()))
                }
                _ => some(JValue::Null),
            }
        }
        "$first" | "$last" => match a()?.into_iter().next() {
            Some(JValue::Array(items)) => Ok(if op == "$first" { items.first() } else { items.last() }.cloned()),
            _ => some(JValue::Null),
        },
        "$concatArrays" => {
            let mut out = Vec::new();
            for v in a()? {
                match v {
                    JValue::Array(items) => out.extend(items),
                    JValue::Null => return some(JValue::Null),
                    _ => return Err(bad("$concatArrays takes arrays")),
                }
            }
            some(JValue::Array(out))
        }
        "$in" => {
            let (x, list) = two(op)?;
            match list {
                JValue::Array(items) => some(JValue::Bool(items.iter().any(|i| compare(i, &x) == Ordering::Equal))),
                _ => Err(bad("$in needs an array")),
            }
        }
        "$eq" | "$ne" | "$gt" | "$gte" | "$lt" | "$lte" | "$cmp" => {
            let v = args(arg, doc)?;
            let [x, y] = <[JValue; 2]>::try_from(v).map_err(|_| bad(format!("{op} takes two arguments")))?;
            let o = compare(&x, &y);
            some(match op {
                "$eq" => JValue::Bool(o == Ordering::Equal),
                "$ne" => JValue::Bool(o != Ordering::Equal),
                "$gt" => JValue::Bool(o == Ordering::Greater),
                "$gte" => JValue::Bool(o != Ordering::Less),
                "$lt" => JValue::Bool(o == Ordering::Less),
                "$lte" => JValue::Bool(o != Ordering::Greater),
                _ => JValue::Int(o as i64),
            })
        }
        "$and" => some(JValue::Bool(a()?.iter().all(truthy))),
        "$or" => some(JValue::Bool(a()?.iter().any(truthy))),
        "$not" => some(JValue::Bool(!a()?.first().is_some_and(truthy))),
        "$cond" => {
            let (c, t, f) = match arg {
                JValue::Array(v) if v.len() == 3 => (&v[0], &v[1], &v[2]),
                JValue::Object(o) => (
                    o.get("if").ok_or_else(|| bad("$cond needs if"))?,
                    o.get("then").ok_or_else(|| bad("$cond needs then"))?,
                    o.get("else").ok_or_else(|| bad("$cond needs else"))?,
                ),
                _ => return Err(bad("$cond takes [if, then, else]")),
            };
            if eval(c, doc)?.as_ref().is_some_and(truthy) {
                eval(t, doc)
            } else {
                eval(f, doc)
            }
        }
        "$ifNull" => {
            let JValue::Array(v) = arg else {
                return Err(bad("$ifNull takes a list"));
            };
            for x in v {
                match eval(x, doc)? {
                    None | Some(JValue::Null) => continue,
                    some_v => return Ok(some_v),
                }
            }
            some(JValue::Null)
        }
        "$sum" | "$avg" | "$min" | "$max" => {
            // over an array (or the arguments)
            let mut v = a()?;
            if let [JValue::Array(items)] = v.as_slice() {
                v = items.clone();
            }
            let nums: Vec<&JValue> = v.iter().filter(|x| num(x).is_some()).collect();
            some(match op {
                "$sum" => number(nums.iter().filter_map(|x| num(x)).sum(), nums.iter().all(|x| is_int(x))),
                "$avg" if nums.is_empty() => JValue::Null,
                "$avg" => JValue::Float(nums.iter().filter_map(|x| num(x)).sum::<f64>() / nums.len() as f64),
                "$min" => v
                    .iter()
                    .filter(|x| !matches!(x, JValue::Null))
                    .min_by(|x, y| compare(x, y))
                    .cloned()
                    .unwrap_or(JValue::Null),
                _ => v
                    .iter()
                    .filter(|x| !matches!(x, JValue::Null))
                    .max_by(|x, y| compare(x, y))
                    .cloned()
                    .unwrap_or(JValue::Null),
            })
        }
        other => Err(bad(format!("unknown expression operator {other}"))),
    }
}

/// A `$group` accumulator's state.
enum Acc {
    Count(i64),
    Sum(f64, bool),
    Avg(f64, u64),
    Min(Option<JValue>),
    Max(Option<JValue>),
    First(Option<JValue>),
    Last(Option<JValue>),
    Push(Vec<JValue>),
    Set(Vec<JValue>),
}

impl Acc {
    fn new(op: &str) -> Result<Acc, ApiError> {
        Ok(match op {
            "$count" => Acc::Count(0),
            "$sum" => Acc::Sum(0.0, true),
            "$avg" => Acc::Avg(0.0, 0),
            "$min" => Acc::Min(None),
            "$max" => Acc::Max(None),
            "$first" => Acc::First(None),
            "$last" => Acc::Last(None),
            "$push" => Acc::Push(Vec::new()),
            "$addToSet" => Acc::Set(Vec::new()),
            other => return Err(bad(format!("unknown accumulator {other}"))),
        })
    }

    fn add(&mut self, v: Option<JValue>) {
        match self {
            Acc::Count(n) => *n += 1,
            Acc::Sum(s, ints) => {
                if let Some(x) = v.as_ref().and_then(num) {
                    *s += x;
                    *ints &= v.as_ref().is_some_and(is_int);
                }
            }
            Acc::Avg(s, n) => {
                if let Some(x) = v.as_ref().and_then(num) {
                    *s += x;
                    *n += 1;
                }
            }
            Acc::Min(m) => {
                if let Some(x) = v.filter(|x| !matches!(x, JValue::Null)) {
                    if m.as_ref().is_none_or(|c| compare(&x, c) == Ordering::Less) {
                        *m = Some(x);
                    }
                }
            }
            Acc::Max(m) => {
                if let Some(x) = v.filter(|x| !matches!(x, JValue::Null)) {
                    if m.as_ref().is_none_or(|c| compare(&x, c) == Ordering::Greater) {
                        *m = Some(x);
                    }
                }
            }
            Acc::First(f) => {
                if f.is_none() {
                    *f = Some(v.unwrap_or(JValue::Null));
                }
            }
            Acc::Last(l) => *l = Some(v.unwrap_or(JValue::Null)),
            Acc::Push(list) => {
                if let Some(x) = v {
                    list.push(x);
                }
            }
            Acc::Set(list) => {
                if let Some(x) = v {
                    if !list.iter().any(|y| compare(y, &x) == Ordering::Equal) {
                        list.push(x);
                    }
                }
            }
        }
    }

    fn finish(self) -> JValue {
        match self {
            Acc::Count(n) => JValue::Int(n),
            Acc::Sum(s, ints) => number(s, ints),
            Acc::Avg(_, 0) => JValue::Null,
            Acc::Avg(s, n) => JValue::Float(s / n as f64),
            Acc::Min(m) | Acc::Max(m) | Acc::First(m) | Acc::Last(m) => m.unwrap_or(JValue::Null),
            Acc::Push(l) | Acc::Set(l) => JValue::Array(l),
        }
    }
}

/// What a pipeline may hold in memory at once.
struct Budget {
    max: usize,
}

impl Budget {
    fn check(&self, docs: &[JValue]) -> Result<(), ApiError> {
        // about: a value as JSON (sampled for long lists)
        let n = docs.len();
        if n == 0 {
            return Ok(());
        }
        let step = (n / 64).max(1);
        let sample: usize = docs.iter().step_by(step).map(|d| d.to_json_string().len()).sum();
        let approx = sample * n / n.div_ceil(step);
        if approx > self.max {
            return Err(ApiError::new(
                413,
                "aggregate_too_large",
                format!(
                    "a stage holds about {approx} bytes, more than [aggregate] max_memory ({}); $match or $project earlier",
                    self.max
                ),
            ));
        }
        Ok(())
    }
}

fn spec_object<'a>(v: &'a JValue, stage: &str) -> Result<&'a Object, ApiError> {
    match v {
        JValue::Object(o) => Ok(o),
        _ => Err(bad(format!("{stage} takes an object"))),
    }
}

fn int_arg(v: &JValue, stage: &str) -> Result<usize, ApiError> {
    match v {
        JValue::Int(n) if *n >= 0 => Ok(*n as usize),
        JValue::UInt(n) => Ok(*n as usize),
        JValue::Float(f) if *f >= 0.0 && f.fract() == 0.0 => Ok(*f as usize),
        _ => Err(bad(format!("{stage} takes a non-negative integer"))),
    }
}

/// `$project`: an inclusion (fields named with 1 or true, or computed) or an exclusion (with 0
/// or false); `_id` stays unless excluded.
fn project(spec: &Object, docs: Vec<JValue>) -> Result<Vec<JValue>, ApiError> {
    let excl = |v: &JValue| matches!(v, JValue::Int(0) | JValue::Bool(false)) || num(v) == Some(0.0);
    let incl = |v: &JValue| matches!(v, JValue::Bool(true)) || (num(v).is_some_and(|x| x != 0.0));
    let others: Vec<(&str, &JValue)> = spec
        .iter()
        .filter(|(k, _)| &***k != "_id")
        .map(|(k, v)| (&**k, v))
        .collect();
    let exclusion = !others.is_empty() && others.iter().all(|(_, v)| excl(v));
    if !exclusion && others.iter().any(|(_, v)| excl(v)) {
        return Err(bad("$project cannot mix inclusion and exclusion (but of _id)"));
    }
    let drop_id = spec.get("_id").is_some_and(excl);
    let mut out = Vec::with_capacity(docs.len());
    for d in docs {
        let JValue::Object(src) = &d else { continue };
        if exclusion {
            let mut o = src.clone();
            for (k, _) in &others {
                remove_path(&mut o, &field_path(k));
            }
            if drop_id {
                o.shift_remove("_id");
            }
            out.push(JValue::Object(o));
            continue;
        }
        let mut o = Object::new();
        if !drop_id {
            match spec.get("_id") {
                Some(e) if !incl(e) && !excl(e) => {
                    if let Some(v) = eval(e, &d)? {
                        o.insert("_id".into(), v);
                    }
                }
                _ => {
                    if let Some(v) = src.get("_id") {
                        o.insert("_id".into(), v.clone());
                    }
                }
            }
        }
        for (k, v) in &others {
            let path = field_path(k);
            let val = if incl(v) { get_path(&d, &path) } else { eval(v, &d)? };
            if let Some(val) = val {
                set_path(&mut o, &path, val);
            }
        }
        out.push(JValue::Object(o));
    }
    Ok(out)
}

fn group(spec: &Object, docs: Vec<JValue>) -> Result<Vec<JValue>, ApiError> {
    let id_expr = spec.get("_id").ok_or_else(|| bad("$group needs an _id"))?;
    let accs: Vec<(&str, &str, &JValue)> = spec
        .iter()
        .filter(|(k, _)| &***k != "_id")
        .map(|(k, v)| {
            let o = spec_object(v, "an accumulator")?;
            let (op, e) = o
                .iter()
                .next()
                .filter(|_| o.len() == 1)
                .ok_or_else(|| bad(format!("{k} needs one accumulator")))?;
            Ok((&**k, &**op, e))
        })
        .collect::<Result<_, ApiError>>()?;
    // groups in the order first seen
    let mut keys: Vec<JValue> = Vec::new();
    let mut at: HashMap<String, usize> = HashMap::new();
    let mut states: Vec<Vec<Acc>> = Vec::new();
    for d in &docs {
        let key = eval(id_expr, d)?.unwrap_or(JValue::Null);
        let k = key.to_json_string();
        let i = match at.get(&k) {
            Some(i) => *i,
            None => {
                keys.push(key);
                states.push(accs.iter().map(|(_, op, _)| Acc::new(op)).collect::<Result<_, _>>()?);
                at.insert(k, keys.len() - 1);
                keys.len() - 1
            }
        };
        for (j, (_, op, e)) in accs.iter().enumerate() {
            let v = if *op == "$count" { None } else { eval(e, d)? };
            states[i][j].add(v);
        }
    }
    Ok(keys
        .into_iter()
        .zip(states)
        .map(|(k, st)| {
            let mut o = Object::new();
            o.insert("_id".into(), k);
            for ((name, _, _), a) in accs.iter().zip(st) {
                o.insert((*name).into(), a.finish());
            }
            JValue::Object(o)
        })
        .collect())
}

fn unwind(spec: &JValue, docs: Vec<JValue>) -> Result<Vec<JValue>, ApiError> {
    let (path, keep_empty, index) = match spec {
        JValue::Str(p) => (p.to_string(), false, None),
        JValue::Object(o) => (
            o.get("path")
                .and_then(JValue::as_str)
                .ok_or_else(|| bad("$unwind needs a path"))?
                .to_string(),
            matches!(o.get("preserveNullAndEmptyArrays"), Some(JValue::Bool(true))),
            o.get("includeArrayIndex").and_then(JValue::as_str).map(String::from),
        ),
        _ => return Err(bad("$unwind takes a path")),
    };
    let p = field_path(
        path.strip_prefix('$')
            .ok_or_else(|| bad("$unwind's path starts with $"))?,
    );
    let mut out = Vec::new();
    for d in docs {
        let JValue::Object(o) = &d else { continue };
        match get_path(&d, &p) {
            Some(JValue::Array(items)) if !items.is_empty() => {
                for (i, x) in items.into_iter().enumerate() {
                    let mut n = o.clone();
                    set_path(&mut n, &p, x);
                    if let Some(ix) = &index {
                        n.insert(ix.as_str().into(), JValue::Int(i as i64));
                    }
                    out.push(JValue::Object(n));
                }
            }
            Some(JValue::Array(_)) | Some(JValue::Null) | None => {
                if keep_empty {
                    let mut n = o.clone();
                    if let Some(ix) = &index {
                        n.insert(ix.as_str().into(), JValue::Null);
                    }
                    out.push(JValue::Object(n));
                }
            }
            // a value that is not an array is one item
            Some(_) => {
                let mut n = o.clone();
                if let Some(ix) = &index {
                    n.insert(ix.as_str().into(), JValue::Null);
                }
                out.push(JValue::Object(n));
            }
        }
    }
    Ok(out)
}

fn sort(spec: &Object, mut docs: Vec<JValue>) -> Result<Vec<JValue>, ApiError> {
    let keys: Vec<(Vec<String>, bool)> = spec
        .iter()
        .map(|(k, v)| match num(v) {
            Some(1.0) => Ok((field_path(k), false)),
            Some(-1.0) => Ok((field_path(k), true)),
            _ => Err(bad("$sort takes 1 or -1 per field")),
        })
        .collect::<Result<_, _>>()?;
    if keys.is_empty() {
        return Err(bad("$sort needs a field"));
    }
    docs.sort_by(|a, b| {
        for (p, desc) in &keys {
            let x = get_path(a, p).unwrap_or(JValue::Null);
            let y = get_path(b, p).unwrap_or(JValue::Null);
            let o = compare(&x, &y);
            if o != Ordering::Equal {
                return if *desc { o.reverse() } else { o };
            }
        }
        Ordering::Equal
    });
    Ok(docs)
}

/// Runs stages on documents.
fn run(stages: &[JValue], mut docs: Vec<JValue>, budget: &Budget) -> Result<Vec<JValue>, ApiError> {
    for st in stages {
        let o = spec_object(st, "a stage")?;
        let (name, spec) = o
            .iter()
            .next()
            .filter(|_| o.len() == 1)
            .ok_or_else(|| bad("a stage is one {\"$name\": spec}"))?;
        docs = match &**name {
            "$match" => {
                let sel = Selector::parse(spec).map_err(|e| bad(e.0))?;
                docs.into_iter().filter(|d| sel.matches(d)).collect()
            }
            "$project" => project(spec_object(spec, "$project")?, docs)?,
            "$addFields" | "$set" => {
                let spec = spec_object(spec, name)?;
                let mut out = Vec::with_capacity(docs.len());
                for d in docs {
                    let JValue::Object(mut o) = d.clone() else { continue };
                    for (k, e) in spec {
                        let p = field_path(k);
                        match eval(e, &d)? {
                            Some(v) => set_path(&mut o, &p, v),
                            None => remove_path(&mut o, &p),
                        }
                    }
                    out.push(JValue::Object(o));
                }
                out
            }
            "$unset" => {
                let fields: Vec<Vec<String>> = match spec {
                    JValue::Str(f) => vec![field_path(f)],
                    JValue::Array(l) => l.iter().filter_map(JValue::as_str).map(field_path).collect(),
                    _ => return Err(bad("$unset takes a field or a list")),
                };
                docs.into_iter()
                    .map(|d| match d {
                        JValue::Object(mut o) => {
                            for f in &fields {
                                remove_path(&mut o, f);
                            }
                            JValue::Object(o)
                        }
                        d => d,
                    })
                    .collect()
            }
            "$group" => {
                budget.check(&docs)?;
                group(spec_object(spec, "$group")?, docs)?
            }
            "$unwind" => unwind(spec, docs)?,
            "$sort" => {
                budget.check(&docs)?;
                sort(spec_object(spec, "$sort")?, docs)?
            }
            "$skip" => docs.into_iter().skip(int_arg(spec, "$skip")?).collect(),
            "$limit" => docs.into_iter().take(int_arg(spec, "$limit")?).collect(),
            "$count" => {
                let field = spec
                    .as_str()
                    .filter(|f| !f.is_empty() && !f.starts_with('$'))
                    .ok_or_else(|| bad("$count takes a field name"))?;
                if docs.is_empty() {
                    Vec::new()
                } else {
                    vec![obj(vec![(field, JValue::Int(docs.len() as i64))])]
                }
            }
            "$sortByCount" => {
                let mut g = Object::new();
                g.insert("_id".into(), spec.clone());
                g.insert("count".into(), obj(vec![("$sum", JValue::Int(1))]));
                let grouped = group(&g, docs)?;
                let mut by = Object::new();
                by.insert("count".into(), JValue::Int(-1));
                sort(&by, grouped)?
            }
            "$facet" => {
                budget.check(&docs)?;
                let spec = spec_object(spec, "$facet")?;
                let mut o = Object::new();
                for (k, sub) in spec {
                    let JValue::Array(stages) = sub else {
                        return Err(bad(format!("$facet {k} takes a pipeline")));
                    };
                    o.insert(k.clone(), JValue::Array(run(stages, docs.clone(), budget)?));
                }
                vec![JValue::Object(o)]
            }
            other => return Err(bad(format!("unknown or unsupported stage {other}"))),
        };
    }
    Ok(docs)
}

/// The field paths an expression reads.
fn expr_fields(e: &JValue, out: &mut Vec<Vec<String>>) {
    match e {
        JValue::Str(s) if s.starts_with("$$") => {
            if s.starts_with("$$ROOT") || s.starts_with("$$CURRENT") {
                out.push(Vec::new());
            }
        }
        JValue::Str(s) if s.starts_with('$') => out.push(field_path(&s[1..])),
        JValue::Array(l) => l.iter().for_each(|x| expr_fields(x, out)),
        JValue::Object(o) => {
            if let (1, Some(JValue::Str(f))) = (o.len(), o.get("$getField")) {
                out.push(vec![f.to_string()]);
                return;
            }
            o.values().for_each(|x| expr_fields(x, out));
        }
        _ => {}
    }
}

/// The fields a pipeline reads of the documents, or `None` when it passes whole documents on
/// (to its output, or to an expression of the whole document).
fn needed_fields(stages: &[JValue]) -> Option<Vec<Vec<String>>> {
    let mut out: Vec<Vec<String>> = vec![vec!["_id".into()]];
    for st in stages {
        let JValue::Object(o) = st else { return None };
        let (name, spec) = o.iter().next()?;
        match &**name {
            "$match" => {
                let sel = Selector::parse(spec).ok()?;
                out.extend(sel.fields().iter().map(|f| field_path(f)));
            }
            "$group" | "$sortByCount" => {
                expr_fields(spec, &mut out);
                return finish(out);
            }
            "$project" => {
                let JValue::Object(p) = spec else { return None };
                let exclusion = p
                    .iter()
                    .filter(|(k, _)| &***k != "_id")
                    .all(|(_, v)| matches!(v, JValue::Int(0) | JValue::Bool(false)));
                if exclusion && p.len() > usize::from(p.contains_key("_id")) {
                    return None;
                }
                for (k, v) in p {
                    match v {
                        JValue::Int(_) | JValue::Bool(_) | JValue::UInt(_) | JValue::Float(_) => {
                            out.push(field_path(k))
                        }
                        e => expr_fields(e, &mut out),
                    }
                }
                return finish(out);
            }
            "$count" => return finish(out),
            "$facet" => {
                let JValue::Object(f) = spec else { return None };
                for sub in f.values() {
                    let JValue::Array(stages) = sub else { return None };
                    out.extend(needed_fields(stages)?);
                }
                return finish(out);
            }
            "$addFields" | "$set" | "$unwind" | "$sort" => expr_fields(spec, &mut out),
            "$skip" | "$limit" | "$unset" => {}
            _ => return None,
        }
    }
    // the output is the documents themselves
    None
}

fn finish(out: Vec<Vec<String>>) -> Option<Vec<Vec<String>>> {
    // `$$ROOT` (an empty path) needs everything
    if out
        .iter()
        .any(|p| p.is_empty() || p.first().is_some_and(|s| s.is_empty()))
    {
        return None;
    }
    let mut out = out;
    out.sort();
    out.dedup();
    Some(out)
}

/// A field path as `_find`'s `fields` names it.
fn field_name(p: &[String]) -> String {
    p.iter().map(|x| x.replace('.', "\\.")).collect::<Vec<_>>().join(".")
}

/// `POST /{db}/_aggregate` (and `GET` with `pipeline=`).
pub fn aggregate(couch: &crate::couch::Couch, h: &DbHandle, req: &Req) -> ApiResult {
    let t0 = std::time::Instant::now();
    let body = match req.method {
        Method::POST => req.json_object()?,
        Method::GET => {
            let mut o = Object::new();
            if let Some(p) = req.json_param("pipeline")? {
                o.insert("pipeline".into(), p);
            }
            o
        }
        _ => return Err(ApiError::method_not_allowed("GET,POST")),
    };
    let stages = match body.get("pipeline") {
        Some(JValue::Array(l)) => l.clone(),
        _ => return Err(bad("the request needs a \"pipeline\": a list of stages")),
    };
    // MongoDB's form of $text in $match: {"$text": {"$search": "..."}}
    let mut stages = stages;
    for st in &mut stages {
        if let JValue::Object(o) = st {
            if let Some(JValue::Object(m)) = o.get_mut("$match") {
                if let Some(JValue::Object(t)) = m.get("$text").cloned() {
                    if let Some(q) = t.get("$search") {
                        m.insert("$text".into(), q.clone());
                    }
                }
            }
        }
    }
    // the leading $match goes to _find, with only the fields the pipeline reads
    let (selector, rest) = match stages.first() {
        Some(JValue::Object(o)) if o.len() == 1 && o.contains_key("$match") => (o["$match"].clone(), &stages[1..]),
        _ => (JValue::Object(Object::new()), &stages[..]),
    };
    let fields = needed_fields(rest);
    let mut find = Object::new();
    find.insert("selector".into(), selector);
    find.insert("limit".into(), JValue::Int(i64::MAX));
    find.insert("execution_stats".into(), JValue::Bool(true));
    if let Some(f) = &fields {
        find.insert(
            "fields".into(),
            JValue::Array(f.iter().map(|p| s(field_name(p))).collect()),
        );
    }
    if let Some(u) = body.get("use_index") {
        find.insert("use_index".into(), u.clone());
    }
    let sub = Req {
        method: Method::POST,
        query: Vec::new(),
        body: JValue::Object(find).to_json_string().into(),
        ..req.clone()
    };
    let found = crate::find::find_value(h, &sub)?;
    let docs = match found.get("docs") {
        Some(JValue::Array(d)) => d.clone(),
        _ => Vec::new(),
    };
    let examined = found
        .get("execution_stats")
        .and_then(|s| s.get("total_docs_examined"))
        .cloned()
        .unwrap_or(JValue::Int(0));
    let max = crate::node::setting(couch, "aggregate", "max_memory")
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(100 << 20);
    let out = run(rest, docs, &Budget { max })?;
    let mut resp = vec![("docs", JValue::Array(out))];
    if let Some(w) = found.get("warning") {
        resp.push(("warning", w.clone()));
    }
    if matches!(body.get("execution_stats"), Some(JValue::Bool(true))) {
        resp.push((
            "execution_stats",
            obj(vec![
                ("docs_examined", examined),
                (
                    "fields_read",
                    match &fields {
                        Some(f) => JValue::Array(f.iter().map(|p| s(field_name(p))).collect()),
                        None => s("all"),
                    },
                ),
                ("execution_time_ms", JValue::Float(t0.elapsed().as_secs_f64() * 1000.0)),
            ]),
        ));
    }
    let v = obj(resp);
    if let Some(max) = req.max_inline {
        let n = v.to_json_string().len() as u64;
        if n > max {
            return Err(ApiError::new(
                413,
                "response_too_large",
                format!("the result is {n} bytes, more than {max}; $limit it, or ask with large=true"),
            ));
        }
    }
    Ok(req.reply(200, &v))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn j(s: &str) -> JValue {
        JValue::from(serde_json::from_str::<serde_json::Value>(s).unwrap())
    }

    fn docs() -> Vec<JValue> {
        vec![
            j(
                r#"{"_id": "a", "mod": ["MRI", "EEG"], "n": 10, "lic": "CC0", "authors": [{"name": "X"}, {"name": "Y"}]}"#,
            ),
            j(r#"{"_id": "b", "mod": ["MRI"], "n": 20, "lic": "CC0"}"#),
            j(r#"{"_id": "c", "mod": [], "n": 5, "lic": "PDDL", "dd.json": {"Name": "dotted"}}"#),
        ]
    }

    fn budget() -> Budget {
        Budget { max: 1 << 30 }
    }

    #[test]
    fn stages() {
        let r = run(
            &[
                j(r#"{"$unwind": "$mod"}"#),
                j(r#"{"$group": {"_id": "$mod", "n": {"$count": {}}, "s": {"$sum": "$n"}, "ids": {"$push": "$_id"}}}"#),
                j(r#"{"$sort": {"n": -1}}"#),
            ],
            docs(),
            &budget(),
        )
        .unwrap();
        assert_eq!(
            r,
            vec![
                j(r#"{"_id": "MRI", "n": 2, "s": 30, "ids": ["a", "b"]}"#),
                j(r#"{"_id": "EEG", "n": 1, "s": 10, "ids": ["a"]}"#)
            ]
        );
        let r = run(&[j(r#"{"$sortByCount": "$lic"}"#)], docs(), &budget()).unwrap();
        assert_eq!(r[0], j(r#"{"_id": "CC0", "count": 2}"#));
        let r = run(
            &[j(r#"{"$project": {"_id": 0, "names": "$authors.name", "big": {"$gte": ["$n", 10]}, "nm": {"$getField": "dd.json"}}}"#)],
            docs(),
            &budget(),
        )
        .unwrap();
        assert_eq!(r[0], j(r#"{"names": ["X", "Y"], "big": true}"#));
        assert_eq!(r[2], j(r#"{"big": false, "nm": {"Name": "dotted"}}"#));
        let r = run(
            &[j(
                r#"{"$facet": {"total": [{"$count": "n"}], "avg": [{"$group": {"_id": null, "a": {"$avg": "$n"}}}]}}"#,
            )],
            docs(),
            &budget(),
        )
        .unwrap();
        assert_eq!(
            r,
            vec![j(
                r#"{"total": [{"n": 3}], "avg": [{"_id": null, "a": 11.666666666666666}]}"#
            )]
        );
        let r = run(
            &[
                j(r#"{"$match": {"n": {"$gt": 6}}}"#),
                j(r#"{"$addFields": {"twice": {"$multiply": ["$n", 2]}}}"#),
                j(r#"{"$project": {"twice": 1}}"#),
            ],
            docs(),
            &budget(),
        )
        .unwrap();
        assert_eq!(
            r,
            vec![j(r#"{"_id": "a", "twice": 20}"#), j(r#"{"_id": "b", "twice": 40}"#)]
        );
        assert!(run(&[j(r#"{"$out": "x"}"#)], docs(), &budget()).is_err());
        assert!(run(&[j(r#"{"$group": {"_id": "$lic"}}"#)], docs(), &Budget { max: 10 }).is_err());
    }

    #[test]
    fn fields_read() {
        let p = |s: &str| match j(s) {
            JValue::Array(l) => l,
            _ => unreachable!(),
        };
        assert_eq!(
            needed_fields(&p(
                r#"[{"$unwind": "$mod"}, {"$group": {"_id": "$mod", "s": {"$sum": "$n"}}}]"#
            )),
            Some(vec![vec!["_id".to_string()], vec!["mod".into()], vec!["n".into()]])
        );
        assert_eq!(needed_fields(&p(r#"[{"$sort": {"n": 1}}]"#)), None);
        assert_eq!(needed_fields(&p(r#"[{"$group": {"_id": "$$ROOT"}}]"#)), None);
        assert_eq!(
            needed_fields(&p(r#"[{"$group": {"_id": {"$getField": "a.b"}}}]"#)),
            Some(vec![vec!["_id".to_string()], vec!["a.b".into()]])
        );
    }
}
