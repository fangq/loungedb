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
//! - **Stages**: `$match` (a Mango selector, with `$expr`), `$project`, `$addFields`/`$set`,
//!   `$unset`, `$replaceRoot`/`$replaceWith`, `$group`, `$bucket`, `$bucketAuto`, `$unwind`,
//!   `$sort`, `$skip`, `$limit`, `$count`, `$sortByCount`, `$sample`, `$facet`, `$redact`,
//!   `$lookup` (equality, `let` and `pipeline`, or both), `$graphLookup`, `$unionWith`,
//!   `$setWindowFields`, `$fill`, `$documents`, `$search` and `$searchMeta` (full-text, over
//!   a search index or a view: [`crate::aggregate_search`]). Other databases of the server
//!   take a collection's place (`from`, `coll`).
//! - **Accumulators**: `$count`, `$sum`, `$avg`, `$min`, `$max`, `$first`, `$last`, `$push`,
//!   `$addToSet`, `$mergeObjects`, `$stdDevPop`, `$stdDevSamp`, `$median`, `$percentile`,
//!   `$top`, `$bottom`, `$topN`, `$bottomN`, `$firstN`, `$lastN`, `$maxN`, `$minN`.
//! - **Expressions** as MongoDB's ([`eval`]): paths through arrays, variables (`$$ROOT`,
//!   `$$CURRENT`, `$$NOW`, `$let`, `$map`, `$filter`, `$reduce`, `let`), arithmetic, strings,
//!   regular expressions, arrays and sets, objects, dates (ISO 8601 strings, or milliseconds),
//!   conversions, `$cond`, `$switch`, `$meta` (`searchScore`).
//! - **Reading**: the leading `$match`es are one `_find` (with its index choice, every
//!   shard, per-document readers), and only the fields the pipeline names are read, from the
//!   stored bytes, unless its output is whole documents. `$sort` then `$limit` keeps only the
//!   best, rather than sorting everything.
//! - Values compare and sort in CouchDB's collation, not BSON's. Stages that hold data stop
//!   at `[aggregate] max_memory` bytes (100 MiB). Not done: `$out`, `$merge` (they would
//!   write past revisions and validation), `$densify`, `$geoNear`.

use std::cmp::Ordering;
use std::collections::HashMap;

use axum::http::Method;
use lounge_jvalue::{JValue, Object};
use lounge_mango::Selector;

use crate::couch::{Couch, DbHandle};
use crate::util::{obj, s, ApiError, ApiResult, Req};

pub(crate) fn bad(m: impl Into<String>) -> ApiError {
    ApiError::new(400, "invalid_pipeline", m.into())
}

/// The key a `$search` stage keeps a document's score under (read by `$meta`).
pub(crate) const SCORE: &str = "\u{0}score";

fn compare(a: &JValue, b: &JValue) -> Ordering {
    lounge_collate::compare(a, b)
}

fn eq(a: &JValue, b: &JValue) -> bool {
    compare(a, b) == Ordering::Equal
}

fn truthy(v: &JValue) -> bool {
    match v {
        JValue::Null | JValue::Bool(false) => false,
        v => num(v) != Some(0.0),
    }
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

fn st(t: impl Into<String>) -> JValue {
    JValue::Str(t.into().into())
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

pub(crate) fn field_path(p: &str) -> Vec<String> {
    lounge_mango::split_field(p)
}

/// What an expression sees: the document (`$$ROOT`), the value at hand (`$$CURRENT`, which
/// `"$a"` reads), and the variables in scope.
#[derive(Clone)]
pub(crate) struct Env<'a> {
    root: &'a JValue,
    cur: &'a JValue,
    vars: &'a [(String, JValue)],
}

impl<'a> Env<'a> {
    fn of(doc: &'a JValue, vars: &'a [(String, JValue)]) -> Env<'a> {
        Env {
            root: doc,
            cur: doc,
            vars,
        }
    }

    fn var(&self, name: &str) -> Option<JValue> {
        match name {
            "ROOT" => Some(self.root.clone()),
            "CURRENT" => Some(self.cur.clone()),
            "NOW" => Some(st(iso(now_ms()))),
            _ => self.vars.iter().rev().find(|(n, _)| n == name).map(|(_, v)| v.clone()),
        }
    }
}

fn eval_with(e: &JValue, env: &Env, extra: Vec<(String, JValue)>) -> Result<Option<JValue>, ApiError> {
    let mut vars = env.vars.to_vec();
    vars.extend(extra);
    eval(
        e,
        &Env {
            root: env.root,
            cur: env.cur,
            vars: &vars,
        },
    )
}

/// An expression's value (`None`: missing, which MongoDB tells from `null` in places).
pub(crate) fn eval(e: &JValue, env: &Env) -> Result<Option<JValue>, ApiError> {
    match e {
        JValue::Str(s) if s.starts_with("$$") => {
            let (name, rest) = match s[2..].split_once('.') {
                Some((n, r)) => (n, Some(r)),
                None => (&s[2..], None),
            };
            if name == "REMOVE" {
                return Ok(None);
            }
            let v = env.var(name).ok_or_else(|| bad(format!("unknown variable $${name}")))?;
            Ok(match rest {
                None => Some(v),
                Some(r) => get_path(&v, &field_path(r)),
            })
        }
        JValue::Str(s) if s.starts_with('$') => Ok(get_path(env.cur, &field_path(&s[1..]))),
        JValue::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for x in items {
                out.push(eval(x, env)?.unwrap_or(JValue::Null));
            }
            Ok(Some(JValue::Array(out)))
        }
        JValue::Object(o) if o.len() == 1 && o.keys().next().is_some_and(|k| k.starts_with('$')) => {
            let (op, arg) = o.iter().next().expect("one");
            operator(op, arg, env)
        }
        JValue::Object(o) => {
            let mut out = Object::new();
            for (k, v) in o {
                if let Some(x) = eval(v, env)? {
                    out.insert(k.clone(), x);
                }
            }
            Ok(Some(JValue::Object(out)))
        }
        v => Ok(Some(v.clone())),
    }
}

fn args(arg: &JValue, env: &Env) -> Result<Vec<JValue>, ApiError> {
    match arg {
        JValue::Array(items) => items
            .iter()
            .map(|x| Ok(eval(x, env)?.unwrap_or(JValue::Null)))
            .collect(),
        one => Ok(vec![eval(one, env)?.unwrap_or(JValue::Null)]),
    }
}

fn named<'b>(arg: &'b JValue, op: &str) -> Result<&'b Object, ApiError> {
    match arg {
        JValue::Object(o) => Ok(o),
        _ => Err(bad(format!("{op} takes an object"))),
    }
}

fn arg_of(o: &Object, k: &str, env: &Env) -> Result<JValue, ApiError> {
    match o.get(k) {
        Some(e) => Ok(eval(e, env)?.unwrap_or(JValue::Null)),
        None => Ok(JValue::Null),
    }
}

fn arr(v: JValue, op: &str) -> Result<Vec<JValue>, ApiError> {
    match v {
        JValue::Array(a) => Ok(a),
        JValue::NdArray(a) => match a.to_nested() {
            Some(JValue::Array(x)) => Ok(x),
            _ => Err(bad(format!("{op} needs an array"))),
        },
        _ => Err(bad(format!("{op} needs an array"))),
    }
}

// --- dates: ISO 8601 strings (UTC) or milliseconds since 1970 ---

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn iso(ms: i64) -> String {
    let days = ms.div_euclid(86_400_000);
    let rem = ms.rem_euclid(86_400_000);
    let (y, m, d) = civil_from_days(days);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{:03}Z",
        rem / 3_600_000,
        rem / 60_000 % 60,
        rem / 1000 % 60,
        rem % 1000
    )
}

/// Milliseconds of a date: a number, or an ISO 8601 string (`2026-12-12`, with a time, `Z`
/// or an offset).
fn date_ms(v: &JValue) -> Option<i64> {
    if let Some(x) = num(v) {
        return Some(x as i64);
    }
    let JValue::Str(t) = v else { return None };
    let t = t.trim();
    let b = t.as_bytes();
    let n = |a: usize, l: usize| -> Option<i64> { t.get(a..a + l)?.parse().ok() };
    let (y, m, d) = (n(0, 4)?, n(5, 2)?, n(8, 2)?);
    if b.get(4) != Some(&b'-') || b.get(7) != Some(&b'-') {
        return None;
    }
    let mut ms = days_from_civil(y, m, d) * 86_400_000;
    if t.len() > 10 {
        let rest = t.get(11..)?;
        let (hh, mm) = (
            rest.get(0..2)?.parse::<i64>().ok()?,
            rest.get(3..5)?.parse::<i64>().ok()?,
        );
        let mut i = 5;
        let mut secs = 0.0;
        if rest.as_bytes().get(5) == Some(&b':') {
            let end = rest[6..]
                .find(|c: char| !(c.is_ascii_digit() || c == '.'))
                .map_or(rest.len(), |k| k + 6);
            secs = rest[6..end].parse::<f64>().ok()?;
            i = end;
        }
        ms += hh * 3_600_000 + mm * 60_000 + (secs * 1000.0).round() as i64;
        let zone = &rest[i..];
        if let Some(sign) = zone.chars().next().filter(|c| *c == '+' || *c == '-') {
            let z = zone[1..].replace(':', "");
            let zh = z.get(0..2)?.parse::<i64>().ok()?;
            let zm = z.get(2..4).and_then(|x| x.parse::<i64>().ok()).unwrap_or(0);
            let off = zh * 3_600_000 + zm * 60_000;
            ms += if sign == '+' { -off } else { off };
        }
    }
    Some(ms)
}

fn date_arg(arg: &JValue, env: &Env) -> Result<Option<i64>, ApiError> {
    let v = match arg {
        JValue::Object(o) if o.contains_key("date") => arg_of(o, "date", env)?,
        e => eval(e, env)?.unwrap_or(JValue::Null),
    };
    Ok(date_ms(&v))
}

fn date_format(ms: i64, fmt: &str) -> String {
    let days = ms.div_euclid(86_400_000);
    let rem = ms.rem_euclid(86_400_000);
    let (y, m, d) = civil_from_days(days);
    let jan1 = days_from_civil(y, 1, 1);
    let mut out = String::new();
    let mut it = fmt.chars();
    while let Some(c) = it.next() {
        if c != '%' {
            out.push(c);
            continue;
        }
        match it.next() {
            Some('Y') => out.push_str(&format!("{y:04}")),
            Some('m') => out.push_str(&format!("{m:02}")),
            Some('d') => out.push_str(&format!("{d:02}")),
            Some('H') => out.push_str(&format!("{:02}", rem / 3_600_000)),
            Some('M') => out.push_str(&format!("{:02}", rem / 60_000 % 60)),
            Some('S') => out.push_str(&format!("{:02}", rem / 1000 % 60)),
            Some('L') => out.push_str(&format!("{:03}", rem % 1000)),
            Some('j') => out.push_str(&format!("{:03}", days - jan1 + 1)),
            Some('w') => out.push_str(&format!("{}", (days + 4).rem_euclid(7) + 1)),
            Some('u') => out.push_str(&format!("{}", (days + 3).rem_euclid(7) + 1)),
            Some('z') => out.push_str("+0000"),
            Some('Z') => out.push('0'),
            Some('%') => out.push('%'),
            Some(o) => {
                out.push('%');
                out.push(o);
            }
            None => out.push('%'),
        }
    }
    out
}

fn regex_of(o: &Object, env: &Env) -> Result<(String, regex::Regex), ApiError> {
    let input = text(&arg_of(o, "input", env)?);
    let pat = text(&arg_of(o, "regex", env)?);
    let opts = text(&arg_of(o, "options", env)?);
    let flags: String = opts.chars().filter(|c| "imsx".contains(*c)).collect();
    let full = if flags.is_empty() {
        pat
    } else {
        format!("(?{flags}){pat}")
    };
    let re = regex::Regex::new(&full).map_err(|e| bad(format!("bad regular expression: {e}")))?;
    Ok((input, re))
}

fn regex_match_doc(input: &str, m: regex::Captures) -> JValue {
    let whole = m.get(0).expect("a match");
    let idx = input[..whole.start()].chars().count();
    let caps: Vec<JValue> = m
        .iter()
        .skip(1)
        .map(|c| c.map_or(JValue::Null, |c| st(c.as_str())))
        .collect();
    obj(vec![
        ("match", st(whole.as_str())),
        ("idx", JValue::Int(idx as i64)),
        ("captures", JValue::Array(caps)),
    ])
}

fn sort_values(list: &mut [JValue], by: &JValue) -> Result<(), ApiError> {
    match by {
        JValue::Object(spec) => {
            let keys = sort_keys(spec)?;
            list.sort_by(|a, b| cmp_by(a, b, &keys));
        }
        v => {
            let desc = num(v) == Some(-1.0);
            list.sort_by(|a, b| if desc { compare(b, a) } else { compare(a, b) });
        }
    }
    Ok(())
}

fn obj_one(k: &str, v: JValue) -> Object {
    let mut o = Object::new();
    o.insert(k.into(), v);
    o
}

fn rand01() -> f64 {
    use std::sync::atomic::{AtomicU64, Ordering as O};
    static S: AtomicU64 = AtomicU64::new(0);
    let mut x = S.load(O::Relaxed);
    if x == 0 {
        x = now_ms() as u64 ^ 0x9E37_79B9_7F4A_7C15;
    }
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    S.store(x, O::Relaxed);
    (x >> 11) as f64 / (1u64 << 53) as f64
}

fn percentiles(o: &Object, op: &str, env: &Env) -> Result<Vec<f64>, ApiError> {
    if op == "$median" {
        return Ok(vec![0.5]);
    }
    let p = arg_of(o, "p", env)?;
    let ps: Vec<f64> = match p {
        JValue::Array(l) => l
            .iter()
            .map(|x| num(x).ok_or_else(|| bad("$percentile's p are numbers")))
            .collect::<Result<_, _>>()?,
        _ => return Err(bad("$percentile needs p, a list of numbers")),
    };
    if ps.iter().any(|x| !(0.0..=1.0).contains(x)) {
        return Err(bad("$percentile's p are from 0 to 1"));
    }
    Ok(ps)
}

/// A percentile of sorted numbers, as MongoDB's `approximate` method gives exactly: the value
/// at rank ceil(p * n).
fn pctl(sorted: &[f64], p: f64) -> JValue {
    if sorted.is_empty() {
        return JValue::Null;
    }
    let rank = ((p * sorted.len() as f64).ceil() as usize).clamp(1, sorted.len());
    JValue::Float(sorted[rank - 1])
}

fn sort_keys(spec: &Object) -> Result<Vec<(Vec<String>, bool)>, ApiError> {
    let keys: Vec<(Vec<String>, bool)> = spec
        .iter()
        .map(|(k, v)| match (num(v), v) {
            (Some(1.0), _) => Ok((field_path(k), false)),
            (Some(-1.0), _) => Ok((field_path(k), true)),
            (_, JValue::Object(m)) if m.get("$meta").and_then(JValue::as_str).is_some() => {
                Ok((vec![SCORE.to_string()], true))
            }
            _ => Err(bad("a sort takes 1 or -1 per field")),
        })
        .collect::<Result<_, _>>()?;
    if keys.is_empty() {
        return Err(bad("a sort needs a field"));
    }
    Ok(keys)
}

fn cmp_by(a: &JValue, b: &JValue, keys: &[(Vec<String>, bool)]) -> Ordering {
    for (p, desc) in keys {
        let x = get_path(a, p).unwrap_or(JValue::Null);
        let y = get_path(b, p).unwrap_or(JValue::Null);
        let o = compare(&x, &y);
        if o != Ordering::Equal {
            return if *desc { o.reverse() } else { o };
        }
    }
    Ordering::Equal
}

#[path = "aggregate_ops.rs"]
mod ops;
use ops::operator;

/// An accumulator's state.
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
    Merge(Object),
    StdDev(Vec<f64>, bool),
    Pctl(Vec<f64>, Vec<f64>, bool),
    /// `$top`/`$bottom`(`N`): (document, output) pairs, the sort, n, bottom, one value
    Ranked(Vec<(JValue, JValue)>, Vec<(Vec<String>, bool)>, usize, bool, bool),
    /// `$firstN`/`$lastN`/`$maxN`/`$minN`
    Some_(Vec<JValue>, usize, &'static str),
}

impl Acc {
    /// An accumulator from its operator and argument (constants such as `n` read now).
    fn new(op: &str, arg: &JValue, env: &Env) -> Result<Acc, ApiError> {
        let n_of = |o: &Object| -> Result<usize, ApiError> {
            num(&arg_of(o, "n", env)?)
                .filter(|n| *n >= 1.0)
                .map(|n| n as usize)
                .ok_or_else(|| bad(format!("{op} needs n >= 1")))
        };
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
            "$mergeObjects" => Acc::Merge(Object::new()),
            "$stdDevPop" => Acc::StdDev(Vec::new(), false),
            "$stdDevSamp" => Acc::StdDev(Vec::new(), true),
            "$median" => Acc::Pctl(Vec::new(), vec![0.5], true),
            "$percentile" => Acc::Pctl(Vec::new(), percentiles(named(arg, op)?, op, env)?, false),
            "$top" | "$bottom" | "$topN" | "$bottomN" => {
                let o = named(arg, op)?;
                let sort = match o.get("sortBy") {
                    Some(JValue::Object(s)) => sort_keys(s)?,
                    _ => return Err(bad(format!("{op} needs sortBy"))),
                };
                let n = if op.ends_with('N') { n_of(o)? } else { 1 };
                Acc::Ranked(Vec::new(), sort, n, op.starts_with("$bottom"), !op.ends_with('N'))
            }
            "$firstN" | "$lastN" | "$maxN" | "$minN" => {
                let n = n_of(named(arg, op)?)?;
                let kind = match op {
                    "$firstN" => "first",
                    "$lastN" => "last",
                    "$maxN" => "max",
                    _ => "min",
                };
                Acc::Some_(Vec::new(), n, kind)
            }
            other => return Err(bad(format!("unknown accumulator {other}"))),
        })
    }

    /// The expression an accumulator reads of each document (`None` for `$count`).
    fn input(op: &str, arg: &JValue) -> Option<JValue> {
        match op {
            "$count" => None,
            "$median" | "$percentile" | "$firstN" | "$lastN" | "$maxN" | "$minN" => arg.get("input").cloned(),
            "$top" | "$bottom" | "$topN" | "$bottomN" => arg.get("output").cloned(),
            _ => Some(arg.clone()),
        }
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
                    if !list.iter().any(|y| eq(y, &x)) {
                        list.push(x);
                    }
                }
            }
            Acc::Merge(o) => {
                if let Some(JValue::Object(x)) = v {
                    o.extend(x);
                }
            }
            Acc::StdDev(xs, _) | Acc::Pctl(xs, _, _) => {
                if let Some(x) = v.as_ref().and_then(num) {
                    xs.push(x);
                }
            }
            Acc::Ranked(..) => {}
            Acc::Some_(list, n, kind) => {
                if let Some(x) = v {
                    if (*kind == "max" || *kind == "min") && matches!(x, JValue::Null) {
                        return;
                    }
                    list.push(x);
                    if *kind == "first" && list.len() > *n {
                        list.pop();
                    }
                    if *kind == "last" && list.len() > *n {
                        list.remove(0);
                    }
                }
            }
        }
    }

    /// `$top` and the like see the whole document (to sort by) with the output.
    fn add_doc(&mut self, doc: &JValue, out: Option<JValue>) {
        if let Acc::Ranked(list, sort, n, bottom, _) = self {
            list.push((doc.clone(), out.unwrap_or(JValue::Null)));
            if list.len() > 4 * *n + 64 {
                let (sort, bottom) = (sort.clone(), *bottom);
                list.sort_by(|a, b| {
                    let o = cmp_by(&a.0, &b.0, &sort);
                    if bottom {
                        o.reverse()
                    } else {
                        o
                    }
                });
                list.truncate(*n);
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
            Acc::Merge(o) => JValue::Object(o),
            Acc::StdDev(xs, samp) => {
                let n = xs.len() as f64;
                if xs.is_empty() || (samp && xs.len() < 2) {
                    return JValue::Null;
                }
                let mean = xs.iter().sum::<f64>() / n;
                let ss: f64 = xs.iter().map(|x| (x - mean).powi(2)).sum();
                JValue::Float((ss / if samp { n - 1.0 } else { n }).sqrt())
            }
            Acc::Pctl(mut xs, ps, median) => {
                xs.sort_by(f64::total_cmp);
                let out: Vec<JValue> = ps.iter().map(|p| pctl(&xs, *p)).collect();
                if median {
                    out.into_iter().next().unwrap_or(JValue::Null)
                } else {
                    JValue::Array(out)
                }
            }
            Acc::Ranked(mut list, sort, n, bottom, single) => {
                list.sort_by(|a, b| {
                    let o = cmp_by(&a.0, &b.0, &sort);
                    if bottom {
                        o.reverse()
                    } else {
                        o
                    }
                });
                list.truncate(n);
                let outs: Vec<JValue> = list.into_iter().map(|(_, o)| o).collect();
                if single {
                    outs.into_iter().next().unwrap_or(JValue::Null)
                } else {
                    JValue::Array(outs)
                }
            }
            Acc::Some_(mut list, n, kind) => {
                match kind {
                    "max" => list.sort_by(|a, b| compare(b, a)),
                    "min" => list.sort_by(compare),
                    _ => {}
                }
                list.truncate(n);
                JValue::Array(list)
            }
        }
    }
}

/// Accumulators of a stage's spec (`{name: {$op: arg}}`), checked.
fn accumulators(spec: &Object, skip: &[&str]) -> Result<Vec<(String, String, JValue)>, ApiError> {
    spec.iter()
        .filter(|(k, _)| !skip.contains(&&***k))
        .map(|(k, v)| {
            let o = named(v, "an accumulator")?;
            let (op, e) = o
                .iter()
                .next()
                .filter(|_| o.len() == 1)
                .ok_or_else(|| bad(format!("{k} needs one accumulator")))?;
            Ok((k.to_string(), op.to_string(), e.clone()))
        })
        .collect()
}

/// Runs accumulators over documents.
fn accumulate(
    accs: &[(String, String, JValue)],
    docs: &[&JValue],
    vars: &[(String, JValue)],
) -> Result<Object, ApiError> {
    let nothing = JValue::Null;
    let mut states: Vec<Acc> = Vec::with_capacity(accs.len());
    for (_, op, arg) in accs {
        states.push(Acc::new(op, arg, &Env::of(&nothing, vars))?);
    }
    let inputs: Vec<Option<JValue>> = accs.iter().map(|(_, op, arg)| Acc::input(op, arg)).collect();
    for d in docs {
        let env = Env::of(d, vars);
        for (i, input) in inputs.iter().enumerate() {
            let v = match input {
                Some(e) => eval(e, &env)?,
                None => None,
            };
            if matches!(states[i], Acc::Ranked(..)) {
                states[i].add_doc(d, v);
            } else {
                states[i].add(v);
            }
        }
    }
    let mut o = Object::new();
    for ((name, _, _), a) in accs.iter().zip(states) {
        o.insert(name.as_str().into(), a.finish());
    }
    Ok(o)
}

/// What the pipeline may hold, and where it reads from.
pub(crate) struct Ctx<'a> {
    pub couch: &'a Couch,
    pub h: &'a DbHandle,
    pub req: &'a Req,
    pub max: usize,
}

impl Ctx<'_> {
    pub(crate) fn check_docs(&self, docs: &[JValue]) -> Result<(), ApiError> {
        self.check(docs)
    }

    fn check(&self, docs: &[JValue]) -> Result<(), ApiError> {
        let n = docs.len();
        if n == 0 {
            return Ok(());
        }
        let step = (n / 64).max(1);
        let sample: usize = docs.iter().step_by(step).map(|d| d.to_json_string().len()).sum();
        let approx = sample * n / n.div_ceil(step);
        self.within(approx)
    }

    /// An error when `bytes` held are more than `[aggregate] max_memory`.
    fn within(&self, bytes: usize) -> Result<(), ApiError> {
        if bytes > self.max {
            return Err(ApiError::new(
                413,
                "aggregate_too_large",
                format!(
                    "a stage holds about {bytes} bytes, more than [aggregate] max_memory ({}); $match or $project earlier",
                    self.max
                ),
            ));
        }
        Ok(())
    }

    /// The documents of another database of the server that match a selector, as the user may
    /// read them.
    fn docs_of(&self, db: &str, selector: JValue) -> Result<Vec<JValue>, ApiError> {
        let h = self.couch.get_db(db)?;
        crate::access::check_member(self.couch, &h, self.req)?;
        Ok(find_with_stats(&h, self.req, selector, None, None)?.0)
    }
}

fn find_with_stats(
    h: &DbHandle,
    req: &Req,
    selector: JValue,
    fields: Option<&[Vec<String>]>,
    use_index: Option<&JValue>,
) -> Result<(Vec<JValue>, JValue), ApiError> {
    let mut find = Object::new();
    find.insert("selector".into(), selector);
    find.insert("limit".into(), JValue::Int(i64::MAX));
    find.insert("execution_stats".into(), JValue::Bool(true));
    if let Some(f) = fields {
        find.insert(
            "fields".into(),
            JValue::Array(f.iter().map(|p| s(field_name(p))).collect()),
        );
    }
    if let Some(u) = use_index {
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
    Ok((docs, found))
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

/// A `$match`: its selector and its `$expr`.
fn match_parts(spec: &JValue) -> Result<(Option<Selector>, Option<JValue>), ApiError> {
    let o = spec_object(spec, "$match")?;
    let mut rest = o.clone();
    let expr = rest.shift_remove("$expr");
    let sel = if rest.is_empty() && expr.is_some() {
        None
    } else {
        Some(Selector::parse(&JValue::Object(rest)).map_err(|e| bad(e.0))?)
    };
    Ok((sel, expr))
}

fn has_vars(v: &JValue) -> bool {
    match v {
        JValue::Str(s) => s.starts_with("$$"),
        JValue::Array(l) => l.iter().any(has_vars),
        JValue::Object(o) => o.iter().any(|(k, x)| &**k == "$expr" || has_vars(x)),
        _ => false,
    }
}

#[path = "aggregate_stages.rs"]
mod stages;
pub(crate) use stages::run;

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
            for (k, x) in o {
                // a sort names its fields as keys ($top's, $setWindowFields' sortBy)
                if &**k == "sortBy" {
                    if let JValue::Object(s) = x {
                        out.extend(s.keys().map(|f| field_path(f)));
                        continue;
                    }
                }
                expr_fields(x, out);
            }
        }
        _ => {}
    }
}

/// The fields a pipeline reads of the documents, or `None` when it passes whole documents on
/// (to its output, or to an expression of the whole document).
pub(crate) fn needed_fields(stages: &[JValue]) -> Option<Vec<Vec<String>>> {
    let mut out: Vec<Vec<String>> = vec![vec!["_id".into()]];
    for st in stages {
        let JValue::Object(o) = st else { return None };
        let (name, spec) = o.iter().next()?;
        match &**name {
            "$match" => {
                let (sel, expr) = match_parts(spec).ok()?;
                if let Some(sel) = sel {
                    out.extend(sel.fields().iter().map(|f| field_path(f)));
                }
                if let Some(e) = expr {
                    expr_fields(&e, &mut out);
                }
            }
            "$group" | "$sortByCount" | "$bucket" | "$bucketAuto" | "$replaceRoot" | "$replaceWith" => {
                expr_fields(spec, &mut out);
                return finish(out);
            }
            "$project" => {
                let JValue::Object(p) = spec else { return None };
                let exclusion = p
                    .iter()
                    .filter(|(k, _)| &***k != "_id")
                    .all(|(_, v)| matches!(v, JValue::Int(0) | JValue::Bool(false)));
                if exclusion {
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
            "$sort" => {
                let JValue::Object(s) = spec else { return None };
                out.extend(s.keys().map(|f| field_path(f)));
            }
            "$addFields" | "$set" | "$unwind" | "$setWindowFields" | "$fill" => expr_fields(spec, &mut out),
            "$lookup" => {
                if let Some(JValue::Str(l)) = spec.get("localField") {
                    out.push(field_path(l));
                }
                if let Some(l) = spec.get("let") {
                    expr_fields(l, &mut out);
                }
            }
            "$graphLookup" => {
                if let Some(e) = spec.get("startWith") {
                    expr_fields(e, &mut out);
                }
            }
            "$skip" | "$limit" | "$unset" | "$sample" => {}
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
pub(crate) fn field_name(p: &[String]) -> String {
    p.iter().map(|x| x.replace('.', "\\.")).collect::<Vec<_>>().join(".")
}

/// Leaves out what only the pipeline uses (a search score kept for `$meta`).
fn strip(v: JValue) -> JValue {
    match v {
        JValue::Object(mut o) => {
            o.shift_remove(SCORE);
            JValue::Object(o)
        }
        v => v,
    }
}

/// MongoDB's `{"$text": {"$search": ...}}` in a `$match`, as Mango's `{"$text": ...}`.
fn mongo_text(stages: &mut [JValue]) {
    for st in stages {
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
}

/// What a pipeline starts from: documents, the stages after, how they were read.
struct Input {
    docs: Vec<JValue>,
    rest: Vec<JValue>,
    stats: Vec<(&'static str, JValue)>,
    warning: Option<JValue>,
}

/// Whether a stage maps or drops each document by itself (it can run as documents are read).
fn per_doc(stage: &JValue) -> bool {
    matches!(stage, JValue::Object(o) if o.len() == 1
        && o.keys().all(|k| matches!(&**k,
            "$match" | "$project" | "$addFields" | "$set" | "$unset" | "$replaceRoot" | "$replaceWith")))
}

/// The whole documents of `_id`s (`{"_id": ...}` rows), opened on several threads, in order,
/// each batch put through `stages` (per-document stages) as soon as it is read, so the whole
/// documents are never all held at once.
fn open_all(
    ctx: &Ctx,
    rows: Vec<JValue>,
    stages: &[JValue],
    vars: &[(String, JValue)],
) -> Result<Vec<JValue>, ApiError> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    const BATCH: usize = 16;
    let ids: Vec<(String, Option<lounge_revtree::Rev>)> = rows
        .iter()
        .filter_map(|r| r.get("_id").and_then(JValue::as_str).map(|i| (i.to_string(), None)))
        .collect();
    let o = lounge_db::OpenOptions {
        max_inline: ctx.req.max_inline,
        ..Default::default()
    };
    let held = AtomicUsize::new(0);
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get()).clamp(1, 8);
    let chunk = ids.len().div_ceil(threads).max(BATCH);
    let parts: Vec<Result<Vec<JValue>, ApiError>> = std::thread::scope(|scope| {
        let handles: Vec<_> = ids
            .chunks(chunk)
            .map(|c| {
                let (o, held) = (&o, &held);
                scope.spawn(move || -> Result<Vec<JValue>, ApiError> {
                    let mut out = Vec::with_capacity(c.len());
                    for b in c.chunks(BATCH) {
                        let mut docs = Vec::with_capacity(b.len());
                        for d in ctx.h.db.open_docs(b, o)? {
                            match d {
                                Ok(doc) => docs.push(JValue::Object(doc)),
                                Err(lounge_db::Error::NotFound(_)) => {}
                                Err(e) => return Err(e.into()),
                            }
                        }
                        let docs = if stages.is_empty() {
                            docs
                        } else {
                            stages::run(ctx, stages, docs, vars)?
                        };
                        // about what is held: the first document's size times their number
                        let size = docs.first().map_or(0, |d| d.to_json_string().len()) * docs.len();
                        ctx.within(held.fetch_add(size, Ordering::Relaxed) + size)?;
                        out.extend(docs);
                    }
                    Ok(out)
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| {
                h.join()
                    .unwrap_or_else(|_| Err(ApiError::new(500, "internal_server_error", "a reader failed")))
            })
            .collect()
    });
    let mut out = Vec::with_capacity(ids.len());
    for p in parts {
        out.extend(p?);
    }
    ctx.check(&out)?;
    Ok(out)
}

fn fields_json(f: &Option<Vec<Vec<String>>>) -> JValue {
    match f {
        Some(f) => JValue::Array(f.iter().map(|p| s(field_name(p))).collect()),
        None => s("all"),
    }
}

fn input(
    ctx: &Ctx,
    stages: Vec<JValue>,
    vars: &[(String, JValue)],
    use_index: Option<&JValue>,
    explain: bool,
) -> Result<Input, ApiError> {
    if let Some(JValue::Object(o)) = stages.first() {
        // $documents: literal documents
        if let Some(d) = o.get("$documents") {
            let nothing = JValue::Null;
            let docs = match eval(d, &Env::of(&nothing, &[]))? {
                Some(JValue::Array(l)) => l,
                _ => return Err(bad("$documents takes a list of documents")),
            };
            return Ok(Input {
                docs,
                rest: stages[1..].to_vec(),
                stats: vec![("input", s("$documents"))],
                warning: None,
            });
        }
        if o.contains_key("$search") || o.contains_key("$searchMeta") {
            let fields = needed_fields(&stages[1..]);
            let (docs, info) = crate::aggregate_search::search_stage(ctx, &stages[0], fields.as_deref(), explain)?;
            return Ok(Input {
                docs,
                rest: stages[1..].to_vec(),
                stats: info,
                warning: None,
            });
        }
    }
    // the leading $matches (without $expr) are one _find
    let mut selectors = Vec::new();
    let mut k = 0;
    while let Some(JValue::Object(o)) = stages.get(k) {
        match o.get("$match") {
            Some(JValue::Object(m)) if o.len() == 1 && !m.contains_key("$expr") => {
                selectors.push(JValue::Object(m.clone()));
                k += 1;
            }
            _ => break,
        }
    }
    let selector = match selectors.len() {
        0 => JValue::Object(Object::new()),
        1 => selectors.pop().expect("one"),
        _ => obj(vec![("$and", JValue::Array(selectors))]),
    };
    let mut rest = stages[k..].to_vec();
    let fields = needed_fields(&rest);
    if explain {
        let mut find = Object::new();
        find.insert("selector".into(), selector.clone());
        if let Some(u) = use_index {
            find.insert("use_index".into(), u.clone());
        }
        let sub = Req {
            method: Method::POST,
            query: Vec::new(),
            body: JValue::Object(find).to_json_string().into(),
            ..ctx.req.clone()
        };
        let plan = crate::find::explain_value(ctx.h, &sub)?;
        return Ok(Input {
            docs: Vec::new(),
            rest,
            stats: vec![
                ("input", s("_find")),
                ("selector", selector),
                ("index", plan.get("index").cloned().unwrap_or(JValue::Null)),
                ("fields_read", fields_json(&fields)),
            ],
            warning: None,
        });
    }
    // whole documents: their ids from _find (read as little as can be), the documents then
    // opened on several threads
    let id_only = vec![vec!["_id".to_string()]];
    let (docs, found) = find_with_stats(
        ctx.h,
        ctx.req,
        selector,
        Some(fields.as_deref().unwrap_or(&id_only)),
        use_index,
    )?;
    let docs = if fields.is_none() {
        let n = rest.iter().take_while(|s| per_doc(s)).count();
        let early: Vec<JValue> = rest.drain(..n).collect();
        open_all(ctx, docs, &early, vars)?
    } else {
        docs
    };
    let examined = found
        .get("execution_stats")
        .and_then(|s| s.get("total_docs_examined"))
        .cloned()
        .unwrap_or(JValue::Int(0));
    Ok(Input {
        docs,
        rest,
        stats: vec![("docs_examined", examined), ("fields_read", fields_json(&fields))],
        warning: found.get("warning").cloned(),
    })
}

/// Runs a request's pipeline.
pub(crate) fn execute(ctx: &Ctx, body: &Object) -> Result<JValue, ApiError> {
    let t0 = std::time::Instant::now();
    let mut stages = match body.get("pipeline") {
        Some(JValue::Array(l)) => l.clone(),
        _ => return Err(bad("the request needs a \"pipeline\": a list of stages")),
    };
    mongo_text(&mut stages);
    let vars: Vec<(String, JValue)> = match body.get("vars").or_else(|| body.get("let")) {
        Some(JValue::Object(v)) => v.iter().map(|(k, x)| (k.to_string(), x.clone())).collect(),
        _ => Vec::new(),
    };
    let inp = input(ctx, stages, &vars, body.get("use_index"), false)?;
    let out: Vec<JValue> = run(ctx, &inp.rest, inp.docs, &vars)?.into_iter().map(strip).collect();
    let mut resp = vec![("docs", JValue::Array(out))];
    if let Some(w) = inp.warning {
        resp.push(("warning", w));
    }
    if matches!(body.get("execution_stats"), Some(JValue::Bool(true))) {
        let mut stats = inp.stats;
        stats.push(("execution_time_ms", JValue::Float(t0.elapsed().as_secs_f64() * 1000.0)));
        resp.push(("execution_stats", obj(stats)));
    }
    Ok(obj(resp))
}

fn reply(req: &Req, v: JValue) -> ApiResult {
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

fn ctx<'a>(couch: &'a Couch, h: &'a DbHandle, req: &'a Req) -> Ctx<'a> {
    let max = crate::node::setting(couch, "aggregate", "max_memory")
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(100 << 20);
    Ctx { couch, h, req, max }
}

fn request_body(req: &Req) -> Result<Object, ApiError> {
    match req.method {
        Method::POST => req.json_object(),
        Method::GET => {
            let mut o = Object::new();
            for k in ["pipeline", "vars", "use_index"] {
                if let Some(p) = req.json_param(k)? {
                    o.insert(k.into(), p);
                }
            }
            if req.param("execution_stats") == Some("true") {
                o.insert("execution_stats".into(), JValue::Bool(true));
            }
            Ok(o)
        }
        _ => Err(ApiError::method_not_allowed("GET,POST")),
    }
}

/// `POST /{db}/_aggregate` (and `GET` with `pipeline=`).
pub fn aggregate(couch: &Couch, h: &DbHandle, req: &Req) -> ApiResult {
    let body = request_body(req)?;
    reply(req, execute(&ctx(couch, h, req), &body)?)
}

/// `POST /{db}/_aggregate/_explain`: where the documents come from (the `_find` plan and the
/// fields read, or the search), and the stages after.
pub fn explain(couch: &Couch, h: &DbHandle, req: &Req) -> ApiResult {
    let body = request_body(req)?;
    let mut stages = match body.get("pipeline") {
        Some(JValue::Array(l)) => l.clone(),
        _ => return Err(bad("the request needs a \"pipeline\": a list of stages")),
    };
    mongo_text(&mut stages);
    let c = ctx(couch, h, req);
    let inp = input(&c, stages, &[], body.get("use_index"), true)?;
    let names: Vec<JValue> = inp
        .rest
        .iter()
        .filter_map(|x| match x {
            JValue::Object(o) => o.keys().next().map(|k| JValue::Str(k.clone())),
            _ => None,
        })
        .collect();
    let mut o = inp.stats;
    o.push(("stages", JValue::Array(names)));
    Ok(req.reply(200, &obj(o)))
}

/// `GET|POST /{db}/_design/{ddoc}/_aggregate/{name}`: a pipeline kept in a design document
/// (`"aggregations": {"name": {"pipeline": [...], "vars": {...}}}`), with `vars` for its `$$`
/// variables (the request's over the design document's).
pub fn named_aggregate(couch: &Couch, h: &DbHandle, ddoc: &str, name: &str, req: &Req) -> ApiResult {
    let d = h.db.open_doc(ddoc, &lounge_db::OpenOptions::default())?;
    let def = d
        .get("aggregations")
        .and_then(|a| a.get(name))
        .ok_or_else(|| ApiError::not_found(format!("no aggregation named {name} in {ddoc}")))?;
    let pipeline = def
        .get("pipeline")
        .cloned()
        .ok_or_else(|| bad(format!("aggregation {name} has no pipeline")))?;
    let mut body = Object::new();
    body.insert("pipeline".into(), pipeline);
    let given = match req.method {
        Method::POST if !req.body.is_empty() => req.json_object()?,
        Method::POST | Method::GET => {
            let mut o = Object::new();
            if let Some(v) = req.json_param("vars")? {
                o.insert("vars".into(), v);
            }
            if req.param("execution_stats") == Some("true") {
                o.insert("execution_stats".into(), JValue::Bool(true));
            }
            o
        }
        _ => return Err(ApiError::method_not_allowed("GET,POST")),
    };
    let mut vars = match def.get("vars") {
        Some(JValue::Object(v)) => v.clone(),
        _ => Object::new(),
    };
    if let Some(JValue::Object(v)) = given.get("vars") {
        vars.extend(v.clone());
    }
    body.insert("vars".into(), JValue::Object(vars));
    for k in ["execution_stats", "use_index"] {
        if let Some(v) = given.get(k) {
            body.insert(k.into(), v.clone());
        }
    }
    reply(req, execute(&ctx(couch, h, req), &body)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn j(s: &str) -> JValue {
        JValue::from(serde_json::from_str::<serde_json::Value>(s).unwrap())
    }

    fn ev(e: &str, d: &str) -> JValue {
        let d = j(d);
        eval(&j(e), &Env::of(&d, &[])).unwrap().unwrap_or(JValue::Null)
    }

    #[test]
    fn expressions() {
        assert_eq!(
            ev(
                r#"{"$map": {"input": "$a", "as": "x", "in": {"$multiply": ["$$x", 2]}}}"#,
                r#"{"a": [1, 2]}"#
            ),
            j("[2, 4]")
        );
        assert_eq!(
            ev(
                r#"{"$filter": {"input": "$a", "cond": {"$gt": ["$$this", 1]}}}"#,
                r#"{"a": [1, 2, 3]}"#
            ),
            j("[2, 3]")
        );
        assert_eq!(
            ev(
                r#"{"$reduce": {"input": "$a", "initialValue": 0, "in": {"$add": ["$$value", "$$this"]}}}"#,
                r#"{"a": [1, 2, 3]}"#
            ),
            j("6")
        );
        assert_eq!(
            ev(
                r#"{"$let": {"vars": {"t": {"$add": ["$x", 1]}}, "in": {"$multiply": ["$$t", 3]}}}"#,
                r#"{"x": 1}"#
            ),
            j("6")
        );
        assert_eq!(
            ev(
                r#"{"$switch": {"branches": [{"case": {"$lt": ["$n", 5]}, "then": "small"}], "default": "big"}}"#,
                r#"{"n": 9}"#
            ),
            j(r#""big""#)
        );
        assert_eq!(ev(r#"{"$year": "$d"}"#, r#"{"d": "2026-12-12T10:30:00Z"}"#), j("2026"));
        assert_eq!(
            ev(
                r#"{"$dateToString": {"date": "$d", "format": "%Y/%m/%d %H:%M"}}"#,
                r#"{"d": "2026-02-03T04:05:06+01:00"}"#
            ),
            j(r#""2026/02/03 03:05""#)
        );
        assert_eq!(
            ev(
                r#"{"$dateAdd": {"startDate": "$d", "unit": "month", "amount": 2}}"#,
                r#"{"d": "2026-12-12"}"#
            ),
            j(r#""2027-02-12T00:00:00.000Z""#)
        );
        assert_eq!(
            ev(
                r#"{"$dateDiff": {"startDate": "2026-01-01", "endDate": "2026-03-01", "unit": "day"}}"#,
                "{}"
            ),
            j("59")
        );
        assert_eq!(
            ev(
                r#"{"$regexMatch": {"input": "$s", "regex": "^sub-\\d+$"}}"#,
                r#"{"s": "sub-01"}"#
            ),
            j("true")
        );
        assert_eq!(
            ev(r#"{"$regexFind": {"input": "a1b22", "regex": "(\\d+)"}}"#, "{}"),
            j(r#"{"match": "1", "idx": 1, "captures": ["1"]}"#)
        );
        assert_eq!(ev(r#"{"$setUnion": [[1, 2], [2, 3]]}"#, "{}"), j("[1, 2, 3]"));
        assert_eq!(
            ev(r#"{"$objectToArray": {"a": 1}}"#, "{}"),
            j(r#"[{"k": "a", "v": 1}]"#)
        );
        assert_eq!(
            ev(r#"{"$arrayToObject": [[["a", 1], ["b", 2]]]}"#, "{}"),
            j(r#"{"a": 1, "b": 2}"#)
        );
        assert_eq!(
            ev(
                r#"{"$median": {"input": [5, 1, 3, 2, 4], "method": "approximate"}}"#,
                "{}"
            ),
            j("3.0")
        );
        assert_eq!(ev(r#"{"$round": [2.5, 0]}"#, "{}"), j("2"));
        assert_eq!(
            ev(
                r#"{"$sortArray": {"input": [{"a": 2}, {"a": 1}], "sortBy": {"a": 1}}}"#,
                "{}"
            ),
            j(r#"[{"a": 1}, {"a": 2}]"#)
        );
        assert_eq!(ev(r#"{"$trim": {"input": "  x  "}}"#, "{}"), j(r#""x""#));
        assert_eq!(ev(r#"{"$slice": [[1, 2, 3, 4], -2]}"#, "{}"), j("[3, 4]"));
        assert_eq!(
            ev(r#"{"$convert": {"input": "x", "to": "int", "onError": -1}}"#, "{}"),
            j("-1")
        );
    }
}
