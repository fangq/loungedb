//! The built-in reduce functions (`couch_query_servers:builtin_reduce/4`): `_sum`, `_count`,
//! `_stats`, `_approx_count_distinct`, `_top_N`, `_bottom_N`, `_first` and `_last`, with their
//! rereduce forms. As in CouchDB, a name is matched by its prefix (`_sum\n` is `_sum`).

use std::collections::HashSet;

use lounge_jvalue::{JValue, Object};

use crate::Error;

/// A view's reduce function.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reduce {
    Sum,
    Count,
    Stats,
    ApproxCountDistinct,
    /// The N largest values, by collation, without repeats.
    Top(usize),
    /// The N smallest values.
    Bottom(usize),
    /// The value of the row with the lowest key (`[key, value]` while reducing).
    First,
    /// The value of the row with the highest key.
    Last,
    /// A JavaScript function's source.
    Js(String),
}

/// The largest N of `_top_N` and `_bottom_N`.
const MAX_RANK: usize = 100;

impl Reduce {
    pub fn from_source(src: &str) -> Result<Reduce, Error> {
        let t = src.trim_start();
        if !t.starts_with('_') {
            return Ok(Reduce::Js(src.to_string()));
        }
        let rank = |n: &str| -> Result<usize, Error> {
            match n.parse::<i64>() {
                Ok(v) if (1..=MAX_RANK as i64).contains(&v) => Ok(v as usize),
                Ok(_) => Err(Error::InvalidDdoc(format!(
                    "rank value must be between 1 and {MAX_RANK}"
                ))),
                Err(_) => Err(Error::InvalidDdoc("invalid rank reducer".into())),
            }
        };
        // couch_mrview:validate/2: prefixes, in this order
        Ok(if t.starts_with("_sum") {
            Reduce::Sum
        } else if t.starts_with("_count") {
            Reduce::Count
        } else if t.starts_with("_stats") {
            Reduce::Stats
        } else if t.starts_with("_approx_count_distinct") {
            Reduce::ApproxCountDistinct
        } else if let Some(n) = t.strip_prefix("_top_") {
            Reduce::Top(rank(n)?)
        } else if let Some(n) = t.strip_prefix("_bottom_") {
            Reduce::Bottom(rank(n)?)
        } else if t.starts_with("_first") {
            Reduce::First
        } else if t.starts_with("_last") {
            Reduce::Last
        } else {
            return Err(Error::InvalidDdoc(format!("`{t}` is not a supported reduce function.")));
        })
    }
}

/// `_top_N`/`_bottom_N`: the values in collation order (largest first for `_top`), without
/// repeats, the first `n`.
fn ranked(values: impl Iterator<Item = JValue>, n: usize, top: bool) -> JValue {
    let mut all: Vec<JValue> = values.collect();
    all.sort_by(|a, b| {
        let o = lounge_collate::compare(a, b);
        if top {
            o.reverse()
        } else {
            o
        }
    });
    all.dedup_by(|a, b| lounge_collate::compare(a, b).is_eq());
    all.truncate(n);
    JValue::Array(all)
}

/// `_first`/`_last`: the `[key, value]` pair with the lowest (highest) key; the earliest
/// (latest) of equal keys.
/// `couch_ejson_compare:less_json_ids/2`: `[key, doc id]` by the key's collation, then the
/// id's bytes (a bare key by its collation).
fn key_id_order(a: &JValue, b: &JValue) -> std::cmp::Ordering {
    match (a, b) {
        (JValue::Array(x), JValue::Array(y)) if x.len() == 2 && y.len() == 2 => lounge_collate::compare(&x[0], &y[0])
            .then_with(|| match (&x[1], &y[1]) {
                (JValue::Str(i), JValue::Str(j)) => i.as_bytes().cmp(j.as_bytes()),
                (i, j) => lounge_collate::compare(i, j),
            }),
        _ => lounge_collate::compare(a, b),
    }
}

fn first_last(pairs: impl Iterator<Item = (JValue, JValue)>, last: bool) -> JValue {
    let mut best: Option<(JValue, JValue)> = None;
    for (k, v) in pairs {
        let better = match &best {
            None => true,
            Some((bk, _)) => {
                let o = key_id_order(&k, bk);
                if last {
                    o.is_ge()
                } else {
                    o.is_lt()
                }
            }
        };
        if better {
            best = Some((k, v));
        }
    }
    best.map_or(JValue::Null, |(k, v)| JValue::Array(vec![k, v]))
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

/// A number as JSON gives it back: integers when whole (as Erlang's arithmetic keeps them).
fn number(f: f64) -> JValue {
    if f.fract() == 0.0 && f.abs() < 9007199254740992.0 {
        JValue::Int(f as i64)
    } else {
        JValue::Float(f)
    }
}

const SUM_ERROR: &str = "The _sum function requires that map values be numbers, arrays of numbers, or objects. Objects cannot be mixed with other data structures. Objects can be arbitrarily nested, provided that the values for all fields are themselves numbers, arrays of numbers, or objects.";

/// `_sum` of two values: numbers add, arrays add element-wise (the shorter padded), objects
/// add field by field.
fn sum2(a: &JValue, b: &JValue) -> Result<JValue, Error> {
    match (a, b) {
        (JValue::Array(x), JValue::Array(y)) => {
            let n = x.len().max(y.len());
            let zero = JValue::Int(0);
            (0..n)
                .map(|i| sum2(x.get(i).unwrap_or(&zero), y.get(i).unwrap_or(&zero)))
                .collect::<Result<Vec<_>, _>>()
                .map(JValue::Array)
        }
        (JValue::Object(x), JValue::Object(y)) => {
            let mut out = x.clone();
            for (k, v) in y {
                let s = match out.get(k) {
                    Some(prev) => sum2(prev, v)?,
                    None => v.clone(),
                };
                out.insert(k.clone(), s);
            }
            Ok(JValue::Object(out))
        }
        (JValue::Array(x), n) | (n, JValue::Array(x)) if num(n).is_some() => {
            // a number added to a list adds to its first element
            let mut v = x.clone();
            if v.is_empty() {
                v.push(n.clone());
            } else {
                v[0] = sum2(&v[0], n)?;
            }
            Ok(JValue::Array(v))
        }
        _ => match (num(a), num(b)) {
            (Some(x), Some(y)) => {
                if let (JValue::Int(p), JValue::Int(q)) = (a, b) {
                    if let Some(s) = p.checked_add(*q) {
                        return Ok(JValue::Int(s));
                    }
                }
                Ok(number(x + y))
            }
            _ => Err(Error::Reduce(SUM_ERROR.into())),
        },
    }
}

fn check_sum(v: &JValue) -> Result<(), Error> {
    match v {
        _ if num(v).is_some() => Ok(()),
        JValue::Array(a) => a.iter().try_for_each(|x| {
            if num(x).is_some() {
                Ok(())
            } else {
                Err(Error::Reduce(SUM_ERROR.into()))
            }
        }),
        JValue::Object(o) => o.iter().try_for_each(|(_, x)| check_sum(x)),
        _ => Err(Error::Reduce(SUM_ERROR.into())),
    }
}

fn stat_error(v: &JValue) -> Error {
    Error::Reduce(
        "The _stats function requires that map values be numbers or arrays of numbers, not '".to_string()
            + &serde_json::Value::from(v).to_string()
            + "'",
    )
}

/// A `_stats` accumulator: one `[sum, count, min, max, sumsqr]`, or one per position of
/// arrays of numbers (`couch_query_servers:stat_values/2`).
#[derive(Clone, Debug)]
enum StatAcc {
    One([f64; 5]),
    List(Vec<StatAcc>),
}

/// A value as an accumulator (`build_initial_accumulator/1`): a number, an earlier
/// reduction, or an array of those.
fn stat_acc(v: &JValue) -> Result<StatAcc, Error> {
    if let Some(x) = num(v) {
        return Ok(StatAcc::One([x, 1.0, x, x, x * x]));
    }
    match v {
        JValue::Object(o) => {
            let get = |k: &str| o.get(k).and_then(num);
            match (get("sum"), get("count"), get("min"), get("max"), get("sumsqr")) {
                (Some(s), Some(c), Some(mi), Some(ma), Some(sq)) => Ok(StatAcc::One([s, c, mi, ma, sq])),
                _ => Err(stat_error(v)),
            }
        }
        JValue::Array(a) => Ok(StatAcc::List(a.iter().map(stat_acc).collect::<Result<_, _>>()?)),
        _ => Err(stat_error(v)),
    }
}

/// Two accumulators of the same shape combined; numbers with arrays, or arrays of other
/// lengths, are an error, as in CouchDB.
fn stat_merge(a: StatAcc, b: StatAcc, v: &JValue) -> Result<StatAcc, Error> {
    match (a, b) {
        (StatAcc::One(x), StatAcc::One(y)) => Ok(StatAcc::One(merge_stats(x, y))),
        (StatAcc::List(x), StatAcc::List(y)) if x.len() == y.len() => Ok(StatAcc::List(
            x.into_iter()
                .zip(y)
                .map(|(p, q)| stat_merge(p, q, v))
                .collect::<Result<_, _>>()?,
        )),
        _ => Err(stat_error(v)),
    }
}

fn stat_json(a: &StatAcc) -> JValue {
    match a {
        StatAcc::One(s) => stats_json(*s),
        StatAcc::List(l) => JValue::Array(l.iter().map(stat_json).collect()),
    }
}

fn merge_stats(a: [f64; 5], b: [f64; 5]) -> [f64; 5] {
    [a[0] + b[0], a[1] + b[1], a[2].min(b[2]), a[3].max(b[3]), a[4] + b[4]]
}

fn stats_json(s: [f64; 5]) -> JValue {
    let mut o = Object::new();
    for (k, v) in ["sum", "count", "min", "max", "sumsqr"].iter().zip(s) {
        o.insert((*k).into(), number(v));
    }
    JValue::Object(o)
}

/// Reduces rows (`keys` with their `values`) or, with `rereduce`, earlier reductions.
pub fn builtin(r: &Reduce, keys: &[JValue], values: &[JValue], rereduce: bool) -> Result<JValue, Error> {
    match r {
        Reduce::Count => {
            if rereduce {
                let total: f64 = values.iter().filter_map(num).sum();
                Ok(number(total))
            } else {
                Ok(JValue::Int(values.len() as i64))
            }
        }
        Reduce::Sum => {
            let mut acc: Option<JValue> = None;
            for v in values {
                check_sum(v)?;
                acc = Some(match acc {
                    None => v.clone(),
                    Some(a) => sum2(&a, v)?,
                });
            }
            Ok(acc.unwrap_or(JValue::Int(0)))
        }
        Reduce::Stats => {
            let mut acc: Option<StatAcc> = None;
            for v in values {
                let s = stat_acc(v)?;
                acc = Some(match acc {
                    None => s,
                    Some(a) => stat_merge(a, s, v)?,
                });
            }
            Ok(acc.as_ref().map(stat_json).unwrap_or(JValue::Null))
        }
        Reduce::ApproxCountDistinct => {
            // exact while it fits (an approximation is allowed, exactness is better)
            if rereduce {
                let mut all = HashSet::new();
                for v in values {
                    if let JValue::Array(a) = v {
                        for k in a {
                            if let JValue::Str(s) = k {
                                all.insert(s.to_string());
                            }
                        }
                    }
                }
                Ok(JValue::Array(all.into_iter().map(|s| JValue::Str(s.into())).collect()))
            } else {
                let set: HashSet<String> = keys.iter().map(|k| hex(&lounge_collate::sort_key(k))).collect();
                Ok(JValue::Array(set.into_iter().map(|s| JValue::Str(s.into())).collect()))
            }
        }
        Reduce::Top(n) | Reduce::Bottom(n) => {
            let top = matches!(r, Reduce::Top(_));
            if rereduce {
                let flat = values.iter().flat_map(|v| match v {
                    JValue::Array(a) => a.clone(),
                    _ => Vec::new(),
                });
                Ok(ranked(flat, *n, top))
            } else {
                Ok(ranked(values.iter().cloned(), *n, top))
            }
        }
        Reduce::First | Reduce::Last => {
            let last = matches!(r, Reduce::Last);
            if rereduce {
                let pairs = values.iter().filter_map(|v| match v {
                    JValue::Array(a) if a.len() == 2 => Some((a[0].clone(), a[1].clone())),
                    _ => None,
                });
                Ok(first_last(pairs, last))
            } else {
                Ok(first_last(keys.iter().cloned().zip(values.iter().cloned()), last))
            }
        }
        Reduce::Js(_) => unreachable!("JS reduces run in lounge-js"),
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// The value a reduction shows (`finalize/2`): `_approx_count_distinct` keeps the distinct keys
/// while reducing and shows their number.
pub fn finalize(r: &Reduce, v: JValue) -> JValue {
    match (r, v) {
        (Reduce::ApproxCountDistinct, JValue::Array(a)) => JValue::Int(a.len() as i64),
        (Reduce::First | Reduce::Last, JValue::Array(mut a)) if a.len() == 2 => a.pop().expect("two"),
        (_, v) => v,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn j(t: &str) -> JValue {
        serde_json::from_str::<serde_json::Value>(t).unwrap().into()
    }

    fn js(v: &JValue) -> String {
        serde_json::Value::from(v).to_string()
    }

    #[test]
    fn sums() {
        let r = Reduce::Sum;
        assert_eq!(
            js(&builtin(&r, &[], &[j("1"), j("2.5"), j("3")], false).unwrap()),
            "6.5"
        );
        assert_eq!(js(&builtin(&r, &[], &[j("1"), j("2")], false).unwrap()), "3");
        assert_eq!(
            js(&builtin(&r, &[], &[j("[1,2]"), j("[3]"), j("[0,0,7]")], false).unwrap()),
            "[4,2,7]"
        );
        assert_eq!(
            js(&builtin(
                &r,
                &[],
                &[j(r#"{"a":1,"b":{"c":2}}"#), j(r#"{"a":3,"b":{"c":1,"d":1}}"#)],
                true
            )
            .unwrap()),
            r#"{"a":4,"b":{"c":3,"d":1}}"#
        );
        assert!(builtin(&r, &[], &[j(r#""x""#)], false).is_err());
        assert!(builtin(&r, &[], &[j("[1,\"x\"]")], false).is_err());
        assert_eq!(js(&builtin(&r, &[], &[], false).unwrap()), "0");
    }

    #[test]
    fn counts_stats_distinct() {
        assert_eq!(
            builtin(&Reduce::Count, &[], &[j("1"), j("null")], false).unwrap(),
            JValue::Int(2)
        );
        assert_eq!(
            builtin(&Reduce::Count, &[], &[j("2"), j("5")], true).unwrap(),
            JValue::Int(7)
        );
        let s = builtin(&Reduce::Stats, &[], &[j("1"), j("4"), j("-2")], false).unwrap();
        assert_eq!(js(&s), r#"{"sum":3,"count":3,"min":-2,"max":4,"sumsqr":21}"#);
        let s2 = builtin(
            &Reduce::Stats,
            &[],
            &[s, j(r#"{"sum":1,"count":1,"min":10,"max":10,"sumsqr":100}"#)],
            true,
        )
        .unwrap();
        assert_eq!(js(&s2), r#"{"sum":4,"count":4,"min":-2,"max":10,"sumsqr":121}"#);
        assert!(builtin(&Reduce::Stats, &[], &[j(r#""x""#)], false).is_err());
        let d1 = builtin(
            &Reduce::ApproxCountDistinct,
            &[j("1"), j("1.0"), j(r#""a""#)],
            &[],
            false,
        )
        .unwrap();
        let d2 = builtin(&Reduce::ApproxCountDistinct, &[j(r#""a""#), j("[2]")], &[], false).unwrap();
        let all = builtin(&Reduce::ApproxCountDistinct, &[], &[d1, d2], true).unwrap();
        assert_eq!(finalize(&Reduce::ApproxCountDistinct, all), JValue::Int(3));
        assert!(Reduce::from_source("_median").is_err());
        assert_eq!(Reduce::from_source(" _count ").unwrap(), Reduce::Count);
        assert_eq!(Reduce::from_source("_statsorama").unwrap(), Reduce::Stats);
        assert_eq!(Reduce::from_source("_top_3").unwrap(), Reduce::Top(3));
        assert!(matches!(Reduce::from_source("_top_0"), Err(Error::InvalidDdoc(_))));
        assert!(matches!(Reduce::from_source("_bottom_x"), Err(Error::InvalidDdoc(_))));
    }

    #[test]
    fn ranks_and_ends() {
        let vals = [j("3"), j("1"), j("3"), j("\"a\""), j("2")];
        let top = builtin(&Reduce::Top(2), &[], &vals, false).unwrap();
        assert_eq!(top, j(r#"["a",3]"#));
        let bottom = builtin(&Reduce::Bottom(3), &[], &vals, false).unwrap();
        assert_eq!(bottom, j("[1,2,3]"));
        let merged = builtin(&Reduce::Top(3), &[], &[j("[5,1]"), j("[4,1]")], true).unwrap();
        assert_eq!(merged, j("[5,4,1]"));
        let keys = [j("2"), j("1"), j("1"), j("9")];
        let vs = [j(r#""b""#), j(r#""a1""#), j(r#""a2""#), j(r#""z""#)];
        let f = builtin(&Reduce::First, &keys, &vs, false).unwrap();
        assert_eq!(finalize(&Reduce::First, f.clone()), j(r#""a1""#));
        let l = builtin(&Reduce::Last, &keys, &vs, false).unwrap();
        assert_eq!(finalize(&Reduce::Last, l.clone()), j(r#""z""#));
        let ff = builtin(&Reduce::First, &[], &[l, f], true).unwrap();
        assert_eq!(finalize(&Reduce::First, ff), j(r#""a1""#));
        assert_eq!(builtin(&Reduce::Last, &[], &[], false).unwrap(), JValue::Null);
    }
}
