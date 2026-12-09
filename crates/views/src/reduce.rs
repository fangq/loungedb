//! The built-in reduce functions (`couch_query_servers:builtin_reduce/4`): `_sum`, `_count`,
//! `_stats` and `_approx_count_distinct`, with their rereduce forms.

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
    /// A JavaScript function's source.
    Js(String),
}

impl Reduce {
    pub fn from_source(src: &str) -> Result<Reduce, Error> {
        Ok(match src.trim() {
            "_sum" => Reduce::Sum,
            "_count" => Reduce::Count,
            "_stats" => Reduce::Stats,
            "_approx_count_distinct" => Reduce::ApproxCountDistinct,
            s if s.starts_with('_') => return Err(Error::BadRequest(format!("Unknown builtin reduce function: {s}"))),
            s => Reduce::Js(s.to_string()),
        })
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

fn stats_of(v: &JValue) -> Result<[f64; 5], Error> {
    // [sum, count, min, max, sumsqr]
    if let Some(x) = num(v) {
        return Ok([x, 1.0, x, x, x * x]);
    }
    if let JValue::Object(o) = v {
        let get = |k: &str| o.get(k).and_then(num);
        if let (Some(s), Some(c), Some(mi), Some(ma), Some(sq)) =
            (get("sum"), get("count"), get("min"), get("max"), get("sumsqr"))
        {
            return Ok([s, c, mi, ma, sq]);
        }
    }
    if let JValue::Array(a) = v {
        // a list of numbers counts as its elements
        let mut acc: Option<[f64; 5]> = None;
        for x in a {
            let s = stats_of(x)?;
            acc = Some(match acc {
                None => s,
                Some(t) => merge_stats(t, s),
            });
        }
        if let Some(s) = acc {
            return Ok(s);
        }
    }
    Err(Error::Reduce(
        "The _stats function requires that map values be numbers or arrays of numbers, not '".to_string()
            + &serde_json::Value::from(v).to_string()
            + "'",
    ))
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
            let mut acc: Option<[f64; 5]> = None;
            for v in values {
                let s = stats_of(v)?;
                acc = Some(match acc {
                    None => s,
                    Some(a) => merge_stats(a, s),
                });
            }
            Ok(acc.map(stats_json).unwrap_or(JValue::Null))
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
    }
}
