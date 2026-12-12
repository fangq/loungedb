//! The expression operators of `_aggregate` (MongoDB's).

use super::*;

pub(super) fn operator(op: &str, arg: &JValue, env: &Env) -> Result<Option<JValue>, ApiError> {
    let a = || args(arg, env);
    let some = |v: JValue| Ok(Some(v));
    let two = |op: &str| -> Result<(JValue, JValue), ApiError> {
        let v = args(arg, env)?;
        <[JValue; 2]>::try_from(v)
            .map(|[x, y]| (x, y))
            .map_err(|_| bad(format!("{op} takes two arguments")))
    };
    let arith = |f: &dyn Fn(f64, f64) -> f64, start: Option<f64>| -> Result<Option<JValue>, ApiError> {
        let v = args(arg, env)?;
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
    let unary = |f: &dyn Fn(f64) -> f64, keep_int: bool| -> Result<Option<JValue>, ApiError> {
        let v = args(arg, env)?;
        match v.first() {
            Some(x) => match num(x) {
                Some(n) => Ok(Some(number(f(n), keep_int && is_int(x)))),
                None => Ok(Some(JValue::Null)),
            },
            None => Ok(Some(JValue::Null)),
        }
    };
    match op {
        "$literal" => some(arg.clone()),
        "$meta" => match arg.as_str() {
            Some("searchScore" | "textScore") => Ok(env.root.get(SCORE).cloned().or(Some(JValue::Null))),
            Some(other) => Err(bad(format!("unsupported $meta {other}"))),
            None => Err(bad("$meta takes a name")),
        },
        "$getField" => {
            let (field, input) = match arg {
                JValue::Str(f) => (f.to_string(), env.cur.clone()),
                JValue::Object(o) => {
                    let f = match o.get("field") {
                        Some(JValue::Str(f)) => f.to_string(),
                        Some(e) => text(&eval(e, env)?.unwrap_or(JValue::Null)),
                        None => return Err(bad("$getField needs field")),
                    };
                    let input = match o.get("input") {
                        Some(i) => eval(i, env)?.unwrap_or(JValue::Null),
                        None => env.cur.clone(),
                    };
                    (f, input)
                }
                _ => return Err(bad("$getField takes a field name")),
            };
            Ok(input.get(field.as_str()).cloned())
        }
        "$setField" | "$unsetField" => {
            let o = named(arg, op)?;
            let field = text(&arg_of(o, "field", env)?);
            let mut input = match arg_of(o, "input", env)? {
                JValue::Object(i) => i,
                JValue::Null => return some(JValue::Null),
                _ => return Err(bad(format!("{op} needs an object input"))),
            };
            let value = if op == "$setField" {
                o.get("value").map(|v| eval(v, env)).transpose()?.flatten()
            } else {
                None
            };
            match value {
                Some(v) => {
                    input.insert(field.as_str().into(), v);
                }
                None => {
                    input.shift_remove(field.as_str());
                }
            }
            some(JValue::Object(input))
        }
        "$let" => {
            let o = named(arg, op)?;
            let mut extra = Vec::new();
            if let Some(JValue::Object(vars)) = o.get("vars") {
                for (k, e) in vars {
                    extra.push((k.to_string(), eval(e, env)?.unwrap_or(JValue::Null)));
                }
            }
            eval_with(o.get("in").ok_or_else(|| bad("$let needs in"))?, env, extra)
        }
        "$map" | "$filter" => {
            let o = named(arg, op)?;
            let input = match arg_of(o, "input", env)? {
                JValue::Null => return some(JValue::Null),
                v => arr(v, op)?,
            };
            let name = o.get("as").and_then(JValue::as_str).unwrap_or("this").to_string();
            let key = if op == "$map" { "in" } else { "cond" };
            let body = o.get(key).ok_or_else(|| bad(format!("{op} needs {key}")))?;
            let limit = match o.get("limit") {
                Some(l) => num(&eval(l, env)?.unwrap_or(JValue::Null)).map(|x| x as usize),
                None => None,
            };
            let mut out = Vec::new();
            for x in input {
                let v = eval_with(body, env, vec![(name.clone(), x.clone())])?;
                if op == "$map" {
                    out.push(v.unwrap_or(JValue::Null));
                } else if v.as_ref().is_some_and(truthy) {
                    out.push(x);
                    if limit.is_some_and(|l| out.len() >= l) {
                        break;
                    }
                }
            }
            some(JValue::Array(out))
        }
        "$reduce" => {
            let o = named(arg, op)?;
            let input = match arg_of(o, "input", env)? {
                JValue::Null => return some(JValue::Null),
                v => arr(v, op)?,
            };
            let mut acc = arg_of(o, "initialValue", env)?;
            let body = o.get("in").ok_or_else(|| bad("$reduce needs in"))?;
            for x in input {
                acc = eval_with(body, env, vec![("value".into(), acc), ("this".into(), x)])?.unwrap_or(JValue::Null);
            }
            some(acc)
        }
        "$add" => {
            // a date plus milliseconds stays a date
            let v = a()?;
            if let Some(JValue::Str(d)) = v.iter().find(|x| matches!(x, JValue::Str(_))) {
                let base =
                    date_ms(&JValue::Str(d.clone())).ok_or_else(|| bad("$add of a string that is not a date"))?;
                let extra: f64 = v.iter().filter(|x| !matches!(x, JValue::Str(_))).filter_map(num).sum();
                return some(st(iso(base + extra as i64)));
            }
            arith(&|x, y| x + y, Some(0.0))
        }
        "$multiply" => arith(&|x, y| x * y, Some(1.0)),
        "$subtract" => {
            let (x, y) = two(op)?;
            match (&x, &y) {
                (JValue::Str(_), JValue::Str(_)) => match (date_ms(&x), date_ms(&y)) {
                    (Some(p), Some(q)) => some(JValue::Int(p - q)),
                    _ => some(JValue::Null),
                },
                (JValue::Str(_), _) => match (date_ms(&x), num(&y)) {
                    (Some(p), Some(q)) => some(st(iso(p - q as i64))),
                    _ => some(JValue::Null),
                },
                _ => arith(&|p, q| p - q, None),
            }
        }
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
        "$pow" => {
            let (x, y) = two(op)?;
            match (num(&x), num(&y)) {
                (Some(b), Some(e)) => some(number(b.powf(e), is_int(&x) && is_int(&y) && e >= 0.0)),
                _ => some(JValue::Null),
            }
        }
        "$log" => {
            let (x, y) = two(op)?;
            match (num(&x), num(&y)) {
                (Some(v), Some(b)) => some(JValue::Float(v.ln() / b.ln())),
                _ => some(JValue::Null),
            }
        }
        "$abs" => unary(&f64::abs, true),
        "$floor" => unary(&f64::floor, true),
        "$ceil" => unary(&f64::ceil, true),
        "$sqrt" => unary(&f64::sqrt, false),
        "$exp" => unary(&f64::exp, false),
        "$ln" => unary(&f64::ln, false),
        "$log10" => unary(&f64::log10, false),
        "$round" | "$trunc" => {
            let v = a()?;
            let Some(x) = v.first().and_then(num) else {
                return some(JValue::Null);
            };
            let places = v.get(1).and_then(num).unwrap_or(0.0) as i32;
            let m = 10f64.powi(places);
            let r = if op == "$round" {
                // half to even, as MongoDB rounds
                let y = x * m;
                let f = y.floor();
                let n = if (y - f - 0.5).abs() < 1e-12 {
                    if (f as i64) % 2 == 0 {
                        f
                    } else {
                        f + 1.0
                    }
                } else {
                    y.round()
                };
                n / m
            } else {
                (x * m).trunc() / m
            };
            some(number(r, places <= 0))
        }
        "$concat" => {
            let v = a()?;
            if v.iter().any(|x| matches!(x, JValue::Null)) {
                return some(JValue::Null);
            }
            some(st(v.iter().map(text).collect::<String>()))
        }
        "$toLower" | "$toUpper" => {
            let t = a()?.first().map(text).unwrap_or_default();
            some(st(if op == "$toLower" {
                t.to_lowercase()
            } else {
                t.to_uppercase()
            }))
        }
        "$trim" | "$ltrim" | "$rtrim" => {
            let o = named(arg, op)?;
            let input = arg_of(o, "input", env)?;
            if matches!(input, JValue::Null) {
                return some(JValue::Null);
            }
            let t = text(&input);
            let chars: Option<Vec<char>> = o
                .get("chars")
                .map(|c| eval(c, env))
                .transpose()?
                .flatten()
                .map(|c| text(&c).chars().collect());
            let is = |c: char| chars.as_ref().map_or(c.is_whitespace(), |cs| cs.contains(&c));
            some(st(match op {
                "$trim" => t.trim_matches(is),
                "$ltrim" => t.trim_start_matches(is),
                _ => t.trim_end_matches(is),
            }))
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
            some(st(out))
        }
        "$strLenCP" => some(JValue::Int(
            a()?.first().map(text).unwrap_or_default().chars().count() as i64
        )),
        "$strLenBytes" => some(JValue::Int(a()?.first().map(text).unwrap_or_default().len() as i64)),
        "$strcasecmp" => {
            let (x, y) = two(op)?;
            some(JValue::Int(text(&x).to_lowercase().cmp(&text(&y).to_lowercase()) as i64))
        }
        "$indexOfCP" | "$indexOfBytes" => {
            let v = a()?;
            let t = v.first().map(text).unwrap_or_default();
            let sub = v.get(1).map(text).unwrap_or_default();
            let start = v.get(2).and_then(num).unwrap_or(0.0) as usize;
            let hay: String = t.chars().skip(start).collect();
            some(JValue::Int(match hay.find(&sub) {
                Some(b) => (start + hay[..b].chars().count()) as i64,
                None => -1,
            }))
        }
        "$split" => {
            let (x, y) = two(op)?;
            match (x, y) {
                (JValue::Str(t), JValue::Str(d)) if !d.is_empty() => {
                    some(JValue::Array(t.split(&*d).map(st).collect()))
                }
                _ => some(JValue::Null),
            }
        }
        "$replaceOne" | "$replaceAll" => {
            let o = named(arg, op)?;
            let input = arg_of(o, "input", env)?;
            if matches!(input, JValue::Null) {
                return some(JValue::Null);
            }
            let (t, find, rep) = (
                text(&input),
                text(&arg_of(o, "find", env)?),
                text(&arg_of(o, "replacement", env)?),
            );
            some(st(if op == "$replaceOne" {
                t.replacen(&find, &rep, 1)
            } else {
                t.replace(&find, &rep)
            }))
        }
        "$regexMatch" => {
            let (input, re) = regex_of(named(arg, op)?, env)?;
            some(JValue::Bool(re.is_match(&input)))
        }
        "$regexFind" => {
            let (input, re) = regex_of(named(arg, op)?, env)?;
            some(re.captures(&input).map_or(JValue::Null, |m| regex_match_doc(&input, m)))
        }
        "$regexFindAll" => {
            let (input, re) = regex_of(named(arg, op)?, env)?;
            some(JValue::Array(
                re.captures_iter(&input).map(|m| regex_match_doc(&input, m)).collect(),
            ))
        }
        "$toString" => some(match a()?.into_iter().next().unwrap_or(JValue::Null) {
            JValue::Null => JValue::Null,
            v => st(text(&v)),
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
        "$toBool" => some(match a()?.into_iter().next().unwrap_or(JValue::Null) {
            JValue::Null => JValue::Null,
            JValue::Str(_) => JValue::Bool(true),
            v => JValue::Bool(truthy(&v)),
        }),
        "$toDate" => some(match date_ms(&a()?.into_iter().next().unwrap_or(JValue::Null)) {
            Some(ms) => st(iso(ms)),
            None => JValue::Null,
        }),
        "$convert" => {
            let o = named(arg, op)?;
            let input = arg_of(o, "input", env)?;
            if matches!(input, JValue::Null) {
                if let Some(e) = o.get("onNull") {
                    return eval(e, env);
                }
                return some(JValue::Null);
            }
            let to = text(&arg_of(o, "to", env)?);
            let conv = match to.as_str() {
                "string" => "$toString",
                "int" => "$toInt",
                "long" => "$toLong",
                "double" | "decimal" => "$toDouble",
                "bool" => "$toBool",
                "date" => "$toDate",
                _ => return Err(bad(format!("$convert to {to} is not supported"))),
            };
            let out = operator(conv, &JValue::Object(obj_one("$literal", input)), env)?.unwrap_or(JValue::Null);
            if matches!(out, JValue::Null) {
                if let Some(e) = o.get("onError") {
                    return eval(e, env);
                }
            }
            some(out)
        }
        "$isNumber" => some(JValue::Bool(a()?.first().and_then(num).is_some())),
        "$isArray" => some(JValue::Bool(matches!(
            a()?.first(),
            Some(JValue::Array(_) | JValue::NdArray(_))
        ))),
        "$type" => {
            let e = match arg {
                JValue::Array(l) if l.len() == 1 => &l[0],
                a => a,
            };
            some(st(match eval(e, env)? {
                None => "missing",
                Some(JValue::Null) => "null",
                Some(JValue::Bool(_)) => "bool",
                Some(JValue::Int(_) | JValue::UInt(_)) => "long",
                Some(JValue::Float(_) | JValue::BigNum(_)) => "double",
                Some(JValue::Str(_)) => "string",
                Some(JValue::Array(_) | JValue::NdArray(_)) => "array",
                Some(JValue::Object(_)) => "object",
                Some(JValue::Ext { .. }) => "binData",
            }))
        }
        "$size" => match a()?.into_iter().next() {
            Some(v @ (JValue::Array(_) | JValue::NdArray(_))) => some(JValue::Int(arr(v, op)?.len() as i64)),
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
        "$firstN" | "$lastN" | "$maxN" | "$minN" => {
            let o = named(arg, op)?;
            let n = num(&arg_of(o, "n", env)?).unwrap_or(1.0).max(0.0) as usize;
            let mut items = match arg_of(o, "input", env)? {
                JValue::Null => return some(JValue::Null),
                v => arr(v, op)?,
            };
            match op {
                "$firstN" => items.truncate(n),
                "$lastN" => {
                    let k = items.len().saturating_sub(n);
                    items.drain(..k);
                }
                "$maxN" => {
                    items.retain(|x| !matches!(x, JValue::Null));
                    items.sort_by(|a, b| compare(b, a));
                    items.truncate(n);
                }
                _ => {
                    items.retain(|x| !matches!(x, JValue::Null));
                    items.sort_by(compare);
                    items.truncate(n);
                }
            }
            some(JValue::Array(items))
        }
        "$slice" => {
            let v = a()?;
            let items = match v.first() {
                Some(JValue::Array(x)) => x.clone(),
                _ => return some(JValue::Null),
            };
            let len = items.len() as i64;
            let (start, n) = match (v.get(1).and_then(num), v.get(2).and_then(num)) {
                (Some(n), None) if n < 0.0 => ((len + n as i64).max(0), -n as i64),
                (Some(n), None) => (0, n as i64),
                (Some(p), Some(n)) => (if p < 0.0 { (len + p as i64).max(0) } else { p as i64 }, n as i64),
                _ => return Err(bad("$slice takes an array and one or two numbers")),
            };
            some(JValue::Array(
                items.into_iter().skip(start as usize).take(n.max(0) as usize).collect(),
            ))
        }
        "$reverseArray" => match a()?.into_iter().next() {
            Some(JValue::Array(mut x)) => {
                x.reverse();
                some(JValue::Array(x))
            }
            _ => some(JValue::Null),
        },
        "$sortArray" => {
            let o = named(arg, op)?;
            let mut items = match arg_of(o, "input", env)? {
                JValue::Null => return some(JValue::Null),
                v => arr(v, op)?,
            };
            sort_values(
                &mut items,
                o.get("sortBy").ok_or_else(|| bad("$sortArray needs sortBy"))?,
            )?;
            some(JValue::Array(items))
        }
        "$range" => {
            let v = a()?;
            let s0 = v.first().and_then(num).unwrap_or(0.0) as i64;
            let e0 = v.get(1).and_then(num).unwrap_or(0.0) as i64;
            let step = v.get(2).and_then(num).unwrap_or(1.0) as i64;
            if step == 0 {
                return Err(bad("$range's step must not be 0"));
            }
            let mut out = Vec::new();
            let mut i = s0;
            while (step > 0 && i < e0) || (step < 0 && i > e0) {
                out.push(JValue::Int(i));
                i += step;
                if out.len() > 10_000_000 {
                    return Err(bad("$range too long"));
                }
            }
            some(JValue::Array(out))
        }
        "$indexOfArray" => {
            let v = a()?;
            let items = match v.first() {
                Some(JValue::Array(x)) => x,
                _ => return some(JValue::Null),
            };
            let want = v.get(1).cloned().unwrap_or(JValue::Null);
            let start = v.get(2).and_then(num).unwrap_or(0.0) as usize;
            let end = v
                .get(3)
                .and_then(num)
                .map_or(items.len(), |e| (e as usize).min(items.len()));
            some(JValue::Int(
                (start..end).find(|&i| eq(&items[i], &want)).map_or(-1, |i| i as i64),
            ))
        }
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
        "$zip" => {
            let o = named(arg, op)?;
            let inputs = arr(arg_of(o, "inputs", env)?, op)?;
            let lists: Vec<Vec<JValue>> = inputs.into_iter().map(|x| arr(x, op)).collect::<Result<_, _>>()?;
            let longest = matches!(o.get("useLongestLength"), Some(JValue::Bool(true)));
            let n = if longest {
                lists.iter().map(Vec::len).max().unwrap_or(0)
            } else {
                lists.iter().map(Vec::len).min().unwrap_or(0)
            };
            let defaults = match o.get("defaults") {
                Some(d) => arr(eval(d, env)?.unwrap_or(JValue::Null), op)?,
                None => Vec::new(),
            };
            some(JValue::Array(
                (0..n)
                    .map(|i| {
                        JValue::Array(
                            lists
                                .iter()
                                .enumerate()
                                .map(|(j, l)| {
                                    l.get(i)
                                        .cloned()
                                        .unwrap_or_else(|| defaults.get(j).cloned().unwrap_or(JValue::Null))
                                })
                                .collect(),
                        )
                    })
                    .collect(),
            ))
        }
        "$arrayToObject" => {
            let v = a()?.into_iter().next().unwrap_or(JValue::Null);
            let items = match v {
                JValue::Array(x) => x,
                _ => return some(JValue::Null),
            };
            let mut o = Object::new();
            for it in items {
                match it {
                    JValue::Array(p) if p.len() == 2 => {
                        o.insert(text(&p[0]).into(), p[1].clone());
                    }
                    JValue::Object(kv) => {
                        if let (Some(k), Some(v)) = (kv.get("k"), kv.get("v")) {
                            o.insert(text(k).into(), v.clone());
                        }
                    }
                    _ => return Err(bad("$arrayToObject takes [k, v] pairs or {k, v} objects")),
                }
            }
            some(JValue::Object(o))
        }
        "$objectToArray" => match a()?.into_iter().next() {
            Some(JValue::Object(o)) => some(JValue::Array(
                o.into_iter()
                    .map(|(k, v)| obj(vec![("k", JValue::Str(k)), ("v", v)]))
                    .collect(),
            )),
            _ => some(JValue::Null),
        },
        "$mergeObjects" => {
            let mut out = Object::new();
            let mut v = a()?;
            if let [JValue::Array(items)] = v.as_slice() {
                v = items.clone();
            }
            for x in v {
                if let JValue::Object(o) = x {
                    out.extend(o);
                }
            }
            some(JValue::Object(out))
        }
        "$setUnion" | "$setIntersection" | "$setDifference" | "$setEquals" | "$setIsSubset" => {
            let v = a()?;
            let sets: Vec<Vec<JValue>> = v
                .into_iter()
                .map(|x| match x {
                    JValue::Array(a) => {
                        let mut u: Vec<JValue> = Vec::new();
                        for i in a {
                            if !u.iter().any(|y| eq(y, &i)) {
                                u.push(i);
                            }
                        }
                        Ok(u)
                    }
                    JValue::Null => Ok(Vec::new()),
                    _ => Err(bad(format!("{op} takes arrays"))),
                })
                .collect::<Result<_, _>>()?;
            let has = |s: &[JValue], x: &JValue| s.iter().any(|y| eq(y, x));
            some(match op {
                "$setUnion" => {
                    let mut u: Vec<JValue> = Vec::new();
                    for s in &sets {
                        for x in s {
                            if !has(&u, x) {
                                u.push(x.clone());
                            }
                        }
                    }
                    JValue::Array(u)
                }
                "$setIntersection" => JValue::Array(match sets.split_first() {
                    Some((f, rest)) => f.iter().filter(|x| rest.iter().all(|s| has(s, x))).cloned().collect(),
                    None => Vec::new(),
                }),
                "$setDifference" => match sets.as_slice() {
                    [x, y] => JValue::Array(x.iter().filter(|v| !has(y, v)).cloned().collect()),
                    _ => return Err(bad("$setDifference takes two arrays")),
                },
                "$setEquals" => JValue::Bool(
                    sets.windows(2)
                        .all(|w| w[0].len() == w[1].len() && w[0].iter().all(|x| has(&w[1], x))),
                ),
                _ => match sets.as_slice() {
                    [x, y] => JValue::Bool(x.iter().all(|v| has(y, v))),
                    _ => return Err(bad("$setIsSubset takes two arrays")),
                },
            })
        }
        "$allElementsTrue" | "$anyElementTrue" => {
            let items = arr(a()?.into_iter().next().unwrap_or(JValue::Null), op)?;
            some(JValue::Bool(if op == "$allElementsTrue" {
                items.iter().all(truthy)
            } else {
                items.iter().any(truthy)
            }))
        }
        "$in" => {
            let (x, list) = two(op)?;
            match list {
                JValue::Array(items) => some(JValue::Bool(items.iter().any(|i| eq(i, &x)))),
                _ => Err(bad("$in needs an array")),
            }
        }
        "$eq" | "$ne" | "$gt" | "$gte" | "$lt" | "$lte" | "$cmp" => {
            let (x, y) = two(op)?;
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
            if eval(c, env)?.as_ref().is_some_and(truthy) {
                eval(t, env)
            } else {
                eval(f, env)
            }
        }
        "$switch" => {
            let o = named(arg, op)?;
            let Some(JValue::Array(branches)) = o.get("branches") else {
                return Err(bad("$switch needs branches, a list"));
            };
            for b in branches {
                let b = named(b, "a $switch branch")?;
                let case = b.get("case").ok_or_else(|| bad("a $switch branch needs case"))?;
                if eval(case, env)?.as_ref().is_some_and(truthy) {
                    return eval(b.get("then").ok_or_else(|| bad("a $switch branch needs then"))?, env);
                }
            }
            match o.get("default") {
                Some(d) => eval(d, env),
                None => Err(bad("$switch found no branch and has no default")),
            }
        }
        "$ifNull" => {
            let JValue::Array(v) = arg else {
                return Err(bad("$ifNull takes a list"));
            };
            for x in v {
                match eval(x, env)? {
                    None | Some(JValue::Null) => continue,
                    found => return Ok(found),
                }
            }
            some(JValue::Null)
        }
        "$rand" => some(JValue::Float(rand01())),
        "$year" | "$month" | "$dayOfMonth" | "$hour" | "$minute" | "$second" | "$millisecond" | "$dayOfWeek"
        | "$dayOfYear" | "$isoDayOfWeek" | "$week" => {
            let Some(ms) = date_arg(arg, env)? else {
                return some(JValue::Null);
            };
            let days = ms.div_euclid(86_400_000);
            let rem = ms.rem_euclid(86_400_000);
            let (y, m, d) = civil_from_days(days);
            let jan1 = days_from_civil(y, 1, 1);
            some(JValue::Int(match op {
                "$year" => y,
                "$month" => m,
                "$dayOfMonth" => d,
                "$hour" => rem / 3_600_000,
                "$minute" => rem / 60_000 % 60,
                "$second" => rem / 1000 % 60,
                "$millisecond" => rem % 1000,
                "$dayOfWeek" => (days + 4).rem_euclid(7) + 1,
                "$isoDayOfWeek" => (days + 3).rem_euclid(7) + 1,
                "$dayOfYear" => days - jan1 + 1,
                // weeks starting on Sunday, the first Sunday starting week 1
                _ => (days - jan1 + (jan1 + 4).rem_euclid(7)) / 7,
            }))
        }
        "$dateToString" => {
            let o = named(arg, op)?;
            match date_ms(&arg_of(o, "date", env)?) {
                Some(ms) => {
                    let fmt = match o.get("format") {
                        Some(f) => text(&eval(f, env)?.unwrap_or(JValue::Null)),
                        None => "%Y-%m-%dT%H:%M:%S.%LZ".into(),
                    };
                    some(st(date_format(ms, &fmt)))
                }
                None => match o.get("onNull") {
                    Some(e) => eval(e, env),
                    None => some(JValue::Null),
                },
            }
        }
        "$dateFromString" => {
            let o = named(arg, op)?;
            match date_ms(&arg_of(o, "dateString", env)?) {
                Some(ms) => some(st(iso(ms))),
                None => match o.get("onError").or(o.get("onNull")) {
                    Some(e) => eval(e, env),
                    None => Err(bad("$dateFromString could not read the date")),
                },
            }
        }
        "$dateAdd" | "$dateSubtract" => {
            let o = named(arg, op)?;
            let Some(ms) = date_ms(&arg_of(o, "startDate", env)?) else {
                return some(JValue::Null);
            };
            let unit = text(&arg_of(o, "unit", env)?);
            let sign = if op == "$dateSubtract" { -1 } else { 1 };
            let amount = num(&arg_of(o, "amount", env)?).unwrap_or(0.0) as i64 * sign;
            let step = match unit.as_str() {
                "millisecond" => 1,
                "second" => 1000,
                "minute" => 60_000,
                "hour" => 3_600_000,
                "day" => 86_400_000,
                "week" => 7 * 86_400_000,
                "month" | "year" | "quarter" => {
                    let months = amount
                        * match unit.as_str() {
                            "year" => 12,
                            "quarter" => 3,
                            _ => 1,
                        };
                    let days = ms.div_euclid(86_400_000);
                    let (y, m, d) = civil_from_days(days);
                    let total = y * 12 + (m - 1) + months;
                    let nd = days_from_civil(total.div_euclid(12), total.rem_euclid(12) + 1, d);
                    return some(st(iso(nd * 86_400_000 + ms.rem_euclid(86_400_000))));
                }
                u => return Err(bad(format!("unknown unit {u}"))),
            };
            some(st(iso(ms + amount * step)))
        }
        "$dateDiff" => {
            let o = named(arg, op)?;
            let (Some(a0), Some(b0)) = (
                date_ms(&arg_of(o, "startDate", env)?),
                date_ms(&arg_of(o, "endDate", env)?),
            ) else {
                return some(JValue::Null);
            };
            let unit = text(&arg_of(o, "unit", env)?);
            let div = match unit.as_str() {
                "millisecond" => 1,
                "second" => 1000,
                "minute" => 60_000,
                "hour" => 3_600_000,
                "day" => 86_400_000,
                "week" => 7 * 86_400_000,
                "month" | "year" | "quarter" => {
                    let (ya, ma, _) = civil_from_days(a0.div_euclid(86_400_000));
                    let (yb, mb, _) = civil_from_days(b0.div_euclid(86_400_000));
                    let months = (yb * 12 + mb) - (ya * 12 + ma);
                    return some(JValue::Int(match unit.as_str() {
                        "year" => yb - ya,
                        "quarter" => months / 3,
                        _ => months,
                    }));
                }
                u => return Err(bad(format!("unknown unit {u}"))),
            };
            some(JValue::Int(b0.div_euclid(div) - a0.div_euclid(div)))
        }
        "$sum" | "$avg" | "$min" | "$max" | "$stdDevPop" | "$stdDevSamp" => {
            let mut v = a()?;
            if let [JValue::Array(items)] = v.as_slice() {
                v = items.clone();
            }
            let mut acc = Acc::new(op, &JValue::Null, env)?;
            for x in v {
                acc.add(Some(x));
            }
            some(acc.finish())
        }
        "$median" | "$percentile" => {
            let o = named(arg, op)?;
            let v = match arg_of(o, "input", env)? {
                JValue::Array(items) => items,
                x => vec![x],
            };
            let ps = percentiles(o, op, env)?;
            let mut nums: Vec<f64> = v.iter().filter_map(num).collect();
            nums.sort_by(f64::total_cmp);
            let out: Vec<JValue> = ps.iter().map(|p| pctl(&nums, *p)).collect();
            some(if op == "$median" {
                out.into_iter().next().unwrap_or(JValue::Null)
            } else {
                JValue::Array(out)
            })
        }
        other => Err(bad(format!("unknown expression operator {other}"))),
    }
}
