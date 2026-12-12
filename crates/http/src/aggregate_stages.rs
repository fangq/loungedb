//! The stages of `_aggregate` (MongoDB's).

use super::*;

/// `$project`: an inclusion (fields named with 1 or true, or computed) or an exclusion (with 0
/// or false); `_id` stays unless excluded.
fn project(spec: &Object, docs: Vec<JValue>, vars: &[(String, JValue)]) -> Result<Vec<JValue>, ApiError> {
    let excl = |v: &JValue| matches!(v, JValue::Bool(false)) || num(v) == Some(0.0);
    let incl = |v: &JValue| matches!(v, JValue::Bool(true)) || num(v).is_some_and(|x| x != 0.0);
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
    let only_id_dropped = others.is_empty() && drop_id;
    let mut out = Vec::with_capacity(docs.len());
    for d in docs {
        let JValue::Object(src) = &d else { continue };
        if exclusion || only_id_dropped {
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
        let env = Env::of(&d, vars);
        let mut o = Object::new();
        if !drop_id {
            match spec.get("_id") {
                Some(e) if !incl(e) && !excl(e) => {
                    if let Some(v) = eval(e, &env)? {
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
            let val = if incl(v) { get_path(&d, &path) } else { eval(v, &env)? };
            if let Some(val) = val {
                set_path(&mut o, &path, val);
            }
        }
        if let Some(sc) = src.get(SCORE) {
            o.insert(SCORE.into(), sc.clone());
        }
        out.push(JValue::Object(o));
    }
    Ok(out)
}

fn group(spec: &Object, docs: Vec<JValue>, vars: &[(String, JValue)]) -> Result<Vec<JValue>, ApiError> {
    let id_expr = spec.get("_id").ok_or_else(|| bad("$group needs an _id"))?;
    let accs = accumulators(spec, &["_id"])?;
    // groups in the order first seen
    let mut keys: Vec<JValue> = Vec::new();
    let mut at: HashMap<String, usize> = HashMap::new();
    let mut members: Vec<Vec<usize>> = Vec::new();
    for (i, d) in docs.iter().enumerate() {
        let key = eval(id_expr, &Env::of(d, vars))?.unwrap_or(JValue::Null);
        let g = *at.entry(key.to_json_string()).or_insert_with(|| {
            keys.push(key);
            members.push(Vec::new());
            keys.len() - 1
        });
        members[g].push(i);
    }
    let mut out = Vec::with_capacity(keys.len());
    for (k, m) in keys.into_iter().zip(members) {
        let group_docs: Vec<&JValue> = m.iter().map(|&i| &docs[i]).collect();
        let mut o = Object::new();
        o.insert("_id".into(), k);
        o.extend(accumulate(&accs, &group_docs, vars)?);
        out.push(JValue::Object(o));
    }
    Ok(out)
}

/// `$bucket`: documents in ranges of `groupBy` (`boundaries`), `default` for the others.
fn bucket(spec: &Object, docs: Vec<JValue>, vars: &[(String, JValue)]) -> Result<Vec<JValue>, ApiError> {
    let by = spec.get("groupBy").ok_or_else(|| bad("$bucket needs groupBy"))?;
    let bounds = match spec.get("boundaries") {
        Some(JValue::Array(b)) if b.len() >= 2 => b.clone(),
        _ => return Err(bad("$bucket needs at least two boundaries")),
    };
    if bounds.windows(2).any(|w| compare(&w[0], &w[1]) != Ordering::Less) {
        return Err(bad("$bucket's boundaries must ascend"));
    }
    let default = spec.get("default").cloned();
    let accs = match spec.get("output") {
        Some(JValue::Object(o)) => accumulators(o, &[])?,
        _ => vec![("count".into(), "$sum".into(), JValue::Int(1))],
    };
    let last = bounds.len() - 1;
    let mut slots: Vec<Vec<usize>> = vec![Vec::new(); bounds.len()];
    for (i, d) in docs.iter().enumerate() {
        let v = eval(by, &Env::of(d, vars))?.unwrap_or(JValue::Null);
        let place = (0..last)
            .find(|&b| compare(&v, &bounds[b]) != Ordering::Less && compare(&v, &bounds[b + 1]) == Ordering::Less);
        match place {
            Some(b) => slots[b].push(i),
            None if default.is_some() => slots[last].push(i),
            None => {
                return Err(bad(format!(
                    "$bucket: {} falls in no boundary and there is no default",
                    v.to_json_string()
                )))
            }
        }
    }
    let mut out = Vec::new();
    for (b, m) in slots.into_iter().enumerate() {
        if m.is_empty() {
            continue;
        }
        let id = if b == last {
            default.clone().unwrap_or(JValue::Null)
        } else {
            bounds[b].clone()
        };
        let group_docs: Vec<&JValue> = m.iter().map(|&i| &docs[i]).collect();
        let mut o = Object::new();
        o.insert("_id".into(), id);
        o.extend(accumulate(&accs, &group_docs, vars)?);
        out.push(JValue::Object(o));
    }
    Ok(out)
}

/// `$bucketAuto`: `buckets` ranges of about as many documents each.
fn bucket_auto(spec: &Object, docs: Vec<JValue>, vars: &[(String, JValue)]) -> Result<Vec<JValue>, ApiError> {
    let by = spec.get("groupBy").ok_or_else(|| bad("$bucketAuto needs groupBy"))?;
    let n = int_arg(spec.get("buckets").unwrap_or(&JValue::Null), "$bucketAuto's buckets")?.max(1);
    let accs = match spec.get("output") {
        Some(JValue::Object(o)) => accumulators(o, &[])?,
        _ => vec![("count".into(), "$sum".into(), JValue::Int(1))],
    };
    let mut keyed: Vec<(JValue, usize)> = Vec::with_capacity(docs.len());
    for (i, d) in docs.iter().enumerate() {
        keyed.push((eval(by, &Env::of(d, vars))?.unwrap_or(JValue::Null), i));
    }
    keyed.sort_by(|a, b| compare(&a.0, &b.0));
    let per = keyed.len().div_ceil(n).max(1);
    let mut out = Vec::new();
    let mut i = 0;
    while i < keyed.len() {
        let mut j = (i + per).min(keyed.len());
        // equal values stay in one bucket
        while j < keyed.len() && eq(&keyed[j].0, &keyed[j - 1].0) {
            j += 1;
        }
        let min = keyed[i].0.clone();
        let max = if j < keyed.len() {
            keyed[j].0.clone()
        } else {
            keyed[j - 1].0.clone()
        };
        let group_docs: Vec<&JValue> = keyed[i..j].iter().map(|(_, k)| &docs[*k]).collect();
        let mut o = Object::new();
        o.insert("_id".into(), obj(vec![("min", min), ("max", max)]));
        o.extend(accumulate(&accs, &group_docs, vars)?);
        out.push(JValue::Object(o));
        i = j;
    }
    Ok(out)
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
        let with_index = |n: &mut Object, i: Option<usize>| {
            if let Some(ix) = &index {
                n.insert(ix.as_str().into(), i.map_or(JValue::Null, |i| JValue::Int(i as i64)));
            }
        };
        match get_path(&d, &p) {
            Some(JValue::Array(items)) if !items.is_empty() => {
                for (i, x) in items.into_iter().enumerate() {
                    let mut n = o.clone();
                    set_path(&mut n, &p, x);
                    with_index(&mut n, Some(i));
                    out.push(JValue::Object(n));
                }
            }
            Some(JValue::Array(_)) | Some(JValue::Null) | None => {
                if keep_empty {
                    let mut n = o.clone();
                    with_index(&mut n, None);
                    out.push(JValue::Object(n));
                }
            }
            // a value that is not an array is one item
            Some(_) => {
                let mut n = o.clone();
                with_index(&mut n, None);
                out.push(JValue::Object(n));
            }
        }
    }
    Ok(out)
}

/// `$sort`, keeping only the first `keep` when a `$limit` follows.
fn sort(spec: &Object, mut docs: Vec<JValue>, keep: Option<usize>) -> Result<Vec<JValue>, ApiError> {
    let keys = sort_keys(spec)?;
    if let Some(k) = keep {
        if k == 0 {
            return Ok(Vec::new());
        }
        if k < docs.len() {
            docs.select_nth_unstable_by(k - 1, |a, b| cmp_by(a, b, &keys));
            docs.truncate(k);
        }
    }
    docs.sort_by(|a, b| cmp_by(a, b, &keys));
    Ok(docs)
}

/// `$redact`: `$$DESCEND`, `$$PRUNE` or `$$KEEP` at each level of a document.
fn redact(e: &JValue, d: &JValue, root: &JValue, vars: &[(String, JValue)]) -> Result<Option<JValue>, ApiError> {
    let mut v = vars.to_vec();
    v.extend([
        ("DESCEND".to_string(), st("$$DESCEND")),
        ("PRUNE".to_string(), st("$$PRUNE")),
        ("KEEP".to_string(), st("$$KEEP")),
    ]);
    let env = Env { root, cur: d, vars: &v };
    match eval(e, &env)?.and_then(|x| x.as_str().map(String::from)).as_deref() {
        Some("$$KEEP") => Ok(Some(d.clone())),
        Some("$$PRUNE") => Ok(None),
        Some("$$DESCEND") => {
            let JValue::Object(o) = d else {
                return Ok(Some(d.clone()));
            };
            let mut out = Object::new();
            for (k, x) in o {
                match x {
                    JValue::Object(_) => {
                        if let Some(y) = redact(e, x, root, vars)? {
                            out.insert(k.clone(), y);
                        }
                    }
                    JValue::Array(items) => {
                        let mut kept = Vec::new();
                        for it in items {
                            match it {
                                JValue::Object(_) => {
                                    if let Some(y) = redact(e, it, root, vars)? {
                                        kept.push(y);
                                    }
                                }
                                other => kept.push(other.clone()),
                            }
                        }
                        out.insert(k.clone(), JValue::Array(kept));
                    }
                    other => {
                        out.insert(k.clone(), other.clone());
                    }
                }
            }
            Ok(Some(JValue::Object(out)))
        }
        _ => Err(bad("$redact's expression must give $$DESCEND, $$PRUNE or $$KEEP")),
    }
}

/// The values a field holds (and an array's items), for equality lookups.
fn values_at(d: &JValue, path: &[String]) -> Vec<JValue> {
    match get_path(d, path) {
        Some(JValue::Array(items)) => {
            let mut out = items.clone();
            out.push(JValue::Array(items));
            out
        }
        Some(v) => vec![v],
        None => vec![JValue::Null],
    }
}

/// A sub-pipeline's leading `$match` that reads no variables: a selector for `_find`.
fn leading_selector(pipe: &mut Vec<JValue>) -> JValue {
    match pipe.first() {
        Some(JValue::Object(o)) if o.len() == 1 && o.get("$match").is_some_and(|m| !has_vars(m)) => {
            let m = o["$match"].clone();
            pipe.remove(0);
            m
        }
        _ => JValue::Object(Object::new()),
    }
}

fn lookup(ctx: &Ctx, spec: &Object, docs: Vec<JValue>, vars: &[(String, JValue)]) -> Result<Vec<JValue>, ApiError> {
    let from = spec
        .get("from")
        .and_then(JValue::as_str)
        .ok_or_else(|| bad("$lookup needs from (a database)"))?;
    let as_ = field_path(
        spec.get("as")
            .and_then(JValue::as_str)
            .ok_or_else(|| bad("$lookup needs as"))?,
    );
    let local = spec.get("localField").and_then(JValue::as_str).map(field_path);
    let foreign = spec.get("foreignField").and_then(JValue::as_str).map(field_path);
    let pipeline = match spec.get("pipeline") {
        Some(JValue::Array(p)) => Some(p.clone()),
        Some(_) => return Err(bad("$lookup's pipeline is a list of stages")),
        None => None,
    };
    if local.is_some() != foreign.is_some() || (local.is_none() && pipeline.is_none()) {
        return Err(bad("$lookup takes localField and foreignField, or a pipeline, or both"));
    }
    // the foreign documents: those the equality can match (one query for every document),
    // else those the pipeline's first $match keeps when it reads no variables
    let mut sub = pipeline.clone().unwrap_or_default();
    let selector = match (&local, &foreign) {
        (Some(l), Some(f)) => {
            let mut vals: Vec<JValue> = Vec::new();
            for d in &docs {
                for v in values_at(d, l) {
                    if !vals.iter().any(|x| eq(x, &v)) {
                        vals.push(v);
                    }
                }
            }
            obj(vec![(field_name(f).as_str(), obj(vec![("$in", JValue::Array(vals))]))])
        }
        _ => leading_selector(&mut sub),
    };
    let foreign_docs = ctx.docs_of(from, selector)?;
    ctx.check(&foreign_docs)?;
    // foreign documents by the values of their foreignField
    let mut by_value: HashMap<String, Vec<usize>> = HashMap::new();
    if let Some(f) = &foreign {
        for (i, x) in foreign_docs.iter().enumerate() {
            for v in values_at(x, f) {
                let e = by_value.entry(v.to_json_string()).or_default();
                if e.last() != Some(&i) {
                    e.push(i);
                }
            }
        }
    }
    let lets: Vec<(String, JValue)> = match spec.get("let") {
        Some(JValue::Object(l)) => l.iter().map(|(k, v)| (k.to_string(), v.clone())).collect(),
        _ => Vec::new(),
    };
    let mut out = Vec::with_capacity(docs.len());
    for d in docs {
        let mut matched: Vec<JValue> = match &local {
            Some(l) => {
                let mut idx: Vec<usize> = values_at(&d, l)
                    .iter()
                    .flat_map(|v| by_value.get(&v.to_json_string()).cloned().unwrap_or_default())
                    .collect();
                idx.sort_unstable();
                idx.dedup();
                idx.into_iter().map(|i| foreign_docs[i].clone()).collect()
            }
            None => foreign_docs.clone(),
        };
        if pipeline.is_some() {
            let env = Env::of(&d, vars);
            let mut v = vars.to_vec();
            for (k, e) in &lets {
                v.push((k.clone(), eval(e, &env)?.unwrap_or(JValue::Null)));
            }
            matched = run(ctx, &sub, matched, &v)?;
        }
        let JValue::Object(mut o) = d else { continue };
        set_path(&mut o, &as_, JValue::Array(matched));
        out.push(JValue::Object(o));
    }
    Ok(out)
}

fn graph_lookup(
    ctx: &Ctx,
    spec: &Object,
    docs: Vec<JValue>,
    vars: &[(String, JValue)],
) -> Result<Vec<JValue>, ApiError> {
    let need = |k: &str| {
        spec.get(k)
            .and_then(JValue::as_str)
            .ok_or_else(|| bad(format!("$graphLookup needs {k}")))
    };
    let from = need("from")?;
    let start = spec
        .get("startWith")
        .ok_or_else(|| bad("$graphLookup needs startWith"))?;
    let cfrom = field_path(need("connectFromField")?);
    let cto = field_path(need("connectToField")?);
    let as_ = field_path(need("as")?);
    let max_depth = spec.get("maxDepth").map(|d| int_arg(d, "maxDepth")).transpose()?;
    let depth_field = spec.get("depthField").and_then(JValue::as_str).map(field_path);
    let restrict = spec
        .get("restrictSearchWithMatch")
        .cloned()
        .unwrap_or(JValue::Object(Object::new()));
    let pool = ctx.docs_of(from, restrict)?;
    ctx.check(&pool)?;
    // connectToField value -> documents
    let mut by_to: HashMap<String, Vec<usize>> = HashMap::new();
    for (i, d) in pool.iter().enumerate() {
        for v in values_at(d, &cto) {
            by_to.entry(v.to_json_string()).or_default().push(i);
        }
    }
    let mut out = Vec::with_capacity(docs.len());
    for d in docs {
        let first = eval(start, &Env::of(&d, vars))?.unwrap_or(JValue::Null);
        let mut frontier: Vec<JValue> = match first {
            JValue::Array(a) => a,
            v => vec![v],
        };
        let mut seen: HashMap<usize, usize> = HashMap::new();
        let mut order: Vec<usize> = Vec::new();
        let mut depth = 0usize;
        while !frontier.is_empty() && max_depth.is_none_or(|m| depth <= m) {
            let mut next = Vec::new();
            for v in &frontier {
                for &i in by_to.get(&v.to_json_string()).map(Vec::as_slice).unwrap_or(&[]) {
                    if let std::collections::hash_map::Entry::Vacant(e) = seen.entry(i) {
                        e.insert(depth);
                        order.push(i);
                        match get_path(&pool[i], &cfrom) {
                            Some(JValue::Array(a)) => next.extend(a),
                            Some(x) => next.push(x),
                            None => {}
                        }
                    }
                }
            }
            frontier = next;
            depth += 1;
        }
        let found: Vec<JValue> = order
            .into_iter()
            .map(|i| {
                let mut x = pool[i].clone();
                if let (Some(df), JValue::Object(o)) = (&depth_field, &mut x) {
                    set_path(o, df, JValue::Int(seen[&i] as i64));
                }
                x
            })
            .collect();
        let JValue::Object(mut o) = d else { continue };
        set_path(&mut o, &as_, JValue::Array(found));
        out.push(JValue::Object(o));
    }
    Ok(out)
}

/// A window's documents in a sorted partition, for document `i`: `documents: [lo, hi]`
/// (positions from `i`) or `range: [lo, hi]` (values of the one sort field).
fn window_range(
    w: Option<&JValue>,
    i: usize,
    n: usize,
    part: &[&JValue],
    sort_field: Option<&[String]>,
) -> Result<(usize, usize), ApiError> {
    let Some(JValue::Object(w)) = w else {
        return Ok((0, n));
    };
    let word = |v: &JValue, s: &str| matches!(v, JValue::Str(x) if &**x == s);
    if let Some(JValue::Array(d)) = w.get("documents") {
        let [lo, hi] = d.as_slice() else {
            return Err(bad("documents: [lower, upper]"));
        };
        let pos = |v: &JValue, unb: i64| -> Result<i64, ApiError> {
            if word(v, "unbounded") {
                Ok(unb)
            } else if word(v, "current") {
                Ok(i as i64)
            } else {
                num(v)
                    .map(|x| i as i64 + x as i64)
                    .ok_or_else(|| bad("a window bound is a number, \"current\" or \"unbounded\""))
            }
        };
        let a = pos(lo, 0)?.clamp(0, n as i64) as usize;
        let b = (pos(hi, n as i64 - 1)? + 1).clamp(0, n as i64) as usize;
        return Ok((a, b.max(a)));
    }
    if let Some(JValue::Array(r)) = w.get("range") {
        let [lo, hi] = r.as_slice() else {
            return Err(bad("range: [lower, upper]"));
        };
        let f = sort_field.ok_or_else(|| bad("a range window needs sortBy on one field"))?;
        let at = |k: usize| get_path(part[k], f).as_ref().and_then(num).unwrap_or(f64::NAN);
        let me = at(i);
        let bound = |v: &JValue, unb: f64| {
            if word(v, "unbounded") {
                unb
            } else if word(v, "current") {
                me
            } else {
                me + num(v).unwrap_or(0.0)
            }
        };
        let (lo_v, hi_v) = (bound(lo, f64::NEG_INFINITY), bound(hi, f64::INFINITY));
        let a = (0..n).find(|&k| at(k) >= lo_v).unwrap_or(n);
        let b = (0..n).rev().find(|&k| at(k) <= hi_v).map_or(a, |k| k + 1);
        return Ok((a, b.max(a)));
    }
    Ok((0, n))
}

fn set_window_fields(spec: &Object, docs: Vec<JValue>, vars: &[(String, JValue)]) -> Result<Vec<JValue>, ApiError> {
    let partition_by = spec.get("partitionBy");
    let sort_spec = match spec.get("sortBy") {
        Some(JValue::Object(s)) => Some(sort_keys(s)?),
        Some(_) => return Err(bad("sortBy takes an object")),
        None => None,
    };
    let output = spec_object(
        spec.get("output").ok_or_else(|| bad("$setWindowFields needs output"))?,
        "output",
    )?;
    let mut parts: Vec<Vec<usize>> = Vec::new();
    let mut at: HashMap<String, usize> = HashMap::new();
    for (i, d) in docs.iter().enumerate() {
        let k = match partition_by {
            Some(p) => eval(p, &Env::of(d, vars))?.unwrap_or(JValue::Null).to_json_string(),
            None => String::new(),
        };
        let g = *at.entry(k).or_insert_with(|| {
            parts.push(Vec::new());
            parts.len() - 1
        });
        parts[g].push(i);
    }
    let mut docs = docs;
    let sort_field = sort_spec.as_ref().filter(|s| s.len() == 1).map(|s| s[0].0.clone());
    let mut out = Vec::with_capacity(docs.len());
    for mut idx in parts {
        if let Some(keys) = &sort_spec {
            idx.sort_by(|a, b| cmp_by(&docs[*a], &docs[*b], keys));
        }
        let part: Vec<JValue> = idx
            .iter()
            .map(|&i| std::mem::replace(&mut docs[i], JValue::Null))
            .collect();
        let refs: Vec<&JValue> = part.iter().collect();
        let n = part.len();
        let mut results: Vec<Object> = vec![Object::new(); n];
        for (field, def) in output {
            let d = spec_object(def, "an output")?;
            let (op, arg) = d
                .iter()
                .find(|(k, _)| &***k != "window")
                .ok_or_else(|| bad(format!("{field} needs an operator")))?;
            match &**op {
                "$rank" | "$denseRank" | "$documentNumber" => {
                    let keys = sort_spec.as_ref().ok_or_else(|| bad(format!("{op} needs sortBy")))?;
                    let (mut rank, mut dense) = (0i64, 0i64);
                    for k in 0..n {
                        let tie = k > 0 && cmp_by(refs[k - 1], refs[k], keys) == Ordering::Equal;
                        if !tie {
                            rank = k as i64 + 1;
                            dense += 1;
                        }
                        let v = match &**op {
                            "$rank" => rank,
                            "$denseRank" => dense,
                            _ => k as i64 + 1,
                        };
                        results[k].insert(field.clone(), JValue::Int(v));
                    }
                }
                "$shift" => {
                    let o = named(arg, "$shift")?;
                    let by = num(o.get("by").unwrap_or(&JValue::Null)).ok_or_else(|| bad("$shift needs by"))? as i64;
                    let e = o.get("output").ok_or_else(|| bad("$shift needs output"))?;
                    for k in 0..n {
                        let j = k as i64 + by;
                        let v = if (0..n as i64).contains(&j) {
                            eval(e, &Env::of(refs[j as usize], vars))?.unwrap_or(JValue::Null)
                        } else {
                            match o.get("default") {
                                Some(dv) => eval(dv, &Env::of(refs[k], vars))?.unwrap_or(JValue::Null),
                                None => JValue::Null,
                            }
                        };
                        results[k].insert(field.clone(), v);
                    }
                }
                "$locf" => {
                    let mut last = JValue::Null;
                    for k in 0..n {
                        let v = eval(arg, &Env::of(refs[k], vars))?.unwrap_or(JValue::Null);
                        if !matches!(v, JValue::Null) {
                            last = v;
                        }
                        results[k].insert(field.clone(), last.clone());
                    }
                }
                "$linearFill" => {
                    let vals: Vec<Option<f64>> = (0..n)
                        .map(|k| Ok(eval(arg, &Env::of(refs[k], vars))?.as_ref().and_then(num)))
                        .collect::<Result<_, ApiError>>()?;
                    for k in 0..n {
                        let v = match vals[k] {
                            Some(x) => JValue::Float(x),
                            None => {
                                let prev = (0..k).rev().find_map(|j| vals[j].map(|x| (j, x)));
                                let next = (k + 1..n).find_map(|j| vals[j].map(|x| (j, x)));
                                match (prev, next) {
                                    (Some((a, x)), Some((b, y))) => {
                                        JValue::Float(x + (y - x) * (k - a) as f64 / (b - a) as f64)
                                    }
                                    _ => JValue::Null,
                                }
                            }
                        };
                        results[k].insert(field.clone(), v);
                    }
                }
                _ => {
                    let accs = vec![(field.to_string(), op.to_string(), arg.clone())];
                    let window = d.get("window");
                    // without a window: the whole partition, computed once
                    if window.is_none() {
                        let o = accumulate(&accs, &refs, vars)?;
                        for r in results.iter_mut() {
                            r.extend(o.clone());
                        }
                        continue;
                    }
                    for (k, r) in results.iter_mut().enumerate() {
                        let (a, b) = window_range(window, k, n, &refs, sort_field.as_deref())?;
                        r.extend(accumulate(&accs, &refs[a..b], vars)?);
                    }
                }
            }
        }
        for (d, r) in part.into_iter().zip(results) {
            let JValue::Object(mut o) = d else { continue };
            for (k, v) in r {
                set_path(&mut o, &field_path(&k), v);
            }
            out.push(JValue::Object(o));
        }
    }
    Ok(out)
}

/// `$fill`: missing or null values from the last one (`locf`), by interpolation (`linear`),
/// or with a value.
fn fill(spec: &Object, docs: Vec<JValue>, vars: &[(String, JValue)]) -> Result<Vec<JValue>, ApiError> {
    let output = spec_object(spec.get("output").ok_or_else(|| bad("$fill needs output"))?, "output")?;
    let mut win = Object::new();
    let mut values: Vec<(String, JValue)> = Vec::new();
    for (k, v) in output {
        let o = spec_object(v, "a $fill output")?;
        let path = s(format!("${k}"));
        match (o.get("method").and_then(JValue::as_str), o.get("value")) {
            (Some("locf"), _) => {
                win.insert(k.clone(), obj(vec![("$locf", path)]));
            }
            (Some("linear"), _) => {
                win.insert(k.clone(), obj(vec![("$linearFill", path)]));
            }
            (None, Some(v)) => values.push((k.to_string(), v.clone())),
            _ => return Err(bad("a $fill output takes method (locf, linear) or value")),
        }
    }
    let mut docs = docs;
    if !values.is_empty() {
        for d in docs.iter_mut() {
            let env_doc = d.clone();
            let JValue::Object(o) = d else { continue };
            for (k, e) in &values {
                let p = field_path(k);
                if get_path(&env_doc, &p).is_none_or(|x| matches!(x, JValue::Null)) {
                    if let Some(v) = eval(e, &Env::of(&env_doc, vars))? {
                        set_path(o, &p, v);
                    }
                }
            }
        }
    }
    if win.is_empty() {
        return Ok(docs);
    }
    let mut sw = Object::new();
    if let Some(p) = spec.get("partitionBy") {
        sw.insert("partitionBy".into(), p.clone());
    }
    if let Some(s) = spec.get("sortBy") {
        sw.insert("sortBy".into(), s.clone());
    }
    sw.insert("output".into(), JValue::Object(win));
    set_window_fields(&sw, docs, vars)
}

fn sample(spec: &Object, mut docs: Vec<JValue>) -> Result<Vec<JValue>, ApiError> {
    let n = int_arg(spec.get("size").unwrap_or(&JValue::Null), "$sample's size")?;
    let len = docs.len();
    for i in 0..n.min(len) {
        let j = i + (rand01() * (len - i) as f64) as usize;
        docs.swap(i, j.min(len - 1));
    }
    docs.truncate(n);
    Ok(docs)
}

/// Runs stages on documents.
pub(crate) fn run(
    ctx: &Ctx,
    stages: &[JValue],
    mut docs: Vec<JValue>,
    vars: &[(String, JValue)],
) -> Result<Vec<JValue>, ApiError> {
    for (i, stage) in stages.iter().enumerate() {
        let o = spec_object(stage, "a stage")?;
        let (name, spec) = o
            .iter()
            .next()
            .filter(|_| o.len() == 1)
            .ok_or_else(|| bad("a stage is one {\"$name\": spec}"))?;
        // $sort then $limit: only the best are kept
        let next_limit = match stages.get(i + 1) {
            Some(JValue::Object(n)) if n.len() == 1 => n.get("$limit").map(|l| int_arg(l, "$limit")).transpose()?,
            _ => None,
        };
        docs = match &**name {
            "$match" => {
                let (sel, expr) = match_parts(spec)?;
                let mut kept = Vec::with_capacity(docs.len());
                for d in docs {
                    if sel.as_ref().is_some_and(|s| !s.matches(&d)) {
                        continue;
                    }
                    if let Some(e) = &expr {
                        if !eval(e, &Env::of(&d, vars))?.as_ref().is_some_and(truthy) {
                            continue;
                        }
                    }
                    kept.push(d);
                }
                kept
            }
            "$project" => project(spec_object(spec, "$project")?, docs, vars)?,
            "$addFields" | "$set" => {
                let spec = spec_object(spec, name)?;
                let mut out = Vec::with_capacity(docs.len());
                for d in docs {
                    let JValue::Object(mut o) = d.clone() else { continue };
                    let env = Env::of(&d, vars);
                    for (k, e) in spec {
                        let p = field_path(k);
                        match eval(e, &env)? {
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
            "$replaceRoot" | "$replaceWith" => {
                let e = if &**name == "$replaceRoot" {
                    spec_object(spec, name)?
                        .get("newRoot")
                        .ok_or_else(|| bad("$replaceRoot needs newRoot"))?
                } else {
                    spec
                };
                let mut out = Vec::with_capacity(docs.len());
                for d in docs {
                    match eval(e, &Env::of(&d, vars))? {
                        Some(v @ JValue::Object(_)) => out.push(v),
                        other => {
                            return Err(bad(format!(
                                "{name}'s new root must be an object, not {}",
                                other.map_or("missing".into(), |v| v.to_json_string())
                            )))
                        }
                    }
                }
                out
            }
            "$group" => {
                ctx.check(&docs)?;
                group(spec_object(spec, "$group")?, docs, vars)?
            }
            "$bucket" => {
                ctx.check(&docs)?;
                bucket(spec_object(spec, "$bucket")?, docs, vars)?
            }
            "$bucketAuto" => {
                ctx.check(&docs)?;
                bucket_auto(spec_object(spec, "$bucketAuto")?, docs, vars)?
            }
            "$unwind" => unwind(spec, docs)?,
            "$sort" => {
                ctx.check(&docs)?;
                sort(spec_object(spec, "$sort")?, docs, next_limit)?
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
                let grouped = group(&g, docs, vars)?;
                sort(&obj_one("count", JValue::Int(-1)), grouped, next_limit)?
            }
            "$sample" => sample(spec_object(spec, "$sample")?, docs)?,
            "$facet" => {
                ctx.check(&docs)?;
                let spec = spec_object(spec, "$facet")?;
                let mut o = Object::new();
                for (k, sub) in spec {
                    let JValue::Array(st) = sub else {
                        return Err(bad(format!("$facet {k} takes a pipeline")));
                    };
                    o.insert(k.clone(), JValue::Array(run(ctx, st, docs.clone(), vars)?));
                }
                vec![JValue::Object(o)]
            }
            "$redact" => {
                let mut out = Vec::new();
                for d in docs {
                    if let Some(x) = redact(spec, &d, &d, vars)? {
                        out.push(x);
                    }
                }
                out
            }
            "$lookup" => lookup(ctx, spec_object(spec, "$lookup")?, docs, vars)?,
            "$graphLookup" => graph_lookup(ctx, spec_object(spec, "$graphLookup")?, docs, vars)?,
            "$unionWith" => {
                let (coll, mut pipe) = match spec {
                    JValue::Str(c) => (c.to_string(), Vec::new()),
                    JValue::Object(u) => (
                        u.get("coll")
                            .and_then(JValue::as_str)
                            .ok_or_else(|| bad("$unionWith needs coll (a database)"))?
                            .to_string(),
                        match u.get("pipeline") {
                            Some(JValue::Array(p)) => p.clone(),
                            _ => Vec::new(),
                        },
                    ),
                    _ => return Err(bad("$unionWith takes a database name or {coll, pipeline}")),
                };
                let sel = leading_selector(&mut pipe);
                let more = run(ctx, &pipe, ctx.docs_of(&coll, sel)?, vars)?;
                docs.extend(more);
                ctx.check(&docs)?;
                docs
            }
            "$setWindowFields" => {
                ctx.check(&docs)?;
                set_window_fields(spec_object(spec, "$setWindowFields")?, docs, vars)?
            }
            "$fill" => {
                ctx.check(&docs)?;
                fill(spec_object(spec, "$fill")?, docs, vars)?
            }
            "$documents" | "$search" | "$searchMeta" => return Err(bad(format!("{name} must be the first stage"))),
            "$out" | "$merge" => {
                return Err(bad(format!(
                    "{name} is not supported: it would write past revisions and validation"
                )))
            }
            other => return Err(bad(format!("unknown or unsupported stage {other}"))),
        };
    }
    Ok(docs)
}
