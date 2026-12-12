//! lounge-mango: Mango selectors (`mango_selector`): parsing into a normalized form, and
//! matching documents. Comparisons follow CouchDB's collation, across types as within them.
//!
//! Operators: `$and $or $nor $not`; `$eq $ne $gt $gte $lt $lte $exists $type $in $nin $size $mod
//! $regex $all $elemMatch $allMatch $keyMapMatch $beginsWith`, and field-level `$not`.
//! `{"a": {"b": 1}}` means `a.b == 1`; a numeric path step indexes an array (`a.0.b`).

use std::cmp::Ordering;

use lounge_collate::compare;
use lounge_jvalue::{JValue, Object};
use regex::Regex;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct Error(pub String);

impl Error {
    /// The `error` CouchDB reports: `invalid_operator` for an operator it does not know (or one
    /// whose argument fits none of its forms), else `invalid_selector`.
    pub fn kind(&self) -> &'static str {
        if self.0.starts_with("Invalid operator") {
            "invalid_operator"
        } else {
            "invalid_selector"
        }
    }
}

fn err<T>(m: impl Into<String>) -> Result<T, Error> {
    Err(Error(m.into()))
}

/// A condition on one value.
#[derive(Clone, Debug)]
pub enum Cond {
    Eq(JValue),
    Ne(JValue),
    Gt(JValue),
    Gte(JValue),
    Lt(JValue),
    Lte(JValue),
    Exists(bool),
    Type(String),
    In(Vec<JValue>),
    Nin(Vec<JValue>),
    Size(u64),
    Mod(i64, i64),
    Regex(Regex),
    All(Vec<JValue>),
    ElemMatch(Box<Selector>),
    AllMatch(Box<Selector>),
    KeyMapMatch(Box<Selector>),
    BeginsWith(String),
    And(Vec<Cond>),
    /// `$text`, on the `$default` field: what a text index found (matches anything here).
    Text(JValue),
}

/// A normalized selector.
#[derive(Clone, Debug)]
pub enum Selector {
    And(Vec<Selector>),
    Or(Vec<Selector>),
    Nor(Vec<Selector>),
    Not(Box<Selector>),
    /// A condition on the value at a field path (empty: the value itself).
    Field(Vec<String>, Cond),
}

/// A field name as path steps: `a.b`, with `\.` for a dot within a name.
pub fn split_field(name: &str) -> Vec<String> {
    let mut out = vec![String::new()];
    let mut esc = false;
    for c in name.chars() {
        match (esc, c) {
            (false, '\\') => esc = true,
            (false, '.') => out.push(String::new()),
            (_, c) => {
                out.last_mut().expect("non-empty").push(c);
                esc = false;
            }
        }
    }
    out
}

/// The document's own `_id` (not a nested one).
fn is_id(path: &[String]) -> bool {
    matches!(path, [p] if p == "_id")
}

fn is_operator_object(o: &Object) -> bool {
    !o.is_empty() && o.keys().all(|k| k.starts_with('$'))
}

/// A field path as a field name: steps joined by dots, a dot within a step as `\.`.
fn join_field(path: &[String]) -> String {
    path.iter().map(|p| p.replace('.', "\\.")).collect::<Vec<_>>().join(".")
}

impl Cond {
    /// The condition as an operator object (`{"$eq": 1}`), as `mango_selector:normalize/1`
    /// writes it.
    pub fn to_json(&self) -> JValue {
        let op = |k: &str, v: JValue| {
            let mut o = Object::new();
            o.insert(k.into(), v);
            JValue::Object(o)
        };
        let list = |l: &[JValue]| JValue::Array(l.to_vec());
        match self {
            Cond::Eq(v) => op("$eq", v.clone()),
            Cond::Ne(v) => op("$ne", v.clone()),
            Cond::Gt(v) => op("$gt", v.clone()),
            Cond::Gte(v) => op("$gte", v.clone()),
            Cond::Lt(v) => op("$lt", v.clone()),
            Cond::Lte(v) => op("$lte", v.clone()),
            Cond::Exists(b) => op("$exists", JValue::Bool(*b)),
            Cond::Type(t) => op("$type", JValue::Str(t.as_str().into())),
            Cond::In(l) => op("$in", list(l)),
            Cond::Nin(l) => op("$nin", list(l)),
            Cond::Size(n) => op("$size", JValue::UInt(*n)),
            Cond::Mod(d, r) => op("$mod", JValue::Array(vec![JValue::Int(*d), JValue::Int(*r)])),
            Cond::Regex(re) => op("$regex", JValue::Str(re.as_str().into())),
            Cond::All(l) => op("$all", list(l)),
            Cond::ElemMatch(sel) => op("$elemMatch", sel.to_json()),
            Cond::AllMatch(sel) => op("$allMatch", sel.to_json()),
            Cond::KeyMapMatch(sel) => op("$keyMapMatch", sel.to_json()),
            Cond::BeginsWith(p) => op("$beginsWith", JValue::Str(p.as_str().into())),
            Cond::Text(v) => op("$text", v.clone()),
            Cond::And(cs) => {
                let mut o = Object::new();
                for c in cs {
                    if let JValue::Object(co) = c.to_json() {
                        o.extend(co);
                    }
                }
                JValue::Object(o)
            }
        }
    }
}

impl Selector {
    /// The selector in its normalized form (`mango_selector:normalize/1`): every field an
    /// operator object (`{"type": "x"}` is `{"type": {"$eq": "x"}}`), nested fields joined
    /// (`a.b`), several conditions under one `$and`.
    pub fn to_json(&self) -> JValue {
        let one = |k: &str, v: JValue| {
            let mut o = Object::new();
            o.insert(k.into(), v);
            JValue::Object(o)
        };
        let many = |l: &[Selector]| JValue::Array(l.iter().map(Selector::to_json).collect());
        match self {
            Selector::And(l) if l.len() == 1 => l[0].to_json(),
            Selector::And(l) => one("$and", many(l)),
            Selector::Or(l) => one("$or", many(l)),
            Selector::Nor(l) => one("$nor", many(l)),
            Selector::Not(s) => one("$not", s.to_json()),
            Selector::Field(path, c) if path.is_empty() => c.to_json(),
            Selector::Field(path, c) => one(&join_field(path), c.to_json()),
        }
    }

    /// Parses a selector (`{"selector": ...}`'s value).
    pub fn parse(v: &JValue) -> Result<Selector, Error> {
        match v {
            JValue::Object(o) => {
                // only the combinators apply to a whole document
                if let Some(k) = o.keys().find(|k| {
                    k.starts_with('$') && !matches!(&***k, "$and" | "$or" | "$nor" | "$not" | "$text" | "$default")
                }) {
                    return err(format!("Invalid operator at the top level: {k}"));
                }
                parse_object(o, &[])
            }
            _ => err("Selector must be a JSON object"),
        }
    }

    /// An empty selector matches everything.
    pub fn all() -> Selector {
        Selector::And(Vec::new())
    }

    /// Whether a document (or value) matches.
    pub fn matches(&self, doc: &JValue) -> bool {
        match self {
            Selector::And(s) => s.iter().all(|x| x.matches(doc)),
            Selector::Or(s) => s.iter().any(|x| x.matches(doc)),
            Selector::Nor(s) => !s.iter().any(|x| x.matches(doc)),
            Selector::Not(s) => !s.matches(doc),
            Selector::Field(path, c) if is_id(path) => c.matches_id(get(doc, path)),
            Selector::Field(path, c) => c.matches(get(doc, path)),
        }
    }

    /// [`Selector::matches`] on a document that is not built: `get` gives the value at a
    /// field path (`None`: missing), e.g. read lazily from encoded bytes.
    pub fn matches_with(&self, get: &mut dyn FnMut(&[String]) -> Option<JValue>) -> bool {
        match self {
            Selector::And(s) => s.iter().all(|x| x.matches_with(get)),
            Selector::Or(s) => s.iter().any(|x| x.matches_with(get)),
            Selector::Nor(s) => !s.iter().any(|x| x.matches_with(get)),
            Selector::Not(s) => !s.matches_with(get),
            Selector::Field(path, c) if is_id(path) => c.matches_id(get(path).as_ref()),
            Selector::Field(path, c) => c.matches(get(path).as_ref()),
        }
    }

    /// The fields the selector looks at, dotted (`mango_selector:fields/1`), sorted, once each.
    pub fn fields(&self) -> Vec<String> {
        fn walk(s: &Selector, out: &mut Vec<String>) {
            match s {
                Selector::And(v) | Selector::Or(v) | Selector::Nor(v) => v.iter().for_each(|x| walk(x, out)),
                Selector::Not(x) => walk(x, out),
                Selector::Field(p, _) if !p.is_empty() => out.push(p.join(".")),
                Selector::Field(..) => {}
            }
        }
        let mut out = Vec::new();
        walk(self, &mut out);
        out.sort();
        out.dedup();
        out
    }

    /// The top-level conjuncts: conditions that must all hold (for index selection).
    /// Whether a document must have the field at `path` to match (mango_selector:
    /// has_required_fields/2): a condition on it other than `$exists: false`, seen through
    /// `$and`, or required by every branch of an `$or`.
    pub fn requires(&self, path: &[String]) -> bool {
        match self {
            Selector::And(v) => v.iter().any(|s| s.requires(path)),
            Selector::Or(v) => !v.is_empty() && v.iter().all(|s| s.requires(path)),
            Selector::Field(p, Cond::And(cs)) => p == path && cs.iter().any(|c| !matches!(c, Cond::Exists(false))),
            Selector::Field(p, c) => p == path && !matches!(c, Cond::Exists(false)),
            Selector::Nor(_) | Selector::Not(_) => false,
        }
    }

    pub fn conjuncts(&self) -> Vec<(&[String], &Cond)> {
        let mut out = Vec::new();
        fn walk<'a>(s: &'a Selector, out: &mut Vec<(&'a [String], &'a Cond)>) {
            match s {
                Selector::And(v) => v.iter().for_each(|x| walk(x, out)),
                Selector::Field(p, Cond::And(cs)) => cs.iter().for_each(|c| out.push((p, c))),
                Selector::Field(p, c) => out.push((p, c)),
                _ => {}
            }
        }
        walk(self, &mut out);
        out
    }
}

/// The value at a path: object members, and array items for numeric steps.
pub fn get<'a>(v: &'a JValue, path: &[String]) -> Option<&'a JValue> {
    let mut cur = v;
    for p in path {
        cur = match cur {
            JValue::Object(o) => o.get(p.as_str())?,
            JValue::Array(a) => a.get(p.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(cur)
}

fn parse_object(o: &Object, prefix: &[String]) -> Result<Selector, Error> {
    let mut parts = Vec::new();
    for (k, v) in o {
        if k.starts_with('$') {
            match (&**k, v) {
                ("$and" | "$or" | "$nor", JValue::Array(list)) => {
                    let subs = list
                        .iter()
                        .map(|x| match x {
                            JValue::Object(so) => parse_object(so, prefix),
                            _ => err(format!("{k} requires an array of selectors")),
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    parts.push(match &**k {
                        "$and" => Selector::And(subs),
                        "$or" => Selector::Or(subs),
                        _ => Selector::Nor(subs),
                    });
                }
                ("$and" | "$or" | "$nor", _) => return err(format!("{k} requires an array of selectors")),
                ("$not", JValue::Object(so)) => parts.push(Selector::Not(Box::new(parse_object(so, prefix)?))),
                // `$text` searches a text index's `$default` field (mango_selector: norm_ops)
                ("$text", v) if prefix.is_empty() => match v {
                    JValue::Str(_) | JValue::Int(_) | JValue::UInt(_) | JValue::Float(_) | JValue::Bool(_) => {
                        parts.push(Selector::Field(vec!["$default".into()], Cond::Text(v.clone())))
                    }
                    _ => return err("Bad argument for operator $text"),
                },
                ("$default", JValue::Object(so)) if prefix.is_empty() && so.len() == 1 && so.contains_key("$text") => {
                    let v = &so["$text"];
                    parts.push(Selector::Field(vec!["$default".into()], Cond::Text(v.clone())));
                }
                ("$text" | "$default", _) => return err(format!("Invalid operator: {k}")),
                ("$not", _) => return err("$not requires a selector"),
                _ if !prefix.is_empty() || o.len() == 1 || is_operator_object(o) => {
                    // an operator on the value at `prefix` (or on the value itself)
                    parts.push(Selector::Field(prefix.to_vec(), parse_cond(k, v)?));
                }
                _ => return err(format!("Invalid operator: {k}")),
            }
        } else {
            let mut path = prefix.to_vec();
            let steps = split_field(k);
            if steps.iter().any(String::is_empty) && !(prefix.is_empty() && k.is_empty()) {
                return err(format!("Invalid field name: {k:?}"));
            }
            path.extend(steps);
            parts.push(match v {
                JValue::Object(vo) if is_operator_object(vo) => parse_object(vo, &path)?,
                JValue::Object(vo) if !vo.is_empty() => parse_object(vo, &path)?,
                v => Selector::Field(path, Cond::Eq(v.clone())),
            });
        }
    }
    Ok(if parts.len() == 1 {
        parts.pop().expect("one")
    } else {
        Selector::And(parts)
    })
}

fn sub_selector(v: &JValue, op: &str) -> Result<Box<Selector>, Error> {
    match v {
        JValue::Object(o) => Ok(Box::new(parse_object(o, &[])?)),
        _ => err(format!("{op} requires a selector")),
    }
}

fn list(v: &JValue, op: &str) -> Result<Vec<JValue>, Error> {
    match v {
        JValue::Array(a) => Ok(a.clone()),
        _ => err(format!("{op} requires an array")),
    }
}

fn parse_cond(op: &str, v: &JValue) -> Result<Cond, Error> {
    Ok(match op {
        "$eq" => Cond::Eq(v.clone()),
        "$ne" => Cond::Ne(v.clone()),
        "$gt" => Cond::Gt(v.clone()),
        "$gte" => Cond::Gte(v.clone()),
        "$lt" => Cond::Lt(v.clone()),
        "$lte" => Cond::Lte(v.clone()),
        "$exists" => match v {
            JValue::Bool(b) => Cond::Exists(*b),
            _ => return err("$exists requires a boolean"),
        },
        "$type" => match v.as_str() {
            Some(t @ ("null" | "boolean" | "number" | "string" | "array" | "object")) => Cond::Type(t.to_string()),
            _ => return err("$type requires one of null, boolean, number, string, array, object"),
        },
        "$in" => Cond::In(list(v, op)?),
        "$nin" => Cond::Nin(list(v, op)?),
        "$all" => Cond::All(list(v, op)?),
        "$size" => match v {
            JValue::Int(n) if *n >= 0 => Cond::Size(*n as u64),
            _ => return err("$size requires a non-negative integer"),
        },
        "$mod" => match v.as_array() {
            Some([JValue::Int(d), JValue::Int(r)]) if *d != 0 => Cond::Mod(*d, *r),
            _ => return err("$mod requires [divisor, remainder] integers, the divisor not 0"),
        },
        "$regex" => match v.as_str() {
            Some(re) => Cond::Regex(Regex::new(re).map_err(|e| Error(format!("Invalid regular expression: {e}")))?),
            None => return err("$regex requires a string"),
        },
        "$beginsWith" => match v.as_str() {
            Some(p) => Cond::BeginsWith(p.to_string()),
            None => return err("Invalid operator: $beginsWith requires a string"),
        },
        "$elemMatch" => Cond::ElemMatch(sub_selector(v, op)?),
        "$allMatch" => Cond::AllMatch(sub_selector(v, op)?),
        "$keyMapMatch" => Cond::KeyMapMatch(sub_selector(v, op)?),
        _ => return err(format!("Invalid operator: {op}")),
    })
}

fn eq(a: &JValue, b: &JValue) -> bool {
    match (a, b) {
        (JValue::Str(x), JValue::Str(y)) => lounge_collate::strings_equal(x, y),
        _ => compare(a, b) == Ordering::Equal,
    }
}

fn type_name(v: &JValue) -> &'static str {
    match v {
        JValue::Null | JValue::Ext { .. } => "null",
        JValue::Bool(_) => "boolean",
        JValue::Int(_) | JValue::UInt(_) | JValue::Float(_) | JValue::BigNum(_) => "number",
        JValue::Str(_) => "string",
        JValue::Array(_) | JValue::NdArray(_) => "array",
        JValue::Object(_) => "object",
    }
}

impl Cond {
    /// Whether the value (`None`: the field is missing) meets the condition.
    pub fn matches(&self, v: Option<&JValue>) -> bool {
        self.matches_in(v, false)
    }

    /// [`Cond::matches`] for a document's own `_id`: values compare as `_all_docs` orders
    /// its keys, in Erlang term order (strings by their bytes, and after every other type:
    /// `{"_id": {"$gt": {}}}` matches every document, `{"$lt": []}` none), as CouchDB answers.
    pub fn matches_id(&self, v: Option<&JValue>) -> bool {
        self.matches_in(v, true)
    }

    fn matches_in(&self, v: Option<&JValue>, raw: bool) -> bool {
        if let Cond::Exists(b) = self {
            return v.is_some() == *b;
        }
        if let Cond::And(cs) = self {
            return cs.iter().all(|c| c.matches_in(v, raw));
        }
        // "we don't have any choice but to believe that the text index returned valid matches"
        if let Cond::Text(_) = self {
            return true;
        }
        let Some(v) = v else { return false };
        let compare = |a: &JValue, b: &JValue| {
            if raw {
                lounge_collate::compare_with(a, b, lounge_collate::Collation::Raw)
            } else {
                compare(a, b)
            }
        };
        match self {
            Cond::Eq(a) => eq(v, a),
            Cond::Ne(a) => !eq(v, a),
            Cond::Gt(a) => compare(v, a) == Ordering::Greater,
            Cond::Gte(a) => compare(v, a) != Ordering::Less,
            Cond::Lt(a) => compare(v, a) == Ordering::Less,
            Cond::Lte(a) => compare(v, a) != Ordering::Greater,
            Cond::Type(t) => type_name(v) == t,
            Cond::Text(_) => true,
            Cond::In(list) => match v {
                JValue::Array(items) => list.iter().any(|a| eq(v, a) || items.iter().any(|i| eq(i, a))),
                v => list.iter().any(|a| eq(v, a)),
            },
            Cond::Nin(list) => !Cond::In(list.clone()).matches(Some(v)),
            Cond::Size(n) => matches!(v, JValue::Array(a) if a.len() as u64 == *n),
            Cond::Mod(d, r) => match v {
                JValue::Int(i) => i % d == *r,
                _ => false,
            },
            Cond::Regex(re) => v.as_str().is_some_and(|s| re.is_match(s)),
            Cond::BeginsWith(p) => v.as_str().is_some_and(|s| s.starts_with(p.as_str())),
            Cond::All(list) => match v {
                JValue::Array(items) => list.iter().all(|a| items.iter().any(|i| eq(i, a))),
                _ => false,
            },
            Cond::ElemMatch(s) => matches!(v, JValue::Array(items) if items.iter().any(|i| s.matches(i))),
            Cond::AllMatch(s) => {
                matches!(v, JValue::Array(items) if !items.is_empty() && items.iter().all(|i| s.matches(i)))
            }
            Cond::KeyMapMatch(s) => match v {
                JValue::Object(o) => o.keys().any(|k| s.matches(&JValue::Str(k.clone()))),
                _ => false,
            },
            Cond::Exists(_) | Cond::And(_) => unreachable!("handled above"),
        }
    }

    /// For index selection: the key range this condition allows (lower, upper), each with
    /// whether it is inclusive.
    pub fn range(&self) -> Option<(Option<(JValue, bool)>, Option<(JValue, bool)>)> {
        Some(match self {
            Cond::Eq(a) => (Some((a.clone(), true)), Some((a.clone(), true))),
            Cond::Gt(a) => (Some((a.clone(), false)), None),
            Cond::Gte(a) => (Some((a.clone(), true)), None),
            Cond::Lt(a) => (None, Some((a.clone(), false))),
            Cond::Lte(a) => (None, Some((a.clone(), true))),
            // mango_selector: [prefix, prefix U+FFFF]
            Cond::BeginsWith(p) => (
                Some((JValue::Str(p.as_str().into()), true)),
                Some((JValue::Str(format!("{p}\u{FFFF}").into()), true)),
            ),
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn j(t: &str) -> JValue {
        serde_json::from_str::<serde_json::Value>(t).unwrap().into()
    }

    fn m(sel: &str, doc: &str) -> bool {
        Selector::parse(&j(sel)).unwrap().matches(&j(doc))
    }

    #[test]
    fn fields_and_combinations() {
        let doc = r#"{"name":"Bob","age":42,"tags":["a","b"],"addr":{"city":"Boston","zip":"02115"},"dots.in.name":1,"pets":[{"k":"cat"},{"k":"dog"}]}"#;
        assert!(m(r#"{"name":"Bob"}"#, doc));
        assert!(!m(r#"{"name":"bob"}"#, doc), "case matters");
        assert!(m(r#"{"addr.city":"Boston"}"#, doc));
        assert!(m(r#"{"addr":{"city":"Boston","zip":{"$gt":"0"}}}"#, doc));
        assert!(m(r#"{"dots\\.in\\.name":1}"#, doc));
        assert!(m(r#"{"pets.1.k":"dog"}"#, doc));
        assert!(m(r#"{"age":{"$gt":40,"$lt":50}}"#, doc));
        assert!(!m(r#"{"age":{"$gt":40,"$lt":42}}"#, doc));
        assert!(m(r#"{"$or":[{"age":1},{"name":"Bob"}]}"#, doc));
        assert!(!m(r#"{"$nor":[{"age":1},{"name":"Bob"}]}"#, doc));
        assert!(m(r#"{"$and":[{"age":42},{"$not":{"name":"Al"}}]}"#, doc));
        assert!(m(r#"{}"#, doc));
        assert!(m(
            r#"{"age":{"$type":"number"},"tags":{"$type":"array"},"addr":{"$type":"object"}}"#,
            doc
        ));
        assert!(m(r#"{"missing":{"$exists":false},"age":{"$exists":true}}"#, doc));
        assert!(!m(r#"{"missing":{"$ne":1}}"#, doc), "a missing field is no match");
        assert!(m(r#"{"missing":{"$not":{"$eq":1}}}"#, doc));
        assert!(m(r#"{"age":42.0}"#, doc), "numbers compare by value");
        // across types, by collation: strings sort after numbers
        assert!(m(r#"{"name":{"$gt":1000}}"#, doc));
    }

    #[test]
    fn operators() {
        let doc = r#"{"n":7,"s":"hello world","a":[1,2,3],"o":{"x1":1,"y2":2},"e":[]}"#;
        assert!(m(r#"{"n":{"$in":[1,7]}}"#, doc));
        assert!(
            m(r#"{"a":{"$in":[3,9]}}"#, doc),
            "an array field matches by its elements"
        );
        assert!(m(r#"{"n":{"$nin":[1,2]}}"#, doc));
        assert!(m(r#"{"a":{"$all":[3,1]}}"#, doc));
        assert!(!m(r#"{"a":{"$all":[3,4]}}"#, doc));
        assert!(m(r#"{"a":{"$size":3},"e":{"$size":0}}"#, doc));
        assert!(m(r#"{"n":{"$mod":[3,1]}}"#, doc));
        assert!(m(r#"{"s":{"$regex":"^hel+o"}}"#, doc));
        assert!(m(r#"{"s":{"$beginsWith":"hello"}}"#, doc));
        assert!(m(r#"{"a":{"$elemMatch":{"$gt":2}}}"#, doc));
        assert!(!m(r#"{"a":{"$allMatch":{"$gt":2}}}"#, doc));
        assert!(m(r#"{"a":{"$allMatch":{"$gt":0}}}"#, doc));
        assert!(
            !m(r#"{"e":{"$allMatch":{"$gt":0}}}"#, doc),
            "an empty array has no element that matches"
        );
        assert!(m(r#"{"o":{"$keyMapMatch":{"$regex":"^y"}}}"#, doc));
        assert!(m(r#"{"n":{"$not":{"$gt":10}}}"#, doc));
        assert!(m(r#"{"$and":[{"n":{"$gte":7}},{"n":{"$lte":7}}]}"#, doc));
    }

    #[test]
    fn bad_selectors() {
        for bad in [
            "[]",
            r#"{"a":{"$bogus":1}}"#,
            r#"{"$and":{}}"#,
            r#"{"$not":1}"#,
            r#"{"a":{"$exists":1}}"#,
            r#"{"a":{"$type":"thing"}}"#,
            r#"{"a":{"$in":1}}"#,
            r#"{"a":{"$size":-1}}"#,
            r#"{"a":{"$mod":[0,1]}}"#,
            r#"{"a":{"$regex":"("}}"#,
            r#"{"a":{"$elemMatch":1}}"#,
        ] {
            assert!(Selector::parse(&j(bad)).is_err(), "{bad}");
        }
        let req = |sel: &str, f: &str| Selector::parse(&j(sel)).unwrap().requires(&split_field(f));
        assert!(req(r#"{"a":1}"#, "a"));
        assert!(!req(r#"{"a":{"$exists":false}}"#, "a"));
        assert!(req(r#"{"$and":[{"b":1},{"a":{"$gt":1}}]}"#, "a"));
        assert!(req(r#"{"$or":[{"a":1},{"a":2}]}"#, "a"));
        assert!(!req(r#"{"$or":[{"a":1},{"b":2}]}"#, "a"));
        assert!(req(
            r#"{"c":{"$gt":"a"},"$or":[{"m":"Foo"},{"$and":[{"m":"Bar"}]}]}"#,
            "m"
        ));
        assert!(!req(r#"{"$nor":[{"a":1}]}"#, "a"));
        assert!(!req(r#"{"a":{"$not":{"$eq":1}}}"#, "b"));
        let s = Selector::parse(&j(r#"{"a":{"$gt":1,"$lt":5},"b":2,"$or":[{"c":1}]}"#)).unwrap();
        let c: Vec<String> = s.conjuncts().iter().map(|(p, _)| p.join(".")).collect();
        assert_eq!(c, ["a", "a", "b"], "$or is not a conjunct");
    }

    #[test]
    fn matching_through_a_lookup() {
        let doc = j(r#"{"a":1,"b":{"c":[1,2]},"d":"x"}"#);
        for sel in [
            r#"{"a":1}"#,
            r#"{"b.c":{"$size":2},"d":{"$gt":"a"}}"#,
            r#"{"$or":[{"a":2},{"b.c.1":2}]}"#,
            r#"{"$nor":[{"a":2}]}"#,
            r#"{"$not":{"a":1}}"#,
            r#"{"missing":{"$exists":false}}"#,
        ] {
            let s = Selector::parse(&j(sel)).unwrap();
            let lazy = s.matches_with(&mut |p| get(&doc, p).cloned());
            assert_eq!(lazy, s.matches(&doc), "{sel}");
        }
    }

    #[test]
    fn less_common_conditions() {
        let doc = r#"{"n":7,"s":"x","b":true,"z":null,"a":[1,2],"o":{"k":1},"f":1.5}"#;
        assert!(Selector::all().matches(&j(doc)));
        assert!(m(
            r#"{"z":{"$type":"null"},"b":{"$type":"boolean"},"s":{"$type":"string"}}"#,
            doc
        ));
        assert!(m(
            r#"{"a":{"$type":"array"},"o":{"$type":"object"},"n":{"$type":"number"}}"#,
            doc
        ));
        assert!(m(r#"{"n":{"$ne":8}}"#, doc));
        assert!(!m(r#"{"n":{"$ne":7}}"#, doc));
        assert!(!m(r#"{"f":{"$mod":[2,1]}}"#, doc), "$mod takes integers only");
        assert!(!m(r#"{"n":{"$all":[7]}}"#, doc));
        assert!(!m(r#"{"n":{"$elemMatch":{"$gt":1}}}"#, doc));
        assert!(!m(r#"{"n":{"$keyMapMatch":{"$eq":"k"}}}"#, doc));
        assert!(!m(r#"{"n":{"$regex":"7"}}"#, doc));
        // $not among other operators, with one or several conditions, or a plain value
        assert!(m(r#"{"n":{"$gt":1,"$not":{"$gt":8}}}"#, doc));
        assert!(m(r#"{"n":{"$gt":1,"$not":{"$gt":8,"$lt":0}}}"#, doc));
        assert!(!m(r#"{"n":{"$gt":1,"$not":{"$eq":7}}}"#, doc));
        assert!(m(r#"{"$nor":[{"n":1},{"n":2}]}"#, doc));
        assert!(m(r#"{"$not":{"n":1}}"#, doc));
        for bad in [
            r#"{"$or":[1]}"#,
            r#"{"n":{"$gt":1,"$not":3}}"#,
            r#"{"$nor":3}"#,
            r#"{"$foo":1,"n":1}"#,
            r#"{"a":{"$regex":1}}"#,
            r#"{"a":{"$beginsWith":1}}"#,
            r#"{"a":{"$gt":1,"$not":{"$bogus":1}}}"#,
        ] {
            assert!(Selector::parse(&j(bad)).is_err(), "{bad}");
        }
        // only comparisons give ranges
        let s = Selector::parse(&j(
            r#"{"a":{"$in":[1]},"b":{"$lte":3},"c":{"$lt":3},"d":{"$eq":1},"e":{"$gte":1}}"#,
        ))
        .unwrap();
        let ranges: Vec<bool> = s.conjuncts().iter().map(|(_, c)| c.range().is_some()).collect();
        assert_eq!(ranges, [false, true, true, true, true]);
        assert_eq!(
            get(&j(r#"{"a":[{"b":1}]}"#), &split_field("a.0.b")),
            Some(&JValue::Int(1))
        );
        assert_eq!(get(&j(r#"{"a":[1]}"#), &split_field("a.x")), None);
        assert_eq!(get(&j(r#"{"a":1}"#), &split_field("a.b")), None);
    }
}
