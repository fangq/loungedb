//! Mango's `text` and `nouveau` indexes: what they index of a document (`mango_native_proc`,
//! no JavaScript), and a selector as the Lucene query that searches them
//! (`mango_selector_text`).
//!
//! A document's values are indexed under their paths, each step escaped
//! (`mango_util:lucene_escape_field`: bytes other than ASCII letters and digits as `_xx`), the
//! last with its type: `{"a": {"b c": 1}}` gives `a.b_20c_3anumber`. Array items are under
//! `[]` (`tags._5b_5d_3astring`), with the array's length (`tags._5b_5d_3alength`). Strings
//! also go to `$default`, and every field's name to `$fieldnames`.

use lounge_jvalue::{JValue, Object};
use lounge_mango::{Cond, Selector};

use crate::analyzer::Flavor;
use crate::engine::{Entry, Kind, Val};
use crate::Error;

/// `mango_util:lucene_escape_field`.
pub fn escape_field(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() {
            out.push(b as char);
        } else {
            out.push_str(&format!("_{b:02x}"));
        }
    }
    out
}

/// `mango_util:lucene_escape_user`: a field name (dots between steps, `\.` within one)
/// escaped step by step.
pub fn escape_user(name: &str) -> String {
    lounge_mango::split_field(name)
        .iter()
        .map(|p| escape_field(p))
        .collect::<Vec<_>>()
        .join(".")
}

/// `mango_util:lucene_escape_query_value`.
pub fn escape_value(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 8);
    let cs: Vec<char> = s.chars().collect();
    let mut i = 0;
    while i < cs.len() {
        let c = cs[i];
        if (c == '&' || c == '|') && cs.get(i + 1) == Some(&c) {
            out.push('\\');
            out.push(c);
            out.push(c);
            i += 2;
            continue;
        }
        if "+-(){}[]!^~*?:/\\\" \t\r\n".contains(c) {
            out.push('\\');
        }
        out.push(c);
        i += 1;
    }
    out
}

/// JData members that hold array data (base64 bytes, or long lists of numbers): left out of
/// text indexes, their annotations (`_ArrayType_`, `_ArraySize_`, ...) kept.
const JDATA_PAYLOADS: &[&str] = &["_ArrayZipData_", "_ArrayData_", "_ByteStream_"];

/// A Mango text (or nouveau) index's definition (`index` of `_index`).
#[derive(Clone, Debug)]
pub struct MangoDef {
    pub default_enabled: bool,
    pub index_array_lengths: bool,
    /// The fields indexed, escaped as names (`name:type`); `None`: all of them.
    pub fields: Option<Vec<String>>,
    /// The fields as given (`name:type`), for usability checks; `None`: all.
    pub columns: Option<Vec<String>>,
    pub partial: Option<Selector>,
}

fn field_type(t: Option<&JValue>) -> &'static str {
    match t.and_then(JValue::as_str) {
        Some("number") => "number",
        Some("boolean") => "boolean",
        Some("text") => "text",
        _ => "string",
    }
}

impl MangoDef {
    pub fn from_json(def: &Object) -> Result<MangoDef, Error> {
        let default_enabled = match def.get("default_field") {
            Some(JValue::Bool(b)) => *b,
            Some(JValue::Object(o)) => !matches!(o.get("enabled"), Some(JValue::Bool(false))),
            _ => true,
        };
        let index_array_lengths = !matches!(def.get("index_array_lengths"), Some(JValue::Bool(false)));
        let (fields, columns) = match def.get("fields") {
            Some(JValue::Array(list)) if !list.is_empty() => {
                let mut f = Vec::new();
                let mut c = Vec::new();
                for x in list {
                    let JValue::Object(o) = x else { continue };
                    let Some(name) = o.get("name").and_then(JValue::as_str) else {
                        continue;
                    };
                    let col = format!("{name}:{}", field_type(o.get("type")));
                    f.push(escape_user(&col));
                    c.push(col);
                }
                (Some(f), Some(c))
            }
            _ => (None, None),
        };
        // the partial filter selector, or a legacy `selector`
        let partial = match def.get("partial_filter_selector").or_else(|| def.get("selector")) {
            Some(JValue::Object(o)) if !o.is_empty() => {
                Some(Selector::parse(&JValue::Object(o.clone())).map_err(|e| Error::BadRequest(e.0))?)
            }
            _ => None,
        };
        Ok(MangoDef {
            default_enabled,
            index_array_lengths,
            fields,
            columns,
            partial,
        })
    }

    /// What the index holds of a document (none for design documents, or documents the
    /// partial filter selector leaves out).
    pub(crate) fn entries(&self, doc: &JValue, flavor: Flavor) -> Vec<Entry> {
        if doc
            .get("_id")
            .and_then(JValue::as_str)
            .is_some_and(|i| i.starts_with("_design/"))
        {
            return Vec::new();
        }
        if let Some(p) = &self.partial {
            if !p.matches(doc) {
                return Vec::new();
            }
        }
        let mut found: Vec<(String, &'static str, Val)> = Vec::new();
        let mut path: Vec<String> = Vec::new();
        self.walk(doc, &mut path, &mut found);
        let mut defaults = Vec::new();
        if self.default_enabled {
            for (_, t, v) in &found {
                if *t == "string" {
                    defaults.push(("$default".to_string(), "default", v.clone()));
                }
            }
        }
        found.extend(defaults);
        let mut names: Vec<String> = found.iter().map(|(n, _, _)| n.clone()).collect();
        names.sort();
        names.dedup();
        let mut out: Vec<Entry> = names
            .into_iter()
            .map(|n| Entry::new("$fieldnames", Some(fieldname_kind(flavor)), Val::Str(n)))
            .collect();
        for (name, t, v) in found {
            let kind = match (flavor, t) {
                (_, "number" | "length") => Kind::Num,
                (Flavor::Search, "string" | "default") => Kind::Text,
                (Flavor::Nouveau, "default") => Kind::Text,
                _ => Kind::Str,
            };
            out.push(Entry::new(&name, Some(kind), v));
        }
        out
    }

    fn keep(&self, name: &str) -> bool {
        self.fields.as_ref().is_none_or(|f| f.iter().any(|x| x == name))
    }

    fn walk(&self, v: &JValue, path: &mut Vec<String>, out: &mut Vec<(String, &'static str, Val)>) {
        let leaf = |t: &'static str, val: Val, path: &[String], out: &mut Vec<(String, &'static str, Val)>| {
            let name = field_name(path, t);
            if self.keep(&name) {
                out.push((name, t, val));
            }
        };
        match v {
            JValue::Object(o) => {
                for (k, x) in o {
                    // JData's encoded array data: bytes, nothing to search
                    if JDATA_PAYLOADS.contains(&&**k) {
                        continue;
                    }
                    path.push(k.to_string());
                    self.walk(x, path, out);
                    path.pop();
                }
            }
            JValue::Array(items) => {
                path.push("[]".into());
                if self.index_array_lengths {
                    // not filtered by the fields list: it is no field of the document
                    out.push((field_name(path, "length"), "length", Val::Num(items.len() as f64)));
                }
                for x in items {
                    self.walk(x, path, out);
                }
                path.pop();
            }
            JValue::NdArray(a) => {
                if let Some(n) = a.to_nested() {
                    self.walk(&n, path, out);
                }
            }
            JValue::Str(s) => leaf("string", Val::Str(s.to_string()), path, out),
            JValue::Int(i) => leaf("number", Val::Num(*i as f64), path, out),
            JValue::UInt(u) => leaf("number", Val::Num(*u as f64), path, out),
            JValue::Float(f) => leaf("number", Val::Num(*f), path, out),
            JValue::BigNum(s) => {
                if let Ok(f) = s.parse::<f64>() {
                    leaf("number", Val::Num(f), path, out)
                }
            }
            JValue::Bool(b) => leaf("boolean", Val::Str(b.to_string()), path, out),
            JValue::Null => leaf("null", Val::Str("true".into()), path, out),
            JValue::Ext { .. } => {}
        }
    }

    /// The top-level members the index reads of a document, when that is all it needs:
    /// some fields named, no array lengths, no partial filter selector.
    pub fn top_members(&self) -> Option<std::collections::HashSet<String>> {
        if self.index_array_lengths || self.partial.is_some() {
            return None;
        }
        let cols = self.columns.as_ref()?;
        Some(
            cols.iter()
                .filter_map(|c| {
                    let name = c.rsplit_once(':').map_or(c.as_str(), |(n, _)| n);
                    lounge_mango::split_field(name).into_iter().next()
                })
                .collect(),
        )
    }

    /// `mango_idx_text:is_usable/3`: the selector names only fields the index has.
    pub fn usable(&self, sel: &Selector) -> bool {
        if matches!(sel, Selector::And(l) if l.is_empty()) {
            return false;
        }
        let Some(cols) = &self.columns else { return true };
        let mut cols: Vec<String> = cols.clone();
        if self.default_enabled {
            cols.push("$default".into());
        }
        match indexable_fields(sel) {
            Ok(fields) => fields.iter().all(|f| cols.contains(f)),
            Err(_) => false,
        }
    }

    /// The columns (`mango_idx_text:columns/1`), for `_explain`.
    pub fn column_list(&self) -> Option<Vec<String>> {
        self.columns.as_ref().map(|c| {
            let mut out = Vec::new();
            if self.default_enabled {
                out.push("$default".to_string());
            }
            out.extend(c.iter().cloned());
            out
        })
    }
}

fn fieldname_kind(flavor: Flavor) -> Kind {
    match flavor {
        // analyzed with the index's default analyzer, `keyword`
        Flavor::Search => Kind::Text,
        Flavor::Nouveau => Kind::Str,
    }
}

/// `make_text_field_name`: the steps escaped, the last with its type.
fn field_name(path: &[String], t: &str) -> String {
    let n = path.len();
    let mut parts: Vec<String> = Vec::with_capacity(n.max(1));
    for (i, p) in path.iter().enumerate() {
        if i + 1 == n {
            parts.push(escape_field(&format!("{p}:{t}")));
        } else {
            parts.push(escape_field(p));
        }
    }
    if n == 0 {
        parts.push(escape_field(&format!(":{t}")));
    }
    parts.join(".")
}

/// A field's type in a query.
#[derive(Clone, Debug, PartialEq)]
enum Ty {
    Of(&'static str),
    Length,
}

/// The abstract query `mango_selector_text:convert/2` builds.
#[derive(Clone, Debug, PartialEq)]
enum T {
    And(Vec<T>),
    Or(Vec<T>),
    /// `$not` and the like: documents with the field, but not those the query matches
    /// (`None`: no such query, the `$exists: false` case).
    Not(Box<T>, Option<Box<T>>),
    Field(Vec<String>, Ty, String),
    Null(Vec<String>, String),
    /// `$fieldnames:` the path, then `:` (or not), then the rest.
    FieldName(Vec<String>, bool, &'static str),
    Regex(Vec<String>),
    Default(String),
}

fn type_of(v: &JValue) -> &'static str {
    match v {
        JValue::Int(_) | JValue::UInt(_) | JValue::Float(_) | JValue::BigNum(_) => "number",
        JValue::Bool(_) => "boolean",
        JValue::Str(_) => "string",
        _ => "null",
    }
}

/// `value_str`: how a value is written in the query.
fn value_str(v: &JValue) -> String {
    match v {
        JValue::Str(s) => {
            if s.trim().parse::<f64>().is_ok() {
                format!("\"{s}\"")
            } else {
                format!("\"{}\"", escape_value(s))
            }
        }
        JValue::Int(i) => i.to_string(),
        JValue::UInt(u) => u.to_string(),
        JValue::BigNum(s) => s.to_string(),
        JValue::Float(f) => erlang_float(*f),
        JValue::Bool(b) => b.to_string(),
        _ => "true".into(),
    }
}

/// Erlang's `float_to_binary/1`: `1.50000000000000000000e+00`.
fn erlang_float(f: f64) -> String {
    let s = format!("{f:.20e}");
    match s.split_once('e') {
        Some((m, e)) => {
            let e: i32 = e.parse().unwrap_or(0);
            format!("{m}e{}{:02}", if e < 0 { '-' } else { '+' }, e.abs())
        }
        None => s,
    }
}

fn exists(path: &[String]) -> T {
    T::Or(vec![
        T::FieldName(path.to_vec(), true, "*"),
        T::FieldName(path.to_vec(), false, ".*"),
    ])
}

fn with(path: &[String], step: &str) -> Vec<String> {
    let mut p = path.to_vec();
    p.push(step.to_string());
    p
}

fn bad_op(op: &str) -> Error {
    Error::BadRequest(format!("Invalid operator: {op}"))
}

fn convert_sel(path: &[String], s: &Selector) -> Result<T, Error> {
    Ok(match s {
        Selector::And(l) => T::And(l.iter().map(|x| convert_sel(path, x)).collect::<Result<_, _>>()?),
        Selector::Or(l) => T::Or(l.iter().map(|x| convert_sel(path, x)).collect::<Result<_, _>>()?),
        // mango_selector:norm_ops: $nor is $and of $nots
        Selector::Nor(l) => T::And(
            l.iter()
                .map(|x| convert_sel(path, &Selector::Not(Box::new(x.clone()))))
                .collect::<Result<_, _>>()?,
        ),
        Selector::Not(inner) => {
            // the field the negation is about
            let p: Vec<String> = match &**inner {
                Selector::Field(fp, _) => {
                    let mut q = path.to_vec();
                    q.extend(array_steps(fp).0);
                    q
                }
                _ => path.to_vec(),
            };
            T::Not(Box::new(exists(&p)), Some(Box::new(convert_sel(path, inner)?)))
        }
        Selector::Field(fp, c) => {
            let (steps, had_index) = array_steps(fp);
            let mut new_path = path.to_vec();
            new_path.extend(steps);
            if had_index {
                // a numeric step may be an array index or a member name: both
                let mut old = path.to_vec();
                old.extend(fp.iter().cloned());
                T::Or(vec![convert_cond(&old, c)?, convert_cond(&new_path, c)?])
            } else {
                convert_cond(&new_path, c)?
            }
        }
    })
}

/// Numeric steps as `[]` (`replace_array_indexes`), and whether there were any.
fn array_steps(path: &[String]) -> (Vec<String>, bool) {
    let mut any = false;
    let steps = path
        .iter()
        .map(|p| {
            if !p.is_empty() && p.parse::<i64>().is_ok() {
                any = true;
                "[]".to_string()
            } else {
                p.clone()
            }
        })
        .collect();
    (steps, any)
}

fn range(op: &str, v: &JValue) -> String {
    let num = matches!(type_of(v), "number");
    let (min, max) = if num {
        ("*".to_string(), "*".to_string())
    } else {
        ("\"\"".to_string(), "\u{10FFFF}".to_string())
    };
    let vs = value_str(v);
    match op {
        "lt" => format!("[{min} TO {vs}}}"),
        "lte" => format!("[{min} TO {vs}]"),
        "gte" => format!("[{vs} TO {max}]"),
        _ => format!("{{{vs} TO {max}]"),
    }
}

fn is_compound(v: &JValue) -> bool {
    matches!(v, JValue::Array(_) | JValue::Object(_) | JValue::Null)
}

fn convert_eq(path: &[String], v: &JValue) -> Result<T, Error> {
    Ok(match v {
        JValue::Null => T::Null(path.to_vec(), value_str(v)),
        JValue::Array(items) => {
            let p0 = with(path, "[]");
            let mut parts = vec![T::Field(p0.clone(), Ty::Length, items.len().to_string())];
            for x in items {
                parts.push(convert_eq(&p0, x)?);
            }
            T::And(parts)
        }
        JValue::Object(o) => {
            let mut parts = Vec::new();
            for (k, x) in o {
                parts.push(convert_eq(&with(path, k), x)?);
            }
            if parts.len() == 1 {
                parts.pop().expect("one")
            } else {
                T::And(parts)
            }
        }
        v => T::Field(path.to_vec(), Ty::Of(type_of(v)), value_str(v)),
    })
}

fn convert_cond(path: &[String], c: &Cond) -> Result<T, Error> {
    Ok(match c {
        Cond::And(cs) => T::And(cs.iter().map(|x| convert_cond(path, x)).collect::<Result<_, _>>()?),
        Cond::Eq(v) => convert_eq(path, v)?,
        Cond::Ne(v) => T::Not(Box::new(exists(path)), Some(Box::new(convert_eq(path, v)?))),
        Cond::Lt(v) | Cond::Lte(v) | Cond::Gt(v) | Cond::Gte(v) if is_compound(v) => exists(path),
        Cond::Lt(v) => T::Field(path.to_vec(), Ty::Of(type_of(v)), range("lt", v)),
        Cond::Lte(v) => T::Field(path.to_vec(), Ty::Of(type_of(v)), range("lte", v)),
        Cond::Gt(v) => T::Field(path.to_vec(), Ty::Of(type_of(v)), range("gt", v)),
        Cond::Gte(v) => T::Field(path.to_vec(), Ty::Of(type_of(v)), range("gte", v)),
        Cond::In(list) => T::Or(convert_in(path, list)?),
        Cond::Nin(list) => T::Not(Box::new(exists(path)), Some(Box::new(T::Or(convert_in(path, list)?)))),
        Cond::Exists(true) => exists(path),
        Cond::Exists(false) => T::Not(Box::new(exists(path)), None),
        Cond::BeginsWith(p) => T::Field(path.to_vec(), Ty::Of("string"), format!("{}*", escape_value(p))),
        Cond::Type(_) => exists(path),
        Cond::Mod(..) => T::FieldName(path.to_vec(), true, "number"),
        Cond::Regex(_) => T::Regex(path.to_vec()),
        Cond::Size(n) => T::Field(with(path, "[]"), Ty::Length, n.to_string()),
        Cond::All(list) => match list.as_slice() {
            [JValue::Array(values)] => {
                let v = JValue::Array(values.clone());
                T::Or(vec![convert_eq(path, &v)?, convert_eq(&with(path, "[]"), &v)?])
            }
            _ => {
                let p0 = with(path, "[]");
                T::And(list.iter().map(|x| convert_eq(&p0, x)).collect::<Result<_, _>>()?)
            }
        },
        Cond::ElemMatch(s) | Cond::AllMatch(s) => convert_sel(&with(path, "[]"), s)?,
        Cond::KeyMapMatch(_) => return Err(bad_op("$keyMapMatch")),
        Cond::Text(v) => T::Default(value_str(v)),
    })
}

fn convert_in(path: &[String], list: &[JValue]) -> Result<Vec<T>, Error> {
    let p0 = with(path, "[]");
    list.iter()
        .map(|x| match x {
            JValue::Object(o) => {
                let mut parts = Vec::new();
                for (k, v) in o {
                    let f1 = convert_eq(&with(path, k), v)?;
                    let f2 = convert_eq(&with(&p0, k), v)?;
                    parts.push(T::Or(vec![f1, f2]));
                }
                Ok(T::Or(parts))
            }
            v => Ok(T::Or(vec![
                T::Field(path.to_vec(), Ty::Of(type_of(v)), value_str(v)),
                T::Field(p0.clone(), Ty::Of(type_of(v)), value_str(v)),
            ])),
        })
        .collect()
}

/// The escaped name of a path (`lucene_escape_user` of `path_str`).
fn esc_path(path: &[String]) -> String {
    path.iter().map(|p| escape_field(p)).collect::<Vec<_>>().join(".")
}

fn name_of(path: &[String], ty: &Ty) -> String {
    match ty {
        Ty::Of(t) => field_name(path, t),
        Ty::Length => field_name(path, "length"),
    }
}

fn to_query(t: &T) -> String {
    let nested = |args: &[T]| -> Vec<String> {
        args.iter()
            .map(to_query)
            .filter(|q| !q.is_empty() && q != "()")
            .collect()
    };
    match t {
        T::And(args) => {
            let qs = nested(args);
            if qs.is_empty() {
                String::new()
            } else {
                format!("({})", qs.join(" AND "))
            }
        }
        T::Or(args) => {
            let qs = nested(args);
            if qs.is_empty() {
                String::new()
            } else {
                format!("({})", qs.join(" OR "))
            }
        }
        T::Not(ex, Some(arg)) => {
            let q = to_query(arg);
            if q.is_empty() {
                format!("({})", to_query(ex))
            } else {
                format!("({} AND NOT ({q}))", to_query(ex))
            }
        }
        T::Not(ex, None) => format!("($fieldnames:/.*/  AND NOT ({}))", to_query(ex)),
        T::Field(path, ty, value) => format!("({}:{value})", name_of(path, ty)),
        T::Null(path, value) => format!("({}:{value})", field_name(path, "null")),
        T::FieldName(path, colon, rest) => {
            let name = if *colon {
                // the last step with the colon escaped (`_3a`)
                let mut p = path.to_vec();
                match p.last_mut() {
                    Some(l) => l.push(':'),
                    None => p.push(":".into()),
                }
                esc_path(&p)
            } else {
                esc_path(path)
            };
            format!("($fieldnames:{name}{rest})")
        }
        T::Regex(path) => {
            let mut p = path.to_vec();
            match p.last_mut() {
                Some(l) => l.push(':'),
                None => p.push(":".into()),
            }
            format!("($fieldnames:{}string)", esc_path(&p))
        }
        T::Default(v) => format!("($default:{v})"),
    }
}

/// A selector as the Lucene query of a Mango text index (`mango_selector_text:convert/1`);
/// empty for one that searches nothing.
pub fn convert(sel: &Selector) -> Result<String, Error> {
    Ok(to_query(&convert_sel(&[], sel)?))
}

/// A field name as given in index definitions: steps joined by dots, a dot within a step
/// as `\.`.
fn raw_name(path: &[String]) -> String {
    path.iter().map(|p| p.replace('.', "\\.")).collect::<Vec<_>>().join(".")
}

/// The fields a selector searches (`mango_idx_text:indexable_fields/1`), as `name:type`.
pub fn indexable_fields(sel: &Selector) -> Result<Vec<String>, Error> {
    fn walk(t: &T, acc: &mut Vec<String>) {
        match t {
            T::And(args) => args.iter().for_each(|a| walk(a, acc)),
            T::Or(args) => match args.as_slice() {
                // a value or an item of an array of them: the array form need not be indexed
                [T::Field(..), T::Field(p1, _, _)] if p1.iter().any(|s| s == "[]") => walk(&args[0], acc),
                _ => args.iter().for_each(|a| walk(a, acc)),
            },
            T::Not(ex, Some(arg)) => {
                walk(ex, acc);
                walk(arg, acc);
            }
            T::Not(_, None) => acc.clear(),
            T::Field(_, Ty::Length, _) => {}
            T::Field(path, Ty::Of(t), _) => acc.push(format!("{}:{t}", raw_name(path))),
            T::FieldName(..) | T::Null(..) => {}
            T::Regex(path) => acc.push(format!("{}:string", raw_name(path))),
            T::Default(_) => acc.push("$default".into()),
        }
    }
    let t = convert_sel(&[], sel)?;
    let mut acc = Vec::new();
    walk(&t, &mut acc);
    let mut seen = std::collections::HashSet::new();
    acc.retain(|x| seen.insert(x.clone()));
    Ok(acc)
}

/// A text index's sort field (`append_sort_type`): `field:string` and `field:number` as
/// they are, else the type the selector compares the field with.
pub fn sort_field(raw: &str, sel: &Selector) -> Result<String, Error> {
    let esc = escape_user(raw);
    if esc.ends_with("_3astring") {
        return Ok(format!("{esc}<string>"));
    }
    if esc.ends_with("_3anumber") {
        return Ok(format!("{esc}<number>"));
    }
    let path = lounge_mango::split_field(raw);
    let mut types = Vec::new();
    fn walk(s: &Selector, path: &[String], out: &mut Vec<&'static str>) {
        match s {
            Selector::And(l) | Selector::Or(l) | Selector::Nor(l) => l.iter().for_each(|x| walk(x, path, out)),
            Selector::Not(x) => walk(x, path, out),
            Selector::Field(p, c) if p == path => cond_types(c, out),
            Selector::Field(..) => {}
        }
    }
    fn cond_types(c: &Cond, out: &mut Vec<&'static str>) {
        match c {
            Cond::And(cs) => cs.iter().for_each(|x| cond_types(x, out)),
            Cond::Eq(v) | Cond::Ne(v) | Cond::Gt(v) | Cond::Gte(v) | Cond::Lt(v) | Cond::Lte(v) => match v {
                JValue::Str(_) => out.push("str"),
                JValue::Int(_) | JValue::UInt(_) | JValue::Float(_) | JValue::BigNum(_) => out.push("num"),
                _ => {}
            },
            _ => {}
        }
    }
    walk(sel, &path, &mut types);
    types.sort();
    types.dedup();
    match types.as_slice() {
        ["str"] => Ok(format!("{esc}_3astring<string>")),
        ["num"] => Ok(format!("{esc}_3anumber<number>")),
        _ => Err(Error::BadRequest(format!(
            "text_sort_error: Unspecified or ambiguous sort type. Try appending :number or :string to the sort field. {raw}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sel(s: &str) -> Selector {
        let v: serde_json::Value = serde_json::from_str(s).unwrap();
        Selector::parse(&JValue::from(v)).unwrap()
    }

    #[test]
    fn queries() {
        assert_eq!(convert(&sel(r#"{"field": 42}"#)).unwrap(), "(field_3anumber:42)");
        assert_eq!(
            convert(&sel(r#"{"field": "value"}"#)).unwrap(),
            "(field_3astring:\"value\")"
        );
        assert_eq!(convert(&sel(r#"{"field": null}"#)).unwrap(), "(field_3anull:true)");
        assert_eq!(
            convert(&sel(r#"{"a": {"b": "x y"}}"#)).unwrap(),
            "(a.b_3astring:\"x\\ y\")"
        );
        assert_eq!(
            convert(&sel(r#"{"field": [1, 2]}"#)).unwrap(),
            "((field._5b_5d_3alength:2) AND (field._5b_5d_3anumber:1) AND (field._5b_5d_3anumber:2))"
        );
        assert_eq!(
            convert(&sel(r#"{"age": {"$lt": 42}}"#)).unwrap(),
            "(age_3anumber:[* TO 42})"
        );
        assert_eq!(
            convert(&sel(r#"{"age": {"$exists": true}}"#)).unwrap(),
            "(($fieldnames:age_3a*) OR ($fieldnames:age.*))"
        );
        assert_eq!(convert(&sel(r#"{"$text": "hello"}"#)).unwrap(), "($default:\"hello\")");
        assert_eq!(
            indexable_fields(&sel(r#"{"name": "x", "age": {"$gt": 3}, "$text": "y"}"#)).unwrap(),
            ["name:string", "age:number", "$default"]
        );
        assert_eq!(
            sort_field("age", &sel(r#"{"age": {"$gt": 3}}"#)).unwrap(),
            "age_3anumber<number>"
        );
        assert_eq!(
            sort_field("name:string", &sel(r#"{}"#)).unwrap(),
            "name_3astring<string>"
        );
        assert!(sort_field("x", &sel(r#"{}"#)).is_err());
    }

    #[test]
    fn jdata_payloads_left_out() {
        let def = MangoDef::from_json(&Object::new()).unwrap();
        let v: serde_json::Value = serde_json::from_str(
            r#"{"_id": "a", "img": {"_ArrayType_": "uint8", "_ArraySize_": [2, 2], "_ArrayZipType_": "zlib", "_ArrayZipData_": "eJxjYGBgAAAABAAB"}}"#,
        )
        .unwrap();
        let names: Vec<String> = def
            .entries(&JValue::from(v), Flavor::Search)
            .iter()
            .filter(|e| e.name() != "$fieldnames" && e.name() != "$default")
            .map(|e| e.name().to_string())
            .collect();
        assert!(names.iter().all(|n| !n.contains("ArrayZipData")), "{names:?}");
        assert!(names.iter().any(|n| n.contains("ArrayType")));
    }

    #[test]
    fn indexing() {
        let def = MangoDef::from_json(&Object::new()).unwrap();
        let v: serde_json::Value =
            serde_json::from_str(r#"{"_id": "a", "n": 1, "t": ["x", true], "o": {"k.1": null}}"#).unwrap();
        let es = def.entries(&JValue::from(v), Flavor::Search);
        let names: Vec<String> = es
            .iter()
            .filter(|e| e.name() != "$fieldnames")
            .map(|e| e.name().to_string())
            .collect();
        assert_eq!(
            names,
            [
                "_5fid_3astring",
                "n_3anumber",
                "t._5b_5d_3alength",
                "t._5b_5d_3astring",
                "t._5b_5d_3aboolean",
                "o.k_2e1_3anull",
                "$default",
                "$default"
            ]
        );
    }
}
