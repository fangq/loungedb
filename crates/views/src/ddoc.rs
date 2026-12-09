//! The checks a design document gets when it is written (`couch_mrview:validate/2`): the
//! types of its known fields (`validate_ddoc_fields/1`), a map function in every view, and
//! reduce names CouchDB knows.

use lounge_jvalue::{JValue, Object};

use crate::{Error, Reduce};

#[derive(Clone, Copy, PartialEq)]
enum Ty {
    Object,
    String,
    Array,
    Boolean,
}

impl Ty {
    fn name(self) -> &'static str {
        match self {
            Ty::Object => "object",
            Ty::String => "string",
            Ty::Array => "array",
            Ty::Boolean => "boolean",
        }
    }

    fn holds(self, v: &JValue) -> bool {
        matches!(
            (self, v),
            (Ty::Object, JValue::Object(_))
                | (Ty::String, JValue::Str(_))
                | (Ty::Array, JValue::Array(_) | JValue::NdArray(_))
                | (Ty::Boolean, JValue::Bool(_))
        )
    }
}

/// One step of a field path: a member name, or every member.
#[derive(Clone, Copy)]
enum Key {
    Named(&'static str),
    Any,
}

type Step = (Key, &'static [Ty]);

/// Checks one path; on failure the path that failed and the types it should have.
fn check(v: Option<&JValue>, path: &[Step], at: &mut Vec<String>) -> Result<(), (Vec<String>, &'static [Ty])> {
    let (Some(JValue::Object(o)), Some(&(key, types))) = (v, path.first()) else {
        return Ok(());
    };
    let keys: Vec<&str> = match key {
        Key::Named(k) => vec![k],
        Key::Any => o.keys().map(|k| &**k).collect(),
    };
    for k in keys {
        let field = o.get(k);
        at.push(k.to_string());
        if let Some(f) = field {
            if !types.iter().any(|t| t.holds(f)) {
                return Err((at.clone(), types));
            }
        }
        check(field, &path[1..], at)?;
        at.pop();
    }
    Ok(())
}

/// `couch_mrview:validate/2` without compiling the functions.
pub fn validate_ddoc(ddoc: &Object) -> Result<(), Error> {
    use Key::{Any, Named as N};
    let map_type: &'static [Ty] = if ddoc.get("language").and_then(JValue::as_str) == Some("query") {
        &[Ty::Object]
    } else {
        &[Ty::String]
    };
    const OBJ: &[Ty] = &[Ty::Object];
    const OBJ_STR: &[Ty] = &[Ty::Object, Ty::String];
    let paths: Vec<Vec<Step>> = vec![
        vec![(N("filters"), OBJ), (Any, OBJ_STR)],
        vec![(N("language"), &[Ty::String])],
        vec![(N("lists"), OBJ), (Any, OBJ_STR)],
        vec![(N("options"), OBJ)],
        vec![(N("options"), OBJ), (N("include_design"), &[Ty::Boolean])],
        vec![(N("options"), OBJ), (N("local_seq"), &[Ty::Boolean])],
        vec![(N("options"), OBJ), (N("partitioned"), &[Ty::Boolean])],
        vec![(N("rewrites"), &[Ty::String, Ty::Array])],
        vec![(N("shows"), OBJ), (Any, OBJ_STR)],
        vec![(N("updates"), OBJ), (Any, OBJ_STR)],
        vec![(N("validate_doc_update"), &[Ty::String, Ty::Object])],
        vec![(N("views"), OBJ), (N("lib"), OBJ)],
        vec![(N("views"), OBJ), (Any, OBJ), (N("map"), map_type)],
        vec![(N("views"), OBJ), (Any, OBJ), (N("reduce"), &[Ty::String])],
    ];
    let root = JValue::Object(ddoc.clone());
    for p in &paths {
        if let Err((at, types)) = check(Some(&root), p, &mut Vec::new()) {
            let names: Vec<&str> = types.iter().map(|t| t.name()).collect();
            return Err(Error::InvalidDdoc(format!(
                "`{}` field must have {} type",
                at.join("."),
                names.join(" or ")
            )));
        }
    }
    if let Some(JValue::Object(views)) = ddoc.get("views") {
        for (name, v) in views {
            if &**name == "lib" {
                continue;
            }
            let Some(v) = v.as_object() else { continue };
            if !v.contains_key("map") {
                return Err(Error::InvalidDdoc(format!("View `{name}` must contain map function")));
            }
            if let Some(JValue::Str(r)) = v.get("reduce") {
                Reduce::from_source(r)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(t: &str) -> Object {
        match JValue::from(serde_json::from_str::<serde_json::Value>(t).unwrap()) {
            JValue::Object(o) => o,
            _ => unreachable!(),
        }
    }

    fn reason(t: &str) -> String {
        match validate_ddoc(&d(t)) {
            Err(Error::InvalidDdoc(m)) => m,
            other => panic!("{t}: {other:?}"),
        }
    }

    #[test]
    fn field_types() {
        assert!(validate_ddoc(&d(
            r#"{"views":{"v":{"map":"function(d){}","reduce":"_count"},"lib":{"x":"1"}}}"#
        ))
        .is_ok());
        assert!(validate_ddoc(&d(r#"{"language":"query","views":{"v":{"map":{}}}}"#)).is_ok());
        assert_eq!(reason(r#"{"views":{"v":3}}"#), "`views.v` field must have object type");
        assert_eq!(
            reason(r#"{"views":{"v":{"map":3}}}"#),
            "`views.v.map` field must have string type"
        );
        assert_eq!(
            reason(r#"{"views":{"v":{"map":"f","reduce":3}}}"#),
            "`views.v.reduce` field must have string type"
        );
        assert_eq!(
            reason(r#"{"filters":{"f":1}}"#),
            "`filters.f` field must have object or string type"
        );
        assert_eq!(
            reason(r#"{"rewrites":1}"#),
            "`rewrites` field must have string or array type"
        );
        assert_eq!(
            reason(r#"{"options":{"local_seq":"yes"}}"#),
            "`options.local_seq` field must have boolean type"
        );
        assert_eq!(reason(r#"{"views":{"v":{}}}"#), "View `v` must contain map function");
        assert_eq!(
            reason(r#"{"views":{"v":{"map":"f","reduce":"_nope"}}}"#),
            "`_nope` is not a supported reduce function."
        );
    }
}
