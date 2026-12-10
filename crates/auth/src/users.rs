//! The `_users` database: `couch_users_db` and its validation function.

use lounge_db::{Doc, Error};
use lounge_jvalue::{JValue, Object};

use crate::password;
use crate::UserCtx;

/// The `validate_doc_update` of the `_users` database, from CouchDB.
pub const VALIDATE: &str = include_str!("users_vdu.js");

/// The users database (`[chttpd_auth] authentication_db`).
pub const DB: &str = "_users";

/// The prefix of user document ids.
pub const PREFIX: &str = "org.couchdb.user:";

/// The user a document id names.
pub fn doc_name(id: &str) -> Option<&str> {
    id.strip_prefix(PREFIX)
}

/// The fields `remove_password_fields` drops.
const PASSWORD_FIELDS: [&str; 8] = [
    "derived_key",
    "iterations",
    "password",
    "password_scheme",
    "password_sha",
    "preserve_salt",
    "pbkdf2_prf",
    "salt",
];

/// `couch_users_db:before_doc_update/3`: admins may save anything; replicated edits need an
/// admin; others may save only their own document (or sign up, anonymously). A clear-text
/// `password` is replaced by its pbkdf2 hash.
pub fn before_update(
    doc: &mut Doc,
    user: &UserCtx,
    db_admin: bool,
    replicated: bool,
    iterations: u64,
    prf: password::Prf,
) -> Result<(), Error> {
    if !db_admin {
        if replicated {
            return Err(Error::Forbidden("Only admins may replicate user documents.".into()));
        }
        if user.name.is_some() && user.name.as_deref() != doc_name(&doc.id) {
            return Err(Error::NotFound("missing"));
        }
    }
    save(doc, iterations, prf);
    Ok(())
}

/// `save_doc/1` with the pbkdf2 scheme.
fn save(doc: &mut Doc, iterations: u64, prf: password::Prf) {
    let Some(JValue::Str(pw)) = doc.body.get("password") else {
        return;
    };
    let pw = pw.to_string();
    let preserve = matches!(doc.body.get("preserve_salt"), Some(JValue::Bool(true)));
    let salt = match doc.body.get("salt") {
        Some(JValue::Str(s)) if preserve => s.to_string(),
        _ => password::random_salt(),
    };
    let mut body = Object::with_capacity(doc.body.len() + 5);
    for (k, v) in password::hash_fields(&pw, &salt, iterations, prf) {
        body.insert(k.into(), v);
    }
    for (k, v) in &doc.body {
        if !PASSWORD_FIELDS.contains(&&**k) {
            body.insert(k.clone(), v.clone());
        }
    }
    doc.body = body;
}

/// `couch_users_db:after_doc_read/2`, on a document's JSON: design documents only for admins;
/// a user's own document whole; others only their `public_fields`, or not found if none.
pub fn after_read(doc: &mut Object, user: &UserCtx, db_admin: bool, public_fields: &[String]) -> Result<(), Error> {
    let id = doc.get("_id").and_then(JValue::as_str).unwrap_or_default().to_string();
    if id.starts_with("_design/") {
        if db_admin {
            return Ok(());
        }
        return Err(Error::Forbidden(
            "Only administrators can view design docs in the users database.".into(),
        ));
    }
    if db_admin || (user.name.is_some() && user.name.as_deref() == doc_name(&id)) {
        return Ok(());
    }
    doc.retain(|k, _| public_fields.iter().any(|p| p == &**k));
    if doc.is_empty() {
        return Err(Error::NotFound("missing"));
    }
    Ok(())
}

/// A user document's roles.
pub fn roles(user: &Object) -> Vec<String> {
    user.get("roles")
        .and_then(JValue::as_array)
        .map(|a| a.iter().filter_map(|r| r.as_str().map(String::from)).collect())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::password::Prf;
    use crate::tests::{doc, user};
    use crate::DdocValidator;
    use lounge_db::Validator;

    #[test]
    fn hashes_on_save() {
        let mut d = doc(
            "org.couchdb.user:ann",
            serde_json::json!({"name": "ann", "type": "user", "roles": [], "password": "pw", "password_sha": "x"}),
        );
        before_update(&mut d, &UserCtx::default(), false, false, 7, Prf::Sha256).unwrap();
        let keys: Vec<&str> = d.body.keys().map(|k| &**k).collect();
        assert_eq!(
            keys,
            [
                "password_scheme",
                "pbkdf2_prf",
                "salt",
                "iterations",
                "derived_key",
                "name",
                "type",
                "roles"
            ]
        );
        assert!(password::verify(&d.body, "pw"));
        let salt = d.body["salt"].clone();
        // a new password, keeping the salt when asked
        d.body.insert("password".into(), JValue::Str("pw2".into()));
        d.body.insert("preserve_salt".into(), JValue::Bool(true));
        before_update(&mut d, &user("ann", &[]), false, false, 7, Prf::Sha256).unwrap();
        assert_eq!(d.body["salt"], salt);
        assert!(password::verify(&d.body, "pw2"));
        assert!(!d.body.contains_key("preserve_salt"));
        // no password: unchanged
        let mut plain = doc("org.couchdb.user:bo", serde_json::json!({"name": "bo"}));
        let before = plain.clone();
        before_update(&mut plain, &UserCtx::admin("root"), true, true, 7, Prf::Sha256).unwrap();
        assert_eq!(plain, before);
    }

    #[test]
    fn who_may_save() {
        let mut d = doc("org.couchdb.user:ann", serde_json::json!({"name": "ann"}));
        assert_eq!(
            before_update(&mut d, &user("bob", &[]), false, false, 1, Prf::Sha256)
                .unwrap_err()
                .status(),
            404
        );
        assert_eq!(
            before_update(&mut d, &user("ann", &[]), false, true, 1, Prf::Sha256)
                .unwrap_err()
                .status(),
            403
        );
        before_update(&mut d, &user("ann", &[]), false, false, 1, Prf::Sha256).unwrap();
        before_update(&mut d, &user("bob", &[]), true, true, 1, Prf::Sha256).unwrap();
    }

    #[test]
    fn reads() {
        let full: Object = JValue::from(serde_json::json!({"_id": "org.couchdb.user:ann", "name": "ann", "salt": "s"}))
            .as_object()
            .unwrap()
            .clone();
        let mut d = full.clone();
        after_read(&mut d, &user("ann", &[]), false, &[]).unwrap();
        assert_eq!(d, full);
        after_read(&mut d, &user("x", &[]), true, &[]).unwrap();
        assert_eq!(
            after_read(&mut d.clone(), &user("bob", &[]), false, &[])
                .unwrap_err()
                .status(),
            404
        );
        after_read(&mut d, &user("bob", &[]), false, &["name".into()]).unwrap();
        assert_eq!(d.len(), 1);
        let mut dd: Object = JValue::from(serde_json::json!({"_id": "_design/x"}))
            .as_object()
            .unwrap()
            .clone();
        assert_eq!(
            after_read(&mut dd, &user("bob", &[]), false, &[]).unwrap_err().status(),
            403
        );
        after_read(&mut dd, &UserCtx::admin("a"), true, &[]).unwrap();
        assert_eq!(roles(&full), Vec::<String>::new());
    }

    #[test]
    fn users_validation_function() {
        let v =
            |u: UserCtx| DdocValidator::new("_users", &[], u, JValue::Object(Object::new())).with("_users", VALIDATE);
        let anon = v(UserCtx::default());
        let good = doc(
            "org.couchdb.user:ann",
            serde_json::json!({"name": "ann", "type": "user", "roles": []}),
        );
        anon.validate(&good, None).unwrap();
        let no_type = doc("org.couchdb.user:ann", serde_json::json!({"name": "ann", "roles": []}));
        assert_eq!(
            anon.validate(&no_type, None).unwrap_err().reason(),
            "doc.type must be user"
        );
        let bad_id = doc("ann", serde_json::json!({"name": "ann", "type": "user", "roles": []}));
        assert_eq!(anon.validate(&bad_id, None).unwrap_err().status(), 403);
        // only admins grant roles
        let roles = doc(
            "org.couchdb.user:ann",
            serde_json::json!({"name": "ann", "type": "user", "roles": ["boss"]}),
        );
        assert_eq!(anon.validate(&roles, None).unwrap_err().status(), 403);
        v(UserCtx::admin("root")).validate(&roles, None).unwrap();
        // a user changes only their own document
        let bob = v(user("bob", &[]));
        assert_eq!(bob.validate(&good, Some(&good)).unwrap_err().status(), 403);
        v(user("ann", &[])).validate(&good, Some(&good)).unwrap();
    }
}
