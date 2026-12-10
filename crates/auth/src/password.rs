//! Password hashes, as `couch_passwords` makes and checks them.
//!
//! A `_users` document stores `password_scheme` and, for `pbkdf2`, `pbkdf2_prf` (`sha256`, or
//! `sha` for sha1), `iterations`, `salt` and `derived_key` (hex, the PRF's output length); for
//! the legacy `simple` scheme, `salt` and `password_sha` (hex sha1 of password + salt);
//! `simple+pbkdf2` is pbkdf2 over the `simple` hash. A salt is used as its text, as CouchDB does.

use hmac::Hmac;
use lounge_jvalue::{JValue, Object};
use sha1::{Digest, Sha1};
use sha2::{Sha224, Sha256, Sha384, Sha512};

/// CouchDB's default `[chttpd_auth] iterations`.
pub const DEFAULT_ITERATIONS: u64 = 600_000;

/// The PRFs CouchDB accepts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Prf {
    Sha256,
    Sha1,
    Sha224,
    Sha384,
    Sha512,
}

impl Prf {
    pub fn parse(s: &str) -> Option<Prf> {
        match s {
            "sha256" => Some(Prf::Sha256),
            "sha" => Some(Prf::Sha1),
            "sha224" => Some(Prf::Sha224),
            "sha384" => Some(Prf::Sha384),
            "sha512" => Some(Prf::Sha512),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Prf::Sha256 => "sha256",
            Prf::Sha1 => "sha",
            Prf::Sha224 => "sha224",
            Prf::Sha384 => "sha384",
            Prf::Sha512 => "sha512",
        }
    }
}

pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// `couch_passwords:pbkdf2/4`: the derived key, as hex, the PRF's output length.
pub fn pbkdf2(prf: Prf, password: &[u8], salt: &[u8], iterations: u32) -> String {
    macro_rules! with {
        ($h:ty, $len:expr) => {{
            let mut k = [0u8; $len];
            pbkdf2::pbkdf2::<Hmac<$h>>(password, salt, iterations.max(1), &mut k).expect("any key length");
            hex(&k)
        }};
    }
    match prf {
        Prf::Sha256 => with!(Sha256, 32),
        Prf::Sha1 => with!(Sha1, 20),
        Prf::Sha224 => with!(Sha224, 28),
        Prf::Sha384 => with!(Sha384, 48),
        Prf::Sha512 => with!(Sha512, 64),
    }
}

/// `couch_passwords:simple/2`: hex sha1 of password + salt.
pub fn simple(password: &[u8], salt: &[u8]) -> String {
    let mut h = Sha1::new();
    h.update(password);
    h.update(salt);
    hex(&h.finalize())
}

/// 32 random hex digits (`couch_uuids:random/0`).
pub fn random_salt() -> String {
    let mut b = [0u8; 16];
    getrandom::fill(&mut b).expect("the system has a random source");
    hex(&b)
}

/// Compares in time independent of where the texts differ.
pub fn same(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// The fields `couch_users_db:save_doc/1` adds for a pbkdf2 password, in its order.
pub fn hash_fields(password: &str, salt: &str, iterations: u64, prf: Prf) -> Vec<(&'static str, JValue)> {
    let key = pbkdf2(prf, password.as_bytes(), salt.as_bytes(), iterations as u32);
    vec![
        ("password_scheme", JValue::Str("pbkdf2".into())),
        ("pbkdf2_prf", JValue::Str(prf.name().into())),
        ("salt", JValue::Str(salt.into())),
        ("iterations", JValue::UInt(iterations)),
        ("derived_key", JValue::Str(key.into())),
    ]
}

fn uint(v: Option<&JValue>) -> Option<u64> {
    match v? {
        JValue::Int(i) if *i > 0 => Some(*i as u64),
        JValue::UInt(u) => Some(*u),
        _ => None,
    }
}

/// The hash a user document's scheme makes of `password`, and the one it stores; `None`
/// when the document has no usable scheme. `couch_httpd_auth:authenticate_int/3`.
pub fn hashes(user: &Object, password: &str) -> Option<(String, String)> {
    let get = |k: &str| user.get(k).and_then(JValue::as_str);
    let salt = get("salt").unwrap_or("");
    let pbkdf2_of = |pass: &[u8]| -> Option<(String, String)> {
        let prf = Prf::parse(get("pbkdf2_prf").unwrap_or("sha"))?;
        let iterations = uint(user.get("iterations")).unwrap_or(10_000);
        if iterations > u32::MAX as u64 {
            return None;
        }
        Some((
            pbkdf2(prf, pass, salt.as_bytes(), iterations as u32),
            get("derived_key")?.to_string(),
        ))
    };
    match get("password_scheme").unwrap_or("simple") {
        "simple" => Some((
            simple(password.as_bytes(), salt.as_bytes()),
            get("password_sha")?.to_string(),
        )),
        "pbkdf2" => pbkdf2_of(password.as_bytes()),
        "simple+pbkdf2" => pbkdf2_of(simple(password.as_bytes(), salt.as_bytes()).as_bytes()),
        _ => None,
    }
}

/// Whether `password` is a user document's password.
pub fn verify(user: &Object, password: &str) -> bool {
    hashes(user, password).is_some_and(|(a, b)| same(&a, &b))
}

/// A server admin's password as `[admins]` keeps it once hashed:
/// `-pbkdf2:sha256-KEY,SALT,ITERATIONS` (`couch_passwords:hash_admin_password/1`).
pub fn hash_admin(password: &str, iterations: u64) -> String {
    let salt = random_salt();
    let key = pbkdf2(Prf::Sha256, password.as_bytes(), salt.as_bytes(), iterations as u32);
    format!("-pbkdf2:sha256-{key},{salt},{iterations}")
}

/// Whether `password` matches an `[admins]` entry: hashed (`-pbkdf2:PRF-`, `-pbkdf2-` with
/// sha1, or the old `-hashed-SHA,SALT`), or plain text.
pub fn verify_admin(stored: &str, password: &str) -> bool {
    let pbkdf2_entry = |prf: Prf, rest: &str| -> bool {
        let mut parts = rest.split(',');
        let (Some(key), Some(salt), Some(iter), None) = (parts.next(), parts.next(), parts.next(), parts.next()) else {
            return false;
        };
        let Ok(iter) = iter.parse::<u32>() else {
            return false;
        };
        same(&pbkdf2(prf, password.as_bytes(), salt.as_bytes(), iter), key)
    };
    if let Some(rest) = stored.strip_prefix("-pbkdf2:") {
        let Some((prf, rest)) = rest.split_once('-') else {
            return false;
        };
        return Prf::parse(prf).is_some_and(|p| pbkdf2_entry(p, rest));
    }
    if let Some(rest) = stored.strip_prefix("-pbkdf2-") {
        return pbkdf2_entry(Prf::Sha1, rest);
    }
    if let Some(rest) = stored.strip_prefix("-hashed-") {
        let Some((sha, salt)) = rest.split_once(',') else {
            return false;
        };
        return same(&simple(password.as_bytes(), salt.as_bytes()), sha);
    }
    same(stored, password)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc6070_and_sha256_vectors() {
        // RFC 6070
        assert_eq!(
            pbkdf2(Prf::Sha1, b"password", b"salt", 1),
            "0c60c80f961f0e71f3a9b524af6012062fe037a6"
        );
        assert_eq!(
            pbkdf2(Prf::Sha1, b"password", b"salt", 2),
            "ea6c014dc72d6f8ccd1ed92ace1d41f0d8de8957"
        );
        // the common PBKDF2-HMAC-SHA256 vector
        assert_eq!(
            pbkdf2(Prf::Sha256, b"password", b"salt", 1),
            "120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b"
        );
        assert_eq!(simple(b"abc", b""), "a9993e364706816aba3e25717850c26c9cd0d89d");
    }

    fn obj(v: serde_json::Value) -> Object {
        JValue::from(v).as_object().unwrap().clone()
    }

    #[test]
    fn prfs() {
        // RFC 6070-style vectors (password "password", salt "salt", one iteration)
        let k = |prf| pbkdf2(prf, b"password", b"salt", 1);
        assert_eq!(k(Prf::Sha1), "0c60c80f961f0e71f3a9b524af6012062fe037a6");
        assert_eq!(
            k(Prf::Sha512),
            "867f70cf1ade02cff3752599a3a53dc4af34c7a669815ae5d513554e1c8cf252c02d470a285a0501bad999bfe943c08f050235d7d68b1da55e63f73b60a57fce"
        );
        for prf in [Prf::Sha1, Prf::Sha224, Prf::Sha256, Prf::Sha384, Prf::Sha512] {
            assert_eq!(Prf::parse(prf.name()), Some(prf));
        }
        assert_eq!(k(Prf::Sha384).len(), 96);
        assert_eq!(k(Prf::Sha224).len(), 56);
    }

    #[test]
    fn verify_schemes() {
        let salt = random_salt();
        assert_eq!(salt.len(), 32);
        assert_ne!(salt, random_salt());
        let mut u = Object::new();
        for (k, v) in hash_fields("secret", &salt, 10, Prf::Sha256) {
            u.insert(k.into(), v);
        }
        assert!(verify(&u, "secret"));
        assert!(!verify(&u, "Secret"));
        // CouchDB's own: pbkdf2 sha1 with 10 iterations, from its test suite
        let couch = obj(serde_json::json!({
            "password_scheme": "pbkdf2", "iterations": 10,
            "salt": "1112283cf988a34f124200a050d308a1",
            "derived_key": pbkdf2(Prf::Sha1, b"p", b"1112283cf988a34f124200a050d308a1", 10),
        }));
        assert!(verify(&couch, "p"));
        let legacy = obj(serde_json::json!({"salt": "s", "password_sha": simple(b"pw", b"s")}));
        assert!(verify(&legacy, "pw"));
        assert!(!verify(&legacy, "px"));
        let both = obj(serde_json::json!({
            "password_scheme": "simple+pbkdf2", "pbkdf2_prf": "sha256", "iterations": 3, "salt": "s",
            "derived_key": pbkdf2(Prf::Sha256, simple(b"pw", b"s").as_bytes(), b"s", 3),
        }));
        assert!(verify(&both, "pw"));
        for bad in [
            serde_json::json!({"password_scheme": "rot13"}),
            serde_json::json!({"password_scheme": "pbkdf2", "pbkdf2_prf": "md5", "derived_key": "x"}),
            serde_json::json!({"password_scheme": "pbkdf2"}),
            serde_json::json!({"password_scheme": "pbkdf2", "iterations": 1e12, "derived_key": "x"}),
            serde_json::json!({"salt": "s"}),
        ] {
            assert!(!verify(&obj(bad), "pw"));
        }
    }

    #[test]
    fn admin_entries() {
        let h = hash_admin("pw", 5);
        assert!(h.starts_with("-pbkdf2:sha256-"));
        assert!(verify_admin(&h, "pw"));
        assert!(!verify_admin(&h, "px"));
        let sha1 = format!("-pbkdf2-{},salt,4", pbkdf2(Prf::Sha1, b"pw", b"salt", 4));
        assert!(verify_admin(&sha1, "pw"));
        let hashed = format!("-hashed-{},salt", simple(b"pw", b"salt"));
        assert!(verify_admin(&hashed, "pw"));
        assert!(verify_admin("pw", "pw"));
        assert!(!verify_admin("pw", "p"));
        for bad in [
            "-pbkdf2:md5-a,b,1",
            "-pbkdf2:sha256",
            "-pbkdf2-a,b",
            "-pbkdf2-a,b,x",
            "-hashed-abc",
        ] {
            assert!(!verify_admin(bad, "pw"));
        }
        assert_eq!(Prf::Sha1.name(), "sha");
        assert_eq!(Prf::Sha256.name(), "sha256");
    }
}
