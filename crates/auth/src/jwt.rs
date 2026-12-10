//! JSON Web Tokens as CouchDB checks them (`jwtf`, `jwtf_keystore`,
//! `couch_httpd_auth:jwt_authentication_handler/1`).
//!
//! A token `header.payload.signature` is checked in jwtf's order: its parts, the header (`typ`
//! when required, `alg` always: HS256/384/512, RS256/384/512, ES256/384/512), the required
//! claims (`[jwt_auth] required_claims`, `exp` by default: `iss` with a value, `iat`, `nbf`,
//! `exp`), the key (`[jwt_keys] <kty>:<kid>`, kid `_default` when the token has none; `hmac`
//! keys in base64, `rsa` and `ec` ones as PEM public keys), then the signature. The user is
//! the `sub` claim, the roles come from `[jwt_auth] roles_claim_path` or
//! `roles_claim_name` (`_couchdb.roles`).
//!
//! EC keys may be on P-256 or P-384; a JOSE signature is `r || s` over the hash the algorithm
//! names, each half as long as that hash (as jwtf writes them: ES512 on P-256 gives 64-byte
//! halves), or as the key's curve.

use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use hmac::{Hmac, Mac};
use lounge_jvalue::{JValue, Object};
use sha2::{Digest, Sha256, Sha384, Sha512};

/// Why a token is refused, as CouchDB answers: 400, 401, 404 (a `roles_claim_path` that
/// leads nowhere: `json_mismatch`), or 500 for a bad configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JwtError {
    BadRequest(String),
    Unauthorized(String),
    NotFound(String),
    Misconfigured(String),
}

fn bad(m: &str) -> JwtError {
    JwtError::BadRequest(m.into())
}

/// A required claim (`[jwt_auth] required_claims`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Check {
    Typ,
    Kid,
    Iat,
    Nbf,
    Exp,
    /// `iss`, with the value it must have (`{iss, "value"}`).
    Iss(Option<String>),
    /// `alg` and `sig` are always checked; naming them changes nothing.
    Always,
}

/// Reads `required_claims`: names (`exp, iat`) and `{name, "value"}` pairs.
pub fn parse_required_claims(text: &str) -> Result<Vec<Check>, JwtError> {
    let mis = || JwtError::Misconfigured("JWT is not configured correctly".into());
    let mut out = Vec::new();
    let mut rest = text.trim();
    while !rest.is_empty() {
        let (name, value);
        if let Some(r) = rest.strip_prefix('{') {
            let end = r.find('}').ok_or_else(mis)?;
            let (k, v) = r[..end].split_once(',').ok_or_else(mis)?;
            let v = v.trim();
            let v = v.strip_prefix('"').and_then(|v| v.strip_suffix('"')).ok_or_else(mis)?;
            name = k.trim();
            value = Some(v.to_string());
            rest = &r[end + 1..];
        } else {
            let end = rest.find(',').unwrap_or(rest.len());
            name = rest[..end].trim();
            value = None;
            rest = &rest[end..];
        }
        rest = rest.trim_start().trim_start_matches(',').trim_start();
        if name.is_empty() || !name.bytes().all(|c| c.is_ascii_lowercase()) {
            return Err(mis());
        }
        out.push(match name {
            "typ" => Check::Typ,
            "kid" => Check::Kid,
            "iat" => Check::Iat,
            "nbf" => Check::Nbf,
            "exp" => Check::Exp,
            "iss" => Check::Iss(value),
            "alg" | "sig" => Check::Always,
            _ => return Err(mis()),
        });
    }
    Ok(out)
}

/// How tokens are checked.
pub struct JwtSettings<'a> {
    pub required: Vec<Check>,
    /// `[jwt_auth] roles_claim_path`: a dotted path (`\.` for a dot in a name).
    pub roles_claim_path: Option<String>,
    /// `[jwt_auth] roles_claim_name`, used without a path.
    pub roles_claim_name: String,
    /// `[jwt_keys]` lookup: `("hmac" | "rsa" | "ec", kid)` to the configured text.
    pub key: &'a dyn Fn(&str, &str) -> Option<String>,
    /// Seconds since the epoch.
    pub now: u64,
}

/// A token's user and roles, or why it is refused.
pub fn verify(token: &str, st: &JwtSettings) -> Result<(String, Vec<String>), JwtError> {
    let parts: Vec<&str> = token.trim().split('.').collect();
    let [h64, p64, s64] = parts[..] else {
        return Err(bad("Malformed authentication token"));
    };
    let header = props(decode_json(h64)?)?;
    let has = |c: &Check| st.required.contains(c);
    match header.get("typ") {
        _ if !has(&Check::Typ) => {}
        None => return Err(bad("Missing typ header parameter")),
        Some(t) if t.as_str() == Some("JWT") => {}
        Some(_) => return Err(bad("Invalid typ header parameter")),
    }
    let alg = match header.get("alg") {
        None => return Err(bad("Missing alg header parameter")),
        Some(a) => match a.as_str() {
            Some(a @ ("HS256" | "HS384" | "HS512" | "RS256" | "RS384" | "RS512" | "ES256" | "ES384" | "ES512")) => a,
            _ => return Err(bad("Invalid alg header parameter")),
        },
    };
    let claims = props(decode_json(p64)?)?;
    for c in &st.required {
        if let Check::Iss(want) = c {
            match (claims.get("iss"), want) {
                (None, _) => return Err(bad("Missing iss claim")),
                (Some(_), None) => {}
                (Some(v), Some(w)) if v.as_str() == Some(w) => {}
                _ => return Err(bad("Invalid iss claim")),
            }
        }
    }
    if has(&Check::Iat) {
        match claims.get("iat") {
            None => return Err(bad("Missing iat claim")),
            Some(JValue::Int(_) | JValue::UInt(_)) => {}
            Some(_) => return Err(bad("Invalid iat claim")),
        }
    }
    let time = |name: &str| match claims.get(name) {
        Some(JValue::Int(n)) => Some(*n as f64),
        Some(JValue::UInt(n)) => Some(*n as f64),
        Some(JValue::Float(x)) => Some(*x),
        Some(JValue::BigNum(t)) => t.parse().ok(),
        _ => None,
    };
    if has(&Check::Nbf) {
        if !claims.contains_key("nbf") {
            return Err(bad("Missing nbf claim"));
        }
        if !time("nbf").is_some_and(|t| t < st.now as f64) {
            return Err(JwtError::Unauthorized("nbf not in past".into()));
        }
    }
    if has(&Check::Exp) {
        if !claims.contains_key("exp") {
            return Err(bad("Missing exp claim"));
        }
        if !time("exp").is_some_and(|t| t > st.now as f64) {
            return Err(JwtError::Unauthorized("exp not in future".into()));
        }
    }
    let kid = match header.get("kid") {
        None if has(&Check::Kid) => return Err(bad("Missing kid claim")),
        None => "_default".to_string(),
        Some(k) => k.as_str().map_or_else(|| k.to_json_string(), str::to_string),
    };
    let kty = match &alg[..2] {
        "HS" => "hmac",
        "RS" => "rsa",
        _ => "ec",
    };
    let key = (st.key)(kty, &kid).ok_or_else(|| bad("Unknown kid"))?;
    let sig = URL_SAFE_NO_PAD
        .decode(s64.trim_end_matches('='))
        .map_err(|_| bad("Malformed authentication token"))?;
    let message = format!("{h64}.{p64}");
    check_signature(alg, &key, message.as_bytes(), &sig)?;
    let user = match claims.get("sub") {
        Some(JValue::Str(s)) => s.to_string(),
        Some(v) => v.to_json_string(),
        None => return Err(JwtError::Unauthorized("Token missing sub claim.".into())),
    };
    Ok((user, roles(&claims, st)?))
}

fn decode_json(part: &str) -> Result<JValue, JwtError> {
    let bytes = URL_SAFE_NO_PAD
        .decode(part.trim_end_matches('='))
        .map_err(|_| bad("Malformed authentication token"))?;
    let v: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| bad("Malformed authentication token"))?;
    Ok(JValue::from(v))
}

fn props(v: JValue) -> Result<Object, JwtError> {
    match v {
        JValue::Object(o) => Ok(o),
        _ => Err(bad("Not an object")),
    }
}

/// The roles claim: a list of strings, or one comma-separated string.
fn roles(claims: &Object, st: &JwtSettings) -> Result<Vec<String>, JwtError> {
    let found = match &st.roles_claim_path {
        Some(path) => {
            let mut cur: Option<&JValue> = None;
            let mut first = true;
            for step in split_path(path) {
                let o = if first {
                    Some(claims)
                } else {
                    match cur {
                        Some(JValue::Object(o)) => Some(o),
                        _ => None,
                    }
                };
                first = false;
                cur = o.and_then(|o| o.get(step.as_str()));
            }
            // couch_util:get_nested_json_value/2
            Some(cur.cloned().ok_or_else(|| JwtError::NotFound("json_mismatch".into()))?)
        }
        None => claims.get(st.roles_claim_name.as_str()).cloned(),
    };
    match found {
        None => Ok(Vec::new()),
        Some(JValue::Array(a)) => a
            .iter()
            .map(|r| r.as_str().map(String::from).ok_or_else(|| bad("Malformed token")))
            .collect(),
        Some(JValue::Str(s)) => Ok(s
            .split(',')
            .map(|r| r.trim().to_string())
            .filter(|r| !r.is_empty())
            .collect()),
        Some(_) => Err(bad("Malformed token")),
    }
}

/// `a.b\.c` to `["a", "b.c"]`.
fn split_path(path: &str) -> Vec<String> {
    let mut out = vec![String::new()];
    let mut chars = path.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' if chars.peek() == Some(&'.') => {
                chars.next();
                out.last_mut().expect("one").push('.');
            }
            '.' => out.push(String::new()),
            c => out.last_mut().expect("one").push(c),
        }
    }
    out
}

fn digest(alg: &str, message: &[u8]) -> Vec<u8> {
    match &alg[2..] {
        "256" => Sha256::digest(message).to_vec(),
        "384" => Sha384::digest(message).to_vec(),
        _ => Sha512::digest(message).to_vec(),
    }
}

fn check_signature(alg: &str, key: &str, message: &[u8], sig: &[u8]) -> Result<(), JwtError> {
    let bad_sig = || bad("Bad signature in authentication token");
    match &alg[..2] {
        "HS" => {
            let secret = STANDARD.decode(key.trim()).map_err(|_| bad("Not a valid key"))?;
            let ok = match &alg[2..] {
                "256" => hmac_ok::<Hmac<Sha256>>(&secret, message, sig),
                "384" => hmac_ok::<Hmac<Sha384>>(&secret, message, sig),
                _ => hmac_ok::<Hmac<Sha512>>(&secret, message, sig),
            };
            ok.then_some(()).ok_or_else(|| bad("Bad HMAC in authentication token"))
        }
        "RS" => {
            use rsa::pkcs1::DecodeRsaPublicKey;
            use rsa::pkcs8::DecodePublicKey;
            let pem = pem_text(key);
            let k = rsa::RsaPublicKey::from_public_key_pem(&pem)
                .or_else(|_| rsa::RsaPublicKey::from_pkcs1_pem(&pem))
                .map_err(|_| bad("not an RSA public key"))?;
            let scheme = match &alg[2..] {
                "256" => rsa::Pkcs1v15Sign::new::<Sha256>(),
                "384" => rsa::Pkcs1v15Sign::new::<Sha384>(),
                _ => rsa::Pkcs1v15Sign::new::<Sha512>(),
            };
            k.verify(scheme, &digest(alg, message), sig).map_err(|_| bad_sig())
        }
        _ => {
            use p256::ecdsa::signature::hazmat::PrehashVerifier;
            use p256::pkcs8::DecodePublicKey;
            let pem = pem_text(key);
            let h = digest(alg, message);
            if let Ok(k) = p256::ecdsa::VerifyingKey::from_public_key_pem(&pem) {
                let rs = fixed_halves(sig, 32).ok_or_else(bad_sig)?;
                let s = p256::ecdsa::Signature::from_slice(&rs).map_err(|_| bad_sig())?;
                return k.verify_prehash(&h, &s).map_err(|_| bad_sig());
            }
            if let Ok(k) = p384::ecdsa::VerifyingKey::from_public_key_pem(&pem) {
                let rs = fixed_halves(sig, 48).ok_or_else(bad_sig)?;
                let s = p384::ecdsa::Signature::from_slice(&rs).map_err(|_| bad_sig())?;
                return k.verify_prehash(&h, &s).map_err(|_| bad_sig());
            }
            Err(bad("not an EC public key"))
        }
    }
}

/// `r || s` of any even length, as `r || s` of `n` bytes each (jwtf's `jose_to_der` splits
/// in half; the integers may be zero-padded to the algorithm's size).
fn fixed_halves(sig: &[u8], n: usize) -> Option<Vec<u8>> {
    if sig.is_empty() || !sig.len().is_multiple_of(2) {
        return None;
    }
    let (r, s) = sig.split_at(sig.len() / 2);
    let mut out = Vec::with_capacity(2 * n);
    for x in [r, s] {
        let first = x.iter().position(|&b| b != 0).unwrap_or(x.len());
        let x = &x[first..];
        if x.len() > n {
            return None;
        }
        out.extend(std::iter::repeat_n(0, n - x.len()));
        out.extend_from_slice(x);
    }
    Some(out)
}

fn hmac_ok<M: Mac + hmac::digest::KeyInit>(key: &[u8], message: &[u8], sig: &[u8]) -> bool {
    let Ok(mut m) = <M as hmac::digest::KeyInit>::new_from_slice(key) else {
        return false;
    };
    m.update(message);
    m.verify_slice(sig).is_ok()
}

/// A PEM as an ini value holds it: `\n` written out for the line breaks.
fn pem_text(key: &str) -> String {
    key.replace("\\n", "\n").trim().to_string() + "\n"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn required_claims() {
        assert_eq!(parse_required_claims("exp").unwrap(), [Check::Exp]);
        assert_eq!(parse_required_claims("").unwrap(), []);
        assert_eq!(
            parse_required_claims("exp, {iss, \"hello\"}, iat").unwrap(),
            [Check::Exp, Check::Iss(Some("hello".into())), Check::Iat]
        );
        assert!(parse_required_claims("{iss, hello}").is_err());
        assert!(parse_required_claims("bogus").is_err());
    }

    #[test]
    fn paths() {
        assert_eq!(split_path("a.b\\.c.d"), ["a", "b.c", "d"]);
        assert_eq!(split_path("_couchdb\\.roles"), ["_couchdb.roles"]);
    }
}
