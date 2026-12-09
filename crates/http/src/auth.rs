//! Authentication: Basic credentials and CouchDB's cookie sessions (`couch_httpd_auth`), for
//! the server admins.
//!
//! A session cookie is `AuthSession=` + base64url(`name:HEXTIME:` + HMAC-SHA256(secret,
//! `name:HEXTIME`)), as CouchDB makes it (it signs with its own secret, so cookies do not move
//! between servers), valid for 600 seconds.

use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::{header, HeaderValue, Method};
use axum::response::Response;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use hmac::{Hmac, Mac};
use lounge_jvalue::JValue;
use sha2::Sha256;

use crate::util::{json, obj, s, ApiError, Req};
use crate::Couch;

/// `[chttpd_auth] timeout`.
const SESSION_SECONDS: u64 = 600;

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

fn sign(secret: &str, data: &str) -> Vec<u8> {
    let mut m = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC takes any key");
    m.update(data.as_bytes());
    m.finalize().into_bytes().to_vec()
}

fn make_cookie(couch: &Couch, name: &str, time: u64) -> String {
    let data = format!("{name}:{time:X}");
    let mut raw = format!("{data}:").into_bytes();
    raw.extend(sign(&couch.secret, &data));
    URL_SAFE_NO_PAD.encode(raw)
}

/// The admin a session cookie stands for, if it is genuine and current.
fn check_cookie(couch: &Couch, cookie: &str) -> Option<String> {
    let raw = URL_SAFE_NO_PAD.decode(cookie.trim_end_matches('=')).ok()?;
    let first = raw.iter().position(|&b| b == b':')?;
    let second = first + 1 + raw[first + 1..].iter().position(|&b| b == b':')?;
    let name = std::str::from_utf8(&raw[..first]).ok()?;
    let time_hex = std::str::from_utf8(&raw[first + 1..second]).ok()?;
    let time = u64::from_str_radix(time_hex, 16).ok()?;
    let mut m = Hmac::<Sha256>::new_from_slice(couch.secret.as_bytes()).ok()?;
    m.update(&raw[..second]);
    m.verify_slice(&raw[second + 1..]).ok()?;
    let fresh = time + SESSION_SECONDS > now() && time <= now() + 60;
    let admin = couch.config.admins.iter().any(|(n, _)| n == name);
    (fresh && admin).then(|| name.to_string())
}

fn is_admin(couch: &Couch, name: &str, pass: &str) -> bool {
    couch.config.admins.iter().any(|(n, p)| n == name && p == pass)
}

fn incorrect() -> ApiError {
    ApiError::new(401, "unauthorized", "Name or password is incorrect.")
}

/// Who a request is: an admin's name, `""` for everyone in admin party, `None` for anonymous.
/// Bad Basic credentials are an error; a stale or forged cookie just makes the request
/// anonymous, as in CouchDB. Anonymous requests only reach `/`, `/_up` and `/_session`.
pub fn authenticate(couch: &Couch, req: &Req) -> Result<Option<String>, ApiError> {
    if couch.config.admins.is_empty() {
        return Ok(Some(String::new()));
    }
    let mut user = None;
    if let Some(h) = req.header("authorization") {
        let creds = h
            .strip_prefix("Basic ")
            .and_then(|b| STANDARD.decode(b.trim()).ok())
            .and_then(|b| String::from_utf8(b).ok())
            .ok_or_else(incorrect)?;
        let (name, pass) = creds.split_once(':').unwrap_or((&creds, ""));
        if !is_admin(couch, name, pass) {
            return Err(incorrect());
        }
        user = Some(name.to_string());
    } else if let Some(c) = req.header("cookie") {
        user = c
            .split(';')
            .filter_map(|kv| kv.trim().strip_prefix("AuthSession="))
            .find_map(|v| check_cookie(couch, v));
    }
    let open = req.path.is_empty() || (req.path.len() == 1 && matches!(req.path[0].as_str(), "_up" | "_session"));
    if user.is_none() && !open {
        return Err(ApiError::new(401, "unauthorized", "Authentication required."));
    }
    Ok(user)
}

fn cookie_header(value: &str, max_age: u64) -> HeaderValue {
    HeaderValue::from_str(&format!(
        "AuthSession={value}; Version=1; Path=/; Max-Age={max_age}; HttpOnly"
    ))
    .expect("cookie text is ASCII")
}

fn user_ctx(user: Option<&str>) -> JValue {
    match user {
        Some(n) => obj(vec![
            ("name", if n.is_empty() { JValue::Null } else { s(n) }),
            ("roles", JValue::Array(vec![s("_admin")])),
        ]),
        None => obj(vec![("name", JValue::Null), ("roles", JValue::Array(vec![]))]),
    }
}

/// `/_session`: GET (who am I), POST (log in, form or JSON), DELETE (log out).
pub fn session(couch: &Couch, req: &Req, user: Option<&str>) -> Result<Response, ApiError> {
    match req.method {
        Method::GET | Method::HEAD => {
            let authenticated = if req.header("cookie").is_some_and(|c| c.contains("AuthSession=")) && user.is_some() {
                "cookie"
            } else {
                "default"
            };
            Ok(json(
                200,
                &obj(vec![
                    ("ok", JValue::Bool(true)),
                    ("userCtx", user_ctx(user)),
                    (
                        "info",
                        obj(vec![
                            (
                                "authentication_handlers",
                                JValue::Array(vec![s("cookie"), s("default")]),
                            ),
                            ("authenticated", s(authenticated)),
                        ]),
                    ),
                ]),
            ))
        }
        Method::POST => {
            let form = req
                .header("content-type")
                .is_some_and(|c| c.starts_with("application/x-www-form-urlencoded"));
            let (name, pass) = if form {
                let mut name = String::new();
                let mut pass = String::new();
                for (k, v) in form_urlencoded::parse(&req.body) {
                    match &*k {
                        "name" | "username" => name = v.into_owned(),
                        "password" => pass = v.into_owned(),
                        _ => {}
                    }
                }
                (name, pass)
            } else {
                let o = req.json_object()?;
                let get = |k: &str| o.get(k).and_then(JValue::as_str).unwrap_or_default().to_string();
                (
                    if o.contains_key("name") {
                        get("name")
                    } else {
                        get("username")
                    },
                    get("password"),
                )
            };
            if !is_admin(couch, &name, &pass) {
                return Err(incorrect());
            }
            let mut r = json(
                200,
                &obj(vec![
                    ("ok", JValue::Bool(true)),
                    ("name", s(&name)),
                    ("roles", JValue::Array(vec![s("_admin")])),
                ]),
            );
            r.headers_mut().insert(
                header::SET_COOKIE,
                cookie_header(&make_cookie(couch, &name, now()), SESSION_SECONDS),
            );
            Ok(r)
        }
        Method::DELETE => {
            let mut r = json(200, &obj(vec![("ok", JValue::Bool(true))]));
            r.headers_mut().insert(header::SET_COOKIE, cookie_header("", 0));
            Ok(r)
        }
        _ => Err(ApiError::method_not_allowed("GET,HEAD,POST,DELETE")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Config;

    #[test]
    fn cookies() {
        let couch = Couch::new(Config {
            admins: vec![("adm".into(), "pass".into())],
            ..Default::default()
        })
        .unwrap();
        let c = make_cookie(&couch, "adm", now());
        assert_eq!(check_cookie(&couch, &c).as_deref(), Some("adm"));
        // expired, from the future, for a non-admin, or tampered with
        assert_eq!(
            check_cookie(&couch, &make_cookie(&couch, "adm", now() - SESSION_SECONDS - 1)),
            None
        );
        assert_eq!(check_cookie(&couch, &make_cookie(&couch, "adm", now() + 3600)), None);
        assert_eq!(check_cookie(&couch, &make_cookie(&couch, "eve", now())), None);
        let mut raw = URL_SAFE_NO_PAD.decode(&c).unwrap();
        let last = raw.len() - 1;
        raw[last] ^= 1;
        assert_eq!(check_cookie(&couch, &URL_SAFE_NO_PAD.encode(raw)), None);
        assert_eq!(check_cookie(&couch, "garbage"), None);
        // another server's secret
        let other = Couch::new(Config {
            admins: vec![("adm".into(), "pass".into())],
            ..Default::default()
        })
        .unwrap();
        assert_eq!(check_cookie(&other, &c), None);
    }
}
