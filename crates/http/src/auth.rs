//! Authentication: Basic credentials and CouchDB's cookie sessions (`couch_httpd_auth`), for
//! server admins (`[admins]`, plain or hashed) and the users of the `_users` database.
//!
//! A session cookie is `AuthSession=` + base64url(`name:HEXTIME:` + HMAC-SHA256(secret +
//! the user's salt, `name:HEXTIME`)), as CouchDB makes it (with its own secret, so cookies
//! do not move between servers; a new password with a new salt ends the sessions), valid
//! for 600 seconds.
//!
//! The handlers run in the order `[chttpd] authentication_handlers` gives (`cookie, default`
//! by default; also `proxy` and `jwt`), the first that knows the request deciding.
//! - `proxy`: a trusted proxy's `X-Auth-CouchDB-UserName` and `-Roles` (the header names in
//!   `[chttpd_auth] x_auth_*`); with `proxy_use_secret`, `X-Auth-CouchDB-Token` must be the
//!   hex HMAC (SHA-256 or SHA-1) of the name with `[chttpd_auth] secret`.
//! - `jwt`: `Authorization: Bearer`, checked by [`lounge_auth::jwt`] against `[jwt_keys]`
//!   and `[jwt_auth]`.

use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::{header, HeaderValue, Method};
use axum::response::Response;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use hmac::{Hmac, Mac};
use lounge_auth::{password, users, UserCtx};
use lounge_jvalue::{JValue, Object};
use sha2::{Digest, Sha256};

use crate::util::{json, obj, s, ApiError, Req};
use crate::Couch;

/// `[chttpd_auth] timeout`.
const SESSION_SECONDS: u64 = 600;

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

fn mac(couch: &Couch, salt: &str) -> Hmac<Sha256> {
    let key = format!("{}{salt}", couch.secret);
    Hmac::<Sha256>::new_from_slice(key.as_bytes()).expect("HMAC takes any key")
}

fn make_cookie(couch: &Couch, name: &str, salt: &str, time: u64) -> String {
    let data = format!("{name}:{time:X}");
    let mut m = mac(couch, salt);
    m.update(data.as_bytes());
    let mut raw = format!("{data}:").into_bytes();
    raw.extend(m.finalize().into_bytes());
    URL_SAFE_NO_PAD.encode(raw)
}

/// Someone the server knows: their context and the salt their cookies are signed with.
struct Known {
    user: UserCtx,
    salt: String,
    /// The stored hash, for the password cache.
    stored: String,
    /// `None`: an admin; else the user document.
    doc: Option<Object>,
}

/// A user document from the authentication database, if there is one.
fn user_doc(couch: &Couch, name: &str) -> Option<Object> {
    let h = couch.get_db(&couch.users_db()).ok()?;
    // an authentication database gets its validation function once it is used
    couch.ensure_auth_ddoc(&h);
    let doc = h.db.get_doc(&format!("{}{name}", users::PREFIX), None).ok()?;
    if doc.deleted {
        return None;
    }
    Some(doc.body)
}

/// The admin or user named, as the server knows them now.
fn lookup(couch: &Couch, name: &str) -> Option<Known> {
    if let Some(stored) = crate::node::admin_entry(couch, name) {
        let stored = &stored;
        let salt = match stored.strip_prefix("-pbkdf2") {
            Some(rest) => rest.split(',').nth(1).unwrap_or_default().to_string(),
            None => String::new(),
        };
        return Some(Known {
            user: UserCtx::admin(name),
            salt,
            stored: stored.clone(),
            doc: None,
        });
    }
    let doc = user_doc(couch, name)?;
    let get = |k: &str| doc.get(k).and_then(JValue::as_str).unwrap_or_default().to_string();
    Some(Known {
        user: UserCtx {
            name: Some(name.to_string()),
            roles: users::roles(&doc),
        },
        salt: get("salt"),
        stored: format!("{}{}", get("derived_key"), get("password_sha")),
        doc: Some(doc),
    })
}

/// Checks a password, remembering ones already checked against the same stored hash.
fn check_password(couch: &Couch, name: &str, pass: &str) -> Option<Known> {
    let k = lookup(couch, name)?;
    let digest: [u8; 32] = Sha256::digest(pass.as_bytes()).into();
    let cached = couch
        .pw_cache
        .lock()
        .expect("cache lock")
        .get(name)
        .is_some_and(|(stored, d)| *stored == k.stored && *d == digest);
    if !cached {
        let ok = match &k.doc {
            None => password::verify_admin(&k.stored, pass),
            Some(doc) => password::verify(doc, pass),
        };
        if !ok {
            return None;
        }
        let mut cache = couch.pw_cache.lock().expect("cache lock");
        if cache.len() > 10_000 {
            cache.clear();
        }
        cache.insert(name.to_string(), (k.stored.clone(), digest));
    }
    Some(k)
}

/// The user a session cookie stands for, if it is genuine and current.
fn check_cookie(couch: &Couch, cookie: &str) -> Option<Known> {
    let raw = URL_SAFE_NO_PAD.decode(cookie.trim_end_matches('=')).ok()?;
    let first = raw.iter().position(|&b| b == b':')?;
    let second = first + 1 + raw[first + 1..].iter().position(|&b| b == b':')?;
    let name = std::str::from_utf8(&raw[..first]).ok()?;
    let time_hex = std::str::from_utf8(&raw[first + 1..second]).ok()?;
    let time = u64::from_str_radix(time_hex, 16).ok()?;
    if !(time + SESSION_SECONDS > now() && time <= now() + 60) {
        return None;
    }
    let k = lookup(couch, name)?;
    let mut m = mac(couch, &k.salt);
    m.update(&raw[..second]);
    m.verify_slice(&raw[second + 1..]).ok()?;
    Some(k)
}

fn incorrect() -> ApiError {
    ApiError::new(401, "unauthorized", "Name or password is incorrect.")
}

/// How a request was authenticated, for `/_session`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Via {
    Default,
    Cookie,
    Proxy,
    Jwt,
}

impl Via {
    fn name(self) -> &'static str {
        match self {
            Via::Default => "default",
            Via::Cookie => "cookie",
            Via::Proxy => "proxy",
            Via::Jwt => "jwt",
        }
    }
}

/// `[chttpd] authentication_handlers`, as names (the old `{chttpd_auth, x}` forms too;
/// unknown ones are left out, as `chttpd:authentication_handler_map/1` does).
fn handlers(couch: &Couch) -> Vec<&'static str> {
    let text =
        crate::node::setting(couch, "chttpd", "authentication_handlers").unwrap_or_else(|| "cookie, default".into());
    let mut out = Vec::new();
    let mut rest = text.as_str();
    while !rest.trim().is_empty() {
        let r = rest.trim_start().trim_start_matches(',').trim_start();
        let (item, next) = if r.starts_with('{') {
            let end = r.find('}').map_or(r.len(), |i| i + 1);
            (&r[..end], &r[end..])
        } else {
            let end = r.find(',').unwrap_or(r.len());
            (&r[..end], &r[end..])
        };
        let compact: String = item.chars().filter(|c| !c.is_whitespace()).collect();
        let name = match compact.as_str() {
            "cookie" | "{chttpd_auth,cookie_authentication_handler}" => Some("cookie"),
            "default" | "{chttpd_auth,default_authentication_handler}" => Some("default"),
            "proxy" | "{chttpd_auth,proxy_authentication_handler}" => Some("proxy"),
            "jwt" | "{chttpd_auth,jwt_authentication_handler}" => Some("jwt"),
            _ => None,
        };
        if let Some(n) = name {
            if !out.contains(&n) {
                out.push(n);
            }
        }
        rest = next;
    }
    out
}

/// `couch_httpd_auth:proxy_auth_user/1`.
fn proxy_user(couch: &Couch, req: &Req) -> Option<UserCtx> {
    let conf = |k: &str, d: &str| crate::node::setting(couch, "chttpd_auth", k).unwrap_or_else(|| d.into());
    let name = req.header(&conf("x_auth_username", "X-Auth-CouchDB-UserName").to_ascii_lowercase())?;
    let roles = req
        .header(&conf("x_auth_roles", "X-Auth-CouchDB-Roles").to_ascii_lowercase())
        .map(|r| {
            r.split(',')
                .map(|x| x.trim().to_string())
                .filter(|x| !x.is_empty())
                .collect()
        })
        .unwrap_or_default();
    if conf("proxy_use_secret", "false") == "true" {
        let secret = crate::node::setting(couch, "chttpd_auth", "secret")?;
        let token = req.header(&conf("x_auth_token", "X-Auth-CouchDB-Token").to_ascii_lowercase())?;
        let token = decode_hex(token.trim())?;
        let ok = match token.len() {
            32 => {
                let mut m = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).ok()?;
                m.update(name.as_bytes());
                m.verify_slice(&token).is_ok()
            }
            20 => {
                let mut m = Hmac::<sha1::Sha1>::new_from_slice(secret.as_bytes()).ok()?;
                m.update(name.as_bytes());
                m.verify_slice(&token).is_ok()
            }
            _ => false,
        };
        if !ok {
            return None;
        }
    }
    Some(UserCtx {
        name: Some(name.to_string()),
        roles,
    })
}

fn decode_hex(t: &str) -> Option<Vec<u8>> {
    if !t.len().is_multiple_of(2) {
        return None;
    }
    (0..t.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(t.get(i..i + 2)?, 16).ok())
        .collect()
}

/// `couch_httpd_auth:jwt_authentication_handler/1`: `None` without a bearer token.
fn jwt_user(couch: &Couch, req: &Req) -> Option<Result<UserCtx, ApiError>> {
    let token = req.header("authorization")?.strip_prefix("Bearer ")?;
    let get = |k: &str| crate::node::setting(couch, "jwt_auth", k);
    let to_api = |e: lounge_auth::jwt::JwtError| match e {
        lounge_auth::jwt::JwtError::BadRequest(m) => ApiError::bad_request(m),
        lounge_auth::jwt::JwtError::Unauthorized(m) => ApiError::new(401, "unauthorized", m),
        lounge_auth::jwt::JwtError::NotFound(m) => ApiError::not_found(m),
        lounge_auth::jwt::JwtError::Misconfigured(m) => ApiError::new(500, "misconfigured_server", m),
    };
    let required =
        match lounge_auth::jwt::parse_required_claims(&get("required_claims").unwrap_or_else(|| "exp".into())) {
            Ok(r) => r,
            Err(e) => return Some(Err(to_api(e))),
        };
    let key = |kty: &str, kid: &str| crate::node::setting(couch, "jwt_keys", &format!("{kty}:{kid}"));
    let st = lounge_auth::jwt::JwtSettings {
        required,
        roles_claim_path: get("roles_claim_path"),
        roles_claim_name: get("roles_claim_name").unwrap_or_else(|| "_couchdb.roles".into()),
        key: &key,
        now: now(),
    };
    Some(
        lounge_auth::jwt::verify(token, &st)
            .map(|(name, roles)| UserCtx {
                name: Some(name),
                roles,
            })
            .map_err(to_api),
    )
}

/// Who a request is: in admin party everyone is an admin; otherwise Basic credentials
/// (wrong ones are an error) or a session cookie (a stale or forged one just leaves the
/// request anonymous, as in CouchDB), else anonymous.
pub fn authenticate(couch: &Couch, req: &Req) -> Result<(UserCtx, Via), ApiError> {
    if !crate::node::has_admins(couch) {
        return Ok((UserCtx::admin(""), Via::Default));
    }
    let mut found = (UserCtx::default(), Via::Default);
    for handler in handlers(couch) {
        if let Some(f) = run_handler(couch, req, handler)? {
            found = f;
            break;
        }
    }
    let open = req.path.is_empty() || (req.path.len() == 1 && matches!(req.path[0].as_str(), "_up" | "_session"));
    if couch.config.require_valid_user && found.0.name.is_none() && !open {
        return Err(ApiError::new(401, "unauthorized", "Authentication required."));
    }
    Ok(found)
}

/// One handler: who the request is by it, or `None` to try the next.
fn run_handler(couch: &Couch, req: &Req, handler: &str) -> Result<Option<(UserCtx, Via)>, ApiError> {
    match handler {
        "cookie" => Ok(req
            .header("cookie")
            .and_then(|c| {
                c.split(';')
                    .filter_map(|kv| kv.trim().strip_prefix("AuthSession="))
                    .find_map(|v| check_cookie(couch, v))
            })
            .map(|k| (k.user, Via::Cookie))),
        "proxy" => Ok(proxy_user(couch, req).map(|u| (u, Via::Proxy))),
        "jwt" => jwt_user(couch, req).transpose().map(|u| u.map(|u| (u, Via::Jwt))),
        _ => basic_user(couch, req).map(|u| u.map(|u| (u, Via::Default))),
    }
}

/// `default`: Basic credentials, wrong ones an error.
fn basic_user(couch: &Couch, req: &Req) -> Result<Option<UserCtx>, ApiError> {
    if let Some(h) = req.header("authorization").filter(|h| h.starts_with("Basic ")) {
        let creds = STANDARD
            .decode(h["Basic ".len()..].trim())
            .ok()
            .and_then(|b| String::from_utf8(b).ok())
            .ok_or_else(incorrect)?;
        let (name, pass) = creds.split_once(':').unwrap_or((&creds, ""));
        // keyed by name and salt, as couch_auth_lockout is (a new password starts afresh)
        let key = format!("{name}\0{}", lookup(couch, name).map(|k| k.salt).unwrap_or_default());
        lockout_check(couch, &key)?;
        return match check_password(couch, name, pass) {
            Some(k) => Ok(Some(k.user)),
            None => {
                lockout_count(couch, &key);
                Err(incorrect())
            }
        };
    }
    Ok(None)
}

/// `couch_auth_lockout`: `[chttpd_auth_lockout] mode` (enforce, warn or off), `threshold`
/// failures (5) within `max_lifetime` ms (300000) lock a name out.
fn lockout_settings(couch: &Couch) -> (String, u32, u64) {
    let get = |k: &str| crate::node::setting(couch, "chttpd_auth_lockout", k);
    (
        get("mode").unwrap_or_else(|| "enforce".into()),
        get("threshold").and_then(|v| v.parse().ok()).unwrap_or(5),
        get("max_lifetime").and_then(|v| v.parse().ok()).unwrap_or(300_000),
    )
}

fn lockout_check(couch: &Couch, name: &str) -> Result<(), ApiError> {
    let (mode, threshold, life) = lockout_settings(couch);
    if mode != "enforce" {
        return Ok(());
    }
    let mut g = couch.lockouts.lock().unwrap_or_else(|e| e.into_inner());
    match g.get(name) {
        Some((_, since)) if since.elapsed().as_millis() as u64 > life => {
            g.remove(name);
            Ok(())
        }
        Some((n, _)) if *n >= threshold => Err(ApiError::new(
            403,
            "forbidden",
            "Account is temporarily locked due to multiple authentication failures",
        )),
        _ => Ok(()),
    }
}

fn lockout_count(couch: &Couch, name: &str) {
    if lockout_settings(couch).0 == "off" {
        return;
    }
    let mut g = couch.lockouts.lock().unwrap_or_else(|e| e.into_inner());
    // bounded: forget the oldest entries
    if g.len() > 10_000 {
        g.clear();
    }
    let e = g.entry(name.to_string()).or_insert((0, std::time::Instant::now()));
    e.0 += 1;
}

/// A `_session` answer: `status`, or a 302 to the `?next=`/`?fail=` path when given; never
/// cached (`Cache-Control: no-store`), with the cookie set or cleared.
fn redirected(
    couch: &Couch,
    req: &Req,
    param: &str,
    status: u16,
    body: &JValue,
    cookie: HeaderValue,
) -> Result<Response, ApiError> {
    let to = match req.param(param) {
        None => None,
        // couch_httpd:validate_uri/1 refuses what uri_string cannot parse; a path on this
        // server only (absolute_uri puts the host before it)
        Some(p) if p.chars().any(|c| c.is_control() || c == ' ') || !p.starts_with('/') => {
            return Err(ApiError::bad_request("invalid URI"));
        }
        Some(p) => Some(crate::api::absolute_uri(couch, req, p).ok_or_else(|| ApiError::bad_request("invalid URI"))?),
    };
    let mut r = json(if to.is_some() { 302 } else { status }, body);
    let h = r.headers_mut();
    h.insert(header::SET_COOKIE, cookie);
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    if let Some(loc) = to {
        h.insert(header::LOCATION, loc);
    }
    Ok(r)
}

fn cookie_header(value: &str, max_age: u64) -> HeaderValue {
    HeaderValue::from_str(&format!(
        "AuthSession={value}; Version=1; Path=/; Max-Age={max_age}; HttpOnly"
    ))
    .expect("cookie text is ASCII")
}

/// `/_session`: GET (who am I), POST (log in, form or JSON), DELETE (log out).
pub fn session(couch: &Couch, req: &Req, via: Via) -> Result<Response, ApiError> {
    match req.method {
        Method::GET | Method::HEAD => {
            let authenticated = via.name();
            Ok(json(
                200,
                &obj(vec![
                    ("ok", JValue::Bool(true)),
                    ("userCtx", req.user.to_json(None)),
                    ("info", {
                        let mut info = vec![
                            ("authentication_db", s(couch.users_db())),
                            (
                                "authentication_handlers",
                                JValue::Array(handlers(couch).into_iter().map(s).collect()),
                            ),
                        ];
                        if req.user.name.is_some() {
                            info.push(("authenticated", s(authenticated)));
                        }
                        obj(info)
                    }),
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
            let Some(k) = check_password(couch, &name, &pass) else {
                // couch_httpd_auth: the cookie cleared, and to ?fail= when given
                let body = obj(vec![
                    ("error", s("unauthorized")),
                    ("reason", s("Name or password is incorrect.")),
                ]);
                return redirected(couch, req, "fail", 401, &body, cookie_header("", 0));
            };
            let body = obj(vec![
                ("ok", JValue::Bool(true)),
                ("name", s(&name)),
                ("roles", JValue::Array(k.user.roles.iter().map(s).collect())),
            ]);
            let cookie = cookie_header(&make_cookie(couch, &name, &k.salt, now()), SESSION_SECONDS);
            redirected(couch, req, "next", 200, &body, cookie)
        }
        Method::DELETE => redirected(
            couch,
            req,
            "next",
            200,
            &obj(vec![("ok", JValue::Bool(true))]),
            cookie_header("", 0),
        ),
        _ => Err(ApiError::method_not_allowed("GET,HEAD,POST,DELETE")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Config;

    fn name(k: Option<Known>) -> Option<String> {
        k.and_then(|k| k.user.name)
    }

    #[test]
    fn cookies() {
        let couch = Couch::new(Config {
            admins: vec![("adm".into(), "pass".into())],
            ..Default::default()
        })
        .unwrap();
        let c = make_cookie(&couch, "adm", "", now());
        assert_eq!(name(check_cookie(&couch, &c)).as_deref(), Some("adm"));
        // expired, from the future, for a stranger, or tampered with
        assert_eq!(
            name(check_cookie(
                &couch,
                &make_cookie(&couch, "adm", "", now() - SESSION_SECONDS - 1)
            )),
            None
        );
        assert_eq!(
            name(check_cookie(&couch, &make_cookie(&couch, "adm", "", now() + 3600))),
            None
        );
        assert_eq!(name(check_cookie(&couch, &make_cookie(&couch, "eve", "", now()))), None);
        let mut raw = URL_SAFE_NO_PAD.decode(&c).unwrap();
        let last = raw.len() - 1;
        raw[last] ^= 1;
        assert_eq!(name(check_cookie(&couch, &URL_SAFE_NO_PAD.encode(raw))), None);
        assert_eq!(name(check_cookie(&couch, "garbage")), None);
        // signed with another salt
        assert_eq!(
            name(check_cookie(&couch, &make_cookie(&couch, "adm", "x", now()))),
            None
        );
        // another server's secret
        let other = Couch::new(Config {
            admins: vec![("adm".into(), "pass".into())],
            ..Default::default()
        })
        .unwrap();
        assert_eq!(name(check_cookie(&other, &c)), None);
    }

    #[test]
    fn hashed_admins() {
        let couch = Couch::new(Config {
            admins: vec![("adm".into(), password::hash_admin("pass", 3))],
            ..Default::default()
        })
        .unwrap();
        let k = check_password(&couch, "adm", "pass").unwrap();
        assert_eq!(k.salt.len(), 32);
        assert!(k.user.is_admin());
        // again, from the cache
        assert!(check_password(&couch, "adm", "pass").is_some());
        assert!(check_password(&couch, "adm", "nope").is_none());
        assert!(check_password(&couch, "nobody", "pass").is_none());
    }
}
