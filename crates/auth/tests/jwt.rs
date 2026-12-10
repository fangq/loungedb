//! JWT checks with real signatures: HMAC, RSA (a fixed test key) and EC on P-256 and P-384
//! (keys from fixed scalars), with the errors jwtf gives.

use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use hmac::{Hmac, Mac};
use lounge_auth::jwt::{parse_required_claims, verify, JwtError, JwtSettings};
use serde_json::{json, Value};
use sha2::{Digest, Sha256, Sha384, Sha512};

const NOW: u64 = 1_800_000_000;
const SECRET: &[u8] = b"zxczxc12zxczxc12";
const RSA_KEY: &str = include_str!("keys/rsa-test-only.pem");

enum Key {
    Hmac,
    Rsa,
    P256,
    P384,
}

fn hash(alg: &str, m: &[u8]) -> Vec<u8> {
    match &alg[2..] {
        "256" => Sha256::digest(m).to_vec(),
        "384" => Sha384::digest(m).to_vec(),
        _ => Sha512::digest(m).to_vec(),
    }
}

fn p256_key() -> p256::ecdsa::SigningKey {
    p256::ecdsa::SigningKey::from_slice(&[7u8; 32]).unwrap()
}

fn p384_key() -> p384::ecdsa::SigningKey {
    p384::ecdsa::SigningKey::from_slice(&[9u8; 48]).unwrap()
}

fn token(header: Value, claims: Value, key: Key) -> String {
    let msg = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.to_string()),
        URL_SAFE_NO_PAD.encode(claims.to_string())
    );
    let alg = header["alg"].as_str().unwrap_or("HS256").to_string();
    let sig = match key {
        Key::Hmac => match &alg[2..] {
            "256" => {
                let mut m = Hmac::<Sha256>::new_from_slice(SECRET).unwrap();
                m.update(msg.as_bytes());
                m.finalize().into_bytes().to_vec()
            }
            "384" => {
                let mut m = Hmac::<Sha384>::new_from_slice(SECRET).unwrap();
                m.update(msg.as_bytes());
                m.finalize().into_bytes().to_vec()
            }
            _ => {
                let mut m = Hmac::<Sha512>::new_from_slice(SECRET).unwrap();
                m.update(msg.as_bytes());
                m.finalize().into_bytes().to_vec()
            }
        },
        Key::Rsa => {
            use rsa::pkcs8::DecodePrivateKey;
            let k = rsa::RsaPrivateKey::from_pkcs8_pem(RSA_KEY).unwrap();
            let scheme = match &alg[2..] {
                "256" => rsa::Pkcs1v15Sign::new::<Sha256>(),
                "384" => rsa::Pkcs1v15Sign::new::<Sha384>(),
                _ => rsa::Pkcs1v15Sign::new::<Sha512>(),
            };
            k.sign(scheme, &hash(&alg, msg.as_bytes())).unwrap()
        }
        Key::P256 => {
            use p256::ecdsa::signature::hazmat::PrehashSigner;
            let s: p256::ecdsa::Signature = p256_key().sign_prehash(&hash(&alg, msg.as_bytes())).unwrap();
            s.to_bytes().to_vec()
        }
        Key::P384 => {
            use p384::ecdsa::signature::hazmat::PrehashSigner;
            let s: p384::ecdsa::Signature = p384_key().sign_prehash(&hash(&alg, msg.as_bytes())).unwrap();
            s.to_bytes().to_vec()
        }
    };
    format!("{msg}.{}", URL_SAFE_NO_PAD.encode(sig))
}

/// The `[jwt_keys]` of the tests: PEMs with `\n` written out, as in an ini file.
fn keys(kty: &str, kid: &str) -> Option<String> {
    use p256::pkcs8::EncodePublicKey;
    use rsa::pkcs8::DecodePrivateKey;
    let ini = |pem: String| pem.replace('\n', "\\n");
    match (kty, kid) {
        ("hmac", "_default") => Some(STANDARD.encode(SECRET)),
        ("hmac", "bad") => Some("***".into()),
        ("rsa", "_default") => {
            let k = rsa::RsaPrivateKey::from_pkcs8_pem(RSA_KEY).unwrap();
            Some(ini(rsa::RsaPublicKey::from(&k)
                .to_public_key_pem(Default::default())
                .unwrap()))
        }
        ("ec", "_default") => Some(ini(p256_key()
            .verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap())),
        ("ec", "p384") => Some(ini(p384_key()
            .verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap())),
        _ => None,
    }
}

fn settings(required: &str) -> JwtSettings<'static> {
    JwtSettings {
        required: parse_required_claims(required).unwrap(),
        roles_claim_path: None,
        roles_claim_name: "_couchdb.roles".into(),
        key: &keys,
        now: NOW,
    }
}

fn claims() -> Value {
    json!({"sub": "couch@apache.org", "nbf": NOW - 60, "exp": NOW + 60, "_couchdb.roles": ["testing"]})
}

fn ok(t: &str, st: &JwtSettings) -> (String, Vec<String>) {
    verify(t, st).unwrap_or_else(|e| panic!("{e:?}"))
}

fn bad(m: &str) -> Result<(String, Vec<String>), JwtError> {
    Err(JwtError::BadRequest(m.into()))
}

#[test]
fn every_algorithm() {
    let st = settings("exp, nbf");
    let want = ("couch@apache.org".to_string(), vec!["testing".to_string()]);
    for (alg, key) in [
        ("HS256", Key::Hmac),
        ("HS384", Key::Hmac),
        ("HS512", Key::Hmac),
        ("RS256", Key::Rsa),
        ("RS384", Key::Rsa),
        ("RS512", Key::Rsa),
        ("ES256", Key::P256),
        ("ES384", Key::P256),
        ("ES512", Key::P256),
    ] {
        let t = token(json!({"alg": alg, "typ": "JWT"}), claims(), key);
        assert_eq!(ok(&t, &st), want, "{alg}");
    }
    let t = token(json!({"alg": "ES384", "kid": "p384"}), claims(), Key::P384);
    assert_eq!(ok(&t, &st), want);
    // jwtf pads r and s to the algorithm's size: ES512 on P-256 has 64-byte halves
    let t = token(json!({"alg": "ES512"}), claims(), Key::P256);
    let (msg, sig) = t.rsplit_once('.').unwrap();
    let sig = URL_SAFE_NO_PAD.decode(sig).unwrap();
    let mut padded = vec![0u8; 32];
    padded.extend_from_slice(&sig[..32]);
    padded.extend(vec![0u8; 32]);
    padded.extend_from_slice(&sig[32..]);
    let t = format!("{msg}.{}", URL_SAFE_NO_PAD.encode(&padded));
    assert_eq!(ok(&t, &st), want);
    let t = format!("{msg}.{}", URL_SAFE_NO_PAD.encode(&padded[..127]));
    assert_eq!(verify(&t, &st), bad("Bad signature in authentication token"));
}

#[test]
fn signatures_must_match() {
    let st = settings("exp");
    let t = token(json!({"alg": "HS256"}), claims(), Key::Hmac);
    let forged = format!("{}x", &t[..t.len() - 1]);
    let other = token(
        json!({"alg": "HS256"}),
        json!({"sub": "admin", "exp": NOW + 60}),
        Key::Hmac,
    );
    let spliced = format!(
        "{}.{}",
        &other[..other.rfind('.').unwrap()],
        &t[t.rfind('.').unwrap() + 1..]
    );
    assert!(verify(&forged, &st).is_err());
    assert_eq!(verify(&spliced, &st), bad("Bad HMAC in authentication token"));
    for (alg, key) in [("RS256", Key::Rsa), ("ES256", Key::P256)] {
        let t = token(json!({"alg": alg}), claims(), key);
        let good = token(json!({"alg": alg}), json!({"sub": "admin", "exp": NOW + 60}), Key::Hmac);
        let spliced = format!(
            "{}.{}",
            &good[..good.rfind('.').unwrap()],
            &t[t.rfind('.').unwrap() + 1..]
        );
        assert_eq!(
            verify(&spliced, &st),
            bad("Bad signature in authentication token"),
            "{alg}"
        );
    }
    // a key of the wrong type
    let t = token(json!({"alg": "RS256", "kid": "p384"}), claims(), Key::Rsa);
    assert_eq!(verify(&t, &st), bad("Unknown kid"));
}

#[test]
fn claims_and_header_checks() {
    let st = settings("exp");
    let h = json!({"alg": "HS256"});
    assert_eq!(verify("a.b", &st), bad("Malformed authentication token"));
    assert_eq!(verify("!!.e30.e30", &st), bad("Malformed authentication token"));
    let t = token(json!({"typ": "JWT"}), claims(), Key::Hmac);
    assert_eq!(verify(&t, &st), bad("Missing alg header parameter"));
    let t = token(json!({"alg": "none"}), claims(), Key::Hmac);
    assert_eq!(verify(&t, &st), bad("Invalid alg header parameter"));
    let t = token(h.clone(), json!({"sub": "x"}), Key::Hmac);
    assert_eq!(verify(&t, &st), bad("Missing exp claim"));
    let t = token(h.clone(), json!({"sub": "x", "exp": NOW - 1}), Key::Hmac);
    assert_eq!(verify(&t, &st), Err(JwtError::Unauthorized("exp not in future".into())));
    let t = token(h.clone(), json!({"exp": NOW + 1}), Key::Hmac);
    assert_eq!(
        verify(&t, &st),
        Err(JwtError::Unauthorized("Token missing sub claim.".into()))
    );
    // nothing required: no exp needed
    let t = token(h.clone(), json!({"sub": "x"}), Key::Hmac);
    assert_eq!(ok(&t, &settings("")).0, "x");
    // iss with a value; typ; kid; nbf
    let st = settings("{iss, \"hello\"}, typ, kid, nbf");
    let good = json!({"sub": "x", "iss": "hello", "nbf": NOW - 1});
    let t = token(
        json!({"alg": "HS256", "typ": "JWT", "kid": "_default"}),
        good.clone(),
        Key::Hmac,
    );
    assert_eq!(ok(&t, &st).0, "x");
    let t = token(
        json!({"alg": "HS256", "typ": "JWT", "kid": "_default"}),
        json!({"sub": "x", "iss": "bye", "nbf": 1}),
        Key::Hmac,
    );
    assert_eq!(verify(&t, &st), bad("Invalid iss claim"));
    let t = token(json!({"alg": "HS256", "kid": "_default"}), good.clone(), Key::Hmac);
    assert_eq!(verify(&t, &st), bad("Missing typ header parameter"));
    let t = token(json!({"alg": "HS256", "typ": "JWT"}), good.clone(), Key::Hmac);
    assert_eq!(verify(&t, &st), bad("Missing kid claim"));
    let t = token(
        json!({"alg": "HS256", "typ": "JWT", "kid": "_default"}),
        json!({"sub": "x", "iss": "hello", "nbf": NOW + 5}),
        Key::Hmac,
    );
    assert_eq!(verify(&t, &st), Err(JwtError::Unauthorized("nbf not in past".into())));
    let t = token(json!({"alg": "HS256", "kid": "bad"}), json!({"sub": "x"}), Key::Hmac);
    assert_eq!(verify(&t, &settings("")), bad("Not a valid key"));
}

#[test]
fn roles_claims() {
    let mut st = settings("");
    let h = json!({"alg": "HS256"});
    let t = token(h.clone(), json!({"sub": "x", "_couchdb.roles": "a, b ,c"}), Key::Hmac);
    assert_eq!(ok(&t, &st).1, ["a", "b", "c"]);
    let t = token(h.clone(), json!({"sub": "x", "_couchdb.roles": ["a", 1]}), Key::Hmac);
    assert_eq!(verify(&t, &st), bad("Malformed token"));
    let t = token(
        h.clone(),
        json!({"sub": "x", "my": {"roles.x": ["r"]}, "other": ["o"]}),
        Key::Hmac,
    );
    assert_eq!(ok(&t, &st).1, Vec::<String>::new());
    st.roles_claim_name = "other".into();
    assert_eq!(ok(&t, &st).1, ["o"]);
    st.roles_claim_path = Some("my.roles\\.x".into());
    assert_eq!(ok(&t, &st).1, ["r"]);
    st.roles_claim_path = Some("my.nope".into());
    assert_eq!(verify(&t, &st), Err(JwtError::NotFound("json_mismatch".into())));
}
