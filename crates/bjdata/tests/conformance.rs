//! BJData conformance against jdai (fixtures/bjdata, made by fixtures/bjdata/gen.sh).
//!
//! - Every `.bjd` that jdaiconv wrote decodes to what jdaiconv itself reads from it.
//! - Every `src/*.json` encoded by loungedb (with each set of options) is read back by jdaiconv
//!   as the same JSON. This part runs only when jdaiconv is found (`$JDAICONV`, or the jdi build
//!   next to this repository); it is skipped otherwise.
//! - The storage encoding reads back exactly (same `JValue`), including `1.0` against `1`.

use std::path::{Path, PathBuf};
use std::process::Command;

use lounge_bjdata::{decode, encode, ReadOptions, WriteOptions};
use lounge_jvalue::JValue;
use serde_json::Value;

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/bjdata")
}

fn read_json(p: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(p).unwrap_or_else(|e| panic!("{}: {e}", p.display()))).unwrap()
}

/// Numbers compare by value (jdai reads JSON numbers as doubles, so it writes 1.0 as 1); the rest
/// compares exactly, member order included.
fn json_eq(a: &Value, b: &Value, path: &str) -> Result<(), String> {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            let same = x.to_string() == y.to_string()
                || match (x.as_i64(), y.as_i64(), x.as_u64(), y.as_u64()) {
                    (Some(i), Some(j), _, _) => i == j,
                    (_, _, Some(i), Some(j)) => i == j,
                    _ => x.as_f64().zip(y.as_f64()).is_some_and(|(p, q)| p == q),
                };
            if same {
                Ok(())
            } else {
                Err(format!("{path}: {x} != {y}"))
            }
        }
        (Value::Array(x), Value::Array(y)) => {
            if x.len() != y.len() {
                return Err(format!("{path}: lengths {} != {}", x.len(), y.len()));
            }
            x.iter()
                .zip(y)
                .enumerate()
                .try_for_each(|(i, (p, q))| json_eq(p, q, &format!("{path}[{i}]")))
        }
        (Value::Object(x), Value::Object(y)) => {
            let kx: Vec<_> = x.keys().collect();
            let ky: Vec<_> = y.keys().collect();
            if kx != ky {
                return Err(format!("{path}: keys {kx:?} != {ky:?}"));
            }
            x.iter()
                .try_for_each(|(k, v)| json_eq(v, &y[k], &format!("{path}.{k}")))
        }
        _ if a == b => Ok(()),
        _ => Err(format!("{path}: {a} != {b}")),
    }
}

fn bjd_files() -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(fixtures().join("out"))
        .expect("fixtures/bjdata/out: run fixtures/bjdata/gen.sh")
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "bjd"))
        .collect();
    v.sort();
    assert!(v.len() >= 10, "too few fixtures");
    v
}

#[test]
fn decodes_what_jdai_wrote() {
    for b in bjd_files() {
        let bytes = std::fs::read(&b).unwrap();
        let v = decode(&bytes).unwrap_or_else(|e| panic!("{}: {e}", b.display()));
        let expect = read_json(&b.with_extension("expect.json"));
        json_eq(&Value::from(&v), &expect, "$").unwrap_or_else(|e| panic!("{}: {e}", b.display()));
    }
}

#[test]
fn skip_spans_each_fixture() {
    for b in bjd_files() {
        let bytes = std::fs::read(&b).unwrap();
        let mut at = 0;
        let r = lounge_bjdata::skip(&bytes, &mut at, &ReadOptions::default()).unwrap();
        assert_eq!(r, 0..bytes.len(), "{}", b.display());
    }
}

#[test]
fn truncated_input_is_an_error_not_a_panic() {
    for b in bjd_files() {
        let bytes = std::fs::read(&b).unwrap();
        let step = (bytes.len() / 200).max(1);
        for cut in (0..bytes.len()).step_by(step) {
            assert!(decode(&bytes[..cut]).is_err(), "{} cut at {cut}", b.display());
        }
    }
}

fn sources() -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(fixtures().join("src"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .collect();
    v.sort();
    v
}

#[test]
fn storage_encoding_round_trips_exactly() {
    for s in sources() {
        let v: JValue = read_json(&s).into();
        let bytes = encode(&v, &WriteOptions::storage()).unwrap();
        assert_eq!(decode(&bytes).unwrap(), v, "{}", s.display());
        // and the JSON text comes back byte for byte
        let text = std::fs::read_to_string(&s).unwrap();
        let orig: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            serde_json::to_string(&Value::from(&decode(&bytes).unwrap())).unwrap(),
            serde_json::to_string(&orig).unwrap()
        );
    }
}

fn jdaiconv() -> Option<PathBuf> {
    let p = std::env::var_os("JDAICONV")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../jdi/build/jdaiconv"));
    p.is_file().then_some(p)
}

#[test]
fn jdai_reads_what_we_write() {
    let Some(j) = jdaiconv() else {
        eprintln!("jdaiconv not found: skipped (set JDAICONV)");
        return;
    };
    let tmp = std::env::temp_dir().join(format!("lounge-bjdata-{}", std::process::id()));
    std::fs::create_dir_all(&tmp).unwrap();
    for s in sources() {
        if s.file_stem().unwrap() == "typed" {
            continue; // JData annotations: jdai would decode them
        }
        let src = read_json(&s);
        let v: JValue = src.clone().into();
        for (name, o) in [
            ("storage", WriteOptions::storage()),
            ("default", WriteOptions::jdai_default()),
            ("compact", WriteOptions::jdai_compact()),
        ] {
            let out = tmp.join(format!("{}.{name}.bjd", s.file_stem().unwrap().to_string_lossy()));
            std::fs::write(&out, encode(&v, &o).unwrap()).unwrap();
            let r = Command::new(&j)
                .arg("--raw")
                .arg("-t")
                .arg("json")
                .arg(&out)
                .arg("-")
                .output()
                .unwrap();
            assert!(
                r.status.success(),
                "{}: {}",
                out.display(),
                String::from_utf8_lossy(&r.stderr)
            );
            let back: Value = serde_json::from_slice(&r.stdout).unwrap();
            json_eq(&back, &src, "$").unwrap_or_else(|e| panic!("{} ({name}): {e}", s.display()));
            // our own reader agrees
            json_eq(&Value::from(&decode(&std::fs::read(&out).unwrap()).unwrap()), &src, "$").unwrap();
        }
    }
    std::fs::remove_dir_all(&tmp).ok();
}
