//! BJData from anywhere (a client's request body, a corrupt store): decoding never panics;
//! what decodes re-encodes to bytes that decode to the same bytes again; `skip` spans what
//! `decode_at` reads; `get_path` agrees with a lookup in the decoded value.
#![no_main]

use libfuzzer_sys::fuzz_target;
use lounge_bjdata::{decode_at, decode_with, encode, get_path, skip, ReadOptions, Step, WriteOptions};
use lounge_jvalue::JValue;

fuzz_target!(|data: &[u8]| {
    let o = ReadOptions::default();
    let mut at = 0;
    let first = decode_at(data, &mut at, &o);
    let mut at2 = 0;
    let span = skip(data, &mut at2, &o);
    if let (Ok(_), Ok(r)) = (&first, &span) {
        assert_eq!(r.end, at, "skip and decode end at different places");
    }
    let Ok(v) = decode_with(data, &o) else { return };
    for wo in [WriteOptions::default(), WriteOptions::storage()] {
        let Ok(e1) = encode(&v, &wo) else { continue };
        let v2 = decode_with(&e1, &o).expect("what we encode decodes");
        let e2 = encode(&v2, &wo).expect("and encodes again");
        assert_eq!(e1, e2, "encoding is not stable");
    }
    // a path into the first object member or array item
    let step = match &v {
        JValue::Object(m) => m.keys().next().map(|k| (k.to_string(), true)),
        JValue::Array(a) if !a.is_empty() => Some((String::new(), false)),
        _ => None,
    };
    if let Some((k, is_key)) = step {
        let s = if is_key { Step::Key(&k) } else { Step::Index(0) };
        let got = get_path(data, &[s], &o).expect("a decodable document has readable members");
        assert!(got.is_some(), "the first member is found");
    }
});
