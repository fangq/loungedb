//! Two JSON values (one per line): view collation, CouchDB's comparison, orders them as
//! their sort keys do, in both collations, and is antisymmetric.
#![no_main]

use libfuzzer_sys::fuzz_target;
use lounge_collate::{compare_with, sort_key_with, Collation};
use lounge_jvalue::JValue;

fuzz_target!(|data: &[u8]| {
    let split = data.iter().position(|&b| b == b'\n').unwrap_or(data.len());
    let (a, b) = data.split_at(split);
    let b = b.get(1..).unwrap_or_default();
    let (Ok(a), Ok(b)) = (
        serde_json::from_slice::<serde_json::Value>(a),
        serde_json::from_slice::<serde_json::Value>(b),
    ) else {
        return;
    };
    let (a, b) = (JValue::from(a), JValue::from(b));
    for c in [Collation::Unicode, Collation::Raw] {
        let o = compare_with(&a, &b, c);
        assert_eq!(o.reverse(), compare_with(&b, &a, c), "not antisymmetric");
        let k = sort_key_with(&a, c).cmp(&sort_key_with(&b, c));
        assert_eq!(o, k, "the sort keys order {a:?} and {b:?} otherwise ({c:?})");
    }
});
