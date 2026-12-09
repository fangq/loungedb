//! A JSON body as a document: `Doc::from_json` refuses or accepts without panicking; the
//! value writes back as JSON that reads as the same value; a JSON object as a Mango selector
//! parses or is refused, and matching it against the value does not panic.
#![no_main]

use libfuzzer_sys::fuzz_target;
use lounge_jvalue::JValue;

fuzz_target!(|data: &[u8]| {
    let Ok(sj) = serde_json::from_slice::<serde_json::Value>(data) else { return };
    let v = JValue::from(sj);
    let mut out = Vec::new();
    v.write_json(&mut out);
    let back: serde_json::Value = serde_json::from_slice(&out).expect("write_json writes JSON");
    let mut out2 = Vec::new();
    JValue::from(back).write_json(&mut out2);
    assert_eq!(out, out2, "JSON does not round-trip");
    let _ = lounge_db::Doc::from_json(v.clone());
    if let Ok(sel) = lounge_mango::Selector::parse(&v) {
        let _ = sel.matches(&v);
        let _ = sel.fields();
        let _ = sel.conjuncts();
    }
});
