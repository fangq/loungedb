//! Records as the store holds them, damaged: a stored body and a document's revision
//! information decode to an error rather than a panic.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = lounge_db::atts::StoredBody::decode(data);
    let _ = lounge_db::atts::StoredBody::fields_bytes(data);
    let _ = lounge_db::FullDocInfo::decode("doc", data);
});
