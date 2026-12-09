//! JData arrays a client sends: the first line is a JSON array object (its type, size,
//! codec, chunking), the rest a payload; reading its layout and a region of it, and
//! decompressing payloads, refuse bad input without panicking or allocating without bound.
#![no_main]

use libfuzzer_sys::fuzz_target;
use lounge_jdata::{Codec, Layout};
use lounge_jvalue::JValue;

fuzz_target!(|data: &[u8]| {
    let split = data.iter().position(|&b| b == b'\n').unwrap_or(data.len());
    let (head, payload) = data.split_at(split);
    let payload = payload.get(1..).unwrap_or_default();
    for c in ["zlib", "gzip", "lz4", "lz4hc", "zstd", "base64"] {
        if let Ok(codec) = Codec::from_name(c) {
            let _ = codec.decompress(payload, 1 << 20);
        }
    }
    let Ok(sj) = serde_json::from_slice::<serde_json::Value>(head) else { return };
    let JValue::Object(o) = JValue::from(sj) else { return };
    let Ok(layout) = Layout::of(&o) else { return };
    let lo = vec![0u64; 8];
    let hi = vec![2u64; 8];
    let _ = layout.read_region(&lo, &hi, |_| Ok(payload.to_vec()));
});
