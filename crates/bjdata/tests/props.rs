//! Property tests: exact round trips, and no panics on hostile input.

use lounge_bjdata::{decode, decode_with, encode, write_json_members, ReadOptions, WriteOptions};
use lounge_jvalue::{DType, JValue, NdArray, Object, Order};
use proptest::prelude::*;

fn scalar() -> impl Strategy<Value = JValue> {
    prop_oneof![
        Just(JValue::Null),
        any::<bool>().prop_map(JValue::Bool),
        any::<i64>().prop_map(JValue::Int),
        (i64::MAX as u64 + 1..=u64::MAX).prop_map(JValue::UInt),
        any::<f64>()
            .prop_filter("NaN never equals itself", |f| !f.is_nan())
            .prop_map(JValue::Float),
        "-?[1-9][0-9]{20,40}".prop_map(|s| JValue::BigNum(s.into())),
        any::<String>().prop_map(|s| JValue::Str(s.into())),
        (0..=i64::MAX as u64, proptest::collection::vec(any::<u8>(), 0..20))
            .prop_map(|(kind, bytes)| JValue::Ext { kind, bytes }),
    ]
}

fn ndarray() -> impl Strategy<Value = JValue> {
    let dtypes = prop_oneof![
        Just(DType::Int8),
        Just(DType::UInt8),
        Just(DType::Int16),
        Just(DType::UInt16),
        Just(DType::Int32),
        Just(DType::UInt32),
        Just(DType::Int64),
        Just(DType::UInt64),
        Just(DType::Float16),
        Just(DType::Float32),
        Just(DType::Float64),
        Just(DType::Byte),
    ];
    (
        dtypes,
        proptest::collection::vec(1u64..4, 1..4),
        any::<bool>(),
        any::<u64>(),
    )
        .prop_map(|(dtype, dims, cm, seed)| {
            let n = dims.iter().product::<u64>() as usize * dtype.size();
            let data = (0..n)
                .map(|i| (seed.rotate_left(i as u32 % 64) as u8) ^ i as u8)
                .collect();
            // a 1-D array has no order to keep
            let order = if cm && dims.len() > 1 {
                Order::ColMajor
            } else {
                Order::RowMajor
            };
            JValue::NdArray(Box::new(NdArray {
                dtype,
                dims,
                order,
                complex: false,
                data,
            }))
        })
}

fn value() -> impl Strategy<Value = JValue> {
    let leaf = prop_oneof![4 => scalar(), 1 => ndarray()];
    leaf.prop_recursive(6, 200, 8, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..8).prop_map(JValue::Array),
            proptest::collection::vec((any::<String>(), inner), 0..8)
                .prop_map(|m| JValue::Object(m.into_iter().map(|(k, v)| (k.into(), v)).collect::<Object>())),
        ]
    })
}

/// Values JSON shows as they are: no N-D arrays, extensions or high-precision numbers.
fn plain(v: &JValue) -> bool {
    match v {
        JValue::NdArray(_) | JValue::Ext { .. } | JValue::BigNum(_) => false,
        JValue::Array(a) => a.iter().all(plain),
        JValue::Object(o) => o.values().all(plain),
        _ => true,
    }
}

/// What [`write_json_members`] writes, as a whole object; None when it declines.
fn members_json(bytes: &[u8]) -> Option<String> {
    let mut out = b"junk".to_vec();
    let r = write_json_members(bytes, &ReadOptions::default(), &mut out);
    let Some(_) = r else {
        assert_eq!(out, b"junk", "a declined transcoding leaves the output as it was");
        return None;
    };
    Some(format!("{{{}}}", std::str::from_utf8(&out[4..]).unwrap()))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1000))]

    #[test]
    fn objects_transcode_to_the_json_of_their_value(m in proptest::collection::vec((any::<String>(), value()), 0..8), jdai in any::<bool>()) {
        let v = JValue::Object(m.into_iter().map(|(k, v)| (k.into(), v)).collect::<Object>());
        let o = if jdai { WriteOptions::jdai_default() } else { WriteOptions::storage() };
        let bytes = encode(&v, &o).unwrap();
        let direct = members_json(&bytes);
        if let Some(text) = &direct {
            prop_assert_eq!(text, &decode(&bytes).unwrap().to_json_string());
        }
        // what is plain is never declined, as storage writes it
        if plain(&v) && !jdai {
            prop_assert!(direct.is_some());
        }
    }

    #[test]
    fn corrupted_objects_transcode_as_they_decode(m in proptest::collection::vec((any::<String>(), value()), 0..8), flips in proptest::collection::vec((any::<usize>(), any::<u8>()), 1..6)) {
        let v = JValue::Object(m.into_iter().map(|(k, v)| (k.into(), v)).collect::<Object>());
        let mut bytes = encode(&v, &WriteOptions::storage()).unwrap();
        for (i, b) in flips {
            let n = bytes.len();
            bytes[i % n] = b;
        }
        if let Some(text) = members_json(&bytes) {
            let back = decode(&bytes);
            prop_assert!(back.is_ok(), "transcoded what does not decode");
            prop_assert_eq!(text, back.unwrap().to_json_string());
        }
    }

    #[test]
    fn storage_round_trip_is_exact(v in value()) {
        let bytes = encode(&v, &WriteOptions::storage()).unwrap();
        prop_assert_eq!(decode(&bytes).unwrap(), v);
    }

    #[test]
    fn default_encoding_keeps_values(v in value()) {
        // typed lists read back as N-D arrays; compare through JSON
        let bytes = encode(&v, &WriteOptions::jdai_default()).unwrap();
        let back = decode(&bytes).unwrap();
        prop_assert_eq!(serde_json::Value::from(&back), serde_json::Value::from(&v));
    }

    #[test]
    fn random_bytes_never_panic(bytes in proptest::collection::vec(any::<u8>(), 0..256)) {
        let _ = decode(&bytes);
    }

    #[test]
    fn corrupted_documents_never_panic(v in value(), flips in proptest::collection::vec((any::<usize>(), any::<u8>()), 1..6)) {
        let mut bytes = encode(&v, &WriteOptions::storage()).unwrap();
        for (i, b) in flips {
            let n = bytes.len();
            bytes[i % n] = b;
        }
        let _ = decode(&bytes);
        let mut at = 0;
        let _ = lounge_bjdata::skip(&bytes, &mut at, &ReadOptions::default());
    }
}

#[test]
fn transcoding_declines_repeated_keys_and_long_objects_work() {
    // {"a":1,"a":2} decodes as {"a":2}: left to the decoder
    assert_eq!(members_json(b"{U\x01aU\x01U\x01aU\x02}"), None);
    let mut long = Object::new();
    for i in 0..100 {
        long.insert(format!("k{i}").into(), JValue::Int(i));
    }
    let v = JValue::Object(long);
    let bytes = encode(&v, &WriteOptions::storage()).unwrap();
    assert_eq!(members_json(&bytes), Some(v.to_json_string()));
    let mut dup = bytes.clone();
    // the last key renamed to the first one's name
    let at = dup.windows(3).rposition(|w| w == b"k99").unwrap();
    dup[at..at + 3].copy_from_slice(b"k1\x00");
    let _ = members_json(&dup);
}

#[test]
fn hostile_sizes_are_rejected_without_allocating() {
    // a string claiming 2^62 bytes, an array claiming 2^62 items, a typed array of 2^31 x 2^31 x 8
    for bytes in [
        &b"SM\x00\x00\x00\x00\x00\x00\x00\x40"[..],
        &b"[#M\x00\x00\x00\x00\x00\x00\x00\x40"[..],
        &b"[$D#[$m#U\x02\x00\x00\x00\x80\x00\x00\x00\x80"[..],
        &b"[$D#[$M#U\x02\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff"[..],
    ] {
        assert!(decode(bytes).is_err());
    }
    // nesting deeper than the limit
    let deep = "[".repeat(300) + &"]".repeat(300);
    assert!(decode(deep.as_bytes()).unwrap_err().msg.contains("nested too deeply"));
    assert!(decode_with(deep.as_bytes(), &ReadOptions { max_depth: 400 }).is_ok());
    // far deeper input is refused before it can exhaust the stack
    let very_deep = "[".repeat(100_000);
    assert!(decode(very_deep.as_bytes()).is_err());
    let mut at = 0;
    assert!(lounge_bjdata::skip(very_deep.as_bytes(), &mut at, &ReadOptions::default()).is_err());
}

#[test]
fn strictness_beyond_jdai() {
    assert!(decode(b"SU\x02\xc3\x28").is_err(), "invalid UTF-8");
    assert!(decode(b"{U\x01aNi\x01}").is_err(), "no-op between key and value");
    assert!(decode(b"HU\x03abc").is_err(), "H that is not a number");
    assert!(decode(b"i\x01i\x02").is_err(), "two roots");
    assert_eq!(decode(b"NNi\xffNN").unwrap(), JValue::Int(-1));
    assert!(decode(b"[${U\x01aU}#U\x01\x05")
        .unwrap_err()
        .msg
        .contains("structure-of-arrays"));
    assert!(encode(
        &JValue::Ext {
            kind: 1 << 63,
            bytes: vec![]
        },
        &WriteOptions::storage()
    )
    .is_err());
}
