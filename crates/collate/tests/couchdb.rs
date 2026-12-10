//! Collation tests ported from CouchDB: src/couch/test/eunit/couch_ejson_compare_tests.erl and
//! test/elixir/test/view_collation_test.exs, view_collation_raw_test.exs.

use std::cmp::Ordering;

use lounge_collate::{
    compare, compare_rows, compare_strings, compare_strings_utf8, compare_with, sort_key, sort_key_with, view_row_key,
    Collation, MAX_SORT_KEY,
};
use lounge_jvalue::{DType, JValue, NdArray, Order};
use proptest::prelude::*;

fn j(text: &str) -> JValue {
    serde_json::from_str::<serde_json::Value>(text).unwrap().into()
}

/// U+FFFD x 4: what CouchDB's <<255,255,255,255>> "max unicode string" collates as.
const MAX_UNICODE_STRING: &str = "\u{FFFD}\u{FFFD}\u{FFFD}\u{FFFD}";

/// Checks that `values` are in strictly increasing order, pairwise, by the comparator and by
/// sort keys.
fn assert_ordered(values: &[JValue], c: Collation) {
    for (i, a) in values.iter().enumerate() {
        for (k, b) in values.iter().enumerate() {
            assert_eq!(compare_with(a, b, c), i.cmp(&k), "compare {a:?} {b:?}");
            assert_eq!(
                sort_key_with(a, c).cmp(&sort_key_with(b, c)),
                i.cmp(&k),
                "sort_key {a:?} {b:?}"
            );
        }
    }
}

#[test]
fn ejson_compare_test_values() {
    // ?TEST_VALUES of couch_ejson_compare_tests.erl
    let mut values: Vec<JValue> = [
        "null", "false", "true", "-2", "-0.1", "0", "0.1", "1", "2", "3.0", "4", r#""a""#, r#""A""#, r#""aa""#,
        r#""b""#, r#""B""#, r#""ba""#, r#""bb""#,
    ]
    .iter()
    .map(|t| j(t))
    .collect();
    values.push(JValue::Str(MAX_UNICODE_STRING.into()));
    values.extend(
        [
            r#"["a"]"#,
            r#"["b"]"#,
            r#"["b","c"]"#,
            r#"["b","d"]"#,
            r#"["b","d","e"]"#,
            r#"{"a":1}"#,
            r#"{"a":2}"#,
            r#"{"b":1}"#,
            r#"{"b":2}"#,
            r#"{"b":2,"a":1}"#,
            r#"{"b":2,"c":2}"#,
        ]
        .iter()
        .map(|t| j(t)),
    );
    assert_ordered(&values, Collation::Unicode);
}

#[test]
fn view_collation_exs() {
    let values: Vec<JValue> = [
        "null",
        "false",
        "true",
        "1",
        "2",
        "3.0",
        "4",
        r#""a""#,
        r#""A""#,
        r#""aa""#,
        r#""b""#,
        r#""B""#,
        r#""ba""#,
        r#""bb""#,
        r#"["a"]"#,
        r#"["b"]"#,
        r#"["b","c"]"#,
        r#"["b","c","a"]"#,
        r#"["b","d"]"#,
        r#"["b","d","e"]"#,
        r#"{"a":1}"#,
        r#"{"a":2}"#,
        r#"{"b":1}"#,
        r#"{"b":2}"#,
        r#"{"b":2,"a":1}"#,
        r#"{"b":2,"c":2}"#,
    ]
    .iter()
    .map(|t| j(t))
    .collect();
    assert_ordered(&values, Collation::Unicode);
}

#[test]
fn view_collation_raw_exs() {
    let values: Vec<JValue> = [
        "1",
        "2",
        "3",
        "4",
        "false",
        "null",
        "true",
        r#"{"a":1}"#,
        r#"{"a":2}"#,
        r#"{"b":1}"#,
        r#"{"b":2}"#,
        r#"{"b":2,"a":1}"#,
        r#"{"b":2,"c":2}"#,
        r#"["a"]"#,
        r#"["b"]"#,
        r#"["b","c"]"#,
        r#"["b","c","a"]"#,
        r#"["b","d"]"#,
        r#"["b","d","e"]"#,
        r#""A""#,
        r#""B""#,
        r#""a""#,
        r#""aa""#,
        r#""b""#,
        r#""ba""#,
        r#""bb""#,
    ]
    .iter()
    .map(|t| j(t))
    .collect();
    assert_ordered(&values, Collation::Raw);
}

#[test]
fn zero_width_characters_are_ignored() {
    // prop_equivalent_unicode_values / prop_sort_key_equivalent_strings
    for s in ["\u{200B}a", "a\u{200C}", "\u{200D}\u{200B}a\u{200C}\u{200D}"] {
        assert_eq!(compare_strings("a", s), Ordering::Equal, "{s:?}");
        assert_eq!(
            sort_key(&JValue::Str("a".into())),
            sort_key(&JValue::Str(s.into())),
            "{s:?}"
        );
    }
    // canonically equivalent forms collate equal too
    assert_eq!(compare_strings("\u{e9}", "e\u{301}"), Ordering::Equal);
}

#[test]
fn max_sorts_above_everything() {
    // sort_key_max_json_obj_test
    for t in [
        "null",
        "false",
        "true",
        "42",
        r#""z""#,
        "[1,2]",
        r#"{"a":1}"#,
        r#"{"￿":"￿"}"#,
    ] {
        assert!(sort_key(&j(t)).as_slice() < MAX_SORT_KEY, "{t}");
    }
    assert!(sort_key(&JValue::Str(MAX_UNICODE_STRING.into())).as_slice() < MAX_SORT_KEY);
    // and ill-formed UTF-8 sorts as U+FFFD, after other strings
    assert_eq!(
        compare_strings_utf8(b"\xff\xff\xff\xff", MAX_UNICODE_STRING.as_bytes()),
        Ordering::Equal
    );
    for s in ["z", "\u{10FFFF}", "\u{1F9E0}", "\u{9FFF}", "\u{FFFC}"] {
        assert_eq!(
            compare_strings_utf8(s.as_bytes(), b"\xff\xff\xff\xff"),
            Ordering::Less,
            "{s:?}"
        );
    }
}

#[test]
fn large_strings() {
    // compare_strings_nif_test and get_sort_key_nif_large_test
    let l1 = "x".repeat(1_000_000);
    let l2 = format!("{l1}x");
    assert_eq!(compare_strings(&l1, &l2), Ordering::Less);
    assert_eq!(compare_strings(&l2, &l1), Ordering::Greater);
    assert_eq!(compare_strings(&l1, &l1), Ordering::Equal);

    let large = "a".repeat(1000);
    let larger = format!("{large}b");
    assert!(sort_key(&JValue::Str(large.clone().into())) < sort_key(&JValue::Str(larger.into())));
    let equiv = format!("{large}{}", "\u{200B}".repeat(300));
    assert_eq!(compare_strings(&large, &equiv), Ordering::Equal);
    assert_eq!(
        sort_key(&JValue::Str(large.into())),
        sort_key(&JValue::Str(equiv.into()))
    );
}

#[test]
fn deep_nesting() {
    // max_depth_error_*_test: CouchDB's NIF falls back to Erlang past depth 9; here any depth
    let mut list = j(r#""val""#);
    let mut obj = j(r#""v""#);
    for _ in 0..50 {
        list = JValue::Array(vec![list]);
        let mut m = lounge_jvalue::Object::new();
        m.insert("k".into(), obj);
        obj = JValue::Object(m);
    }
    assert_eq!(compare(&list, &list), Ordering::Equal);
    assert_eq!(compare(&obj, &obj), Ordering::Equal);
}

#[test]
fn nd_arrays_collate_as_lists() {
    let le: Vec<u8> = [3i16, 1, 2].iter().flat_map(|x| x.to_le_bytes()).collect();
    let nd = JValue::NdArray(Box::new(NdArray {
        dtype: DType::Int16,
        dims: vec![3],
        order: Order::RowMajor,
        complex: false,
        data: le,
    }));
    for c in [Collation::Unicode, Collation::Raw] {
        assert_eq!(compare_with(&nd, &j("[3,1,2]"), c), Ordering::Equal);
        assert_eq!(sort_key_with(&nd, c), sort_key_with(&j("[3.0,1,2]"), c));
        assert_eq!(compare_with(&nd, &j("[3,1,2,0]"), c), Ordering::Less);
    }
}

#[test]
fn rows_sort_by_key_then_doc_id() {
    let rows = [("1", "b"), ("1", "c"), ("2", "a"), (r#""a""#, "a"), (r#""a""#, "a1")];
    for (i, (ka, ia)) in rows.iter().enumerate() {
        for (k, (kb, ib)) in rows.iter().enumerate() {
            let (ka, kb) = (j(ka), j(kb));
            assert_eq!(compare_rows(&ka, ia, &kb, ib, Collation::Unicode), i.cmp(&k));
            let (ra, rb) = (
                view_row_key(&ka, ia, Collation::Unicode),
                view_row_key(&kb, ib, Collation::Unicode),
            );
            assert_eq!(ra.cmp(&rb), i.cmp(&k));
        }
    }
}

// ---- properties -----------------------------------------------------------------------------

/// Strings from a small alphabet with case, accents, combining marks and zero-width
/// characters, so that ties and near-ties are common; and any Unicode now and then.
fn text() -> impl Strategy<Value = String> {
    prop_oneof![
        4 => "[aAbBzZ0\u{e9}\u{301}\u{200b} _\u{fffd}\u{4e2d}]{0,5}",
        1 => any::<String>(),
    ]
}

fn json() -> impl Strategy<Value = JValue> {
    let leaf = prop_oneof![
        Just(JValue::Null),
        any::<bool>().prop_map(JValue::Bool),
        (-3i64..3).prop_map(JValue::Int),
        any::<i64>().prop_map(JValue::Int),
        prop_oneof![Just(-0.5f64), Just(0.5), Just(2.0), Just(-3.25)].prop_map(JValue::Float),
        any::<f64>()
            .prop_filter("finite", |f| f.is_finite())
            .prop_map(JValue::Float),
        "-?[1-9][0-9]{19,25}".prop_map(|s| JValue::BigNum(s.into())),
        text().prop_map(|s| JValue::Str(s.into())),
    ];
    leaf.prop_recursive(4, 40, 4, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..4).prop_map(JValue::Array),
            proptest::collection::vec((text(), inner), 0..4)
                .prop_map(|m| JValue::Object(m.into_iter().map(|(k, v)| (k.into(), v)).collect())),
        ]
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    /// The shortcut for printable ASCII agrees with the collator, near-equal strings
    /// (case, spacing, punctuation) included.
    #[test]
    fn strings_equal_agrees_with_the_collator(a in "[ -~]{0,6}", b in "[ -~]{0,6}", pick in 0usize..4) {
        let b = match pick {
            0 => b,
            1 => a.to_uppercase(),
            2 => format!("{a} "),
            _ => a.replace(' ', ""),
        };
        prop_assert_eq!(
            lounge_collate::strings_equal(&a, &b),
            lounge_collate::compare_strings(&a, &b) == Ordering::Equal,
            "{:?} {:?}", a, b
        );
    }

    /// prop_sort_key_matches_less, for both collations
    #[test]
    fn sort_keys_order_like_compare(a in json(), b in json()) {
        for c in [Collation::Unicode, Collation::Raw] {
            prop_assert_eq!(sort_key_with(&a, c).cmp(&sort_key_with(&b, c)), compare_with(&a, &b, c), "{:?}", c);
        }
    }

    #[test]
    fn compare_is_antisymmetric(a in json(), b in json()) {
        for c in [Collation::Unicode, Collation::Raw] {
            prop_assert_eq!(compare_with(&a, &b, c), compare_with(&b, &a, c).reverse());
        }
    }

    /// prop_sort_key_sorts_like_less (and transitivity: a consistent total preorder)
    #[test]
    fn sorting_by_keys_sorts_like_compare(mut l in proptest::collection::vec(json(), 0..12)) {
        l.sort_by(compare);
        for w in l.windows(2) {
            prop_assert_ne!(compare(&w[0], &w[1]), Ordering::Greater);
            prop_assert!(sort_key(&w[0]) <= sort_key(&w[1]));
        }
    }

    /// prop_sort_key_nif_matches_less: string sort keys agree with string comparison
    #[test]
    fn string_keys_match_compare(a in text(), b in text()) {
        let (ka, kb) = (lounge_collate::string_sort_key(&a), lounge_collate::string_sort_key(&b));
        prop_assert_eq!(ka.cmp(&kb), compare_strings(&a, &b));
    }

    /// prop_any_json_is_less_than_max_json
    #[test]
    fn any_json_is_below_max(a in json()) {
        prop_assert!(sort_key(&a).as_slice() < MAX_SORT_KEY);
        prop_assert!(sort_key_with(&a, Collation::Raw).as_slice() < MAX_SORT_KEY);
    }

    /// view row keys: key order first, then doc id bytes
    #[test]
    fn row_keys_match_compare_rows(a in json(), b in json(), ia in "[a-c]{0,3}", ib in "[a-c]{0,3}") {
        let (ra, rb) = (view_row_key(&a, &ia, Collation::Unicode), view_row_key(&b, &ib, Collation::Unicode));
        prop_assert_eq!(ra.cmp(&rb), compare_rows(&a, &ia, &b, &ib, Collation::Unicode));
    }
}

/// Every pair of printable ASCII characters, alone and after a common prefix.
#[test]
fn printable_ascii_characters_all_weigh_apart() {
    for a in 0x20u8..0x7f {
        for b in 0x20u8..0x7f {
            for p in ["", "x", " "] {
                let (x, y) = (format!("{p}{}", a as char), format!("{p}{}", b as char));
                assert_eq!(
                    lounge_collate::strings_equal(&x, &y),
                    lounge_collate::compare_strings(&x, &y) == Ordering::Equal,
                    "{x:?} {y:?}"
                );
            }
        }
    }
}
