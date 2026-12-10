//! JSON parsed straight into a value is the value going through `serde_json::Value` gives.

use lounge_jvalue::JValue;
use proptest::prelude::*;

fn via_value(text: &str) -> Result<JValue, ()> {
    serde_json::from_str::<serde_json::Value>(text)
        .map(JValue::from)
        .map_err(|_| ())
}

fn direct(text: &str) -> Result<JValue, ()> {
    serde_json::from_str::<JValue>(text).map_err(|_| ())
}

/// JSON text with the numbers and strings that are easy to get wrong.
fn json_text() -> impl Strategy<Value = String> {
    let number = prop_oneof![
        any::<i64>().prop_map(|i| i.to_string()),
        any::<u64>().prop_map(|u| u.to_string()),
        any::<f64>()
            .prop_filter("finite", |f| f.is_finite())
            .prop_map(|f| f.to_string()),
        "-?(0|[1-9][0-9]{0,30})(\\.[0-9]{1,20})?([eE][+-]?[0-9]{1,3})?",
        Just("-0".to_string()),
        Just("1.0".to_string()),
        Just("1e400".to_string()),
    ];
    let string = prop_oneof![
        any::<String>().prop_map(|s| serde_json::to_string(&s).unwrap()),
        Just(r#""😀 \u0000 \"q\" \\""#.to_string()),
        Just(r#""\ud800""#.to_string()),
    ];
    let leaf = prop_oneof![
        Just("null".to_string()),
        Just("true".to_string()),
        Just("false".to_string()),
        number,
        string.clone(),
    ];
    leaf.prop_recursive(5, 64, 6, move |inner| {
        let key = string.clone();
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..6).prop_map(|v| format!("[{}]", v.join(","))),
            // repeated keys included: the first place, the last value
            proptest::collection::vec((prop_oneof![key, Just("\"a\"".to_string())], inner), 0..6).prop_map(|m| {
                let items: Vec<String> = m.into_iter().map(|(k, v)| format!("{k}:{v}")).collect();
                format!("{{{}}}", items.join(","))
            }),
        ]
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(3000))]

    #[test]
    fn direct_parsing_matches_the_value_route(text in json_text()) {
        prop_assert_eq!(direct(&text), via_value(&text), "{}", text);
    }

    #[test]
    fn broken_text_fails_alike(text in json_text(), cut in any::<usize>()) {
        let cut = text.char_indices().map(|(i, _)| i).nth(cut % text.chars().count().max(1)).unwrap_or(0);
        let t = &text[..cut];
        prop_assert_eq!(direct(t).is_ok(), via_value(t).is_ok(), "{}", t);
    }
}

#[test]
fn deep_nesting_fails_alike() {
    for depth in [100, 127, 128, 129, 300] {
        let t = format!("{}{}", "[".repeat(depth), "]".repeat(depth));
        assert_eq!(direct(&t).is_ok(), via_value(&t).is_ok(), "{depth}");
    }
}
