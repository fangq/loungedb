//! lounge-jvalue: the in-memory document model shared by every loungedb crate.
//!
//! It mirrors jdai's `Value` (`jdi/include/jdai/value.hpp`): JSON values plus typed N-D arrays,
//! BJData high-precision numbers (`H`) and extension values (`E`). Objects keep insertion order.

use indexmap::IndexMap;

/// Object members, in insertion order.
pub type Object = IndexMap<Box<str>, JValue>;

/// Element type of an N-D array (BJData markers in comments).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DType {
    Int8,    // i
    UInt8,   // U
    Int16,   // I
    UInt16,  // u
    Int32,   // l
    UInt32,  // m
    Int64,   // L
    UInt64,  // M
    Float16, // h
    Float32, // d
    Float64, // D
    Char,    // C
    Byte,    // B
    Bool,    // T/F
}

impl DType {
    /// Size of one element in bytes.
    pub fn size(self) -> usize {
        match self {
            DType::Int8 | DType::UInt8 | DType::Char | DType::Byte | DType::Bool => 1,
            DType::Int16 | DType::UInt16 | DType::Float16 => 2,
            DType::Int32 | DType::UInt32 | DType::Float32 => 4,
            DType::Int64 | DType::UInt64 | DType::Float64 => 8,
        }
    }
}

/// Memory order of an N-D array.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
pub enum Order {
    #[default]
    RowMajor,
    ColMajor,
}

/// A typed N-D array. `data` holds the elements little-endian, packed, in `order`; complex arrays
/// interleave real and imaginary parts (so `data.len() == product(dims) * dtype.size() * 2`).
#[derive(Clone, Debug, PartialEq)]
pub struct NdArray {
    pub dtype: DType,
    pub dims: Vec<u64>,
    pub order: Order,
    pub complex: bool,
    pub data: Vec<u8>,
}

/// IEEE half precision to single precision.
pub fn f16_to_f32(h: u16) -> f32 {
    let sign = ((h >> 15) as u32) << 31;
    let exp = ((h >> 10) & 0x1F) as u32;
    let frac = (h & 0x3FF) as u32;
    let bits = match (exp, frac) {
        (0, 0) => sign,
        (0, _) => {
            // subnormal: normalize
            let mut e: u32 = 127 - 15 + 1;
            let mut f = frac;
            while f & 0x400 == 0 {
                f <<= 1;
                e -= 1;
            }
            sign | (e << 23) | ((f & 0x3FF) << 13)
        }
        (0x1F, 0) => sign | 0x7F80_0000,
        (0x1F, _) => sign | 0x7FC0_0000 | (frac << 13),
        _ => sign | ((exp + 127 - 15) << 23) | (frac << 13),
    };
    f32::from_bits(bits)
}

/// A single-precision number as the `f64` of its shortest decimal text (0.1f32 -> 0.1).
pub fn f32_to_f64_shortest(f: f32) -> f64 {
    if f.is_finite() {
        let wide = f as f64;
        // a whole number below 2^24 is its own shortest text
        if wide.fract() == 0.0 && wide.abs() < 16_777_216.0 {
            return wide;
        }
        // the shortest text, written without allocating
        use std::io::Write as _;
        let mut buf = [0u8; 64];
        let mut at = &mut buf[..];
        if write!(at, "{f}").is_err() {
            return wide;
        }
        let n = 64 - at.len();
        std::str::from_utf8(&buf[..n])
            .ok()
            .and_then(|t| t.parse().ok())
            .unwrap_or(wide)
    } else {
        f as f64
    }
}

impl NdArray {
    /// Element `k` (in storage order) as a scalar value; `None` for complex arrays.
    pub fn element(&self, k: usize) -> Option<JValue> {
        if self.complex {
            return None;
        }
        let es = self.dtype.size();
        let b = self.data.get(k * es..(k + 1) * es)?;
        let mut w = [0u8; 8];
        w[..es].copy_from_slice(b);
        let u = u64::from_le_bytes(w);
        Some(match self.dtype {
            DType::Int8 => JValue::Int(u as u8 as i8 as i64),
            DType::Int16 => JValue::Int(u as u16 as i16 as i64),
            DType::Int32 => JValue::Int(u as u32 as i32 as i64),
            DType::Int64 => JValue::Int(u as i64),
            DType::UInt8 | DType::UInt16 | DType::UInt32 | DType::Byte => JValue::Int(u as i64),
            DType::UInt64 if u <= i64::MAX as u64 => JValue::Int(u as i64),
            DType::UInt64 => JValue::UInt(u),
            DType::Float16 => JValue::Float(f32_to_f64_shortest(f16_to_f32(u as u16))),
            DType::Float32 => JValue::Float(f32_to_f64_shortest(f32::from_bits(u as u32))),
            DType::Float64 => JValue::Float(f64::from_bits(u)),
            DType::Bool => JValue::Bool(u != 0),
            DType::Char => JValue::Str(String::from_utf8_lossy(b).into()),
        })
    }

    /// Storage index of the element at logical (row-major) position `idx`.
    fn storage_index(&self, idx: &[u64]) -> usize {
        let mut k = 0u64;
        let mut stride = 1u64;
        match self.order {
            Order::RowMajor => {
                for (i, d) in idx.iter().zip(&self.dims).rev() {
                    k += i * stride;
                    stride *= d;
                }
            }
            Order::ColMajor => {
                for (i, d) in idx.iter().zip(&self.dims) {
                    k += i * stride;
                    stride *= d;
                }
            }
        }
        k as usize
    }

    /// The array as nested lists in logical (row-major) order, as jdai writes typed arrays
    /// without JData annotations. Char arrays become strings along their last dimension.
    /// `None` for complex arrays.
    pub fn to_nested(&self) -> Option<JValue> {
        if self.complex {
            return None;
        }
        if self.dims.is_empty() {
            return self.element(0);
        }
        let mut idx = vec![0u64; self.dims.len()];
        Some(self.nested(0, &mut idx))
    }

    /// [`NdArray::to_nested`] as JSON.
    pub fn to_nested_json(&self) -> Option<serde_json::Value> {
        self.to_nested().map(|v| serde_json::Value::from(&v))
    }

    fn nested(&self, dim: usize, idx: &mut Vec<u64>) -> JValue {
        let last = dim + 1 == self.dims.len();
        if last && self.dtype == DType::Char {
            let mut s = Vec::new();
            for i in 0..self.dims[dim] {
                idx[dim] = i;
                s.push(self.data[self.storage_index(idx)]);
            }
            return JValue::Str(String::from_utf8_lossy(&s).into());
        }
        let mut out = Vec::with_capacity(self.dims[dim] as usize);
        for i in 0..self.dims[dim] {
            idx[dim] = i;
            if last {
                out.push(self.element(self.storage_index(idx)).unwrap_or(JValue::Null));
            } else {
                out.push(self.nested(dim + 1, idx));
            }
        }
        JValue::Array(out)
    }

    /// Number of elements (product of dims; 1 for zero dims).
    pub fn len(&self) -> u64 {
        self.dims.iter().product()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A document value.
#[derive(Clone, Debug, PartialEq)]
pub enum JValue {
    Null,
    Bool(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    /// A number kept as its decimal text (BJData `H`, or JSON numbers outside i64/u64/f64 exactness).
    BigNum(Box<str>),
    Str(Box<str>),
    Array(Vec<JValue>),
    Object(Object),
    NdArray(Box<NdArray>),
    /// BJData extension value `E`.
    Ext {
        kind: u64,
        bytes: Vec<u8>,
    },
}

impl JValue {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            JValue::Str(s) => Some(s),
            _ => None,
        }
    }
    pub fn as_object(&self) -> Option<&Object> {
        match self {
            JValue::Object(o) => Some(o),
            _ => None,
        }
    }
    pub fn as_array(&self) -> Option<&[JValue]> {
        match self {
            JValue::Array(a) => Some(a),
            _ => None,
        }
    }
    /// Member lookup on objects.
    pub fn get(&self, key: &str) -> Option<&JValue> {
        self.as_object().and_then(|o| o.get(key))
    }
}

impl From<serde_json::Value> for JValue {
    fn from(v: serde_json::Value) -> Self {
        use serde_json::Value as V;
        match v {
            V::Null => JValue::Null,
            V::Bool(b) => JValue::Bool(b),
            V::Number(n) => {
                if let Some(i) = n.as_i64() {
                    JValue::Int(i)
                } else if let Some(u) = n.as_u64() {
                    JValue::UInt(u)
                } else {
                    let text = n.to_string();
                    match text.parse::<f64>() {
                        // keep the text when it does not survive the f64 round trip
                        Ok(f)
                            if f.is_finite()
                                && serde_json::Number::from_f64(f).map(|m| m.to_string()) == Some(text.clone()) =>
                        {
                            JValue::Float(f)
                        }
                        _ => JValue::BigNum(text.into()),
                    }
                }
            }
            V::String(s) => JValue::Str(s.into()),
            V::Array(a) => JValue::Array(a.into_iter().map(JValue::from).collect()),
            V::Object(o) => JValue::Object(o.into_iter().map(|(k, v)| (k.into(), JValue::from(v))).collect()),
        }
    }
}

/// A number's JSON text as [`From<serde_json::Value>`] takes it: an integer that fits, else a
/// float that writes back as the same text, else the text itself.
fn number_of_text(text: &str) -> JValue {
    if let Ok(i) = text.parse::<i64>() {
        return JValue::Int(i);
    }
    if let Ok(u) = text.parse::<u64>() {
        return JValue::UInt(u);
    }
    match text.parse::<f64>() {
        Ok(f) if f.is_finite() && serde_json::Number::from_f64(f).is_some_and(|m| m.to_string() == text) => {
            JValue::Float(f)
        }
        _ => JValue::BigNum(text.into()),
    }
}

/// JSON parsed straight into a value (`serde_json::from_slice::<JValue>`), as going through
/// `serde_json::Value` would make it, without that copy.
impl<'de> serde::Deserialize<'de> for JValue {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<JValue, D::Error> {
        d.deserialize_any(JVisitor)
    }
}

struct JVisitor;

/// The key serde_json gives a number's text under (with `arbitrary_precision`).
const NUMBER_TOKEN: &str = "$serde_json::private::Number";

impl<'de> serde::de::Visitor<'de> for JVisitor {
    type Value = JValue;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a JSON value")
    }
    fn visit_unit<E>(self) -> Result<JValue, E> {
        Ok(JValue::Null)
    }
    fn visit_none<E>(self) -> Result<JValue, E> {
        Ok(JValue::Null)
    }
    fn visit_bool<E>(self, b: bool) -> Result<JValue, E> {
        Ok(JValue::Bool(b))
    }
    fn visit_i64<E>(self, i: i64) -> Result<JValue, E> {
        Ok(JValue::Int(i))
    }
    fn visit_u64<E>(self, u: u64) -> Result<JValue, E> {
        Ok(i64::try_from(u).map_or(JValue::UInt(u), JValue::Int))
    }
    fn visit_f64<E>(self, f: f64) -> Result<JValue, E> {
        Ok(JValue::from(serde_json::Value::from(f)))
    }
    fn visit_str<E>(self, s: &str) -> Result<JValue, E> {
        Ok(JValue::Str(s.into()))
    }
    fn visit_string<E>(self, s: String) -> Result<JValue, E> {
        Ok(JValue::Str(s.into()))
    }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut a: A) -> Result<JValue, A::Error> {
        let mut v = Vec::with_capacity(a.size_hint().unwrap_or(0).min(4096));
        while let Some(x) = a.next_element::<JValue>()? {
            v.push(x);
        }
        Ok(JValue::Array(v))
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut a: A) -> Result<JValue, A::Error> {
        let mut o = Object::new();
        let Some(first) = a.next_key::<std::borrow::Cow<'de, str>>()? else {
            return Ok(JValue::Object(o));
        };
        if first == NUMBER_TOKEN {
            let text: String = a.next_value()?;
            return Ok(number_of_text(&text));
        }
        o.insert(first.into(), a.next_value()?);
        while let Some(k) = a.next_key::<std::borrow::Cow<'de, str>>()? {
            let v = a.next_value()?;
            o.insert(k.into(), v);
        }
        Ok(JValue::Object(o))
    }
}

/// JSON form of a value. N-D arrays become nested lists (complex arrays: `null` until the JData
/// encoder exists, Phase 4); extensions have no JSON form and become `null`.
impl JValue {
    /// Appends the value as JSON text: the same bytes as going through `serde_json::Value`
    /// (`serde_json::to_vec(&serde_json::Value::from(v))`), without building that copy.
    pub fn write_json(&self, out: &mut Vec<u8>) {
        match self {
            JValue::Null | JValue::Ext { .. } => out.extend_from_slice(b"null"),
            JValue::Bool(true) => out.extend_from_slice(b"true"),
            JValue::Bool(false) => out.extend_from_slice(b"false"),
            JValue::Int(i) => {
                let mut b = itoa_buf();
                out.extend_from_slice(fmt_int(&mut b, *i as i128));
            }
            JValue::UInt(u) => {
                let mut b = itoa_buf();
                out.extend_from_slice(fmt_int(&mut b, *u as i128));
            }
            JValue::Float(f) => {
                // non-finite floats are written as null, as serde_json does
                serde_json::to_writer(&mut *out, f).expect("writing to a Vec");
            }
            JValue::BigNum(t) => match serde_json::from_str::<serde_json::Number>(t) {
                Ok(n) => out.extend_from_slice(n.to_string().as_bytes()),
                Err(_) => out.extend_from_slice(b"null"),
            },
            JValue::Str(s) => write_json_str(s, out),
            JValue::Array(a) => {
                out.push(b'[');
                for (i, x) in a.iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    x.write_json(out);
                }
                out.push(b']');
            }
            JValue::Object(o) => {
                out.push(b'{');
                for (i, (k, v)) in o.iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    write_json_str(k, out);
                    out.push(b':');
                    v.write_json(out);
                }
                out.push(b'}');
            }
            JValue::NdArray(a) => match a.to_nested() {
                Some(v) => v.write_json(out),
                None => out.extend_from_slice(b"null"),
            },
        }
    }

    /// The value as JSON text ([`JValue::write_json`]).
    pub fn to_json_string(&self) -> String {
        let mut out = Vec::new();
        self.write_json(&mut out);
        String::from_utf8(out).expect("JSON text is UTF-8")
    }
}

fn itoa_buf() -> [u8; 40] {
    [0u8; 40]
}

fn fmt_int(b: &mut [u8; 40], v: i128) -> &[u8] {
    let neg = v < 0;
    let mut n = v.unsigned_abs();
    let mut i = b.len();
    loop {
        i -= 1;
        b[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    if neg {
        i -= 1;
        b[i] = b'-';
    }
    &b[i..]
}

/// The bytes a JSON string escapes: controls, '"' and '\\'.
const ESCAPED: [bool; 256] = {
    let mut t = [false; 256];
    let mut c = 0;
    while c < 0x20 {
        t[c] = true;
        c += 1;
    }
    t[b'"' as usize] = true;
    t[b'\\' as usize] = true;
    t
};

/// A JSON string as serde_json escapes it: `"`, `\\` and control characters (`\b \f \n \r \t`,
/// others as `\u00XX`); everything else as is.
pub fn write_json_str(s: &str, out: &mut Vec<u8>) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.reserve(s.len() + 2);
    out.push(b'"');
    let bytes = s.as_bytes();
    // most strings need no escapes: copied whole
    let Some(first) = bytes.iter().position(|&c| ESCAPED[c as usize]) else {
        out.extend_from_slice(bytes);
        out.push(b'"');
        return;
    };
    let mut start = 0;
    for (i, &c) in bytes.iter().enumerate().skip(first) {
        if !ESCAPED[c as usize] {
            continue;
        }
        let esc: &[u8] = match c {
            b'"' => b"\\\"",
            b'\\' => b"\\\\",
            b'\n' => b"\\n",
            b'\r' => b"\\r",
            b'\t' => b"\\t",
            0x08 => b"\\b",
            0x0c => b"\\f",
            0..=0x1f => {
                out.extend_from_slice(&bytes[start..i]);
                out.extend_from_slice(b"\\u00");
                out.push(HEX[(c >> 4) as usize]);
                out.push(HEX[(c & 15) as usize]);
                start = i + 1;
                continue;
            }
            _ => continue,
        };
        out.extend_from_slice(&bytes[start..i]);
        out.extend_from_slice(esc);
        start = i + 1;
    }
    out.extend_from_slice(&bytes[start..]);
    out.push(b'"');
}

impl From<&JValue> for serde_json::Value {
    fn from(v: &JValue) -> Self {
        use serde_json::Value as V;
        match v {
            JValue::Null | JValue::Ext { .. } => V::Null,
            JValue::NdArray(a) => a.to_nested_json().unwrap_or(V::Null),
            JValue::Bool(b) => V::Bool(*b),
            JValue::Int(i) => V::from(*i),
            JValue::UInt(u) => V::from(*u),
            JValue::Float(f) => serde_json::Number::from_f64(*f).map(V::Number).unwrap_or(V::Null),
            JValue::BigNum(t) => serde_json::from_str::<serde_json::Number>(t)
                .map(V::Number)
                .unwrap_or(V::Null),
            JValue::Str(s) => V::String(s.to_string()),
            JValue::Array(a) => V::Array(a.iter().map(V::from).collect()),
            JValue::Object(o) => V::Object(o.iter().map(|(k, v)| (k.to_string(), V::from(v))).collect()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_text_matches_serde_json() {
        let text = r#"{"a":[1,-2,3.5,1e300,-0.0,18446744073709551615,-9223372036854775808],"s":"q\"\\\n\r\t\b\f\u0001\u001f é ✓ \ud83d\ude00","n":null,"t":true,"f":false,"e":{},"l":[],"big":123456789012345678901234567890,"x":1.0,"y":2.5e-8}"#;
        let v: JValue = serde_json::from_str::<serde_json::Value>(text).unwrap().into();
        let want = serde_json::to_string(&serde_json::Value::from(&v)).unwrap();
        assert_eq!(v.to_json_string(), want);
        let nd = JValue::NdArray(Box::new(NdArray {
            dtype: DType::Int16,
            dims: vec![2],
            order: Order::RowMajor,
            complex: false,
            data: vec![1, 0, 2, 0],
        }));
        assert_eq!(nd.to_json_string(), "[1,2]");
        let c = NdArray {
            complex: true,
            ..match &nd {
                JValue::NdArray(a) => (**a).clone(),
                _ => unreachable!(),
            }
        };
        assert_eq!(JValue::NdArray(Box::new(c)).to_json_string(), "null");
        for v in [
            JValue::Float(f64::NAN),
            JValue::BigNum("x".into()),
            JValue::Ext { kind: 1, bytes: vec![] },
        ] {
            assert_eq!(v.to_json_string(), "null");
        }
    }

    #[test]
    fn nd_arrays_render_as_nested_lists() {
        let le = |v: &[i16]| v.iter().flat_map(|x| x.to_le_bytes()).collect::<Vec<u8>>();
        let rm = NdArray {
            dtype: DType::Int16,
            dims: vec![2, 3],
            order: Order::RowMajor,
            complex: false,
            data: le(&[1, 2, 3, 4, 5, 6]),
        };
        assert_eq!(rm.to_nested_json().unwrap().to_string(), "[[1,2,3],[4,5,6]]");
        let cm = NdArray {
            order: Order::ColMajor,
            ..rm.clone()
        };
        assert_eq!(cm.to_nested_json().unwrap().to_string(), "[[1,3,5],[2,4,6]]");
        let f = NdArray {
            dtype: DType::Float32,
            dims: vec![2],
            order: Order::RowMajor,
            complex: false,
            data: [0.1f32, -2.5].iter().flat_map(|x| x.to_le_bytes()).collect(),
        };
        assert_eq!(f.to_nested_json().unwrap().to_string(), "[0.1,-2.5]");
        let c = NdArray {
            dtype: DType::Char,
            dims: vec![2, 2],
            order: Order::RowMajor,
            complex: false,
            data: b"hijk".to_vec(),
        };
        assert_eq!(c.to_nested_json().unwrap().to_string(), r#"["hi","jk"]"#);
        assert_eq!(f16_to_f32(0x3C00), 1.0);
        assert_eq!(f16_to_f32(0x0001), 5.960_464_5e-8);
        assert!(f16_to_f32(0x7E00).is_nan());
    }

    #[test]
    fn json_round_trip_keeps_order_and_numbers() {
        let text =
            r#"{"z":1,"a":[1.5,-2,18446744073709551615,123456789012345678901234567890],"m":{"k":null,"b":true}}"#;
        let v: JValue = serde_json::from_str::<serde_json::Value>(text).unwrap().into();
        assert!(matches!(v.get("a").unwrap().as_array().unwrap()[3], JValue::BigNum(_)));
        let back = serde_json::to_string(&serde_json::Value::from(&v)).unwrap();
        assert_eq!(back, text);
    }
}
