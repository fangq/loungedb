//! lounge-collate: CouchDB's collation of JSON values, as a comparator and as byte-sortable
//! keys.
//!
//! Two collations, as CouchDB has them:
//!
//! - [`Collation::Unicode`], the default for views (`couch_ejson_compare:less/2` and its C NIF):
//!   `null < false < true < numbers < strings < arrays < objects`. Numbers compare by value;
//!   strings and object keys by the Unicode Collation Algorithm with the CLDR root collation at
//!   tertiary strength (ICU's root collator; here ICU4X); arrays element by element, a prefix
//!   first; objects member by member (key, then value) in their stored order, fewer members
//!   first.
//! - [`Collation::Raw`], for views with `"options": {"collation": "raw"}`: Erlang term order,
//!   `numbers < false < null < true < objects < arrays < strings`, strings by bytes.
//!
//! [`sort_key`] encodes a value so that comparing encodings byte by byte gives the same order
//! as [`compare`]; equal encodings mean equal values under the collation. Encodings are
//! self-delimiting, so a view row key is the key's encoding followed by the document id
//! ([`view_row_key`]). Unicode sort keys depend on the collator: an index that stores them
//! must record [`COLLATOR_VERSION`] and be rebuilt when it changes.
//!
//! N-D arrays collate as the nested lists they stand for. Extension values have no JSON form
//! and collate as `null`.

mod number;

use std::borrow::Cow;
use std::cmp::Ordering;
use std::sync::LazyLock;

use icu_collator::options::CollatorOptions;
use icu_collator::CollatorBorrowed;
use lounge_jvalue::JValue;

/// Which collation to use.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Collation {
    /// CouchDB's default: ICU (UCA) string collation, `null < false < true < number < string <
    /// array < object`.
    #[default]
    Unicode,
    /// `"collation": "raw"`: Erlang term order, strings by bytes.
    Raw,
}

impl Collation {
    /// The collation a view's `options.collation` asks for.
    pub fn from_option(name: Option<&str>) -> Collation {
        match name {
            Some("raw") => Collation::Raw,
            _ => Collation::Unicode,
        }
    }
}

/// Identifies the string collator behind Unicode sort keys. Stored sort keys are only valid
/// for the version that made them; the dependency is pinned to this minor version.
pub const COLLATOR_VERSION: &str = "icu4x-collator-2.4/cldr-root/tertiary";

/// A sort key above every JSON value (CouchDB's `?MAX_JSON_OBJ`), for open-ended ranges.
pub const MAX_SORT_KEY: &[u8] = &[0xFF];

static COLLATOR: LazyLock<CollatorBorrowed<'static>> = LazyLock::new(|| {
    CollatorBorrowed::try_new(Default::default(), CollatorOptions::default())
        .expect("the root collation data is compiled in")
});

/// Compares two strings as CouchDB's ICU collator does (CLDR root, tertiary strength).
pub fn compare_strings(a: &str, b: &str) -> Ordering {
    if a == b {
        return Ordering::Equal;
    }
    COLLATOR.compare(a, b)
}

/// Whether two strings collate equal: [`compare_strings`] is `Equal`. Distinct strings of
/// printable ASCII never do (none of those characters is ignorable, and each weighs apart
/// at the tertiary level), so only the others go to the collator.
pub fn strings_equal(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    let printable = |s: &str| s.bytes().all(|c| (0x20..0x7f).contains(&c));
    if printable(a) && printable(b) {
        return false;
    }
    COLLATOR.compare(a, b) == Ordering::Equal
}

/// Compares two strings given as bytes; ill-formed UTF-8 counts as U+FFFD, which sorts after
/// every other character (so CouchDB's `<<255,255,255,255>>` "max string" works here too).
pub fn compare_strings_utf8(a: &[u8], b: &[u8]) -> Ordering {
    if a == b {
        return Ordering::Equal;
    }
    COLLATOR.compare_utf8(a, b)
}

/// Compares two values under the default (Unicode) collation.
pub fn compare(a: &JValue, b: &JValue) -> Ordering {
    compare_unicode(a, b)
}

/// Compares two values under a collation.
pub fn compare_with(a: &JValue, b: &JValue, c: Collation) -> Ordering {
    match c {
        Collation::Unicode => compare_unicode(a, b),
        Collation::Raw => compare_raw(a, b),
    }
}

/// Compares view rows: by key, then by document id (bytes), as `less_json_ids/2` does.
pub fn compare_rows(ka: &JValue, ida: &str, kb: &JValue, idb: &str, c: Collation) -> Ordering {
    compare_with(ka, kb, c).then_with(|| ida.as_bytes().cmp(idb.as_bytes()))
}

fn is_number(v: &JValue) -> bool {
    matches!(
        v,
        JValue::Int(_) | JValue::UInt(_) | JValue::Float(_) | JValue::BigNum(_)
    )
}

/// Type rank under the Unicode collation.
fn rank_unicode(v: &JValue) -> u8 {
    match v {
        JValue::Null | JValue::Ext { .. } => 0,
        JValue::Bool(false) => 1,
        JValue::Bool(true) => 2,
        JValue::Int(_) | JValue::UInt(_) | JValue::Float(_) | JValue::BigNum(_) => 3,
        JValue::Str(_) => 4,
        JValue::Array(_) | JValue::NdArray(_) => 5,
        JValue::Object(_) => 6,
    }
}

/// Type rank under Erlang term order (number < atom < tuple < list < binary; atoms by name).
fn rank_raw(v: &JValue) -> u8 {
    match v {
        JValue::Int(_) | JValue::UInt(_) | JValue::Float(_) | JValue::BigNum(_) => 0,
        JValue::Bool(false) => 1,
        JValue::Null | JValue::Ext { .. } => 2,
        JValue::Bool(true) => 3,
        JValue::Object(_) => 4,
        JValue::Array(_) | JValue::NdArray(_) => 5,
        JValue::Str(_) => 6,
    }
}

/// The items of an array value; N-D arrays as their nested lists.
fn items(v: &JValue) -> Cow<'_, [JValue]> {
    match v {
        JValue::Array(a) => Cow::Borrowed(a.as_slice()),
        JValue::NdArray(a) => match a.to_nested() {
            Some(JValue::Array(x)) => Cow::Owned(x),
            Some(other) => Cow::Owned(vec![other]),
            None => Cow::Owned(Vec::new()), // complex arrays: no list form yet
        },
        _ => unreachable!("items() of a non-array"),
    }
}

/// Compares two sequences element by element, a prefix first.
fn compare_seq(x: &[JValue], y: &[JValue], f: fn(&JValue, &JValue) -> Ordering) -> Ordering {
    for (p, q) in x.iter().zip(y) {
        let o = f(p, q);
        if o != Ordering::Equal {
            return o;
        }
    }
    x.len().cmp(&y.len())
}

fn compare_unicode(a: &JValue, b: &JValue) -> Ordering {
    let (ra, rb) = (rank_unicode(a), rank_unicode(b));
    if ra != rb {
        return ra.cmp(&rb);
    }
    match (a, b) {
        _ if is_number(a) => number::compare(a, b),
        (JValue::Str(x), JValue::Str(y)) => compare_strings(x, y),
        (JValue::Object(x), JValue::Object(y)) => {
            for ((ka, va), (kb, vb)) in x.iter().zip(y) {
                let o = compare_strings(ka, kb).then_with(|| compare_unicode(va, vb));
                if o != Ordering::Equal {
                    return o;
                }
            }
            x.len().cmp(&y.len())
        }
        _ if ra == 5 => compare_seq(&items(a), &items(b), compare_unicode),
        _ => Ordering::Equal, // null/ext, false, true
    }
}

fn compare_raw(a: &JValue, b: &JValue) -> Ordering {
    let (ra, rb) = (rank_raw(a), rank_raw(b));
    if ra != rb {
        return ra.cmp(&rb);
    }
    match (a, b) {
        _ if is_number(a) => number::compare(a, b),
        (JValue::Str(x), JValue::Str(y)) => x.as_bytes().cmp(y.as_bytes()),
        (JValue::Object(x), JValue::Object(y)) => {
            for ((ka, va), (kb, vb)) in x.iter().zip(y) {
                let o = ka.as_bytes().cmp(kb.as_bytes()).then_with(|| compare_raw(va, vb));
                if o != Ordering::Equal {
                    return o;
                }
            }
            x.len().cmp(&y.len())
        }
        _ if ra == 5 => compare_seq(&items(a), &items(b), compare_raw),
        _ => Ordering::Equal,
    }
}

// ---------------------------------------------------------------------------------------------
// sort keys
// ---------------------------------------------------------------------------------------------

/// End of an array or object in a sort key; lower than any tag or member marker.
const END: u8 = 0x00;
/// Marks an object member in a sort key.
const MEMBER: u8 = 0x01;

/// Appends bytes so that they stay sortable and self-delimiting: 0x00 becomes 0x00 0xFF, and
/// the end is 0x00 0x01.
fn push_escaped(out: &mut Vec<u8>, bytes: &[u8]) {
    for &b in bytes {
        out.push(b);
        if b == 0 {
            out.push(0xFF);
        }
    }
    out.extend_from_slice(&[0x00, 0x01]);
}

/// The ICU sort key of a string (no terminator).
pub fn string_sort_key(s: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(s.len() * 2 + 8);
    let Ok(()) = COLLATOR.write_sort_key_to(s, &mut key);
    key
}

/// The sort key of a value under the default (Unicode) collation.
pub fn sort_key(v: &JValue) -> Vec<u8> {
    sort_key_with(v, Collation::Unicode)
}

/// The sort key of a value under a collation.
pub fn sort_key_with(v: &JValue, c: Collation) -> Vec<u8> {
    let mut out = Vec::new();
    write_sort_key(v, c, &mut out);
    out
}

/// The B-tree key of a view row: the sort key of `key`, then the document id's bytes.
pub fn view_row_key(key: &JValue, doc_id: &str, c: Collation) -> Vec<u8> {
    let mut out = Vec::new();
    write_sort_key(key, c, &mut out);
    out.extend_from_slice(doc_id.as_bytes());
    out
}

/// Appends the sort key of a value to `out`.
pub fn write_sort_key(v: &JValue, c: Collation, out: &mut Vec<u8>) {
    match c {
        Collation::Unicode => write_unicode(v, out),
        Collation::Raw => write_raw(v, out),
    }
}

fn write_unicode(v: &JValue, out: &mut Vec<u8>) {
    match v {
        JValue::Null | JValue::Ext { .. } => out.push(0x10),
        JValue::Bool(false) => out.push(0x20),
        JValue::Bool(true) => out.push(0x30),
        JValue::Int(_) | JValue::UInt(_) | JValue::Float(_) | JValue::BigNum(_) => {
            out.push(0x40);
            number::Num::of(v).expect("a number").encode(out);
        }
        JValue::Str(s) => {
            out.push(0x50);
            push_escaped(out, &string_sort_key(s));
        }
        JValue::Array(_) | JValue::NdArray(_) => {
            out.push(0x60);
            for x in items(v).iter() {
                write_unicode(x, out);
            }
            out.push(END);
        }
        JValue::Object(m) => {
            out.push(0x70);
            for (k, x) in m {
                out.push(MEMBER);
                push_escaped(out, &string_sort_key(k));
                write_unicode(x, out);
            }
            out.push(END);
        }
    }
}

fn write_raw(v: &JValue, out: &mut Vec<u8>) {
    match v {
        JValue::Int(_) | JValue::UInt(_) | JValue::Float(_) | JValue::BigNum(_) => {
            out.push(0x10);
            number::Num::of(v).expect("a number").encode(out);
        }
        JValue::Bool(false) => out.push(0x20),
        JValue::Null | JValue::Ext { .. } => out.push(0x21),
        JValue::Bool(true) => out.push(0x22),
        JValue::Object(m) => {
            out.push(0x30);
            for (k, x) in m {
                out.push(MEMBER);
                push_escaped(out, k.as_bytes());
                write_raw(x, out);
            }
            out.push(END);
        }
        JValue::Array(_) | JValue::NdArray(_) => {
            out.push(0x40);
            for x in items(v).iter() {
                write_raw(x, out);
            }
            out.push(END);
        }
        JValue::Str(s) => {
            out.push(0x50);
            push_escaped(out, s.as_bytes());
        }
    }
}
