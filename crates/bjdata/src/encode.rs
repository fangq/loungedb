//! BJData Draft 4 writer, ported from jdai's `src/bjdata_write.cpp` (without structure-of-arrays,
//! alignment and JSON-Mmap locators, which come later).
//!
//! `JValue` scalars carry no BJData width, so the defaults write integers as `L` (int64) or `M`
//! (uint64 beyond int64) and floats as `D`, as jdai writes JSON-parsed numbers. With
//! `compact_ints`, integers take the smallest type in jsonlab's order `U i u I m l M L`.

use lounge_jvalue::{DType, JValue, NdArray, Order};

use crate::Error;

/// How a value is written.
#[derive(Clone, Debug)]
pub struct WriteOptions {
    /// Integers in the smallest integer type (jdai/jsonlab `compact`).
    pub compact_ints: bool,
    /// Whole-valued floats as integers too (the rest of jdai's `compact`). This loses the
    /// difference between `1.0` and `1`, so storage leaves it off.
    pub compact_floats: bool,
    /// Lists of at least this many numbers of one kind are written as typed arrays `[$t#n`
    /// (0: never). They then read back as N-D arrays, not lists.
    pub typed_list_min: usize,
}

impl WriteOptions {
    /// What `jdaiconv` writes by default for JSON input.
    pub fn jdai_default() -> Self {
        WriteOptions {
            compact_ints: false,
            compact_floats: false,
            typed_list_min: 2,
        }
    }
    /// What `jdaiconv --compact` writes.
    pub fn jdai_compact() -> Self {
        WriteOptions {
            compact_ints: true,
            compact_floats: true,
            typed_list_min: 2,
        }
    }
    /// Document storage: small integers, floats kept as floats, lists kept as lists, so a JSON
    /// document reads back exactly.
    pub fn storage() -> Self {
        WriteOptions {
            compact_ints: true,
            compact_floats: false,
            typed_list_min: 0,
        }
    }
}

impl Default for WriteOptions {
    fn default() -> Self {
        Self::storage()
    }
}

/// Writes a value.
pub fn encode(v: &JValue, o: &WriteOptions) -> Result<Vec<u8>, Error> {
    let mut out = Vec::new();
    encode_into(v, o, &mut out)?;
    Ok(out)
}

/// Appends a value to `out`.
pub fn encode_into(v: &JValue, o: &WriteOptions, out: &mut Vec<u8>) -> Result<(), Error> {
    Writer { o, out }.any(v)
}

pub(crate) fn marker_of(t: DType) -> u8 {
    match t {
        DType::Int8 => b'i',
        DType::UInt8 => b'U',
        DType::Int16 => b'I',
        DType::UInt16 => b'u',
        DType::Int32 => b'l',
        DType::UInt32 => b'm',
        DType::Int64 => b'L',
        DType::UInt64 => b'M',
        DType::Float16 => b'h',
        DType::Float32 => b'd',
        DType::Float64 => b'D',
        DType::Char => b'C',
        DType::Byte => b'B',
        DType::Bool => b'U',
    }
}

fn marker_bytes(m: u8) -> usize {
    match m {
        b'U' | b'i' => 1,
        b'u' | b'I' => 2,
        b'm' | b'l' => 4,
        _ => 8,
    }
}

/// The smallest marker for a count or length (U u m M).
fn count_marker(c: u64) -> u8 {
    if c <= 0xFF {
        b'U'
    } else if c <= 0xFFFF {
        b'u'
    } else if c <= 0xFFFF_FFFF {
        b'm'
    } else {
        b'M'
    }
}

/// Sign and magnitude of an integer.
fn sign_mag(i: i64) -> (bool, u64) {
    (i < 0, i.unsigned_abs())
}

/// The smallest integer marker holding [lo, hi] in jsonlab's order (`smallest()`).
fn smallest(lo: (bool, u64), hi: (bool, u64)) -> Option<u8> {
    const ORDER: [u8; 8] = [b'U', b'i', b'u', b'I', b'm', b'l', b'M', b'L'];
    ORDER.into_iter().find(|&m| {
        let bits = marker_bytes(m) * 8;
        let signed = matches!(m, b'i' | b'I' | b'l' | b'L');
        [lo, hi].into_iter().all(|(neg, mag)| {
            if !signed {
                (!neg || mag == 0) && (bits == 64 || mag < (1u64 << bits))
            } else {
                let lim = 1u64 << (bits - 1);
                if neg {
                    mag <= lim
                } else {
                    mag < lim
                }
            }
        })
    })
}

/// Sign and magnitude of a whole-valued finite float, None otherwise (`integral()`).
fn float_integral(d: f64) -> Option<(bool, u64)> {
    if d != d.floor() || d.is_infinite() {
        return None;
    }
    let a = d.abs();
    let mag = if a >= 18446744073709551616.0 {
        u64::MAX
    } else {
        a as u64
    };
    Some((d < 0.0, mag))
}

struct Writer<'a> {
    o: &'a WriteOptions,
    out: &'a mut Vec<u8>,
}

impl Writer<'_> {
    fn put(&mut self, b: u8) {
        self.out.push(b);
    }

    fn word(&mut self, v: u64, nb: usize) {
        self.out.extend_from_slice(&v.to_le_bytes()[..nb]);
    }

    fn count(&mut self, c: u64) {
        let m = count_marker(c);
        self.put(m);
        self.word(c, marker_bytes(m));
    }

    fn key(&mut self, s: &str) {
        self.count(s.len() as u64);
        self.out.extend_from_slice(s.as_bytes());
    }

    fn string(&mut self, s: &str) {
        if s.len() == 1 && s.as_bytes()[0] < 128 {
            self.put(b'C');
            self.put(s.as_bytes()[0]);
        } else {
            self.put(b'S');
            self.key(s);
        }
    }

    /// An integer with marker `m` (two's complement, little-endian).
    fn int_with(&mut self, m: u8, neg: bool, mag: u64) {
        self.put(m);
        let bits = if neg { mag.wrapping_neg() } else { mag };
        self.word(bits, marker_bytes(m));
    }

    fn integer(&mut self, neg: bool, mag: u64) {
        if self.o.compact_ints {
            if let Some(m) = smallest((neg, mag), (neg, mag)) {
                return self.int_with(m, neg, mag);
            }
        }
        if !neg && mag > i64::MAX as u64 {
            self.int_with(b'M', false, mag);
        } else {
            self.int_with(b'L', neg, mag);
        }
    }

    fn float(&mut self, d: f64) {
        if self.o.compact_floats {
            if let Some((neg, mag)) = float_integral(d) {
                let m = if d.abs() < 18446744073709551616.0 {
                    smallest((neg, mag), (neg, mag))
                } else {
                    None
                };
                match m {
                    Some(m) => self.int_with(m, neg, mag),
                    None => {
                        // too large for any integer type: its decimal text
                        self.put(b'H');
                        self.key(&format!("{d:.0}"));
                    }
                }
                return;
            }
        }
        self.put(b'D');
        self.word(d.to_bits(), 8);
    }

    fn any(&mut self, v: &JValue) -> Result<(), Error> {
        match v {
            JValue::Null => self.put(b'Z'),
            JValue::Bool(true) => self.put(b'T'),
            JValue::Bool(false) => self.put(b'F'),
            JValue::Int(i) => {
                let (neg, mag) = sign_mag(*i);
                self.integer(neg, mag)
            }
            JValue::UInt(u) => self.integer(false, *u),
            JValue::Float(d) => self.float(*d),
            JValue::BigNum(t) => {
                self.put(b'H');
                self.key(t);
            }
            JValue::Str(s) => self.string(s),
            JValue::Array(items) => self.array(items)?,
            JValue::Object(m) => {
                self.put(b'{');
                for (k, v) in m {
                    self.key(k);
                    self.any(v)?;
                }
                self.put(b'}');
            }
            JValue::NdArray(a) => self.ndarray(a)?,
            JValue::Ext { kind, bytes } => {
                if *kind > i64::MAX as u64 {
                    // readers (jdai's too) take counts above int64 for negative ones
                    return Err(Error::new("an extension type above 2^63-1", self.out.len()));
                }
                self.put(b'E');
                self.count(*kind);
                self.count(bytes.len() as u64);
                self.out.extend_from_slice(bytes);
            }
        }
        Ok(())
    }

    /// The marker a list is written with as a typed array, None when it is not uniform.
    fn uniform(&self, items: &[JValue]) -> Option<u8> {
        if self.o.typed_list_min == 0 || items.len() < self.o.typed_list_min {
            return None;
        }
        if items.iter().all(|x| matches!(x, JValue::Int(_))) {
            let ints = items.iter().map(|x| if let JValue::Int(i) = x { *i } else { 0 });
            let (lo, hi) = ints.fold((i64::MAX, i64::MIN), |(lo, hi), i| (lo.min(i), hi.max(i)));
            return Some(if self.o.compact_ints {
                smallest(sign_mag(lo), sign_mag(hi)).unwrap_or(b'L')
            } else {
                b'L'
            });
        }
        if items.iter().all(|x| matches!(x, JValue::UInt(_))) {
            return Some(b'M');
        }
        if items.iter().all(|x| matches!(x, JValue::Float(_))) && !self.o.compact_floats {
            return Some(b'D');
        }
        None
    }

    fn array(&mut self, items: &[JValue]) -> Result<(), Error> {
        if let Some(m) = self.uniform(items) {
            self.out.extend_from_slice(&[b'[', b'$', m, b'#']);
            self.count(items.len() as u64);
            let nb = marker_bytes(m);
            for x in items {
                match x {
                    JValue::Int(i) => self.word(*i as u64, nb),
                    JValue::UInt(u) => self.word(*u, nb),
                    JValue::Float(d) => self.word(d.to_bits(), 8),
                    _ => unreachable!("uniform list"),
                }
            }
            return Ok(());
        }
        self.put(b'[');
        for x in items {
            self.any(x)?;
        }
        self.put(b']');
        Ok(())
    }

    fn dims_list(&mut self, dims: &[u64]) {
        let mx = dims.iter().copied().max().unwrap_or(0);
        let m = count_marker(mx);
        self.out.extend_from_slice(&[b'[', b'$', m, b'#']);
        self.count(dims.len() as u64);
        for &d in dims {
            self.word(d, marker_bytes(m));
        }
    }

    fn ndarray(&mut self, a: &NdArray) -> Result<(), Error> {
        if a.complex {
            return Err(Error::new(
                "complex arrays have no plain BJData form; encode them as JData first",
                0,
            ));
        }
        let expect = a.len().checked_mul(a.dtype.size() as u64);
        if expect != Some(a.data.len() as u64) {
            return Err(Error::new("an N-D array whose data do not match its dimensions", 0));
        }
        if a.dtype == DType::Bool {
            if a.dims.len() > 1 && a.order == Order::ColMajor {
                return Err(Error::new("column-major boolean arrays are not supported yet", 0));
            }
            self.bool_nested(a, 0, 0);
            return Ok(());
        }
        self.out.extend_from_slice(&[b'[', b'$', marker_of(a.dtype), b'#']);
        match a.dims.len() {
            0 => self.count(1),
            1 => self.count(a.dims[0]),
            _ if a.order == Order::ColMajor => {
                self.put(b'[');
                self.dims_list(&a.dims);
                self.put(b']');
            }
            _ => self.dims_list(&a.dims),
        }
        self.out.extend_from_slice(&a.data);
        Ok(())
    }

    /// Booleans have no typed form: nested lists of T/F in row-major order.
    fn bool_nested(&mut self, a: &NdArray, dim: usize, offset: usize) {
        if a.dims.is_empty() {
            self.put(if a.data[0] != 0 { b'T' } else { b'F' });
            return;
        }
        let n = a.dims[dim] as usize;
        let stride: usize = a.dims[dim + 1..].iter().product::<u64>() as usize;
        self.put(b'[');
        for i in 0..n {
            if dim + 1 == a.dims.len() {
                self.put(if a.data[offset + i] != 0 { b'T' } else { b'F' });
            } else {
                self.bool_nested(a, dim + 1, offset + i * stride);
            }
        }
        self.put(b']');
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smallest_follows_jsonlab_order() {
        assert_eq!(smallest((false, 0), (false, 0)), Some(b'U'));
        assert_eq!(smallest((false, 255), (false, 255)), Some(b'U'));
        assert_eq!(smallest((true, 1), (true, 1)), Some(b'i'));
        assert_eq!(smallest((true, 128), (true, 128)), Some(b'i'));
        assert_eq!(smallest((true, 129), (true, 129)), Some(b'I'));
        assert_eq!(smallest((false, 256), (false, 256)), Some(b'u'));
        assert_eq!(smallest((false, 65536), (false, 65536)), Some(b'm'));
        assert_eq!(smallest((true, 1), (false, 200)), Some(b'I'));
        assert_eq!(smallest((false, u64::MAX), (false, u64::MAX)), Some(b'M'));
        assert_eq!(smallest((true, 1 << 63), (true, 1 << 63)), Some(b'L'));
    }
}
