//! Reading inside a stored BJData file (a JData encoding such as `.bnii` or `.jdb`) without
//! reading all of it.
//!
//! [`skeleton`] reads a file's structure: everything but the large typed arrays (a payload,
//! `[$B#n`, above [`SPAN_MIN`] bytes), which it notes by position ([`span`]) and steps over.
//! From that:
//!
//! - [`value_at`]: a member of the file, by JSON path (payloads read only if it holds them);
//! - [`read_region`]: a region of a JData array in the file, decoding no more than needed:
//!   with `_ArrayChunks_`, the tiles the region meets; with one zlib payload and
//!   `_ArrayZipOffsets_` (`[[compressed, uncompressed], ...]`, blocks deflated apart, as
//!   pyjdata's multi-threaded zlib writes them), the blocks the region's bytes are in;
//!   otherwise the whole payload.

use std::collections::HashMap;
use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom};

use lounge_jdata::{Codec, Layout};
use lounge_jvalue::{DType, JValue, NdArray, Object, Order};

/// Typed arrays at least this large are noted by position, not read.
pub const SPAN_MIN: u64 = 64 << 10;

/// The extension kind marking a payload left in the file: 8-byte offset, 8-byte length.
const SPAN: u64 = 0x7370_616e; // "span"

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("not BJData this reader takes: {0}")]
    Format(String),
    #[error("{0}")]
    JData(String),
}

fn fmt<T>(m: impl Into<String>) -> Result<T, Error> {
    Err(Error::Format(m.into()))
}

/// A payload's position: (offset, length) in the file.
pub fn span(v: &JValue) -> Option<(u64, u64)> {
    match v {
        JValue::Ext { kind: SPAN, bytes } if bytes.len() == 16 => Some((
            u64::from_be_bytes(bytes[..8].try_into().expect("8")),
            u64::from_be_bytes(bytes[8..].try_into().expect("8")),
        )),
        _ => None,
    }
}

fn span_value(at: u64, len: u64) -> JValue {
    let mut b = at.to_be_bytes().to_vec();
    b.extend_from_slice(&len.to_be_bytes());
    JValue::Ext { kind: SPAN, bytes: b }
}

struct Rd {
    r: BufReader<File>,
    at: u64,
    len: u64,
    depth: usize,
}

fn size_of(t: u8) -> Option<u64> {
    Some(match t {
        b'i' | b'U' | b'B' | b'C' => 1,
        b'I' | b'u' | b'h' => 2,
        b'l' | b'm' | b'd' => 4,
        b'L' | b'M' | b'D' => 8,
        b'T' | b'F' | b'Z' => 0,
        _ => return None,
    })
}

fn dtype_of(t: u8) -> Option<DType> {
    Some(match t {
        b'i' => DType::Int8,
        b'U' | b'B' => DType::UInt8,
        b'I' => DType::Int16,
        b'u' => DType::UInt16,
        b'l' => DType::Int32,
        b'm' => DType::UInt32,
        b'L' => DType::Int64,
        b'M' => DType::UInt64,
        b'h' => DType::Float16,
        b'd' => DType::Float32,
        b'D' => DType::Float64,
        _ => return None,
    })
}

impl Rd {
    fn byte(&mut self) -> Result<u8, Error> {
        let mut b = [0u8; 1];
        self.r.read_exact(&mut b)?;
        self.at += 1;
        Ok(b[0])
    }

    fn bytes(&mut self, n: u64) -> Result<Vec<u8>, Error> {
        if n > self.len.saturating_sub(self.at) {
            return fmt("a length past the end of the file");
        }
        let mut b = vec![0u8; n as usize];
        self.r.read_exact(&mut b)?;
        self.at += n;
        Ok(b)
    }

    fn skip(&mut self, n: u64) -> Result<(), Error> {
        if n > self.len.saturating_sub(self.at) {
            return fmt("a length past the end of the file");
        }
        self.r.seek_relative(n as i64)?;
        self.at += n;
        Ok(())
    }

    fn peek(&mut self) -> Result<u8, Error> {
        let b = self.byte()?;
        self.r.seek_relative(-1)?;
        self.at -= 1;
        Ok(b)
    }

    /// An integer after its marker.
    fn int_of(&mut self, t: u8) -> Result<i128, Error> {
        let n = size_of(t).filter(|_| matches!(t, b'i' | b'U' | b'I' | b'u' | b'l' | b'm' | b'L' | b'M'));
        let Some(n) = n else {
            return fmt(format!("{:?} is no integer marker", t as char));
        };
        let b = self.bytes(n)?;
        Ok(match t {
            b'i' => b[0] as i8 as i128,
            b'U' => b[0] as i128,
            b'I' => i16::from_le_bytes([b[0], b[1]]) as i128,
            b'u' => u16::from_le_bytes([b[0], b[1]]) as i128,
            b'l' => i32::from_le_bytes(b[..4].try_into().expect("4")) as i128,
            b'm' => u32::from_le_bytes(b[..4].try_into().expect("4")) as i128,
            b'L' => i64::from_le_bytes(b[..8].try_into().expect("8")) as i128,
            _ => u64::from_le_bytes(b[..8].try_into().expect("8")) as i128,
        })
    }

    /// A length or count: an integer, non-negative.
    fn count(&mut self) -> Result<u64, Error> {
        let t = self.byte()?;
        let n = self.int_of(t)?;
        u64::try_from(n).map_err(|_| Error::Format("a negative length".into()))
    }

    /// A container's count after `#`: an integer, or N-D dimensions (their product).
    fn dims(&mut self) -> Result<(u64, Option<Vec<u64>>), Error> {
        if self.peek()? == b'[' {
            let v = self.value()?;
            let dims: Option<Vec<u64>> = match &v {
                JValue::Array(a) => a.iter().map(as_u64).collect(),
                JValue::NdArray(a) => match a.to_nested() {
                    Some(JValue::Array(a)) => a.iter().map(as_u64).collect(),
                    _ => None,
                },
                _ => None,
            };
            let dims = dims.ok_or_else(|| Error::Format("bad N-D dimensions".into()))?;
            let n = dims.iter().try_fold(1u64, |a, d| a.checked_mul(*d));
            return Ok((
                n.ok_or_else(|| Error::Format("dimensions overflow".into()))?,
                Some(dims),
            ));
        }
        Ok((self.count()?, None))
    }

    fn scalar(&mut self, t: u8) -> Result<JValue, Error> {
        Ok(match t {
            b'Z' => JValue::Null,
            b'T' => JValue::Bool(true),
            b'F' => JValue::Bool(false),
            b'i' | b'I' | b'l' | b'L' => JValue::Int(self.int_of(t)? as i64),
            b'U' | b'u' | b'm' | b'M' | b'B' => {
                let t = if t == b'B' { b'U' } else { t };
                JValue::UInt(self.int_of(t)? as u64)
            }
            b'h' => {
                let b = self.bytes(2)?;
                JValue::Float(half(u16::from_le_bytes([b[0], b[1]])))
            }
            b'd' => JValue::Float(f32::from_le_bytes(self.bytes(4)?[..4].try_into().expect("4")) as f64),
            b'D' => JValue::Float(f64::from_le_bytes(self.bytes(8)?[..8].try_into().expect("8"))),
            b'C' => JValue::Str(char::from(self.byte()?).to_string().into()),
            b'S' | b'H' => {
                let n = self.count()?;
                let s = String::from_utf8(self.bytes(n)?).map_err(|_| Error::Format("a string not UTF-8".into()))?;
                if t == b'H' {
                    JValue::BigNum(s.into())
                } else {
                    JValue::Str(s.into())
                }
            }
            b'[' => self.array()?,
            b'{' => self.object()?,
            t => return fmt(format!("marker {:?}", t as char)),
        })
    }

    fn value(&mut self) -> Result<JValue, Error> {
        loop {
            let t = self.byte()?;
            if t != b'N' {
                return self.scalar(t);
            }
        }
    }

    fn nest(&mut self) -> Result<(), Error> {
        self.depth += 1;
        if self.depth > 256 {
            return fmt("nested too deep");
        }
        Ok(())
    }

    fn array(&mut self) -> Result<JValue, Error> {
        self.nest()?;
        let mut typ = None;
        let mut count = None;
        let mut dims = None;
        if self.peek()? == b'$' {
            self.byte()?;
            let t = self.byte()?;
            if matches!(t, b'[' | b'{') {
                return fmt("structure-of-arrays containers");
            }
            typ = Some(t);
            if self.byte()? != b'#' {
                return fmt("a typed container without a count");
            }
            let (n, d) = self.dims()?;
            count = Some(n);
            dims = d;
        } else if self.peek()? == b'#' {
            self.byte()?;
            let (n, d) = self.dims()?;
            count = Some(n);
            dims = d;
        }
        let out = match (typ, count) {
            (Some(t), Some(n)) => {
                let es = size_of(t).ok_or_else(|| Error::Format(format!("typed {:?}", t as char)))?;
                let bytes = n
                    .checked_mul(es)
                    .ok_or_else(|| Error::Format("a size overflow".into()))?;
                if bytes >= SPAN_MIN {
                    // a payload: where it is
                    let at = self.at;
                    self.skip(bytes)?;
                    span_value(at, bytes)
                } else if let Some(dt) = dtype_of(t) {
                    let data = self.bytes(bytes)?;
                    let nd = NdArray {
                        dtype: dt,
                        dims: dims.clone().unwrap_or_else(|| vec![n]),
                        order: Order::RowMajor,
                        complex: false,
                        data,
                    };
                    // N-D arrays, and bytes (a payload: one value, not a list of tiles), stay
                    // typed; other short lists read as lists
                    if dims.is_some() || matches!(t, b'B' | b'U') {
                        JValue::NdArray(Box::new(nd))
                    } else {
                        nd.to_nested().unwrap_or(JValue::Array(Vec::new()))
                    }
                } else {
                    // T, F, Z, C typed: the values themselves
                    let mut a = Vec::with_capacity(n.min(1 << 16) as usize);
                    for _ in 0..n {
                        a.push(self.scalar(t)?);
                    }
                    JValue::Array(a)
                }
            }
            (None, Some(n)) => {
                let mut a = Vec::with_capacity(n.min(1 << 16) as usize);
                for _ in 0..n {
                    a.push(self.value()?);
                }
                JValue::Array(a)
            }
            _ => {
                let mut a = Vec::new();
                loop {
                    let t = self.byte()?;
                    match t {
                        b']' => break,
                        b'N' => continue,
                        t => a.push(self.scalar(t)?),
                    }
                }
                JValue::Array(a)
            }
        };
        self.depth -= 1;
        Ok(out)
    }

    fn key(&mut self) -> Result<Box<str>, Error> {
        let n = self.count()?;
        String::from_utf8(self.bytes(n)?)
            .map(String::into_boxed_str)
            .map_err(|_| Error::Format("a key not UTF-8".into()))
    }

    fn object(&mut self) -> Result<JValue, Error> {
        self.nest()?;
        let mut o = Object::new();
        let mut typ = None;
        let mut count = None;
        if self.peek()? == b'$' {
            self.byte()?;
            typ = Some(self.byte()?);
            if self.byte()? != b'#' {
                return fmt("a typed object without a count");
            }
            count = Some(self.count()?);
        } else if self.peek()? == b'#' {
            self.byte()?;
            count = Some(self.count()?);
        }
        match count {
            Some(n) => {
                for _ in 0..n {
                    let k = self.key()?;
                    let v = match typ {
                        Some(t) => self.scalar(t)?,
                        None => self.value()?,
                    };
                    o.insert(k, v);
                }
            }
            None => loop {
                // a key, or the end (no-ops may come between)
                let t = self.peek()?;
                if t == b'}' {
                    self.byte()?;
                    break;
                }
                if t == b'N' {
                    self.byte()?;
                    continue;
                }
                let k = self.key()?;
                let v = self.value()?;
                o.insert(k, v);
            },
        }
        self.depth -= 1;
        Ok(JValue::Object(o))
    }
}

fn half(h: u16) -> f64 {
    let s = if h & 0x8000 != 0 { -1.0 } else { 1.0 };
    let e = ((h >> 10) & 0x1f) as i32;
    let m = (h & 0x3ff) as f64;
    s * match e {
        0 => m * 2f64.powi(-24),
        31 => {
            if m == 0.0 {
                f64::INFINITY
            } else {
                f64::NAN
            }
        }
        e => (1.0 + m / 1024.0) * 2f64.powi(e - 15),
    }
}

fn as_u64(v: &JValue) -> Option<u64> {
    match v {
        JValue::Int(i) => u64::try_from(*i).ok(),
        JValue::UInt(u) => Some(*u),
        JValue::Float(f) if *f >= 0.0 && f.fract() == 0.0 => Some(*f as u64),
        _ => None,
    }
}

/// A file's structure, its payloads noted by position.
pub fn skeleton(path: &std::path::Path) -> Result<JValue, Error> {
    let f = File::open(path)?;
    let len = f.metadata()?.len();
    let mut r = Rd {
        r: BufReader::with_capacity(1 << 16, f),
        at: 0,
        len,
        depth: 0,
    };
    r.value()
}

/// Reads a payload's bytes.
fn read_span(file: &mut File, (at, len): (u64, u64)) -> Result<Vec<u8>, Error> {
    let mut b = vec![0u8; len as usize];
    file.seek(SeekFrom::Start(at))?;
    file.read_exact(&mut b)?;
    Ok(b)
}

/// The value at a path (lounge-jdata steps), its payloads read from the file, at most
/// `max` bytes of them.
pub fn value_at(
    path: &std::path::Path,
    skel: &JValue,
    steps: &[lounge_jdata::path::Step],
    max: u64,
) -> Result<Option<JValue>, Error> {
    let Some(v) = lounge_jdata::path::lookup(skel, steps) else {
        return Ok(None);
    };
    let mut v = v.clone();
    let mut total = 0u64;
    fill(&mut v, &mut |sp| {
        total += sp.1;
        Ok(total <= max)
    })?;
    if total > max {
        return Err(Error::JData(format!(
            "that holds {total} bytes of array data: read a region of it (region=, r=) instead"
        )));
    }
    let mut file = File::open(path)?;
    let mut err = None;
    load(&mut v, &mut |sp| match read_span(&mut file, sp) {
        Ok(b) => Some(b),
        Err(e) => {
            err = Some(e);
            None
        }
    });
    if let Some(e) = err {
        return Err(e);
    }
    decode_arrays(&mut v);
    Ok(Some(v))
}

/// Arrays this small read back as plain values (lists of numbers), larger ones as JData.
const PLAIN_MAX: u64 = 4096;

/// The bytes of a payload value: a byte array, or a list of byte values.
fn payload_bytes(v: &JValue) -> Option<Vec<u8>> {
    match v {
        JValue::NdArray(a) if a.dtype.size() == 1 => Some(a.data.clone()),
        JValue::Array(items) => items
            .iter()
            .map(|x| as_u64(x).and_then(|n| u8::try_from(n).ok()))
            .collect(),
        JValue::Str(s) => {
            use base64::Engine;
            base64::engine::general_purpose::STANDARD.decode(s.as_bytes()).ok()
        }
        _ => None,
    }
}

/// Decodes the JData arrays in a value whose payloads are at hand (compressed ones too, as
/// pyjdata writes even small header arrays), into arrays: plain values when small.
fn decode_arrays(v: &mut JValue) {
    if let JValue::Object(o) = v {
        if o.contains_key("_ArrayType_") && o.contains_key("_ArrayZipData_") {
            if let Ok(l) = Layout::of(o) {
                let items = lounge_jdata::array::payloads(o);
                let bytes: Option<Vec<Vec<u8>>> = items.iter().map(|p| payload_bytes(p)).collect();
                if let Some(bytes) = bytes {
                    let lo = vec![0; l.dims.len()];
                    if let Ok(data) = l.read_region(&lo, &l.dims, |c| Ok(bytes[c].clone())) {
                        let nd = NdArray {
                            dtype: l.dtype,
                            dims: l.dims.clone(),
                            order: if l.colmajor { Order::ColMajor } else { Order::RowMajor },
                            complex: false,
                            data,
                        };
                        let n: u64 = l.dims.iter().product();
                        *v = match nd.to_nested() {
                            Some(plain) if n <= PLAIN_MAX => plain,
                            _ => JValue::NdArray(Box::new(nd)),
                        };
                        return;
                    }
                }
            }
        }
    }
    match v {
        JValue::Object(o) => o.values_mut().for_each(decode_arrays),
        JValue::Array(a) => a.iter_mut().for_each(decode_arrays),
        _ => {}
    }
}

fn fill(v: &mut JValue, f: &mut dyn FnMut((u64, u64)) -> Result<bool, Error>) -> Result<(), Error> {
    if let Some(sp) = span(v) {
        f(sp)?;
        return Ok(());
    }
    match v {
        JValue::Object(o) => o.values_mut().try_for_each(|x| fill(x, f)),
        JValue::Array(a) => a.iter_mut().try_for_each(|x| fill(x, f)),
        _ => Ok(()),
    }
}

/// Replaces each payload by its bytes (a uint8 array, which renders as JData does).
fn load(v: &mut JValue, f: &mut dyn FnMut((u64, u64)) -> Option<Vec<u8>>) {
    if let Some(sp) = span(v) {
        if let Some(b) = f(sp) {
            *v = JValue::NdArray(Box::new(NdArray {
                dtype: DType::UInt8,
                dims: vec![b.len() as u64],
                order: Order::RowMajor,
                complex: false,
                data: b,
            }));
        }
        return;
    }
    match v {
        JValue::Object(o) => o.values_mut().for_each(|x| load(x, f)),
        JValue::Array(a) => a.iter_mut().for_each(|x| load(x, f)),
        _ => {}
    }
}

/// How a region was read: blocks or tiles decoded, of how many.
#[derive(Debug, Default, PartialEq)]
pub struct Cost {
    pub decoded: usize,
    pub of: usize,
    /// Compressed bytes read from the file.
    pub read: u64,
}

/// `_ArrayZipOffsets_` as (compressed, uncompressed) pairs, the last the totals.
fn offsets(o: &Object) -> Option<Vec<(u64, u64)>> {
    let rows = match o.get("_ArrayZipOffsets_")? {
        JValue::Array(a) => a.clone(),
        JValue::NdArray(a) => match a.to_nested()? {
            JValue::Array(a) => a,
            _ => return None,
        },
        _ => return None,
    };
    rows.iter()
        .map(|r| match r {
            JValue::Array(p) if p.len() == 2 => Some((as_u64(&p[0])?, as_u64(&p[1])?)),
            JValue::NdArray(a) => match a.to_nested()? {
                JValue::Array(p) if p.len() == 2 => Some((as_u64(&p[0])?, as_u64(&p[1])?)),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// Region `[lo, hi)` of the JData array object `o` (from the file's skeleton), as
/// [`Layout::read_region`] gives it.
pub fn read_region(
    path: &std::path::Path,
    o: &Object,
    lo: &[u64],
    hi: &[u64],
) -> Result<(Layout, Vec<u8>, Cost), Error> {
    let jerr = |e: lounge_jdata::Error| Error::JData(e.to_string());
    let l = Layout::of(o).map_err(jerr)?;
    // each payload: where it is in the file, or (a small one) its bytes
    let parts: Vec<Result<(u64, u64), Vec<u8>>> = lounge_jdata::array::payloads(o)
        .into_iter()
        .map(|p| match span(p) {
            Some(sp) => Ok(Ok(sp)),
            None => payload_bytes(p)
                .map(Err)
                .ok_or_else(|| Error::JData("an array payload neither in the file nor bytes".into())),
        })
        .collect::<Result<_, _>>()?;
    let mut file = File::open(path)?;
    let mut cost = Cost::default();
    let blocks = offsets(o).filter(|b| b.len() >= 2);
    let one_span = match parts.as_slice() {
        [Ok(sp)] => Some(*sp),
        _ => None,
    };
    if let (true, Some((span_at, span_len)), Some(blocks)) = (
        l.grid.ntiles <= 1 && l.codec == Codec::Zlib && l.shuffle <= 1,
        one_span,
        blocks,
    ) {
        let es = l.dtype.size() as u64;
        let total = l.grid.full.iter().product::<u64>() * es;
        let (last_c, last_u) = *blocks.last().expect("two");
        if last_u != total || last_c > span_len || blocks.windows(2).any(|w| w[1].0 < w[0].0 || w[1].1 < w[0].1) {
            return Err(Error::JData("_ArrayZipOffsets_ does not describe the payload".into()));
        }
        // the region's bytes, as runs along the last (storage) dimension
        let st = |v: &[u64]| -> Vec<u64> {
            if l.colmajor {
                v.iter().rev().copied().collect()
            } else {
                v.to_vec()
            }
        };
        let (slo, shi) = (st(lo), st(hi));
        let full = &l.grid.full;
        let nd = full.len();
        for k in 0..nd {
            if slo[k] > shi[k] || shi[k] > full[k] {
                return Err(Error::JData(format!("dimension {k} out of range")));
            }
        }
        let n: u64 = slo.iter().zip(&shi).map(|(a, b)| b - a).product();
        let mut out = Vec::with_capacity((n * es) as usize);
        if n == 0 {
            return Ok((l, out, cost));
        }
        // strides in elements
        let mut stride = vec![1u64; nd];
        for k in (0..nd.saturating_sub(1)).rev() {
            stride[k] = stride[k + 1] * full[k + 1];
        }
        let run = (shi[nd - 1] - slo[nd - 1]) * es;
        let mut decoded: HashMap<usize, Vec<u8>> = HashMap::new();
        let nblocks = blocks.len() - 1;
        cost.of = nblocks;
        let mut idx: Vec<u64> = slo[..nd - 1].to_vec();
        loop {
            let start_el: u64 = idx.iter().zip(&stride).map(|(i, s)| i * s).sum::<u64>() + slo[nd - 1];
            let (mut b0, b1) = (start_el * es, start_el * es + run);
            while b0 < b1 {
                // the block holding byte b0
                let k = blocks.partition_point(|&(_, u)| u <= b0) - 1;
                let (cs, us) = blocks[k];
                let (ce, ue) = blocks[k + 1];
                let blk = match decoded.entry(k) {
                    std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::hash_map::Entry::Vacant(slot) => {
                        let comp = read_span(&mut file, (span_at + cs, ce - cs))?;
                        cost.read += ce - cs;
                        let mut d = flate2::Decompress::new(false);
                        let mut buf = Vec::with_capacity((ue - us) as usize);
                        d.decompress_vec(&comp, &mut buf, flate2::FlushDecompress::Sync)
                            .map_err(|e| Error::JData(format!("block {k}: {e}")))?;
                        if buf.len() as u64 != ue - us {
                            return Err(Error::JData(format!(
                                "block {k} inflates to {} bytes, the index says {}",
                                buf.len(),
                                ue - us
                            )));
                        }
                        slot.insert(buf)
                    }
                };
                let take = (b1.min(ue)) - b0;
                out.extend_from_slice(&blk[(b0 - us) as usize..(b0 - us + take) as usize]);
                b0 += take;
            }
            // next run: the multi-index over all but the last dimension
            let mut k = nd - 1;
            loop {
                if k == 0 {
                    cost.decoded = decoded.len();
                    return Ok((l, out, cost));
                }
                k -= 1;
                idx[k] += 1;
                if idx[k] < shi[k] {
                    break;
                }
                idx[k] = slo[k];
            }
        }
    }
    // tiles: those the region meets; one payload: all of it
    cost.of = parts.len();
    let mut seen = 0usize;
    let mut read = 0u64;
    let bytes = l
        .read_region(lo, hi, |c| {
            seen += 1;
            match &parts[c] {
                Ok(sp) => {
                    read += sp.1;
                    read_span(&mut file, *sp).map_err(|e| lounge_jdata::Error::Corrupt(e.to_string()))
                }
                Err(b) => Ok(b.clone()),
            }
        })
        .map_err(jerr)?;
    cost.decoded = seen;
    cost.read = read;
    Ok((l, bytes, cost))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// pyjdata compresses even a 4-element header array; it reads back plain.
    #[test]
    fn small_jdata_arrays_decode() {
        let payload = vec![
            120u8, 156, 114, 96, 112, 96, 80, 100, 208, 97, 4, 0, 0, 0, 255, 255, 3, 0, 4, 101, 0, 207,
        ];
        let mut v: JValue = serde_json::json!({"Dim": {"_ArrayType_":"uint16","_ArraySize_":[4],"_ArrayZipType_":"zlib","_ArrayZipSize_":[1,4]}})
            .into();
        // as the skeleton holds it: a byte array
        if let JValue::Object(o) = &mut v {
            if let Some(JValue::Object(d)) = o.get_mut("Dim") {
                d.insert(
                    "_ArrayZipData_".into(),
                    JValue::NdArray(Box::new(NdArray {
                        dtype: DType::UInt8,
                        dims: vec![payload.len() as u64],
                        order: Order::RowMajor,
                        complex: false,
                        data: payload,
                    })),
                );
            }
        }
        let JValue::Object(o) = &v else { unreachable!() };
        let JValue::Object(d) = &o["Dim"] else { unreachable!() };
        let l = Layout::of(d);
        assert!(l.is_ok(), "{l:?}");
        let mut v = v;
        decode_arrays(&mut v);
        assert_eq!(serde_json::Value::from(&v).to_string(), r#"{"Dim":[64,64,33,300]}"#);
    }
}
