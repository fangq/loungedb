//! Exact ordering of numbers of every JValue kind (Int, UInt, Float, BigNum), and an
//! order-preserving byte encoding of them.
//!
//! CouchDB compares numbers as Erlang terms, by value, with exact big integers. Here every number
//! is reduced to a canonical decimal (sign, digits, exponent) and compared exactly. A float is
//! taken as its shortest round-trip decimal: that keeps the order of distinct doubles, and only
//! differs from comparing the exact binary value against a long decimal text that falls
//! between a double and the end of its rounding interval.

use std::cmp::Ordering;

use lounge_jvalue::JValue;

/// A finite number as 0.d1d2d3... x 10^exp, with no leading or trailing zero digits.
/// Zero has no digits and is never negative.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Dec {
    neg: bool,
    digits: Vec<u8>,
    exp: i64,
}

/// A number's place on the number line, infinities and NaN included (NaN sorts last).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Num {
    NegInf,
    Finite(Dec),
    PosInf,
    NaN,
}

impl Dec {
    fn new(neg: bool, mut digits: Vec<u8>, mut exp: i64) -> Dec {
        let lead = digits.iter().take_while(|&&d| d == 0).count();
        digits.drain(..lead);
        exp = exp.saturating_sub(lead as i64);
        while digits.last() == Some(&0) {
            digits.pop();
        }
        if digits.is_empty() {
            return Dec {
                neg: false,
                digits,
                exp: 0,
            };
        }
        Dec { neg, digits, exp }
    }

    fn from_u64(neg: bool, mag: u64) -> Dec {
        let digits: Vec<u8> = mag.to_string().bytes().map(|b| b - b'0').collect();
        let n = digits.len() as i64;
        Dec::new(neg, digits, n)
    }

    /// Parses JSON number text; `None` when it is not one.
    fn from_text(s: &str) -> Option<Dec> {
        let (neg, rest) = match s.strip_prefix('-') {
            Some(r) => (true, r),
            None => (false, s),
        };
        let (mant, e) = match rest.find(['e', 'E']) {
            Some(i) => (&rest[..i], Some(&rest[i + 1..])),
            None => (rest, None),
        };
        let (int, frac) = match mant.split_once('.') {
            Some((i, f)) => (i, f),
            None => (mant, ""),
        };
        if int.is_empty() || !int.bytes().chain(frac.bytes()).all(|c| c.is_ascii_digit()) {
            return None;
        }
        let e: i64 = match e {
            None => 0,
            Some(t) => {
                let (eneg, d) = match t.as_bytes().first() {
                    Some(b'-') => (true, &t[1..]),
                    Some(b'+') => (false, &t[1..]),
                    _ => (false, t),
                };
                if d.is_empty() || !d.bytes().all(|c| c.is_ascii_digit()) {
                    return None;
                }
                // saturate absurd exponents: they still order correctly
                let m = d.parse::<i64>().unwrap_or(i64::MAX / 4).min(i64::MAX / 4);
                if eneg {
                    -m
                } else {
                    m
                }
            }
        };
        let digits: Vec<u8> = int.bytes().chain(frac.bytes()).map(|b| b - b'0').collect();
        Some(Dec::new(neg, digits, (int.len() as i64).saturating_add(e)))
    }

    fn from_f64(f: f64) -> Dec {
        // `{:e}` writes the shortest decimal that reads back as the same double
        let t = format!("{f:e}");
        Dec::from_text(&t).expect("Rust writes valid exponent notation")
    }

    fn sign(&self) -> i8 {
        if self.digits.is_empty() {
            0
        } else if self.neg {
            -1
        } else {
            1
        }
    }
}

impl Ord for Dec {
    fn cmp(&self, other: &Self) -> Ordering {
        let (sa, sb) = (self.sign(), other.sign());
        if sa != sb {
            return sa.cmp(&sb);
        }
        let mag = self.exp.cmp(&other.exp).then_with(|| self.digits.cmp(&other.digits));
        if sa < 0 {
            mag.reverse()
        } else {
            mag
        }
    }
}

impl PartialOrd for Dec {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Num {
    fn rank(&self) -> u8 {
        match self {
            Num::NegInf => 0,
            Num::Finite(_) => 1,
            Num::PosInf => 2,
            Num::NaN => 3,
        }
    }

    /// The number a JValue holds; `None` for the other kinds.
    pub(crate) fn of(v: &JValue) -> Option<Num> {
        Some(match v {
            JValue::Int(i) => Num::Finite(Dec::from_u64(*i < 0, i.unsigned_abs())),
            JValue::UInt(u) => Num::Finite(Dec::from_u64(false, *u)),
            JValue::Float(f) if f.is_nan() => Num::NaN,
            JValue::Float(f) if f.is_infinite() => {
                if *f > 0.0 {
                    Num::PosInf
                } else {
                    Num::NegInf
                }
            }
            JValue::Float(f) => Num::Finite(Dec::from_f64(*f)),
            JValue::BigNum(t) => Dec::from_text(t).map(Num::Finite).unwrap_or(Num::NaN),
            _ => return None,
        })
    }

    /// Appends the order-preserving encoding: a class byte, then for nonzero finite numbers
    /// the exponent (8 bytes, sign bit flipped, big-endian) and the digits as 1..=10, ended by
    /// 0; all of it after the class byte inverted for negative numbers.
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Num::NegInf => out.push(0x01),
            Num::PosInf => out.push(0x05),
            Num::NaN => out.push(0x06),
            Num::Finite(d) => match d.sign() {
                0 => out.push(0x03),
                s => {
                    out.push(if s < 0 { 0x02 } else { 0x04 });
                    let start = out.len();
                    out.extend_from_slice(&((d.exp as u64) ^ (1 << 63)).to_be_bytes());
                    out.extend(d.digits.iter().map(|&x| x + 1));
                    out.push(0);
                    if s < 0 {
                        for b in &mut out[start..] {
                            *b = !*b;
                        }
                    }
                }
            },
        }
    }
}

impl Ord for Num {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Num::Finite(a), Num::Finite(b)) => a.cmp(b),
            _ => self.rank().cmp(&other.rank()),
        }
    }
}

impl PartialOrd for Num {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Compares two numeric JValues by value (fast paths for same-kind integers and floats).
pub(crate) fn compare(a: &JValue, b: &JValue) -> Ordering {
    match (a, b) {
        (JValue::Int(x), JValue::Int(y)) => x.cmp(y),
        (JValue::UInt(x), JValue::UInt(y)) => x.cmp(y),
        (JValue::Float(x), JValue::Float(y)) if x.is_finite() && y.is_finite() => {
            x.partial_cmp(y).expect("finite floats compare")
        }
        _ => match (Num::of(a), Num::of(b)) {
            (Some(x), Some(y)) => x.cmp(&y),
            _ => unreachable!("number::compare on a non-number"),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn big(s: &str) -> JValue {
        JValue::BigNum(s.into())
    }

    #[test]
    fn canonical_decimals() {
        assert_eq!(
            Dec::from_text("120.50").unwrap(),
            Dec {
                neg: false,
                digits: vec![1, 2, 0, 5],
                exp: 3
            }
        );
        assert_eq!(
            Dec::from_text("-0.00120").unwrap(),
            Dec {
                neg: true,
                digits: vec![1, 2],
                exp: -2
            }
        );
        assert_eq!(Dec::from_text("-0.0").unwrap(), Dec::from_text("0").unwrap());
        assert_eq!(Dec::from_text("1.5e3").unwrap(), Dec::from_u64(false, 1500));
        assert_eq!(Dec::from_f64(0.1), Dec::from_text("0.1").unwrap());
        assert_eq!(Dec::from_f64(-0.0), Dec::from_u64(false, 0));
        for bad in ["", "-", "1.2.3", "1e", "abc", "1e+", ".5"] {
            assert!(Dec::from_text(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn orders_across_kinds() {
        let ordered = [
            JValue::Float(f64::NEG_INFINITY),
            big("-1e400"),
            JValue::Int(i64::MIN),
            JValue::Float(-2.5),
            JValue::Int(-2),
            JValue::Float(-0.1),
            JValue::Int(0),
            big("1e-400"),
            JValue::Float(0.1),
            JValue::Int(1),
            JValue::Float(1.5),
            JValue::Int(9007199254740992),
            JValue::Int(9007199254740993),
            JValue::Int(i64::MAX),
            JValue::UInt(u64::MAX),
            big("18446744073709551616"),
            JValue::Float(1e300),
            big("1e400"),
            JValue::Float(f64::INFINITY),
            JValue::Float(f64::NAN),
        ];
        for (i, a) in ordered.iter().enumerate() {
            for (j, b) in ordered.iter().enumerate() {
                assert_eq!(compare(a, b), i.cmp(&j), "{a:?} vs {b:?}");
                let (mut ka, mut kb) = (Vec::new(), Vec::new());
                Num::of(a).unwrap().encode(&mut ka);
                Num::of(b).unwrap().encode(&mut kb);
                assert_eq!(ka.cmp(&kb), i.cmp(&j), "keys of {a:?} vs {b:?}");
            }
        }
        // equal values, different kinds
        assert_eq!(compare(&JValue::Int(3), &JValue::Float(3.0)), Ordering::Equal);
        assert_eq!(compare(&JValue::Int(3), &big("3.000e0")), Ordering::Equal);
        assert_eq!(compare(&JValue::Float(0.0), &JValue::Float(-0.0)), Ordering::Equal);
    }
}
