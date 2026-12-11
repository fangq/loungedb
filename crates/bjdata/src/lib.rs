//! lounge-bjdata: a BJData Draft 4 (<https://neurojson.org/bjdata/draft4>) reader and writer for
//! loungedb's document bodies, ported from the C++ library jdai.

pub mod decode;
pub mod encode;

pub use decode::{
    decode, decode_all, decode_at, decode_with, get_path, object_members, skip, write_json_members, write_json_value,
    ReadOptions, Step,
};
pub use encode::{encode, encode_into, WriteOptions};

/// A malformed or unsupported document, with the byte offset where reading stopped.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("bjdata: {msg} (at byte {offset})")]
pub struct Error {
    pub msg: String,
    pub offset: usize,
}

impl Error {
    pub fn new(msg: impl Into<String>, offset: usize) -> Self {
        Error {
            msg: msg.into(),
            offset,
        }
    }
}

pub use lounge_jvalue::{f16_to_f32, f32_to_f64_shortest};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn half_precision() {
        assert_eq!(f16_to_f32(0x3C00), 1.0);
        assert_eq!(f16_to_f32(0xC000), -2.0);
        assert_eq!(f16_to_f32(0x3555), 0.333_251_95);
        assert_eq!(f16_to_f32(0x0001), 5.960_464_5e-8);
        assert_eq!(f16_to_f32(0x7C00), f32::INFINITY);
        assert!(f16_to_f32(0x7E00).is_nan());
        assert_eq!(f16_to_f32(0x8000).to_bits(), 0x8000_0000);
    }
}
