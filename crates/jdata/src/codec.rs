//! The compression codecs of JData `_ArrayZipType_` (jdai's `codec.hpp`, `lzcodecs.cpp`), and
//! byte shuffling (`_ArrayShuffle_`).

use std::io::{Read, Write};

use crate::Error;

/// A codec named by `_ArrayZipType_`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Codec {
    Zlib,
    Gzip,
    Zstd,
    /// A raw LZ4 block (no frame, no size prefix), as jdai writes it.
    Lz4,
    /// Read as LZ4; written as LZ4 too (the stream format is the same).
    Lz4hc,
    /// No compression (`base64`/`identity`: the payload is the data).
    Identity,
}

impl Codec {
    pub fn from_name(name: &str) -> Result<Codec, Error> {
        Ok(match name {
            "zlib" => Codec::Zlib,
            "gzip" => Codec::Gzip,
            "zstd" => Codec::Zstd,
            "lz4" => Codec::Lz4,
            "lz4hc" => Codec::Lz4hc,
            "base64" | "identity" => Codec::Identity,
            other => return Err(Error::Unsupported(format!("_ArrayZipType_ {other:?}"))),
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            Codec::Zlib => "zlib",
            Codec::Gzip => "gzip",
            Codec::Zstd => "zstd",
            Codec::Lz4 => "lz4",
            Codec::Lz4hc => "lz4hc",
            Codec::Identity => "base64",
        }
    }

    /// Decompresses a payload that must hold exactly `size` bytes.
    pub fn decompress(self, data: &[u8], size: usize) -> Result<Vec<u8>, Error> {
        let bad = |m: &str| Error::Corrupt(format!("{} payload: {m}", self.name()));
        let out = match self {
            Codec::Identity => data.to_vec(),
            Codec::Zlib | Codec::Gzip => {
                let mut out = Vec::with_capacity(size);
                let r: Box<dyn Read> = if self == Codec::Zlib {
                    Box::new(flate2::read::ZlibDecoder::new(data))
                } else {
                    Box::new(flate2::read::MultiGzDecoder::new(data))
                };
                // never more than the array needs
                r.take(size as u64 + 1)
                    .read_to_end(&mut out)
                    .map_err(|e| bad(&e.to_string()))?;
                out
            }
            Codec::Zstd => zstd::bulk::decompress(data, size).map_err(|e| bad(&e.to_string()))?,
            Codec::Lz4 | Codec::Lz4hc => lz4_flex::block::decompress(data, size).map_err(|e| bad(&e.to_string()))?,
        };
        if out.len() != size {
            return Err(bad(&format!("{} bytes where {size} were expected", out.len())));
        }
        Ok(out)
    }

    /// Compresses at the codec's default level.
    pub fn compress(self, data: &[u8]) -> Result<Vec<u8>, Error> {
        let io = |e: std::io::Error| Error::Corrupt(e.to_string());
        Ok(match self {
            Codec::Identity => data.to_vec(),
            Codec::Zlib => {
                let mut e = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
                e.write_all(data).map_err(io)?;
                e.finish().map_err(io)?
            }
            Codec::Gzip => {
                let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                e.write_all(data).map_err(io)?;
                e.finish().map_err(io)?
            }
            Codec::Zstd => zstd::bulk::compress(data, 3).map_err(io)?,
            Codec::Lz4 | Codec::Lz4hc => lz4_flex::block::compress(data),
        })
    }
}

/// `_ArrayShuffle_`'s byte shuffle: byte `b` of element `i` goes to `b * count + i`.
pub fn shuffle(src: &[u8], es: usize) -> Vec<u8> {
    if es <= 1 || !src.len().is_multiple_of(es) {
        return src.to_vec();
    }
    let count = src.len() / es;
    let mut out = vec![0u8; src.len()];
    for (i, e) in src.chunks_exact(es).enumerate() {
        for (b, &byte) in e.iter().enumerate() {
            out[b * count + i] = byte;
        }
    }
    out
}

/// The inverse of [`shuffle`].
pub fn unshuffle(src: &[u8], es: usize) -> Vec<u8> {
    if es <= 1 || !src.len().is_multiple_of(es) {
        return src.to_vec();
    }
    let count = src.len() / es;
    let mut out = vec![0u8; src.len()];
    for (i, e) in out.chunks_exact_mut(es).enumerate() {
        for (b, byte) in e.iter_mut().enumerate() {
            *byte = src[b * count + i];
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codecs_round_trip() {
        let data: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8 ^ (i / 1000) as u8).collect();
        for c in [
            Codec::Zlib,
            Codec::Gzip,
            Codec::Zstd,
            Codec::Lz4,
            Codec::Lz4hc,
            Codec::Identity,
        ] {
            let z = c.compress(&data).unwrap();
            assert_eq!(c.decompress(&z, data.len()).unwrap(), data, "{c:?}");
            assert!(c.decompress(&z, data.len() - 1).is_err(), "{c:?}: the size is checked");
            assert_eq!(Codec::from_name(c.name()).unwrap().name(), c.name());
        }
        assert!(Codec::Zlib.decompress(b"not zlib", 10).is_err());
        assert!(Codec::from_name("lzma").is_err());
    }

    #[test]
    fn shuffle_is_byte_planes() {
        let src = [1u8, 2, 3, 4, 5, 6];
        assert_eq!(shuffle(&src, 2), [1, 3, 5, 2, 4, 6]);
        assert_eq!(unshuffle(&shuffle(&src, 3), 3), src);
        assert_eq!(shuffle(&src, 4), src, "not a whole number of elements: unchanged");
    }
}
