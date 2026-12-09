//! lounge-jdata: JData arrays (<https://neurojson.org/jdata/draft3>) as stored: the codecs of
//! `_ArrayZipType_`, byte shuffling, the tile grid of `_ArrayChunks_` (ported from jdai), JSON-Mmap
//! paths, and reading or writing a region of an array by decoding only the tiles it meets.

pub mod array;
pub mod codec;
pub mod grid;
pub mod path;

pub use array::Layout;
pub use codec::Codec;
pub use grid::Grid;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(String),
    #[error("not supported: {0}")]
    Unsupported(String),
    #[error("corrupt: {0}")]
    Corrupt(String),
}
