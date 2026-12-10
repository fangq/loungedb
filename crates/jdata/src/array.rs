//! A JData array object's layout (`_ArrayType_`, `_ArraySize_`, `_ArrayOrder_`,
//! `_ArrayZipType_`, `_ArrayShuffle_`, `_ArrayChunks_`) and reading or writing a region of it
//! by decoding only the tiles the region meets.

use lounge_jvalue::{DType, JValue, Object};

use crate::codec::{shuffle, unshuffle, Codec};
use crate::grid::Grid;
use crate::Error;

/// How a JData array is laid out.
#[derive(Clone, Debug, PartialEq)]
pub struct Layout {
    pub dtype: DType,
    /// `_ArraySize_`, in index order.
    pub dims: Vec<u64>,
    pub colmajor: bool,
    pub codec: Codec,
    /// Bytes per element for unshuffling (0: not shuffled).
    pub shuffle: usize,
    /// The tile grid, in storage order (dimensions reversed for column-major arrays).
    pub grid: Grid,
}

/// The element type named by `_ArrayType_`.
pub fn dtype_of(name: &str) -> Result<DType, Error> {
    Ok(match name {
        "int8" => DType::Int8,
        "uint8" => DType::UInt8,
        "int16" => DType::Int16,
        "uint16" => DType::UInt16,
        "int32" => DType::Int32,
        "uint32" => DType::UInt32,
        "int64" => DType::Int64,
        "uint64" => DType::UInt64,
        "half" => DType::Float16,
        "single" => DType::Float32,
        "double" => DType::Float64,
        "logical" => DType::Bool,
        "char" => DType::Char,
        other => return Err(Error::Unsupported(format!("_ArrayType_ {other:?}"))),
    })
}

fn uints(v: Option<&JValue>, what: &str) -> Result<Vec<u64>, Error> {
    let bad = || Error::Invalid(format!("{what} must be a list of non-negative integers"));
    match v {
        Some(JValue::Array(a)) => a
            .iter()
            .map(|x| match x {
                JValue::Int(i) if *i >= 0 => Ok(*i as u64),
                JValue::UInt(u) => Ok(*u),
                JValue::Float(f) if *f >= 0.0 && f.fract() == 0.0 => Ok(*f as u64),
                _ => Err(bad()),
            })
            .collect(),
        Some(JValue::NdArray(a)) => match a.to_nested() {
            Some(JValue::Array(items)) => uints(Some(&JValue::Array(items)), what),
            _ => Err(bad()),
        },
        Some(JValue::Int(i)) if *i >= 0 => Ok(vec![*i as u64]),
        _ => Err(bad()),
    }
}

/// The payloads of `_ArrayZipData_`: one, or one per tile.
pub fn payloads(o: &Object) -> Vec<&JValue> {
    match o.get("_ArrayZipData_") {
        Some(JValue::Array(a)) => a.iter().collect(),
        Some(one) => vec![one],
        None => Vec::new(),
    }
}

impl Layout {
    /// The layout of a JData array object with compressed (or base64) data.
    pub fn of(o: &Object) -> Result<Layout, Error> {
        let dtype = dtype_of(
            o.get("_ArrayType_")
                .and_then(JValue::as_str)
                .ok_or_else(|| Error::Invalid("no _ArrayType_".into()))?,
        )?;
        let dims = uints(o.get("_ArraySize_"), "_ArraySize_")?;
        if matches!(o.get("_ArrayIsComplex_"), Some(JValue::Bool(true))) {
            return Err(Error::Unsupported("complex arrays".into()));
        }
        if matches!(o.get("_ArrayIsSparse_"), Some(JValue::Bool(true))) || o.contains_key("_ArrayShape_") {
            return Err(Error::Unsupported("sparse or shaped arrays".into()));
        }
        if o.get("_ArrayZipEndian_").and_then(JValue::as_str) == Some("big") {
            return Err(Error::Unsupported("big-endian payloads".into()));
        }
        if !o.contains_key("_ArrayZipData_") {
            return Err(Error::Invalid("no _ArrayZipData_".into()));
        }
        let codec = match o.get("_ArrayZipType_") {
            Some(JValue::Str(s)) => Codec::from_name(s)?,
            None => Codec::Identity,
            Some(JValue::Array(_)) => return Err(Error::Unsupported("chained codecs".into())),
            Some(_) => return Err(Error::Invalid("bad _ArrayZipType_".into())),
        };
        let es = dtype.size();
        let shuffle = match o.get("_ArrayShuffle_") {
            None | Some(JValue::Bool(false)) => 0,
            Some(JValue::Bool(true)) => es,
            Some(JValue::Int(n)) if *n < 0 => es,
            Some(JValue::Int(n)) if *n > 1 => *n as usize,
            Some(_) => 0,
        };
        let colmajor = o
            .get("_ArrayOrder_")
            .and_then(JValue::as_str)
            .is_some_and(|s| s.starts_with('c'));
        let storage = |v: Vec<u64>| if colmajor { v.into_iter().rev().collect() } else { v };
        let sdims = storage(dims.clone());
        let grid = match o.get("_ArrayChunks_") {
            Some(c) => Grid::new(&sdims, &storage(uints(Some(c), "_ArrayChunks_")?), es)?,
            None => Grid::whole(&sdims, es),
        };
        let n = payloads(o).len() as u64;
        if n != grid.ntiles.max(1) {
            return Err(Error::Invalid(format!("{n} payloads for {} tiles", grid.ntiles)));
        }
        Ok(Layout {
            dtype,
            dims,
            colmajor,
            codec,
            shuffle,
            grid,
        })
    }

    /// A region in index order to storage-order bounds, checked against the array.
    fn bounds(&self, lo: &[u64], hi: &[u64]) -> Result<(Vec<u64>, Vec<u64>), Error> {
        if lo.len() != self.dims.len() || hi.len() != self.dims.len() {
            return Err(Error::Invalid(format!("the array has {} dimensions", self.dims.len())));
        }
        for k in 0..self.dims.len() {
            if lo[k] > hi[k] || hi[k] > self.dims[k] {
                return Err(Error::Invalid(format!(
                    "dimension {k}: {}:{} is outside 0:{}",
                    lo[k], hi[k], self.dims[k]
                )));
            }
        }
        let st = |v: &[u64]| {
            if self.colmajor {
                v.iter().rev().copied().collect()
            } else {
                v.to_vec()
            }
        };
        Ok((st(lo), st(hi)))
    }

    /// Tile `c`'s elements from its stored payload: decompressed, and unshuffled.
    pub fn decode_tile(&self, c: u64, payload: &[u8]) -> Result<Vec<u8>, Error> {
        let raw = self.codec.decompress(payload, self.grid.tile_bytes(c))?;
        Ok(if self.shuffle > 1 {
            unshuffle(&raw, self.shuffle)
        } else {
            raw
        })
    }

    fn encode_tile(&self, tile: &[u8]) -> Result<Vec<u8>, Error> {
        let t = if self.shuffle > 1 {
            shuffle(tile, self.shuffle)
        } else {
            tile.to_vec()
        };
        self.codec.compress(&t)
    }

    /// Region `[lo, hi)` (index order) as bytes in storage order (row-major over the region's
    /// extent, or column-major for column-major arrays). `fetch` gives tile `c`'s payload.
    pub fn read_region(
        &self,
        lo: &[u64],
        hi: &[u64],
        mut fetch: impl FnMut(usize) -> Result<Vec<u8>, Error>,
    ) -> Result<Vec<u8>, Error> {
        self.read_region_tiles(lo, hi, |c| {
            self.decode_tile(c as u64, &fetch(c)?).map(std::sync::Arc::new)
        })
    }

    /// [`Layout::read_region`] with `tile` giving tile `c` decoded ([`Layout::decode_tile`]),
    /// for a caller that keeps decoded tiles.
    pub fn read_region_tiles(
        &self,
        lo: &[u64],
        hi: &[u64],
        mut tile: impl FnMut(usize) -> Result<std::sync::Arc<Vec<u8>>, Error>,
    ) -> Result<Vec<u8>, Error> {
        let (slo, shi) = self.bounds(lo, hi)?;
        let n: u64 = slo.iter().zip(&shi).map(|(a, b)| b - a).product();
        let mut out = vec![0u8; n as usize * self.grid.es];
        for c in self.grid.meeting(&slo, &shi) {
            let t = tile(c as usize)?;
            if t.len() != self.grid.tile_bytes(c) {
                return Err(Error::Corrupt(format!("tile {c} decodes to {} bytes", t.len())));
            }
            self.grid.to_region(c, &t, &slo, &shi, &mut out);
        }
        Ok(out)
    }

    /// Writes `data` (laid out as [`Layout::read_region`] returns it) into region `[lo, hi)`:
    /// the tiles it meets, re-encoded with the array's codec and shuffle, by tile number.
    pub fn write_region(
        &self,
        lo: &[u64],
        hi: &[u64],
        data: &[u8],
        mut fetch: impl FnMut(usize) -> Result<Vec<u8>, Error>,
    ) -> Result<Vec<(usize, Vec<u8>)>, Error> {
        let (slo, shi) = self.bounds(lo, hi)?;
        let n: u64 = slo.iter().zip(&shi).map(|(a, b)| b - a).product();
        if data.len() as u64 != n * self.grid.es as u64 {
            return Err(Error::Invalid(format!(
                "{} bytes for a region of {n} elements of {} bytes",
                data.len(),
                self.grid.es
            )));
        }
        let mut out = Vec::new();
        for c in self.grid.meeting(&slo, &shi) {
            let mut tile = self.decode_tile(c, &fetch(c as usize)?)?;
            self.grid.from_region(c, &mut tile, &slo, &shi, data);
            out.push((c as usize, self.encode_tile(&tile)?));
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn obj(t: &str) -> Object {
        match serde_json::from_str::<serde_json::Value>(t).unwrap().into() {
            JValue::Object(o) => o,
            _ => unreachable!(),
        }
    }

    #[test]
    fn layouts() {
        let l = Layout::of(&obj(
            r#"{"_ArrayType_":"double","_ArraySize_":[4,6],"_ArrayZipType_":"zstd","_ArrayShuffle_":8,
            "_ArrayChunks_":[2,3],"_ArrayZipData_":["a","b","c","d"]}"#,
        ))
        .unwrap();
        assert_eq!(
            (l.dtype, l.codec, l.shuffle, l.grid.ntiles),
            (DType::Float64, Codec::Zstd, 8, 4)
        );
        let l = Layout::of(&obj(
            r#"{"_ArrayType_":"int16","_ArraySize_":[4,6],"_ArrayOrder_":"c","_ArrayZipData_":"x"}"#,
        ))
        .unwrap();
        assert!(l.colmajor);
        assert_eq!(l.grid.full, [6, 4], "storage order");
        for bad in [
            r#"{"_ArrayType_":"double","_ArraySize_":[4],"_ArrayZipData_":["a","b"]}"#,
            r#"{"_ArrayType_":"quad","_ArraySize_":[4],"_ArrayZipData_":"a"}"#,
            r#"{"_ArrayType_":"double","_ArraySize_":[4],"_ArrayIsComplex_":true,"_ArrayZipData_":"a"}"#,
            r#"{"_ArrayType_":"double","_ArraySize_":"x","_ArrayZipData_":"a"}"#,
            r#"{"_ArrayType_":"double","_ArraySize_":[4]}"#,
        ] {
            assert!(Layout::of(&obj(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn regions_through_tiles() {
        // a 5x7 int16 array in 2x3 tiles, zlib and shuffled
        let full: Vec<i16> = (0..35).collect();
        let bytes: Vec<u8> = full.iter().flat_map(|x| x.to_le_bytes()).collect();
        let mut l = Layout::of(&obj(
            r#"{"_ArrayType_":"int16","_ArraySize_":[5,7],"_ArrayZipType_":"zlib","_ArrayShuffle_":2,
            "_ArrayChunks_":[2,3],"_ArrayZipData_":[0,0,0,0,0,0,0,0,0]}"#,
        ))
        .unwrap();
        let mut tiles: Vec<Vec<u8>> = (0..9)
            .map(|c| l.encode_tile(&vec![0; l.grid.tile_bytes(c)]).unwrap())
            .collect();
        // write everything, then read a region
        for (c, p) in l
            .write_region(&[0, 0], &[5, 7], &bytes, |c| Ok(tiles[c].clone()))
            .unwrap()
        {
            tiles[c] = p;
        }
        let r = l.read_region(&[1, 2], &[4, 6], |c| Ok(tiles[c].clone())).unwrap();
        let got: Vec<i16> = r.chunks(2).map(|b| i16::from_le_bytes([b[0], b[1]])).collect();
        assert_eq!(got, [9, 10, 11, 12, 16, 17, 18, 19, 23, 24, 25, 26]);
        // a write touches only its tiles
        let changed = l
            .write_region(&[0, 0], &[1, 1], &(-1i16).to_le_bytes(), |c| Ok(tiles[c].clone()))
            .unwrap();
        assert_eq!(changed.iter().map(|(c, _)| *c).collect::<Vec<_>>(), [0]);
        assert!(
            l.read_region(&[0, 0], &[6, 1], |c| Ok(tiles[c].clone())).is_err(),
            "out of bounds"
        );
        assert!(
            l.write_region(&[0, 0], &[1, 1], &[0], |c| Ok(tiles[c].clone()))
                .is_err(),
            "wrong size"
        );
        // column-major: the same array seen transposed
        l = Layout::of(&obj(
            r#"{"_ArrayType_":"int16","_ArraySize_":[7,5],"_ArrayOrder_":"c","_ArrayZipType_":"zlib","_ArrayShuffle_":2,
            "_ArrayChunks_":[3,2],"_ArrayZipData_":[0,0,0,0,0,0,0,0,0]}"#,
        ))
        .unwrap();
        let r = l.read_region(&[2, 1], &[6, 4], |c| Ok(tiles[c].clone())).unwrap();
        let got: Vec<i16> = r.chunks(2).map(|b| i16::from_le_bytes([b[0], b[1]])).collect();
        assert_eq!(got, [9, 10, 11, 12, 16, 17, 18, 19, 23, 24, 25, 26]);
    }
}
