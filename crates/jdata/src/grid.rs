//! The tile grid of a chunked JData array (`_ArrayChunks_`), ported from jdai's `chunks.cpp`.
//!
//! Everything is in storage order, taken as row-major (a column-major array passes its
//! dimensions reversed). Tiles are numbered row-major over the grid; edge tiles are clipped.
//! A tile's buffer is its elements row-major over the tile's own extent.

use crate::Error;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Grid {
    /// The array's dimensions.
    pub full: Vec<u64>,
    /// The tile shape (clamped to `full`).
    pub cs: Vec<u64>,
    /// Tiles along each dimension.
    pub count: Vec<u64>,
    pub ntiles: u64,
    /// Bytes per element.
    pub es: usize,
}

impl Grid {
    /// `shape`: the tile shape (missing trailing entries: the full extent).
    pub fn new(full: &[u64], shape: &[u64], es: usize) -> Result<Grid, Error> {
        if shape.len() > full.len() {
            return Err(Error::Invalid(
                "_ArrayChunks_ has more dimensions than the array".into(),
            ));
        }
        let mut cs = Vec::with_capacity(full.len());
        let mut count = Vec::with_capacity(full.len());
        let mut ntiles = 1u64;
        for (k, &f) in full.iter().enumerate() {
            let s = shape.get(k).copied().unwrap_or(f);
            if s == 0 {
                return Err(Error::Invalid("_ArrayChunks_ holds a zero".into()));
            }
            let c = s.min(f).max(1);
            let n = if f == 0 { 0 } else { f.div_ceil(c) };
            cs.push(c);
            count.push(n);
            ntiles = ntiles
                .checked_mul(n)
                .ok_or_else(|| Error::Invalid("too many tiles".into()))?;
        }
        Ok(Grid {
            full: full.to_vec(),
            cs,
            count,
            ntiles,
            es,
        })
    }

    /// One tile covering the whole array (an unchunked array).
    pub fn whole(full: &[u64], es: usize) -> Grid {
        Grid::new(full, full, es).expect("a whole-array tile is valid")
    }

    /// Tile `c`'s first index and extent along each dimension.
    pub fn tile(&self, mut c: u64) -> (Vec<u64>, Vec<u64>) {
        let nd = self.full.len();
        let (mut origin, mut ext) = (vec![0; nd], vec![0; nd]);
        for k in (0..nd).rev() {
            let t = c % self.count[k];
            c /= self.count[k];
            origin[k] = t * self.cs[k];
            ext[k] = self.cs[k].min(self.full[k] - origin[k]);
        }
        (origin, ext)
    }

    /// Bytes of tile `c`'s buffer.
    pub fn tile_bytes(&self, c: u64) -> usize {
        let (_, ext) = self.tile(c);
        ext.iter().product::<u64>() as usize * self.es
    }

    /// The tiles a region `[lo, hi)` meets, in grid order.
    pub fn meeting(&self, lo: &[u64], hi: &[u64]) -> Vec<u64> {
        let nd = self.full.len();
        if (0..nd).any(|k| lo[k] >= hi[k]) {
            return Vec::new();
        }
        let first: Vec<u64> = (0..nd).map(|k| lo[k] / self.cs[k]).collect();
        let last: Vec<u64> = (0..nd).map(|k| (hi[k] - 1) / self.cs[k]).collect();
        let mut out = Vec::new();
        let mut t = first.clone();
        loop {
            out.push(t.iter().zip(&self.count).fold(0u64, |acc, (&i, &n)| acc * n + i));
            // next index, last dimension fastest
            let mut k = nd;
            loop {
                if k == 0 {
                    return out;
                }
                k -= 1;
                if t[k] < last[k] {
                    t[k] += 1;
                    break;
                }
                t[k] = first[k];
            }
        }
    }

    /// Copies between tile `c`'s buffer and a region `[lo, hi)`'s row-major buffer, for the
    /// elements both cover: into the region (`to_region`), or into the tile.
    fn copy(&self, c: u64, tile: &mut [u8], lo: &[u64], hi: &[u64], region: &mut [u8], to_region: bool) {
        let nd = self.full.len();
        let es = self.es;
        let (origin, ext) = self.tile(c);
        // the intersection, in array coordinates
        let a: Vec<u64> = (0..nd).map(|k| origin[k].max(lo[k])).collect();
        let b: Vec<u64> = (0..nd).map(|k| (origin[k] + ext[k]).min(hi[k])).collect();
        if (0..nd).any(|k| a[k] >= b[k]) {
            return;
        }
        let rext: Vec<u64> = (0..nd).map(|k| hi[k] - lo[k]).collect();
        let strides = |e: &[u64]| {
            let mut s = vec![1u64; nd];
            for k in (0..nd.saturating_sub(1)).rev() {
                s[k] = s[k + 1] * e[k + 1];
            }
            s
        };
        let (ts, rs) = (strides(&ext), strides(&rext));
        let run = ((b[nd - 1] - a[nd - 1]) as usize) * es;
        let mut idx = a.clone();
        loop {
            let toff: u64 = (0..nd).map(|k| (idx[k] - origin[k]) * ts[k]).sum();
            let roff: u64 = (0..nd).map(|k| (idx[k] - lo[k]) * rs[k]).sum();
            let (t0, r0) = (toff as usize * es, roff as usize * es);
            if to_region {
                region[r0..r0 + run].copy_from_slice(&tile[t0..t0 + run]);
            } else {
                tile[t0..t0 + run].copy_from_slice(&region[r0..r0 + run]);
            }
            // next row: all dimensions but the last
            let mut k = nd - 1;
            loop {
                if k == 0 {
                    return;
                }
                k -= 1;
                idx[k] += 1;
                if idx[k] < b[k] {
                    break;
                }
                idx[k] = a[k];
            }
        }
    }

    /// The part of tile `c` inside `[lo, hi)` into the region's row-major buffer.
    pub fn to_region(&self, c: u64, tile: &[u8], lo: &[u64], hi: &[u64], region: &mut [u8]) {
        let mut t = tile.to_vec();
        self.copy(c, &mut t, lo, hi, region, true);
    }

    /// The region's values that fall in tile `c` into its buffer.
    pub fn from_region(&self, c: u64, tile: &mut [u8], lo: &[u64], hi: &[u64], region: &[u8]) {
        let mut r = region.to_vec();
        self.copy(c, tile, lo, hi, &mut r, false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tiles_and_regions() {
        let g = Grid::new(&[5, 7], &[2, 3], 1).unwrap();
        assert_eq!((g.count.clone(), g.ntiles), (vec![3, 3], 9));
        assert_eq!(g.tile(0), (vec![0, 0], vec![2, 3]));
        assert_eq!(g.tile(8), (vec![4, 6], vec![1, 1]), "edge tiles are clipped");
        assert_eq!(g.meeting(&[1, 2], &[3, 4]), [0, 1, 3, 4]);
        assert!(g.meeting(&[1, 1], &[1, 4]).is_empty());
        // the whole array through its tiles, then a region back out
        let whole: Vec<u8> = (0..35).collect();
        let mut tiles = Vec::new();
        for c in 0..g.ntiles {
            let mut t = vec![0u8; g.tile_bytes(c)];
            g.from_region(c, &mut t, &[0, 0], &[5, 7], &whole);
            tiles.push(t);
        }
        assert_eq!(tiles[0], [0, 1, 2, 7, 8, 9]);
        let (lo, hi) = ([1, 2], [4, 6]);
        let mut region = vec![0u8; 3 * 4];
        for c in g.meeting(&lo, &hi) {
            g.to_region(c, &tiles[c as usize], &lo, &hi, &mut region);
        }
        assert_eq!(region, [9, 10, 11, 12, 16, 17, 18, 19, 23, 24, 25, 26]);
        assert!(Grid::new(&[4], &[0], 1).is_err());
        assert!(Grid::new(&[4], &[2, 2], 1).is_err());
        assert_eq!(Grid::whole(&[3, 3], 8).ntiles, 1);
    }
}
