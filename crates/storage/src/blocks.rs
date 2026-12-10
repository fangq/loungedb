//! Counts by block of keys, for ranks ("how many entries sort before this key") in
//! O(n/B + B) rather than O(n): a sqrt decomposition kept in its own table.
//!
//! The entries of an items table that share a `prefix_len`-byte prefix form a sequence;
//! blocks split it into runs of at most `max` counted entries. A block's key is the first
//! key it covers (a sequence's first block starts at the bare prefix), its value its count
//! (u64 BE). Adding an entry counts it in its block (which splits in two above `max`);
//! removing one uncounts it (an emptied block goes, but a sequence's first). Only the entries
//! `counted` accepts by value are counted (all of them, or the live documents of `by_id`).

use std::ops::Bound;

use crate::{Reader, Result, Table, Write};

/// Count blocks over a table.
pub struct CountBlocks<'a> {
    pub blocks: Table,
    pub items: Table,
    pub prefix_len: usize,
    pub max: u64,
    pub counted: &'a dyn Fn(&[u8]) -> bool,
}

fn u64_of(v: &[u8]) -> u64 {
    v.try_into().map_or(0, u64::from_be_bytes)
}

impl CountBlocks<'_> {
    fn prefix<'k>(&self, key: &'k [u8]) -> &'k [u8] {
        &key[..self.prefix_len.min(key.len())]
    }

    /// The block a key falls in: its start and count.
    fn block_of(&self, r: &(impl Reader + ?Sized), key: &[u8]) -> Result<Option<(Vec<u8>, u64)>> {
        let mut found = None;
        r.scan(
            self.blocks,
            Bound::Included(self.prefix(key)),
            Bound::Included(key),
            true,
            &mut |k, v| {
                found = Some((k.to_vec(), u64_of(v)));
                false
            },
        )?;
        Ok(found)
    }

    /// The end of a key's sequence in the items table.
    fn sequence_end(&self, key: &[u8]) -> Bound<Vec<u8>> {
        if self.prefix_len == 0 {
            return Bound::Unbounded;
        }
        let mut end = self.prefix(key).to_vec();
        end.push(0xFF);
        Bound::Excluded(end)
    }

    /// Counts an entry just put in the items table.
    pub fn add(&self, w: &mut dyn Write, key: &[u8]) -> Result<()> {
        let (start, n) = self.block_of(w, key)?.unwrap_or_else(|| (self.prefix(key).to_vec(), 0));
        let n = n + 1;
        if n <= self.max {
            return w.put(self.blocks, &start, &n.to_be_bytes());
        }
        // the second half starts at the counted entry after the first half
        let half = n / 2;
        let (mut seen, mut mid) = (0u64, None);
        let end = self.sequence_end(key);
        w.scan(
            self.items,
            Bound::Included(&start),
            end.as_ref().map(Vec::as_slice),
            false,
            &mut |k, v| {
                if !(self.counted)(v) {
                    return true;
                }
                if seen == half {
                    mid = Some(k.to_vec());
                    return false;
                }
                seen += 1;
                true
            },
        )?;
        match mid {
            Some(m) => {
                w.put(self.blocks, &start, &half.to_be_bytes())?;
                w.put(self.blocks, &m, &(n - half).to_be_bytes())
            }
            None => w.put(self.blocks, &start, &n.to_be_bytes()),
        }
    }

    /// Uncounts an entry (removed from the items table, or no longer counted).
    pub fn remove(&self, w: &mut dyn Write, key: &[u8]) -> Result<()> {
        let Some((start, n)) = self.block_of(w, key)? else {
            return Ok(());
        };
        let n = n.saturating_sub(1);
        if n == 0 && start.len() > self.prefix_len {
            w.delete(self.blocks, &start)?;
            Ok(())
        } else {
            w.put(self.blocks, &start, &n.to_be_bytes())
        }
    }

    /// How many counted entries of the key's sequence sort before `key` (or up to it, when
    /// `inclusive`). `None` when the sequence has no blocks.
    pub fn rank(&self, r: &(impl Reader + ?Sized), key: &[u8], inclusive: bool) -> Result<Option<u64>> {
        let Some((start, _)) = self.block_of(r, key)? else {
            return Ok(None);
        };
        let mut n = 0u64;
        r.scan(
            self.blocks,
            Bound::Included(self.prefix(key)),
            Bound::Excluded(&start),
            false,
            &mut |_, v| {
                n += u64_of(v);
                true
            },
        )?;
        let hi = if inclusive {
            Bound::Included(key)
        } else {
            Bound::Excluded(key)
        };
        r.scan(self.items, Bound::Included(&start), hi, false, &mut |_, v| {
            if (self.counted)(v) {
                n += 1;
            }
            true
        })?;
        Ok(Some(n))
    }

    /// Makes the blocks of a whole table afresh (for a table that had none), in one pass.
    pub fn rebuild(&self, w: &mut dyn Write) -> Result<()> {
        self.rebuild_within(w, &[])
    }

    /// [`CountBlocks::rebuild`] for the keys that start with `within` only.
    pub fn rebuild_within(&self, w: &mut dyn Write, within: &[u8]) -> Result<()> {
        let mut old = Vec::new();
        w.scan(
            self.blocks,
            Bound::Included(within),
            Bound::Unbounded,
            false,
            &mut |k, _| {
                if !k.starts_with(within) {
                    return false;
                }
                old.push(k.to_vec());
                true
            },
        )?;
        for k in old {
            w.delete(self.blocks, &k)?;
        }
        // blocks of max/2, each sequence's first at its prefix
        let fill = (self.max / 2).max(1);
        let mut out: Vec<(Vec<u8>, u64)> = Vec::new();
        w.scan(
            self.items,
            Bound::Included(within),
            Bound::Unbounded,
            false,
            &mut |k, v| {
                if !k.starts_with(within) {
                    return false;
                }
                if !(self.counted)(v) {
                    return true;
                }
                let p = self.prefix(k);
                match out.last_mut() {
                    Some((start, n)) if &start[..self.prefix_len.min(start.len())] == p && *n < fill => *n += 1,
                    Some((start, _)) if &start[..self.prefix_len.min(start.len())] == p => out.push((k.to_vec(), 1)),
                    _ => out.push((p.to_vec(), 1)),
                }
                true
            },
        )?;
        for (k, n) in out {
            w.put(self.blocks, &k, &n.to_be_bytes())?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Store;

    const ITEMS: Table = Table("items");
    const BLOCKS: Table = Table("blocks");

    fn brute(s: &Store, key: &[u8], inclusive: bool, prefix_len: usize) -> u64 {
        let r = s.read().unwrap();
        let mut n = 0;
        r.scan(ITEMS, Bound::Unbounded, Bound::Unbounded, false, &mut |k, v| {
            let before = if inclusive { k <= key } else { k < key };
            if before && k[..prefix_len] == key[..prefix_len] && v == b"y" {
                n += 1;
            }
            true
        })
        .unwrap();
        n
    }

    #[test]
    fn ranks_match_counting() {
        let counted = |v: &[u8]| v == b"y";
        for prefix_len in [0usize, 1] {
            let s = Store::in_memory().unwrap();
            let cb = CountBlocks {
                blocks: BLOCKS,
                items: ITEMS,
                prefix_len,
                max: 8,
                counted: &counted,
            };
            let key = |i: u32| {
                let mut k = vec![(i % 2) as u8];
                k.extend_from_slice(&(i * 7919 % 1000).to_be_bytes());
                k
            };
            let mut w = s.write().unwrap();
            // a few uncounted entries among them
            for i in 0..300u32 {
                let counted = i % 5 != 0;
                w.put(ITEMS, &key(i), if counted { b"y" } else { b"n" }).unwrap();
                if counted {
                    cb.add(&mut w, &key(i)).unwrap();
                }
            }
            w.commit().unwrap();
            let check = |s: &Store| {
                let r = s.read().unwrap();
                for i in (0..1000u32).step_by(37) {
                    for p in [0u8, 1] {
                        let mut k = vec![p];
                        k.extend_from_slice(&i.to_be_bytes());
                        for inc in [false, true] {
                            let got = cb.rank(&r, &k, inc).unwrap().unwrap_or(0);
                            assert_eq!(got, brute(s, &k, inc, prefix_len), "{k:?} {inc} {prefix_len}");
                        }
                    }
                }
            };
            check(&s);
            // remove most, so blocks empty out
            let mut w = s.write().unwrap();
            for i in 0..300u32 {
                if i % 5 != 0 && i % 4 != 0 {
                    w.delete(ITEMS, &key(i)).unwrap();
                    cb.remove(&mut w, &key(i)).unwrap();
                }
            }
            w.commit().unwrap();
            check(&s);
            // and rebuilt in one pass, whole or by prefix
            let mut w = s.write().unwrap();
            cb.rebuild(&mut w).unwrap();
            w.commit().unwrap();
            check(&s);
            let mut w = s.write().unwrap();
            cb.rebuild_within(&mut w, &[1]).unwrap();
            w.commit().unwrap();
            check(&s);
            // removing from nothing is nothing
            let mut w = s.write().unwrap();
            let empty = CountBlocks {
                blocks: Table("none"),
                ..cb
            };
            empty.remove(&mut w, b"\x00abc").unwrap();
            assert_eq!(empty.rank(&w, b"\x00abc", true).unwrap(), None);
        }
    }
}
