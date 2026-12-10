//! Counts by block of keys, for ranks ("how many entries sort before this key") in
//! O(n/B + B) rather than O(n): a sqrt decomposition kept in its own table.
//!
//! The entries of an items table that share a `prefix_len`-byte prefix form a sequence;
//! blocks split it into runs of at most `max` counted entries. A block's key is the first
//! key it covers (a sequence's first block starts at the bare prefix), its value its count
//! (u64 BE). Adding an entry counts it in its block (which splits in two above `max`);
//! removing one uncounts it (an emptied block goes, but a sequence's first). Only the entries
//! `counted` accepts by value are counted (all of them, or the live documents of `by_id`).
//!
//! With `groups`, a second level sums runs of blocks the same way (key = the first key a
//! group covers, value = its count and its number of blocks, u64 BE each; a group splits in
//! two above its maximum of blocks), so a rank reads O(n/(B·G) + G + B) entries rather than
//! O(n/B + B). A block belongs to the group its start falls in.

use std::ops::Bound;

use crate::{Reader, Result, Table, Write};

/// Count blocks over a table.
pub struct CountBlocks<'a> {
    pub blocks: Table,
    pub items: Table,
    pub prefix_len: usize,
    pub max: u64,
    pub counted: &'a dyn Fn(&[u8]) -> bool,
    /// The second level: its table, and the most blocks a group holds.
    pub groups: Option<(Table, u64)>,
}

fn group_value(sum: u64, blocks: u64) -> [u8; 16] {
    let mut b = [0u8; 16];
    b[..8].copy_from_slice(&sum.to_be_bytes());
    b[8..].copy_from_slice(&blocks.to_be_bytes());
    b
}

fn group_of_value(v: &[u8]) -> (u64, u64) {
    (u64_of(v.get(..8).unwrap_or(&[])), u64_of(v.get(8..16).unwrap_or(&[])))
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

    /// The group a block start falls in: its start, count and number of blocks.
    fn group_of(&self, r: &(impl Reader + ?Sized), key: &[u8]) -> Result<Option<(Vec<u8>, u64, u64)>> {
        let Some((groups, _)) = self.groups else {
            return Ok(None);
        };
        let mut found = None;
        r.scan(
            groups,
            Bound::Included(self.prefix(key)),
            Bound::Included(key),
            true,
            &mut |k, v| {
                let (sum, blocks) = group_of_value(v);
                found = Some((k.to_vec(), sum, blocks));
                false
            },
        )?;
        Ok(found)
    }

    /// Writes a block's count (`new`; None removes it) over its `old` one, keeping its
    /// group's sums in step; a group of too many blocks is cut, from the blocks as they now
    /// stand, into groups of half as many.
    fn set_block(&self, w: &mut dyn Write, key: &[u8], old: Option<u64>, new: Option<u64>) -> Result<()> {
        match new {
            Some(n) => w.put(self.blocks, key, &n.to_be_bytes())?,
            None if old.is_some() => {
                w.delete(self.blocks, key)?;
            }
            None => {}
        }
        let Some((groups, gmax)) = self.groups else {
            return Ok(());
        };
        let d_sum = i128::from(new.unwrap_or(0)) - i128::from(old.unwrap_or(0));
        let d_blocks = i64::from(new.is_some()) - i64::from(old.is_some());
        if d_sum == 0 && d_blocks == 0 {
            return Ok(());
        }
        let (g, sum, blocks) = self
            .group_of(w, key)?
            .unwrap_or_else(|| (self.prefix(key).to_vec(), 0, 0));
        let sum = (i128::from(sum) + d_sum).max(0) as u64;
        let blocks = (blocks as i64 + d_blocks).max(0) as u64;
        if blocks == 0 && g.len() > self.prefix_len {
            w.delete(groups, &g)?;
            return Ok(());
        }
        if blocks <= gmax {
            return w.put(groups, &g, &group_value(sum, blocks));
        }
        // the group's blocks, up to the next group (or the sequence's end), in runs
        let mut next = None;
        let seq_end = self.sequence_end(&g);
        w.scan(
            groups,
            Bound::Excluded(&g),
            seq_end.as_ref().map(Vec::as_slice),
            false,
            &mut |k, _| {
                next = Some(k.to_vec());
                false
            },
        )?;
        let hi = match &next {
            Some(n) => Bound::Excluded(n.as_slice()),
            None => seq_end.as_ref().map(Vec::as_slice),
        };
        let fill = (gmax / 2).max(1);
        let mut cuts: Vec<(Vec<u8>, u64, u64)> = vec![(g.clone(), 0, 0)];
        w.scan(self.blocks, Bound::Included(&g), hi, false, &mut |k, v| {
            let last = cuts.last_mut().expect("one at least");
            if last.2 < fill {
                last.1 += u64_of(v);
                last.2 += 1;
            } else {
                cuts.push((k.to_vec(), u64_of(v), 1));
            }
            true
        })?;
        for (k, sum, blocks) in cuts {
            w.put(groups, &k, &group_value(sum, blocks))?;
        }
        Ok(())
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
        let found = self.block_of(w, key)?;
        let old = found.as_ref().map(|(_, n)| *n);
        let (start, n) = found.unwrap_or_else(|| (self.prefix(key).to_vec(), 0));
        let n = n + 1;
        if n <= self.max {
            return self.set_block(w, &start, old, Some(n));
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
                self.set_block(w, &start, old, Some(half))?;
                self.set_block(w, &m, None, Some(n - half))
            }
            None => self.set_block(w, &start, old, Some(n)),
        }
    }

    /// The start of the block after the one starting at `start`, in the same sequence.
    fn next_block(&self, r: &(impl Reader + ?Sized), start: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut found = None;
        let end = self.sequence_end(start);
        r.scan(
            self.blocks,
            Bound::Excluded(start),
            end.as_ref().map(Vec::as_slice),
            false,
            &mut |k, _| {
                found = Some(k.to_vec());
                false
            },
        )?;
        Ok(found)
    }

    /// [`CountBlocks::remove`] for many keys, then [`CountBlocks::add`] for many: one
    /// lookup and one write per block touched rather than per key. Every key added must be
    /// in the items table, and every key removed gone from it (or no longer counted).
    pub fn apply(&self, w: &mut dyn Write, mut removed: Vec<Vec<u8>>, mut added: Vec<Vec<u8>>) -> Result<()> {
        removed.sort_unstable();
        let mut i = 0;
        while i < removed.len() {
            let Some((start, n)) = self.block_of(w, &removed[i])? else {
                i += 1;
                continue;
            };
            let next = self.next_block(w, &start)?;
            let j = i + removed[i..]
                .iter()
                .take_while(|k| {
                    next.as_deref().is_none_or(|nx| k.as_slice() < nx) && self.prefix(k) == self.prefix(&start)
                })
                .count();
            let left = n.saturating_sub((j - i) as u64);
            let new = (left > 0 || start.len() <= self.prefix_len).then_some(left);
            self.set_block(w, &start, Some(n), new)?;
            i = j.max(i + 1);
        }
        added.sort_unstable();
        let mut i = 0;
        while i < added.len() {
            let found = self.block_of(w, &added[i])?;
            let old = found.as_ref().map(|(_, n)| *n);
            let (start, n) = found.unwrap_or_else(|| (self.prefix(&added[i]).to_vec(), 0));
            let next = self.next_block(w, &start)?;
            let j = i + added[i..]
                .iter()
                .take_while(|k| {
                    next.as_deref().is_none_or(|nx| k.as_slice() < nx) && self.prefix(k) == self.prefix(&start)
                })
                .count();
            let j = j.max(i + 1);
            self.put_split(w, start, old, n + (j - i) as u64, next.as_deref())?;
            i = j;
        }
        Ok(())
    }

    /// Writes a block of `n` entries; one of more than `max` is cut, in one pass over its
    /// entries, into blocks of `max / 2` (the first still at `start`).
    fn put_split(&self, w: &mut dyn Write, start: Vec<u8>, old: Option<u64>, n: u64, end: Option<&[u8]>) -> Result<()> {
        if n <= self.max {
            return self.set_block(w, &start, old, Some(n));
        }
        let fill = (self.max / 2).max(1);
        let seq_end = self.sequence_end(&start);
        let hi = match end {
            Some(e) => Bound::Excluded(e),
            None => seq_end.as_ref().map(Vec::as_slice),
        };
        let mut cuts: Vec<(Vec<u8>, u64)> = vec![(start.clone(), 0)];
        w.scan(self.items, Bound::Included(&start), hi, false, &mut |k, v| {
            if !(self.counted)(v) {
                return true;
            }
            let last = cuts.last_mut().expect("one at least");
            if last.1 < fill {
                last.1 += 1;
            } else {
                cuts.push((k.to_vec(), 1));
            }
            true
        })?;
        for (i, (k, c)) in cuts.into_iter().enumerate() {
            self.set_block(w, &k, if i == 0 { old } else { None }, Some(c))?;
        }
        Ok(())
    }

    /// Uncounts an entry (removed from the items table, or no longer counted).
    pub fn remove(&self, w: &mut dyn Write, key: &[u8]) -> Result<()> {
        let Some((start, n)) = self.block_of(w, key)? else {
            return Ok(());
        };
        let left = n.saturating_sub(1);
        let new = (left > 0 || start.len() <= self.prefix_len).then_some(left);
        self.set_block(w, &start, Some(n), new)
    }

    /// How many counted entries of the key's sequence sort before `key` (or up to it, when
    /// `inclusive`). `None` when the sequence has no blocks.
    pub fn rank(&self, r: &(impl Reader + ?Sized), key: &[u8], inclusive: bool) -> Result<Option<u64>> {
        let Some((start, _)) = self.block_of(r, key)? else {
            return Ok(None);
        };
        let mut n = 0u64;
        // the groups before the block's, then the blocks of its group before it
        let from = match self.group_of(r, &start)? {
            Some((g, _, _)) => {
                let groups = self.groups.expect("a group found").0;
                r.scan(
                    groups,
                    Bound::Included(self.prefix(key)),
                    Bound::Excluded(&g),
                    false,
                    &mut |_, v| {
                        n += group_of_value(v).0;
                        true
                    },
                )?;
                g
            }
            None => self.prefix(key).to_vec(),
        };
        r.scan(
            self.blocks,
            Bound::Included(&from),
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
        if let Some((groups, _)) = self.groups {
            let mut old = Vec::new();
            w.scan(groups, Bound::Included(within), Bound::Unbounded, false, &mut |k, _| {
                if !k.starts_with(within) {
                    return false;
                }
                old.push(k.to_vec());
                true
            })?;
            for k in old {
                w.delete(groups, &k)?;
            }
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
        for (k, n) in &out {
            w.put(self.blocks, k, &n.to_be_bytes())?;
        }
        // groups of half the most blocks, each sequence's first at its first block (its prefix)
        if let Some((groups, gmax)) = self.groups {
            let fill = (gmax / 2).max(1);
            let mut runs: Vec<(Vec<u8>, u64, u64)> = Vec::new();
            for (k, n) in out {
                match runs.last_mut() {
                    Some((g, sum, blocks)) if self.prefix(g) == self.prefix(&k) && *blocks < fill => {
                        *sum += n;
                        *blocks += 1;
                    }
                    _ => runs.push((k, n, 1)),
                }
            }
            for (k, sum, blocks) in runs {
                w.put(groups, &k, &group_value(sum, blocks))?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Store;

    const ITEMS: Table = Table::new("items");
    const BLOCKS: Table = Table::new("blocks");
    const GROUPS: Table = Table::new("groups");

    /// Each group sums the blocks that start in it.
    fn check_groups(r: &(impl Reader + ?Sized), cb: &CountBlocks<'_>) {
        let Some((groups, gmax)) = cb.groups else { return };
        let mut gs: Vec<(Vec<u8>, u64, u64)> = Vec::new();
        r.scan(groups, Bound::Unbounded, Bound::Unbounded, false, &mut |k, v| {
            let (sum, blocks) = group_of_value(v);
            gs.push((k.to_vec(), sum, blocks));
            true
        })
        .unwrap();
        let mut want: Vec<(u64, u64)> = vec![(0, 0); gs.len()];
        r.scan(cb.blocks, Bound::Unbounded, Bound::Unbounded, false, &mut |k, v| {
            let i = gs
                .iter()
                .rposition(|(g, _, _)| g.as_slice() <= k && cb.prefix(g) == cb.prefix(k))
                .expect("every block in a group");
            want[i].0 += u64_of(v);
            want[i].1 += 1;
            true
        })
        .unwrap();
        for ((g, sum, blocks), (ws, wb)) in gs.iter().zip(want) {
            assert_eq!((*sum, *blocks), (ws, wb), "group {g:?}");
            assert!(*blocks <= gmax, "group {g:?} holds {blocks} blocks");
        }
    }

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
        for (prefix_len, groups) in [0usize, 1]
            .into_iter()
            .flat_map(|p| [(p, None), (p, Some((GROUPS, 3)))])
        {
            let s = Store::in_memory().unwrap();
            let cb = CountBlocks {
                blocks: BLOCKS,
                items: ITEMS,
                prefix_len,
                max: 8,
                counted: &counted,
                groups,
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
                check_groups(&r, &cb);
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
                blocks: Table::new("none"),
                groups: groups.map(|_| (Table::new("none2"), 3)),
                ..cb
            };
            empty.remove(&mut w, b"\x00abc").unwrap();
            assert_eq!(empty.rank(&w, b"\x00abc", true).unwrap(), None);
        }
    }

    #[test]
    fn batches_match_counting() {
        let counted = |v: &[u8]| v == b"y";
        for (prefix_len, groups) in [0usize, 1]
            .into_iter()
            .flat_map(|p| [(p, None), (p, Some((GROUPS, 3)))])
        {
            let s = Store::in_memory().unwrap();
            let cb = CountBlocks {
                blocks: BLOCKS,
                items: ITEMS,
                prefix_len,
                max: 8,
                counted: &counted,
                groups,
            };
            let key = |i: u32| {
                let mut k = vec![(i % 2) as u8];
                k.extend_from_slice(&(i.wrapping_mul(7919) % 5000).to_be_bytes());
                k
            };
            let mut live = std::collections::BTreeSet::new();
            let mut next = 0u32;
            for round in 0..40u32 {
                let mut w = s.write().unwrap();
                let (mut added, mut removed) = (Vec::new(), Vec::new());
                // batches of every size: one, a block's worth, several blocks' worth
                for _ in 0..[1, 7, 30, 3][round as usize % 4] {
                    let k = key(next);
                    next += 1;
                    let counted = !next.is_multiple_of(6);
                    w.put(ITEMS, &k, if counted { b"y" } else { b"n" }).unwrap();
                    if counted && live.insert(k.clone()) {
                        added.push(k);
                    }
                }
                // some of the earlier ones go
                let gone: Vec<Vec<u8>> = live
                    .iter()
                    .filter(|k| !added.contains(k))
                    .step_by(5 + round as usize % 3)
                    .take(round as usize % 9)
                    .cloned()
                    .collect();
                for k in gone {
                    w.delete(ITEMS, &k).unwrap();
                    live.remove(&k);
                    removed.push(k);
                }
                cb.apply(&mut w, removed, added).unwrap();
                w.commit().unwrap();
                let r = s.read().unwrap();
                check_groups(&r, &cb);
                for i in (0..5000u32).step_by(97) {
                    for p in [0u8, 1] {
                        let mut k = vec![p];
                        k.extend_from_slice(&i.to_be_bytes());
                        for inc in [false, true] {
                            let got = cb.rank(&r, &k, inc).unwrap().unwrap_or(0);
                            assert_eq!(
                                got,
                                brute(&s, &k, inc, prefix_len),
                                "round {round}: {k:?} {inc} {prefix_len}"
                            );
                        }
                    }
                }
                // no block over the limit
                r.scan(BLOCKS, Bound::Unbounded, Bound::Unbounded, false, &mut |k, v| {
                    assert!(
                        u64_of(v) <= cb.max,
                        "round {round} prefix {prefix_len}: block {k:?} holds {}",
                        u64_of(v)
                    );
                    true
                })
                .unwrap();
            }
        }
    }
}
