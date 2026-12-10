//! lounge-blobstore: content-addressed blobs (attachment bodies now, N-D array tiles later) in
//! a lounge-storage store, written in the same transactions as the documents that use them.
//!
//! A blob is named by the SHA-256 of its bytes ([`BlobId`]). It is stored as chunks of up to
//! [`CHUNK`] bytes, each also named by its SHA-256, plus a manifest listing them. Equal blobs,
//! and equal chunks of different blobs, are stored once. Nothing is reference-counted:
//! [`sweep`] deletes whatever the given live set does not name (the database calls it when
//! compacting).

use std::collections::HashSet;
use std::ops::Bound;

use lounge_storage::{Reader, Table, Write};
use sha2::{Digest, Sha256};

/// Manifests: blob id -> length (8 bytes) and the chunk ids.
pub const BLOBS: Table = Table::new("blobs");
/// Chunks: chunk id -> bytes.
pub const CHUNKS: Table = Table::spilled("blob_chunks");

/// Largest chunk.
pub const CHUNK: usize = 1 << 20;

/// The SHA-256 of a blob's bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlobId(pub [u8; 32]);

impl BlobId {
    pub fn of(data: &[u8]) -> BlobId {
        BlobId(Sha256::digest(data).into())
    }
    pub fn hex(&self) -> String {
        self.0.iter().map(|b| format!("{b:02x}")).collect()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Storage(#[from] lounge_storage::Error),
    #[error("blobstore: {0}")]
    Corrupt(String),
}

pub type Result<T> = std::result::Result<T, Error>;

fn manifest(r: &(impl Reader + ?Sized), id: &BlobId) -> Result<Option<(u64, Vec<[u8; 32]>)>> {
    let Some(m) = r.get(BLOBS, &id.0)? else { return Ok(None) };
    if m.len() < 8 || (m.len() - 8) % 32 != 0 {
        return Err(Error::Corrupt(format!("bad manifest for {}", id.hex())));
    }
    let len = u64::from_be_bytes(m[..8].try_into().expect("8 bytes"));
    let chunks = m[8..].chunks(32).map(|c| c.try_into().expect("32 bytes")).collect();
    Ok(Some((len, chunks)))
}

/// A stored chunk starts with how it is stored.
const RAW: u8 = 0;
const ZSTD: u8 = 1;

/// Compression at rest: a chunk is stored zstd-compressed when that saves at least a tenth.
/// Data already compressed (most JData tiles) is recognized from a 4 KiB probe and stored as
/// it is, at little cost. Readers get the bytes back unchanged either way.
fn pack(chunk: &[u8]) -> Vec<u8> {
    let worth = |n: usize, z: usize| z * 10 <= n * 9;
    let probe = &chunk[..chunk.len().min(4096)];
    let compressible = probe.len() >= 64 && zstd::bulk::compress(probe, 1).is_ok_and(|z| worth(probe.len(), z.len()));
    if compressible {
        if let Ok(z) = zstd::bulk::compress(chunk, 3) {
            if worth(chunk.len(), z.len()) {
                let mut out = Vec::with_capacity(z.len() + 1);
                out.push(ZSTD);
                out.extend(z);
                return out;
            }
        }
    }
    let mut out = Vec::with_capacity(chunk.len() + 1);
    out.push(RAW);
    out.extend_from_slice(chunk);
    out
}

fn unpack(stored: &[u8]) -> Option<std::borrow::Cow<'_, [u8]>> {
    match stored.split_first()? {
        (&RAW, rest) => Some(std::borrow::Cow::Borrowed(rest)),
        (&ZSTD, rest) => zstd::bulk::decompress(rest, CHUNK).ok().map(std::borrow::Cow::Owned),
        _ => None,
    }
}

/// Stores a blob (a no-op when it is already there) and returns its id. A blob of several
/// chunks is hashed, and its new chunks compressed, on several threads.
pub fn put(w: &mut dyn Write, data: &[u8]) -> Result<BlobId> {
    let chunks: Vec<&[u8]> = data.chunks(CHUNK).collect();
    let (id, cids) = if chunks.len() > 1 {
        std::thread::scope(|s| {
            let whole = s.spawn(|| BlobId::of(data));
            let cids = par_map(&chunks, BlobId::of);
            (whole.join().expect("hashing does not panic"), cids)
        })
    } else {
        let id = BlobId::of(data);
        (id, chunks.iter().map(|_| id).collect())
    };
    if w.get(BLOBS, &id.0)?.is_some() {
        return Ok(id);
    }
    // the chunks not stored yet (once each)
    let mut seen = std::collections::HashSet::new();
    let mut todo = Vec::new();
    for (i, cid) in cids.iter().enumerate() {
        if seen.insert(cid.0) && w.get(CHUNKS, &cid.0)?.is_none() {
            todo.push(i);
        }
    }
    let packed = par_map(&todo.iter().map(|&i| chunks[i]).collect::<Vec<_>>(), pack);
    for (i, p) in todo.into_iter().zip(packed) {
        w.put(CHUNKS, &cids[i].0, &p)?;
    }
    let mut m = Vec::with_capacity(8 + 32 * cids.len());
    m.extend_from_slice(&(data.len() as u64).to_be_bytes());
    for cid in &cids {
        m.extend_from_slice(&cid.0);
    }
    w.put(BLOBS, &id.0, &m)?;
    Ok(id)
}

/// `f` of each item, in order: on as many threads as there are cores (up to one per item),
/// or on this one for a single item.
fn par_map<T: Send>(items: &[&[u8]], f: impl Fn(&[u8]) -> T + Sync) -> Vec<T> {
    let threads = std::thread::available_parallelism()
        .map_or(1, |n| n.get())
        .min(items.len());
    if threads <= 1 {
        return items.iter().map(|c| f(c)).collect();
    }
    let next = std::sync::atomic::AtomicUsize::new(0);
    let mut out: Vec<(usize, T)> = std::thread::scope(|s| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                s.spawn(|| {
                    let mut done = Vec::new();
                    loop {
                        let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let Some(item) = items.get(i) else { break done };
                        done.push((i, f(item)));
                    }
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|h| h.join().unwrap_or_else(|p| std::panic::resume_unwind(p)))
            .collect()
    });
    out.sort_unstable_by_key(|(i, _)| *i);
    out.into_iter().map(|(_, t)| t).collect()
}

/// The length of a blob, `None` when it is not stored.
pub fn len(r: &(impl Reader + ?Sized), id: &BlobId) -> Result<Option<u64>> {
    Ok(manifest(r, id)?.map(|(len, _)| len))
}

/// A blob's bytes.
pub fn get(r: &(impl Reader + ?Sized), id: &BlobId) -> Result<Option<Vec<u8>>> {
    match manifest(r, id)? {
        Some((len, _)) => get_range(r, id, 0, len).map(Some),
        None => Ok(None),
    }
}

/// Bytes `start..end` of a blob (clipped to its length).
pub fn get_range(r: &(impl Reader + ?Sized), id: &BlobId, start: u64, end: u64) -> Result<Vec<u8>> {
    let (len, chunks) = manifest(r, id)?.ok_or_else(|| Error::Corrupt(format!("no blob {}", id.hex())))?;
    let end = end.min(len);
    let mut out = Vec::with_capacity(end.saturating_sub(start) as usize);
    if start >= end {
        return Ok(out);
    }
    let (first, last) = (start / CHUNK as u64, (end - 1) / CHUNK as u64);
    for (i, cid) in chunks.iter().enumerate().take(last as usize + 1).skip(first as usize) {
        let packed = r
            .get(CHUNKS, cid)?
            .ok_or_else(|| Error::Corrupt(format!("missing chunk of {}", id.hex())))?;
        let c = unpack(&packed).ok_or_else(|| Error::Corrupt(format!("bad chunk of {}", id.hex())))?;
        let base = i as u64 * CHUNK as u64;
        let lo = start.saturating_sub(base) as usize;
        let hi = ((end - base) as usize).min(c.len());
        out.extend_from_slice(&c[lo..hi]);
    }
    if out.len() as u64 != end - start {
        return Err(Error::Corrupt(format!("short blob {}", id.hex())));
    }
    Ok(out)
}

/// The chunks of a blob, by id (none when it is not stored).
pub fn chunk_ids(r: &(impl Reader + ?Sized), id: &BlobId) -> Result<Vec<[u8; 32]>> {
    Ok(manifest(r, id)?.map(|(_, c)| c).unwrap_or_default())
}

/// Bytes the chunks of a blob take in the store (as stored, compressed or not), without
/// reading them, leaving out those in `except` (chunks shared with other blobs).
pub fn stored_size(r: &(impl Reader + ?Sized), id: &BlobId, except: &HashSet<[u8; 32]>) -> Result<u64> {
    let mut n = 0;
    for c in chunk_ids(r, id)?.iter().filter(|c| !except.contains(*c)) {
        n += r.stored_len(CHUNKS, c)?.unwrap_or(0);
    }
    Ok(n)
}

/// The ids of the blobs stored.
pub fn ids(r: &(impl Reader + ?Sized)) -> Result<HashSet<BlobId>> {
    let mut out = HashSet::new();
    r.scan_keys(BLOBS, Bound::Unbounded, Bound::Unbounded, false, &mut |k| {
        if let Ok(id) = <[u8; 32]>::try_from(k) {
            out.insert(BlobId(id));
        }
        true
    })?;
    Ok(out)
}

/// Deletes the blobs in `dead`, and the chunks no remaining blob uses. Returns how many blobs
/// were deleted.
pub fn remove(w: &mut dyn Write, dead: &HashSet<BlobId>) -> Result<u64> {
    let all = ids(w)?;
    let live: HashSet<BlobId> = all.difference(dead).copied().collect();
    sweep(w, &live)
}

/// Deletes the blobs not in `live`, and the chunks no remaining blob uses. Returns how many
/// blobs were deleted.
pub fn sweep(w: &mut dyn Write, live: &HashSet<BlobId>) -> Result<u64> {
    let mut dead = Vec::new();
    let mut kept_chunks: HashSet<[u8; 32]> = HashSet::new();
    let mut bad = None;
    w.scan(BLOBS, Bound::Unbounded, Bound::Unbounded, false, &mut |k, v| {
        let Ok(id) = <[u8; 32]>::try_from(k) else {
            bad = Some(Error::Corrupt("bad blob key".into()));
            return false;
        };
        if live.contains(&BlobId(id)) {
            kept_chunks.extend(
                v.get(8..)
                    .unwrap_or_default()
                    .chunks(32)
                    .filter_map(|c| <[u8; 32]>::try_from(c).ok()),
            );
        } else {
            dead.push(id);
        }
        true
    })?;
    if let Some(e) = bad {
        return Err(e);
    }
    for id in &dead {
        w.delete(BLOBS, id)?;
    }
    let mut dead_chunks = Vec::new();
    // the keys alone: a chunk's bytes (in the value log) are not read
    w.scan_keys(CHUNKS, Bound::Unbounded, Bound::Unbounded, false, &mut |k| {
        if let Ok(c) = <[u8; 32]>::try_from(k) {
            if !kept_chunks.contains(&c) {
                dead_chunks.push(c);
            }
        }
        true
    })?;
    for c in &dead_chunks {
        w.delete(CHUNKS, c)?;
    }
    Ok(dead.len() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use lounge_storage::Store;

    #[test]
    fn put_get_range_sweep() {
        let s = Store::in_memory().unwrap();
        let big: Vec<u8> = (0..(CHUNK * 2 + 123)).map(|i| (i * 7 % 251) as u8).collect();
        let mut w = s.write().unwrap();
        let a = put(&mut w, b"hello").unwrap();
        let b = put(&mut w, &big).unwrap();
        assert_eq!(put(&mut w, b"hello").unwrap(), a, "equal blobs are one");
        let e = put(&mut w, b"").unwrap();
        w.commit().unwrap();
        let r = s.read().unwrap();
        assert_eq!(get(&r, &a).unwrap().unwrap(), b"hello");
        assert_eq!(get(&r, &e).unwrap().unwrap(), b"");
        assert_eq!(get(&r, &b).unwrap().unwrap(), big);
        assert_eq!(len(&r, &b).unwrap(), Some(big.len() as u64));
        assert_eq!(
            r.len(CHUNKS).unwrap(),
            4,
            "hello + 3 chunks of big (the empty blob has none)"
        );
        // ranges across chunk boundaries, and clipped
        for (lo, hi) in [
            (0, 10),
            (CHUNK as u64 - 5, CHUNK as u64 + 5),
            (CHUNK as u64 * 2, u64::MAX),
            (7, 7),
        ] {
            let want = &big[lo as usize..(hi.min(big.len() as u64)) as usize];
            assert_eq!(get_range(&r, &b, lo, hi).unwrap(), want, "{lo}..{hi}");
        }
        assert_eq!(get(&r, &BlobId([9; 32])).unwrap(), None);
        drop(r);
        // sweeping keeps the live ones only
        let mut w = s.write().unwrap();
        assert_eq!(sweep(&mut w, &HashSet::from([b])).unwrap(), 2);
        w.commit().unwrap();
        let r = s.read().unwrap();
        assert_eq!(get(&r, &a).unwrap(), None);
        assert_eq!(get(&r, &b).unwrap().unwrap(), big);
        assert_eq!(r.len(CHUNKS).unwrap(), 3);
    }

    #[test]
    fn many_chunks_in_order_repeated_and_shared() {
        let s = Store::in_memory().unwrap();
        // 20 chunks (more than most machines' cores): distinct ones, a run of equal ones, and
        // a tail
        let mut big = Vec::new();
        for i in 0..20u8 {
            let fill = if (8..12).contains(&i) { 200 } else { i };
            big.extend((0..CHUNK).map(|j| fill.wrapping_add((j % 7) as u8)));
        }
        big.extend_from_slice(b"tail");
        // another that shares its first 10 chunks
        let mut other = big[..CHUNK * 10].to_vec();
        other.extend_from_slice(b"other tail");
        let mut w = s.write().unwrap();
        let b = put(&mut w, &big).unwrap();
        let o = put(&mut w, &other).unwrap();
        w.commit().unwrap();
        let r = s.read().unwrap();
        assert_eq!(get(&r, &b).unwrap().unwrap(), big);
        assert_eq!(get(&r, &o).unwrap().unwrap(), other);
        assert_eq!(chunk_ids(&r, &b).unwrap().len(), 21);
        // 16 distinct + 1 for the run of 4 + the tail; then the other's tail
        assert_eq!(r.len(CHUNKS).unwrap(), 19);
    }

    #[test]
    fn compression_at_rest() {
        let s = Store::in_memory().unwrap();
        let text = "the same line of text, again and again\n".repeat(30_000).into_bytes(); // 1.2 MB
        let noise: Vec<u8> = (0..200_000u32)
            .map(|i| (i.wrapping_mul(2654435761) >> 13) as u8)
            .collect();
        let mut w = s.write().unwrap();
        let t = put(&mut w, &text).unwrap();
        let n = put(&mut w, &noise).unwrap();
        w.commit().unwrap();
        let r = s.read().unwrap();
        assert_eq!(get(&r, &t).unwrap().unwrap(), text);
        assert_eq!(get(&r, &n).unwrap().unwrap(), noise);
        assert_eq!(
            get_range(&r, &t, CHUNK as u64 - 3, CHUNK as u64 + 3).unwrap(),
            &text[CHUNK - 3..CHUNK + 3]
        );
        let mut stored = 0;
        r.scan(CHUNKS, Bound::Unbounded, Bound::Unbounded, false, &mut |_, v| {
            stored += v.len();
            true
        })
        .unwrap();
        assert!(
            stored < noise.len() + 1000 + 100_000,
            "text compressed, noise kept: {stored}"
        );
    }

    #[test]
    fn shared_chunks_survive_a_sweep() {
        let s = Store::in_memory().unwrap();
        let x = vec![1u8; CHUNK];
        let mut y = x.clone();
        y.extend_from_slice(b"tail");
        let mut w = s.write().unwrap();
        let ix = put(&mut w, &x).unwrap();
        let iy = put(&mut w, &y).unwrap();
        assert_eq!(w.len(CHUNKS).unwrap(), 2, "the shared first chunk is stored once");
        sweep(&mut w, &HashSet::from([iy])).unwrap();
        w.commit().unwrap();
        let r = s.read().unwrap();
        assert_eq!(get(&r, &iy).unwrap().unwrap(), y);
        assert_eq!(get(&r, &ix).unwrap(), None);
    }
}
