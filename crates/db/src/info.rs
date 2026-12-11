//! What the database keeps per document id (CouchDB's `#full_doc_info{}`): the revision tree,
//! whose nodes hold either a stored revision ([`Leaf`]) or nothing ([`RevValue::Missing`]), the
//! update sequence of its last change, and whether its winner is deleted.
//!
//! Stored in the `by_id` table in a small binary form ([`FullDocInfo::encode`]).

use lounge_revtree::keytree::{self, Node, Tree, TreeValue};
use lounge_revtree::rev::{self, LeafRev};
use lounge_revtree::{Rev, RevId, RevTree};

use crate::Error;

/// A revision whose body is stored (CouchDB's `#leaf{}`). Inner revisions keep theirs until
/// compaction drops it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Leaf {
    pub deleted: bool,
    /// The update sequence that stored it.
    pub seq: u64,
    /// Size of the stored body, bytes.
    pub size: u64,
    /// When it was written (ms since 1970), here or, for a revision replicated from another
    /// LoungeDB, where it was made; 0: unknown (written before times were kept).
    pub time: u64,
}

/// The value of a revision-tree node.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RevValue {
    /// Known only as an ancestor (CouchDB's `?REV_MISSING`).
    Missing,
    Leaf(Leaf),
}

impl TreeValue for RevValue {
    fn is_available(&self) -> bool {
        matches!(self, RevValue::Leaf(_))
    }
    fn is_missing(&self) -> bool {
        matches!(self, RevValue::Missing)
    }
}

impl RevValue {
    pub fn leaf(&self) -> Option<&Leaf> {
        match self {
            RevValue::Leaf(l) => Some(l),
            RevValue::Missing => None,
        }
    }
    /// A missing leaf counts as deleted, as in `couch_doc:is_deleted/1`.
    pub fn is_deleted(&self) -> bool {
        !matches!(self, RevValue::Leaf(Leaf { deleted: false, .. }))
    }
}

pub type DocTree = RevTree<RevId, RevValue>;

/// Everything known about one document id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FullDocInfo {
    pub id: String,
    pub tree: DocTree,
    /// Sequence of the last change (0: never stored).
    pub seq: u64,
    /// The winning revision is deleted (every leaf is).
    pub deleted: bool,
    /// When the document was created (ms since 1970; 0: unknown).
    pub created: u64,
    /// When its last change was written here (ms since 1970; 0: unknown): the time of `seq`.
    pub updated: u64,
}

impl FullDocInfo {
    pub fn new(id: &str) -> Self {
        FullDocInfo {
            id: id.into(),
            tree: Vec::new(),
            seq: 0,
            deleted: false,
            created: 0,
            updated: 0,
        }
    }

    /// When the winner was written (0: unknown).
    pub fn modified(&self) -> u64 {
        rev::winner(&self.tree, RevValue::is_deleted)
            .and_then(|l| l.value.leaf().map(|l| l.time))
            .unwrap_or(0)
    }

    /// The leaves, winner first (`couch_doc:to_doc_info/1`).
    pub fn leaves(&self) -> Vec<LeafRev<RevValue>> {
        rev::sorted_leaves(&self.tree, RevValue::is_deleted)
    }

    /// The winning revision and whether it is deleted.
    pub fn winner(&self) -> Option<(Rev, bool)> {
        rev::winner(&self.tree, RevValue::is_deleted).map(|l| (l.rev, l.deleted))
    }

    /// Every leaf is deleted (an empty tree too).
    pub fn all_deleted(&self) -> bool {
        keytree::get_all_leafs(&self.tree).iter().all(|(v, _)| v.is_deleted())
    }

    /// The highest sequence of any stored revision (`couch_doc:max_seq/2`).
    pub fn max_leaf_seq(&self) -> u64 {
        keytree::fold(&self.tree, self.seq, |acc, _, _, v, _| {
            acc.max(v.leaf().map_or(0, |l| l.seq))
        })
    }

    /// Bytes of the stored bodies of the leaves (CouchDB's active size of a document).
    pub fn leaf_size(&self) -> u64 {
        keytree::get_all_leafs(&self.tree)
            .iter()
            .map(|(v, _)| v.leaf().map_or(0, |l| l.size))
            .sum()
    }

    // ---- encoding ---------------------------------------------------------------------------

    /// Version 2: varint seq, deleted byte, varint created and updated times, varint tree
    /// count, then each tree: varint pos and its nodes in pre-order (varint id length, id
    /// bytes, value, varint child count). A value is 0 (missing), or 1 (or 2: deleted) and
    /// varint seq and size, or 3 (4: deleted) and seq, size and time.
    ///
    /// Version 1 has no times (and no values 3 and 4).
    pub fn encode(&self) -> Vec<u8> {
        let mut out = vec![2u8];
        put_varint(&mut out, self.seq);
        out.push(self.deleted as u8);
        put_varint(&mut out, self.created);
        put_varint(&mut out, self.updated);
        put_varint(&mut out, self.tree.len() as u64);
        for t in &self.tree {
            put_varint(&mut out, t.pos);
            // explicit stack: revision paths can be revs_limit (default 1000) deep
            let mut stack: Vec<&Node<RevId, RevValue>> = vec![&t.root];
            while let Some(n) = stack.pop() {
                let id = n.key.as_bytes();
                put_varint(&mut out, id.len() as u64);
                out.extend_from_slice(id);
                match &n.value {
                    RevValue::Missing => out.push(0),
                    RevValue::Leaf(l) => {
                        out.push(if l.time == 0 { 1 } else { 3 } + l.deleted as u8);
                        put_varint(&mut out, l.seq);
                        put_varint(&mut out, l.size);
                        if l.time != 0 {
                            put_varint(&mut out, l.time);
                        }
                    }
                }
                put_varint(&mut out, n.children.len() as u64);
                stack.extend(n.children.iter().rev());
            }
        }
        out
    }

    /// Whether an encoded record's winner is deleted, without decoding the tree.
    pub fn peek_deleted(b: &[u8]) -> Result<bool, Error> {
        let mut r = ByteReader { b, at: 0 };
        r.header()?;
        Ok(r.byte()? != 0)
    }

    /// The created and updated times of an encoded record, without decoding the tree.
    pub fn peek_times(b: &[u8]) -> Result<(u64, u64), Error> {
        let mut r = ByteReader { b, at: 0 };
        let v = r.header()?;
        r.byte()?;
        r.times(v)
    }

    /// The winner of a document with one unbranched revision path, read from the encoding
    /// without building the tree: its last revision. None when the tree branches (or there
    /// is more than one), for [`FullDocInfo::decode`] to answer.
    pub fn peek_winner(b: &[u8]) -> Result<Option<(Rev, bool)>, Error> {
        Ok(Self::peek_last(b)?.map(|(rev, deleted)| (rev, deleted == Some(true))))
    }

    /// [`FullDocInfo::peek_winner`], with whether its body is stored: `Some(deleted)` for
    /// a leaf, None for a revision known only by its id.
    pub fn peek_last(b: &[u8]) -> Result<Option<(Rev, Option<bool>)>, Error> {
        Self::walk_path(b, &mut |_| {})
    }

    /// [`FullDocInfo::peek_last`], with the path's revision ids, newest first.
    pub fn peek_path(b: &[u8]) -> Result<Option<(Rev, Option<bool>, Vec<RevId>)>, Error> {
        let mut ids = Vec::new();
        let last = Self::walk_path(b, &mut |k| ids.push(RevId::from_bytes(k)))?;
        ids.reverse();
        Ok(last.map(|(rev, deleted)| (rev, deleted, ids)))
    }

    /// Walks a tree of one unbranched path, root first, calling `f` with each revision id.
    fn walk_path(b: &[u8], f: &mut dyn FnMut(&[u8])) -> Result<Option<(Rev, Option<bool>)>, Error> {
        let mut r = ByteReader { b, at: 0 };
        let v = r.header()?;
        r.byte()?;
        r.times(v)?;
        if r.varint()? != 1 {
            return Ok(None);
        }
        let mut pos = r.varint()?;
        loop {
            let len = r.varint()? as usize;
            let start = r.at;
            r.bytes(len)?;
            let key = start..start + len;
            f(&b[key.clone()]);
            let deleted = match r.byte()? {
                0 => None,
                t @ (1..=4) => {
                    r.varint()?;
                    r.varint()?;
                    if t >= 3 {
                        r.varint()?;
                    }
                    Some(t == 2 || t == 4)
                }
                _ => return Err(Error::Corrupt("bad revision value tag".into())),
            };
            match r.varint()? {
                0 => {
                    if r.at != b.len() {
                        return Err(Error::Corrupt("trailing bytes in doc info".into()));
                    }
                    return Ok(Some((Rev::new(pos, RevId::from_bytes(&b[key])), deleted)));
                }
                1 => pos += 1,
                _ => return Ok(None),
            }
        }
    }

    pub fn decode(id: &str, b: &[u8]) -> Result<FullDocInfo, Error> {
        let mut r = ByteReader { b, at: 0 };
        let version = r.byte()?;
        if !(1..=2).contains(&version) {
            return Err(Error::Corrupt("unknown doc info version".into()));
        }
        let seq = r.varint()?;
        let deleted = r.byte()? != 0;
        let (created, updated) = r.times(version)?;
        let ntrees = r.varint()?;
        let mut tree = Vec::new();
        for _ in 0..ntrees {
            let pos = r.varint()?;
            tree.push(Tree::new(pos, r.node()?));
        }
        if r.at != b.len() {
            return Err(Error::Corrupt("trailing bytes in doc info".into()));
        }
        Ok(FullDocInfo {
            id: id.into(),
            tree,
            seq,
            deleted,
            created,
            updated,
        })
    }
}

pub(crate) fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

pub(crate) struct ByteReader<'a> {
    pub b: &'a [u8],
    pub at: usize,
}

impl ByteReader<'_> {
    fn corrupt<T>(&self) -> Result<T, Error> {
        Err(Error::Corrupt(format!("truncated record at byte {}", self.at)))
    }

    pub fn byte(&mut self) -> Result<u8, Error> {
        let Some(&c) = self.b.get(self.at) else {
            return self.corrupt();
        };
        self.at += 1;
        Ok(c)
    }

    pub fn varint(&mut self) -> Result<u64, Error> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let c = self.byte()?;
            v |= ((c & 0x7F) as u64) << shift;
            if c & 0x80 == 0 {
                return Ok(v);
            }
        }
        Err(Error::Corrupt("varint too long".into()))
    }

    /// The version byte and the sequence; the version.
    fn header(&mut self) -> Result<u8, Error> {
        let v = self.byte()?;
        if !(1..=2).contains(&v) {
            return Err(Error::Corrupt("unknown doc info version".into()));
        }
        self.varint()?;
        Ok(v)
    }

    /// The created and updated times (version 2), or none (version 1).
    fn times(&mut self, version: u8) -> Result<(u64, u64), Error> {
        if version < 2 {
            return Ok((0, 0));
        }
        Ok((self.varint()?, self.varint()?))
    }

    pub fn bytes(&mut self, n: usize) -> Result<&[u8], Error> {
        if n > self.b.len() - self.at {
            return self.corrupt();
        }
        let s = &self.b[self.at..self.at + n];
        self.at += n;
        Ok(s)
    }

    /// One node and its subtree, in pre-order, without recursion.
    fn node(&mut self) -> Result<Node<RevId, RevValue>, Error> {
        // (node, children still to read)
        let mut stack: Vec<(Node<RevId, RevValue>, u64)> = Vec::new();
        loop {
            let len = self.varint()? as usize;
            let key = RevId::from_bytes(self.bytes(len)?);
            let value = match self.byte()? {
                0 => RevValue::Missing,
                t @ (1..=4) => RevValue::Leaf(Leaf {
                    deleted: t == 2 || t == 4,
                    seq: self.varint()?,
                    size: self.varint()?,
                    time: if t >= 3 { self.varint()? } else { 0 },
                }),
                _ => return Err(Error::Corrupt("bad revision value tag".into())),
            };
            let nchildren = self.varint()?;
            if nchildren > (self.b.len() - self.at) as u64 {
                return self.corrupt();
            }
            stack.push((Node::new(key, value, Vec::with_capacity(nchildren as usize)), nchildren));
            // close every finished node
            while let Some((_, 0)) = stack.last() {
                let (done, _) = stack.pop().expect("non-empty");
                match stack.last_mut() {
                    Some((parent, left)) => {
                        parent.children.push(done);
                        *left -= 1;
                    }
                    None => return Ok(done),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_winner_read_without_the_tree() {
        let path = |pos: u64, ids: &[&str], deleted: bool| {
            let mut node = Node::new(
                RevId::from_bytes(ids.last().unwrap().as_bytes()),
                leaf(deleted, 9),
                vec![],
            );
            for id in ids.iter().rev().skip(1) {
                node = Node::new(RevId::from_bytes(id.as_bytes()), RevValue::Missing, vec![node]);
            }
            Tree::new(pos, node)
        };
        let info = |tree: Vec<Tree<RevId, RevValue>>| FullDocInfo {
            id: "d".into(),
            tree,
            seq: 3,
            deleted: false,
            created: 0,
            updated: 0,
        };
        for one in [
            info(vec![path(1, &["a"], false)]),
            info(vec![path(4, &["a", "b", "c"], true)]),
        ] {
            assert_eq!(FullDocInfo::peek_winner(&one.encode()).unwrap(), one.winner());
            // the path, newest first, as the tree gives it
            let (rev, _, ids) = FullDocInfo::peek_path(&one.encode()).unwrap().unwrap();
            let (found, _) = keytree::get_full_key_paths(&one.tree, &[(rev.pos, rev.id.clone())]);
            let want: Vec<RevId> = found[0].1.iter().map(|(k, _)| k.clone()).collect();
            assert_eq!(ids, want);
        }
        // branches and several trees are left to the full decoding
        let mut branched = path(1, &["a", "b"], false);
        branched
            .root
            .children
            .push(Node::new(RevId::from_bytes(b"c"), leaf(false, 4), vec![]));
        assert_eq!(FullDocInfo::peek_winner(&info(vec![branched]).encode()).unwrap(), None);
        let two = info(vec![path(1, &["a"], false), path(1, &["b"], false)]);
        assert_eq!(FullDocInfo::peek_winner(&two.encode()).unwrap(), None);
    }

    fn leaf(deleted: bool, seq: u64) -> RevValue {
        RevValue::Leaf(Leaf {
            deleted,
            seq,
            size: 10 * seq,
            time: if seq.is_multiple_of(2) {
                0
            } else {
                1_700_000_000_000 + seq
            },
        })
    }

    #[test]
    fn round_trip() {
        let id = |s: &str| RevId::from_bytes(s.as_bytes());
        let tree = vec![
            Tree::new(
                1,
                Node::new(
                    id("a"),
                    RevValue::Missing,
                    vec![
                        Node::new(id("b"), leaf(false, 3), vec![]),
                        Node::new(id("c"), leaf(true, 4), vec![Node::new(id("d"), leaf(false, 5), vec![])]),
                    ],
                ),
            ),
            Tree::new(7, Node::new(id("x"), leaf(true, 9), vec![])),
        ];
        let info = FullDocInfo {
            id: "doc".into(),
            tree,
            seq: 9,
            deleted: false,
            created: 1_700_000_000_000,
            updated: 1_700_000_000_009,
        };
        let bytes = info.encode();
        assert_eq!(FullDocInfo::decode("doc", &bytes).unwrap(), info);
        for cut in 0..bytes.len() {
            assert!(FullDocInfo::decode("doc", &bytes[..cut]).is_err());
        }
        assert_eq!(info.winner().unwrap().0.to_string(), "3-d");
        assert_eq!(info.max_leaf_seq(), 9);
    }

    #[test]
    fn version_1_records_read_without_times() {
        // seq 7, live, one tree at pos 1: "a", a leaf of seq 7 and 5 bytes, no children
        let v1 = [1u8, 7, 0, 1, 1, 1, b'a', 1, 7, 5, 0];
        let info = FullDocInfo::decode("d", &v1).unwrap();
        assert_eq!((info.seq, info.created, info.updated, info.modified()), (7, 0, 0, 0));
        assert_eq!(FullDocInfo::peek_times(&v1).unwrap(), (0, 0));
        assert_eq!(FullDocInfo::peek_winner(&v1).unwrap().unwrap().0.to_string(), "1-a");
        assert!(!FullDocInfo::peek_deleted(&v1).unwrap());
        // written again: version 2, the same tree
        let again = FullDocInfo::decode("d", &info.encode()).unwrap();
        assert_eq!(again, info);
        // a timed one: the winner's time is its modified time
        let mut timed = info.clone();
        timed.created = 11;
        timed.updated = 13;
        timed.tree = keytree::map(&timed.tree, |_, _, v, _| match v {
            RevValue::Leaf(l) => RevValue::Leaf(Leaf { time: 12, ..l.clone() }),
            v => v.clone(),
        });
        let b = timed.encode();
        assert_eq!(FullDocInfo::peek_times(&b).unwrap(), (11, 13));
        assert_eq!(FullDocInfo::decode("d", &b).unwrap().modified(), 12);
        assert_eq!(FullDocInfo::peek_winner(&b).unwrap().unwrap().0.to_string(), "1-a");
    }

    #[test]
    fn deep_paths_need_no_recursion() {
        let ids: Vec<RevId> = (0..2000)
            .map(|i| RevId::from_bytes(format!("{i}").as_bytes()))
            .collect();
        let t = lounge_revtree::rev::revs_to_path(2000, &ids, leaf(false, 1), RevValue::Missing);
        let info = FullDocInfo {
            id: "d".into(),
            tree: vec![t],
            seq: 1,
            deleted: false,
            created: 5,
            updated: 0,
        };
        assert_eq!(FullDocInfo::decode("d", &info.encode()).unwrap(), info);
    }
}
