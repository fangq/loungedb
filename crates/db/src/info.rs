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
}

impl FullDocInfo {
    pub fn new(id: &str) -> Self {
        FullDocInfo {
            id: id.into(),
            tree: Vec::new(),
            seq: 0,
            deleted: false,
        }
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

    /// version 1: varint seq, deleted byte, varint tree count, then each tree: varint pos and
    /// its nodes in pre-order (varint id length, id bytes, value, varint child count).
    pub fn encode(&self) -> Vec<u8> {
        let mut out = vec![1u8];
        put_varint(&mut out, self.seq);
        out.push(self.deleted as u8);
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
                        out.push(if l.deleted { 2 } else { 1 });
                        put_varint(&mut out, l.seq);
                        put_varint(&mut out, l.size);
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
        if r.byte()? != 1 {
            return Err(Error::Corrupt("unknown doc info version".into()));
        }
        r.varint()?;
        Ok(r.byte()? != 0)
    }

    pub fn decode(id: &str, b: &[u8]) -> Result<FullDocInfo, Error> {
        let mut r = ByteReader { b, at: 0 };
        if r.byte()? != 1 {
            return Err(Error::Corrupt("unknown doc info version".into()));
        }
        let seq = r.varint()?;
        let deleted = r.byte()? != 0;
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
                t @ (1 | 2) => RevValue::Leaf(Leaf {
                    deleted: t == 2,
                    seq: self.varint()?,
                    size: self.varint()?,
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

    fn leaf(deleted: bool, seq: u64) -> RevValue {
        RevValue::Leaf(Leaf {
            deleted,
            seq,
            size: 10 * seq,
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
        };
        assert_eq!(FullDocInfo::decode("d", &info.encode()).unwrap(), info);
    }
}
