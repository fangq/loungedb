//! Revisions: `"<pos>-<id>"` strings, as `couch_doc:parse_rev/1` and `rev_to_str/1` handle them,
//! and the ordering of a document's leaves (`couch_doc:to_doc_info_path/1`).

use std::fmt;

use crate::keytree::{self, LeafPath, Tree};

/// A revision id: 16 raw bytes for the usual md5 ids (written as 32 hex digits), or any other
/// bytes, kept as given. Ordered by bytes, as Erlang orders binaries.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RevId(Box<[u8]>);

impl RevId {
    pub fn from_bytes(b: &[u8]) -> Self {
        RevId(b.into())
    }
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for RevId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RevId({})", String::from_utf8_lossy(&self.0))
    }
}

/// A revision: a position (the edit count) and an id.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Rev {
    pub pos: u64,
    pub id: RevId,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("Invalid rev format")]
pub struct InvalidRev;

fn hex_val(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

impl Rev {
    pub fn new(pos: u64, id: RevId) -> Self {
        Rev { pos, id }
    }

    /// Parses `"<pos>-<id>"`. An id of 32 characters at a position other than 0 must be hex and
    /// is kept as its 16 bytes; any other id is kept as its bytes (`couch_doc:parse_revid/2`).
    pub fn parse(s: &str) -> Result<Rev, InvalidRev> {
        let (pos, id) = s.split_once('-').ok_or(InvalidRev)?;
        // Erlang's list_to_integer/1 also takes a leading '+'.
        let digits = pos.strip_prefix('+').unwrap_or(pos);
        if digits.is_empty() || !digits.bytes().all(|c| c.is_ascii_digit()) {
            return Err(InvalidRev);
        }
        let pos: u64 = digits.parse().map_err(|_| InvalidRev)?;
        Ok(Rev {
            pos,
            id: Self::parse_id(pos, id)?,
        })
    }

    /// Parses the id part of a revision at a position (`couch_doc:parse_revid/2`).
    pub fn parse_id(pos: u64, id: &str) -> Result<RevId, InvalidRev> {
        let b = id.as_bytes();
        if pos != 0 && b.len() == 32 {
            let mut out = [0u8; 16];
            for (i, pair) in b.chunks(2).enumerate() {
                out[i] = (hex_val(pair[0]).ok_or(InvalidRev)? << 4) | hex_val(pair[1]).ok_or(InvalidRev)?;
            }
            Ok(RevId::from_bytes(&out))
        } else {
            Ok(RevId::from_bytes(b))
        }
    }

    /// The id as text: lowercase hex for 16-byte ids at a position other than 0, otherwise the
    /// bytes themselves (`couch_doc:revid_to_str/2`).
    pub fn id_str(&self) -> String {
        id_to_str(self.pos, &self.id)
    }
}

const HEX: &[u8; 16] = b"0123456789abcdef";

/// Lowercase hex of bytes, appended (a table, no formatting machinery: revision ids are
/// written for every row of every listing).
pub fn push_hex(out: &mut String, b: &[u8]) {
    out.reserve(b.len() * 2);
    for &x in b {
        out.push(HEX[(x >> 4) as usize] as char);
        out.push(HEX[(x & 15) as usize] as char);
    }
}

/// Lowercase hex of bytes.
pub fn hex(b: &[u8]) -> String {
    let mut s = String::with_capacity(b.len() * 2);
    push_hex(&mut s, b);
    s
}

/// `couch_doc:revid_to_str/2`.
pub fn id_to_str(pos: u64, id: &RevId) -> String {
    if pos != 0 && id.0.len() == 16 {
        hex(&id.0)
    } else {
        String::from_utf8_lossy(&id.0).into_owned()
    }
}

impl Rev {
    /// Appends the revision's text (as `Display` writes it), without the formatting machinery.
    pub fn write_text(&self, out: &mut String) {
        let mut digits = [0u8; 20];
        let mut at = digits.len();
        let mut p = self.pos;
        loop {
            at -= 1;
            digits[at] = b'0' + (p % 10) as u8;
            p /= 10;
            if p == 0 {
                break;
            }
        }
        out.push_str(std::str::from_utf8(&digits[at..]).expect("digits are ASCII"));
        out.push('-');
        if self.pos != 0 && self.id.0.len() == 16 {
            let mut buf = [0u8; 32];
            for (i, &x) in self.id.0.iter().enumerate() {
                buf[2 * i] = HEX[(x >> 4) as usize];
                buf[2 * i + 1] = HEX[(x & 15) as usize];
            }
            out.push_str(std::str::from_utf8(&buf).expect("hex is ASCII"));
        } else {
            out.push_str(&String::from_utf8_lossy(&self.id.0));
        }
    }
}

impl fmt::Display for Rev {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.pos, f)?;
        f.write_str("-")?;
        if self.pos != 0 && self.id.0.len() == 16 {
            let mut buf = [0u8; 32];
            for (i, &x) in self.id.0.iter().enumerate() {
                buf[2 * i] = HEX[(x >> 4) as usize];
                buf[2 * i + 1] = HEX[(x & 15) as usize];
            }
            f.write_str(std::str::from_utf8(&buf).expect("hex is ASCII"))
        } else {
            f.write_str(&String::from_utf8_lossy(&self.id.0))
        }
    }
}

impl std::str::FromStr for Rev {
    type Err = InvalidRev;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Rev::parse(s)
    }
}

/// The path tree of a document revision list: `start` is the position of the newest revision,
/// `ids` the ids newest first (as in `_revisions`). The newest node gets `leaf`, the others
/// `missing` (`couch_doc:to_path/1`).
pub fn revs_to_path<V: Clone>(start: u64, ids: &[RevId], leaf: V, missing: V) -> Tree<RevId, V> {
    assert!(
        !ids.is_empty() && ids.len() as u64 <= start.max(1),
        "revs_to_path: bad revision list"
    );
    let path: Vec<(RevId, V)> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| (id.clone(), if i == 0 { leaf.clone() } else { missing.clone() }))
        .collect();
    keytree::path_to_tree(start + 1 - ids.len() as u64, &path)
}

/// One leaf of a document: its revision, whether it is deleted, its value and the ids of its
/// path (leaf first).
#[derive(Clone, Debug, PartialEq)]
pub struct LeafRev<V> {
    pub rev: Rev,
    pub deleted: bool,
    pub value: V,
    pub path: Vec<RevId>,
}

/// The leaves of a document, winner first: sorted descending by (not deleted, pos, id)
/// (`couch_doc:to_doc_info_path/1`). The rest are the conflicts (`_conflicts` for the live
/// ones, `_deleted_conflicts` for the deleted ones).
pub fn sorted_leaves<V: Clone>(tree: &[Tree<RevId, V>], is_deleted: impl Fn(&V) -> bool) -> Vec<LeafRev<V>> {
    let mut leaves: Vec<LeafRev<V>> = keytree::get_all_leafs(tree)
        .into_iter()
        .map(|(value, (pos, path)): LeafPath<RevId, V>| LeafRev {
            rev: Rev::new(pos, path[0].clone()),
            deleted: is_deleted(&value),
            value,
            path,
        })
        .collect();
    leaves.sort_by(|a, b| (!b.deleted, &b.rev).cmp(&(!a.deleted, &a.rev)));
    leaves
}

/// The winning leaf, or `None` for an empty tree.
pub fn winner<V: Clone>(tree: &[Tree<RevId, V>], is_deleted: impl Fn(&V) -> bool) -> Option<LeafRev<V>> {
    sorted_leaves(tree, is_deleted).into_iter().next()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_text_is_display() {
        for t in [
            "0-0",
            "1-917fa2381192822767f010b95b45325b",
            "18446744073709551615-abc",
            "10-x\"y",
            "0-917fa2381192822767f010b95b45325b",
        ] {
            let r = Rev::parse(t).unwrap();
            let mut s = String::from("pre");
            r.write_text(&mut s);
            assert_eq!(s, format!("pre{r}"));
        }
        let opaque = Rev::new(7, RevId::from_bytes(&[0xff, b'a']));
        let mut s = String::new();
        opaque.write_text(&mut s);
        assert_eq!(s, opaque.to_string());
    }

    #[test]
    fn parse_and_format() {
        let r = Rev::parse("3-917fa2381192822767f010b95b45325b").unwrap();
        assert_eq!(r.pos, 3);
        assert_eq!(r.id.as_bytes().len(), 16);
        assert_eq!(r.to_string(), "3-917fa2381192822767f010b95b45325b");
        // uppercase hex is accepted and written back lowercase
        assert_eq!(
            Rev::parse("1-917FA2381192822767F010B95B45325B").unwrap().to_string(),
            "1-917fa2381192822767f010b95b45325b"
        );
        // opaque ids round-trip
        assert_eq!(Rev::parse("2-abc").unwrap().to_string(), "2-abc");
        assert_eq!(Rev::parse("0-1").unwrap().to_string(), "0-1");
        // a 32-character non-hex id is an error
        assert_eq!(Rev::parse("1-zz7fa2381192822767f010b95b45325b"), Err(InvalidRev));
        // at position 0, a 32-character id is kept as text
        let r0 = Rev::parse("0-917fa2381192822767f010b95b45325b").unwrap();
        assert_eq!(r0.id.as_bytes().len(), 32);
        assert_eq!(Rev::parse("+1-abc").unwrap().to_string(), "1-abc");
        for bad in ["", "1", "-abc", "x-abc", "+-abc", "-1-abc", "99999999999999999999-a"] {
            assert_eq!(Rev::parse(bad), Err(InvalidRev), "{bad}");
        }
        // the id may contain '-'
        assert_eq!(Rev::parse("4-a-b").unwrap().id.as_bytes(), b"a-b");
    }

    #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
    enum Val {
        Missing,
        Leaf { deleted: bool },
    }
    impl keytree::TreeValue for Val {
        fn is_available(&self) -> bool {
            matches!(self, Val::Leaf { .. })
        }
        fn is_missing(&self) -> bool {
            matches!(self, Val::Missing)
        }
    }

    fn id(s: &str) -> RevId {
        RevId::from_bytes(s.as_bytes())
    }

    #[test]
    fn winner_prefers_live_then_deepest_then_highest_id() {
        // 1-a -> 2-b (live) ; 1-a -> 2-c -> 3-d (deleted) ; 1-a -> 2-e (live)
        let mut t = Vec::new();
        for (start, ids, deleted) in [
            (2, vec!["b", "a"], false),
            (3, vec!["d", "c", "a"], true),
            (2, vec!["e", "a"], false),
        ] {
            let ids: Vec<RevId> = ids.into_iter().map(id).collect();
            t = keytree::merge(&t, &revs_to_path(start, &ids, Val::Leaf { deleted }, Val::Missing)).0;
        }
        let leaves = sorted_leaves(&t, |v| matches!(v, Val::Leaf { deleted: true }));
        let order: Vec<String> = leaves.iter().map(|l| l.rev.to_string()).collect();
        assert_eq!(order, ["2-e", "2-b", "3-d"]);
        assert_eq!(leaves[0].path, vec![id("e"), id("a")]);

        // once every leaf is deleted, the deepest wins
        let w = winner(&t, |_| true).unwrap();
        assert_eq!(w.rev.to_string(), "3-d");
    }
}
