//! lounge-revtree: document revision trees, a port of CouchDB's `couch_key_tree`, and the
//! revision ids and leaf ordering of `couch_doc`.

pub mod keytree;
pub mod rev;

pub use keytree::{MergeResult, Node, PosKey, RevTree, Tree, TreeValue};
pub use rev::{InvalidRev, LeafRev, Rev, RevId};
