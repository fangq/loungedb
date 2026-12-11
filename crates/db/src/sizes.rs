//! How big a document is (LoungeDB): its body, its attachments and its N-D array data stored
//! apart, each as data and as stored, and the bodies of every revision it keeps.
//!
//! Attachments and array tiles are stored once by their content: "stored" counts what the
//! document refers to (each blob once), which other documents may share.

use std::collections::{BinaryHeap, HashSet};
use std::ops::Bound;

use lounge_jvalue::{JValue, Object};
use lounge_revtree::keytree;
use lounge_revtree::Rev;
use lounge_storage::Reader;

use crate::atts::StoredBody;
use crate::db::{body_key, load_info, BODIES, BY_ID};
use crate::info::{FullDocInfo, RevValue};
use crate::{Database, Error};

fn part(members: &[(&str, u64)]) -> JValue {
    let mut o = Object::with_capacity(members.len());
    for (k, v) in members {
        o.insert((*k).into(), JValue::UInt(*v));
    }
    JValue::Object(o)
}

/// The total bytes as stored of a size object ([`Database::doc_size`]).
pub fn stored_total(size: &JValue) -> u64 {
    size.get("total")
        .and_then(|t| t.get("stored"))
        .and_then(|v| match v {
            JValue::UInt(u) => Some(*u),
            JValue::Int(i) => u64::try_from(*i).ok(),
            _ => None,
        })
        .unwrap_or(0)
}

/// The size of one revision of a document, in a snapshot.
fn size_in(r: &(impl Reader + ?Sized), info: &FullDocInfo, rev: Option<&Rev>) -> Result<JValue, Error> {
    let rev = match rev {
        Some(r) => r.clone(),
        None => match info.winner() {
            None => return Err(Error::NotFound("missing")),
            Some((_, true)) => return Err(Error::NotFound("deleted")),
            Some((w, false)) => w,
        },
    };
    let (found, _) = keytree::get(&info.tree, &[(rev.pos, rev.id.clone())]);
    let Some((RevValue::Leaf(leaf), _)) = found.into_iter().next() else {
        return Err(Error::NotFound("missing"));
    };
    let bytes = r
        .get(BODIES, &body_key(&info.id, &rev))?
        .ok_or(Error::NotFound("missing"))?;
    let body = StoredBody::decode(&bytes)?;
    let body_plain = body.encode_plain()?.len() as u64;
    // attachments, each blob once
    let mut att_blobs = HashSet::new();
    let (mut att_bytes, mut att_stored) = (0u64, 0u64);
    let none = HashSet::new();
    for a in &body.atts {
        att_bytes += a.length;
        if att_blobs.insert(a.blob) {
            att_stored += lounge_blobstore::stored_size(r, &a.blob, &none)?;
        }
    }
    // array data stored apart
    let mut tiles = HashSet::new();
    crate::jdata::blob_refs(&JValue::Object(body.fields.clone()), &mut tiles);
    let (mut arr_bytes, mut arr_stored) = (0u64, 0u64);
    for t in &tiles {
        arr_bytes += lounge_blobstore::len(r, t)?.unwrap_or(0);
        arr_stored += lounge_blobstore::stored_size(r, t, &none)?;
    }
    let mut o = Object::new();
    o.insert("id".into(), JValue::Str(info.id.as_str().into()));
    o.insert("rev".into(), JValue::Str(rev.to_string().into()));
    if leaf.deleted {
        o.insert("deleted".into(), JValue::Bool(true));
    }
    // as stored: compressed when that saved enough
    let body_stored = bytes.len() as u64;
    o.insert("body".into(), part(&[("bytes", body_plain), ("stored", body_stored)]));
    o.insert(
        "attachments".into(),
        part(&[
            ("count", body.atts.len() as u64),
            ("bytes", att_bytes),
            ("stored", att_stored),
        ]),
    );
    o.insert(
        "arrays".into(),
        part(&[
            ("tiles", tiles.len() as u64),
            ("bytes", arr_bytes),
            ("stored", arr_stored),
        ]),
    );
    o.insert(
        "total".into(),
        part(&[
            ("bytes", body_plain + att_bytes + arr_bytes),
            ("stored", body_stored + att_stored + arr_stored),
        ]),
    );
    // every leaf's body, uncompressed (CouchDB's active size of the document)
    o.insert(
        "revisions".into(),
        part(&[
            ("leaves", keytree::count_leafs(&info.tree) as u64),
            ("bytes", info.leaf_size()),
        ]),
    );
    Ok(JValue::Object(o))
}

impl Database {
    /// The size of a document: its winner, or `rev`.
    pub fn doc_size(&self, id: &str, rev: Option<&Rev>) -> Result<JValue, Error> {
        let r = self.store().read()?;
        let info = load_info(&r, id)?.ok_or(Error::NotFound("missing"))?;
        size_in(&r, &info, rev)
    }

    /// The `n` largest live documents (by bytes stored) whose ids start with `prefix`, the
    /// largest first. Reads every such document's body.
    pub fn largest(&self, prefix: &str, n: usize) -> Result<Vec<JValue>, Error> {
        let r = self.store().read()?;
        // (stored, id) of the largest so far, smallest on top
        let mut heap: BinaryHeap<std::cmp::Reverse<(u64, String)>> = BinaryHeap::new();
        let mut err = None;
        let lo = prefix.as_bytes().to_vec();
        r.scan(BY_ID, Bound::Included(&lo), Bound::Unbounded, false, &mut |k, v| {
            if !k.starts_with(prefix.as_bytes()) {
                return false;
            }
            let id = String::from_utf8_lossy(k).into_owned();
            if id.starts_with("_design/") {
                return true;
            }
            let info = match FullDocInfo::decode(&id, v) {
                Ok(i) => i,
                Err(e) => {
                    err = Some(e);
                    return false;
                }
            };
            match size_in(&r, &info, None) {
                Ok(s) => {
                    heap.push(std::cmp::Reverse((stored_total(&s), id)));
                    if heap.len() > n {
                        heap.pop();
                    }
                }
                Err(Error::NotFound(_)) => {}
                Err(e) => {
                    err = Some(e);
                    return false;
                }
            }
            true
        })?;
        if let Some(e) = err {
            return Err(e);
        }
        let mut ids: Vec<(u64, String)> = heap.into_iter().map(|x| x.0).collect();
        ids.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        ids.into_iter()
            .map(|(_, id)| {
                let info = load_info(&r, &id)?.ok_or(Error::NotFound("missing"))?;
                size_in(&r, &info, None)
            })
            .collect()
    }
}
