//! `_local` documents, the security object, purge and compaction.

use std::collections::HashSet;
use std::ops::Bound;
use std::time::{SystemTime, UNIX_EPOCH};

use lounge_jvalue::{JValue, Object};
use lounge_revtree::keytree;
use lounge_revtree::{Rev, RevId};
use lounge_storage::{Reader, Table};
use md5::{Digest, Md5};

use crate::db::{
    body_key, decode_body, encode_body, load_info, stored_revs, u64_be, BODIES, BY_ID, BY_SEQ, DOC_COUNT,
    DOC_DEL_COUNT, META, UPDATE_SEQ,
};
use crate::info::{put_varint, ByteReader, FullDocInfo, RevValue};
use crate::{AllDocs, AllDocsQuery, Database, Doc, DocRow, Error};

pub(crate) const LOCAL: Table = Table::new("local");
pub(crate) const PURGES: Table = Table::new("purges");
const SECURITY: &[u8] = b"security";
pub(crate) const PURGE_SEQ: &[u8] = b"purge_seq";

/// One purge request as recorded (`_purged_infos`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PurgeInfo {
    pub purge_seq: u64,
    pub uuid: String,
    pub id: String,
    pub revs: Vec<Rev>,
}

fn local_rev(n: u64) -> Rev {
    Rev::new(0, RevId::from_bytes(n.to_string().as_bytes()))
}

/// A stored `_local` document: varint revision number, then the body.
fn encode_local(n: u64, body: &Object) -> Result<Vec<u8>, Error> {
    let mut out = Vec::new();
    put_varint(&mut out, n);
    out.extend(encode_body(body)?);
    Ok(out)
}

fn decode_local(b: &[u8]) -> Result<(u64, Object), Error> {
    let mut r = ByteReader { b, at: 0 };
    let n = r.varint()?;
    Ok((n, decode_body(&b[r.at..])?))
}

fn local_json(id: &str, n: u64, body: &Object) -> Object {
    let doc = Doc {
        id: id.into(),
        revs: crate::Revs {
            start: 0,
            ids: vec![local_rev(n).id],
        },
        deleted: false,
        body: body.clone(),
        atts: Vec::new(),
        times: None,
    };
    doc.to_json()
}

/// `couch_db:validate_security_object/1`: `admins` and `members`, when present, are objects
/// whose `names` and `roles`, when present, are lists of strings.
fn validate_security(sec: &JValue) -> Result<(), Error> {
    let bad = |m: &str| Err(Error::BadRequest(m.into()));
    let JValue::Object(o) = sec else {
        return bad("Security object must be a JSON object");
    };
    for part in ["admins", "members"] {
        let Some(v) = o.get(part) else { continue };
        let JValue::Object(p) = v else {
            return bad(&format!("{part} must be a JSON object"));
        };
        for list in ["names", "roles"] {
            match p.get(list) {
                None => {}
                Some(JValue::Array(a)) if a.iter().all(|x| matches!(x, JValue::Str(_))) => {}
                Some(_) => return bad(&format!("{part}.{list} must be a JSON list of strings")),
            }
        }
    }
    Ok(())
}

fn new_uuid(id: &str, n: usize) -> String {
    let t = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos());
    let mut h = Md5::new();
    h.update(t.to_le_bytes());
    h.update(n.to_le_bytes());
    h.update(id.as_bytes());
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

impl Database {
    // ---- _local documents -------------------------------------------------------------------

    /// A `_local` document (`_id` and `_rev` "0-N" included).
    pub fn get_local(&self, id: &str) -> Result<Object, Error> {
        let r = self.store().read()?;
        let b = r.get(LOCAL, id.as_bytes())?.ok_or(Error::NotFound("missing"))?;
        let (n, body) = decode_local(&b)?;
        Ok(local_json(id, n, &body))
    }

    /// Writes a `_local` document. As in CouchDB, there is no conflict check: the new revision
    /// is the given one plus one (0-1 without one); deleting stores nothing and answers 0-0.
    pub fn put_local(&self, doc: &Doc) -> Result<Rev, Error> {
        if !doc.id.starts_with("_local/") || doc.id == "_local/" {
            return Err(Error::IllegalDocId(format!("Not a _local document id: {}", doc.id)));
        }
        let mut w = self.store().write()?;
        let rev = if doc.deleted {
            w.delete(LOCAL, doc.id.as_bytes())?;
            local_rev(0)
        } else {
            let n = match doc.rev() {
                None => 1,
                Some(r) => {
                    let text = std::str::from_utf8(r.id.as_bytes()).map_err(|_| Error::InvalidRev)?;
                    let prev: u64 = text.parse().map_err(|_| Error::InvalidRev)?;
                    if r.pos != 0 {
                        return Err(Error::InvalidRev);
                    }
                    prev + 1
                }
            };
            w.put(LOCAL, doc.id.as_bytes(), &encode_local(n, &doc.body)?)?;
            local_rev(n)
        };
        w.commit()?;
        Ok(rev)
    }

    /// `_local_docs`: the rows of a range of `_local` ids (no deleted ones: they are not kept).
    pub fn local_docs(&self, q: &AllDocsQuery) -> Result<AllDocs, Error> {
        let r = self.store().read()?;
        let start = q.start.as_deref().map(str::as_bytes);
        let end = q.end.as_deref().map(str::as_bytes);
        let end_bound = |k| {
            if q.inclusive_end {
                Bound::Included(k)
            } else {
                Bound::Excluded(k)
            }
        };
        let (lo, hi) = if q.descending {
            (
                end.map_or(Bound::Unbounded, end_bound),
                start.map_or(Bound::Unbounded, Bound::Included),
            )
        } else {
            (
                start.map_or(Bound::Unbounded, Bound::Included),
                end.map_or(Bound::Unbounded, end_bound),
            )
        };
        let limit = q.limit.unwrap_or(u64::MAX) as usize;
        let mut rows = Vec::new();
        let mut skip = q.skip;
        let mut err = None;
        r.scan(LOCAL, lo, hi, q.descending, &mut |k, v| {
            if rows.len() >= limit {
                return false;
            }
            if skip > 0 {
                skip -= 1;
                return true;
            }
            let id = String::from_utf8_lossy(k).into_owned();
            match decode_local(v) {
                Ok((n, body)) => {
                    let doc = q.include_docs.then(|| local_json(&id, n, &body));
                    rows.push(DocRow {
                        id,
                        rev: Some(local_rev(n)),
                        deleted: false,
                        doc,
                    });
                    true
                }
                Err(e) => {
                    err = Some(e);
                    false
                }
            }
        })?;
        if let Some(e) = err {
            return Err(e);
        }
        let total_rows = r.len(LOCAL)?;
        Ok(AllDocs {
            total_rows,
            offset: 0,
            rows,
        })
    }

    // ---- security ---------------------------------------------------------------------------

    /// The security object, `None` when it was never set.
    pub fn security(&self) -> Result<Option<JValue>, Error> {
        let r = self.store().read()?;
        match r.get(META, SECURITY)? {
            Some(b) => Ok(Some(
                lounge_bjdata::decode(&b).map_err(|e| Error::Corrupt(e.to_string()))?,
            )),
            None => Ok(None),
        }
    }

    pub fn set_security(&self, sec: &JValue) -> Result<(), Error> {
        validate_security(sec)?;
        let bytes = lounge_bjdata::encode(sec, &lounge_bjdata::WriteOptions::storage())
            .map_err(|e| Error::BadRequest(e.to_string()))?;
        let mut w = self.store().write()?;
        w.put(META, SECURITY, &bytes)?;
        w.commit()?;
        Ok(())
    }

    // ---- purge ------------------------------------------------------------------------------

    pub fn purge_seq(&self) -> Result<u64, Error> {
        Ok(u64_be(self.store().read()?.get(META, PURGE_SEQ)?))
    }

    /// Purges leaf revisions (`couch_db_updater:purge_docs/2`): each request removes the
    /// listed leaves and their branches. A document left with revisions gets new sequences
    /// for its leaves; one left with none is gone. Returns the purged revisions per request.
    pub fn purge(&self, reqs: &[(String, Vec<Rev>)]) -> Result<Vec<Vec<Rev>>, Error> {
        let mut w = self.store().write()?;
        let mut seq = u64_be(w.get(META, UPDATE_SEQ)?);
        let mut purge_seq = u64_be(w.get(META, PURGE_SEQ)?);
        let (mut live, mut deleted) = (u64_be(w.get(META, DOC_COUNT)?), u64_be(w.get(META, DOC_DEL_COUNT)?));
        let mut out = Vec::with_capacity(reqs.len());
        for (n, (id, revs)) in reqs.iter().enumerate() {
            purge_seq += 1;
            let info = PurgeInfo {
                purge_seq,
                uuid: new_uuid(id, n),
                id: id.clone(),
                revs: revs.clone(),
            };
            w.put(PURGES, &purge_seq.to_be_bytes(), &encode_purge(&info))?;
            let Some(old) = load_info(&w, id)? else {
                out.push(Vec::new());
                continue;
            };
            let keys: Vec<_> = revs.iter().map(|r| (r.pos, r.id.clone())).collect();
            let (tree, removed) = keytree::remove_leafs(&old.tree, &keys);
            if removed.is_empty() {
                out.push(Vec::new());
                continue;
            }
            for gone in stored_revs(&old.tree).difference(&stored_revs(&tree)) {
                w.delete(BODIES, &body_key(id, gone))?;
            }
            if old.deleted {
                deleted -= 1;
            } else {
                live -= 1;
            }
            crate::db::delete_seq(&mut w, old.seq)?;
            if tree.is_empty() {
                w.delete(BY_ID, id.as_bytes())?;
                crate::db::count_live(&mut w, id, !old.deleted, false)?;
            } else {
                // every leaf gets a new sequence, as CouchDB re-labels them
                let tree = keytree::map(&tree, |_, _, v, is_leaf| match v {
                    RevValue::Leaf(l) if is_leaf => {
                        seq += 1;
                        RevValue::Leaf(crate::Leaf { seq, ..l.clone() })
                    }
                    v => v.clone(),
                });
                let mut info = FullDocInfo {
                    id: id.clone(),
                    tree,
                    seq,
                    deleted: false,
                    created: old.created,
                    updated: crate::time::now_ms().max(old.updated),
                };
                info.deleted = info.all_deleted();
                if info.deleted {
                    deleted += 1;
                } else {
                    live += 1;
                }
                crate::db::put_seq(&mut w, seq, id)?;
                w.put(BY_ID, id.as_bytes(), &info.encode())?;
                crate::db::count_live(&mut w, id, !old.deleted, !info.deleted)?;
            }
            out.push(removed.into_iter().map(|(pos, id)| Rev::new(pos, id)).collect());
        }
        w.put(META, UPDATE_SEQ, &seq.to_be_bytes())?;
        w.put(META, PURGE_SEQ, &purge_seq.to_be_bytes())?;
        w.put(META, DOC_COUNT, &live.to_be_bytes())?;
        w.put(META, DOC_DEL_COUNT, &deleted.to_be_bytes())?;
        w.commit()?;
        self.design_changed();
        Ok(out)
    }

    /// The purge requests after `since`, in order.
    pub fn purged_infos(&self, since: u64) -> Result<Vec<PurgeInfo>, Error> {
        let r = self.store().read()?;
        let from = since.saturating_add(1).to_be_bytes();
        let mut out = Vec::new();
        let mut err = None;
        r.scan(
            PURGES,
            Bound::Included(&from),
            Bound::Unbounded,
            false,
            &mut |_, v| match decode_purge(v) {
                Ok(p) => {
                    out.push(p);
                    true
                }
                Err(e) => {
                    err = Some(e);
                    false
                }
            },
        )?;
        err.map_or(Ok(out), Err)
    }

    // ---- compaction -------------------------------------------------------------------------

    /// Compacts: [`Database::compact_with`], progress not followed.
    pub fn compact(&self) -> Result<(), Error> {
        self.compact_with(&mut |_, _, _| {})
    }

    /// Compacts the database while readers and writers go on, in five phases, each reported
    /// to `progress(phase, done, total)`:
    ///
    /// 1. `"revisions"`: the bodies of revisions that are no longer leaves are dropped (their
    ///    nodes become "missing", as after CouchDB's compaction).
    /// 2. `"attachments"`: attachment and array data no stored revision uses any more is
    ///    dropped: found from a snapshot, with the documents changed since added in the
    ///    transaction that drops it, and data stored ahead of a document (a region write)
    ///    left alone for an hour.
    /// 3. `"bodies"`: large bodies of an older stored form rewritten in segments.
    /// 4. `"log"`: the value log's data in use copied into a new generation
    ///    ([`lounge_storage::Store::compact_log`]).
    /// 5. `"file"`: the B-tree's free pages given back, which waits for transactions under
    ///    way and holds new ones for as long as it takes.
    pub fn compact_with(&self, progress: &mut dyn FnMut(&str, u64, u64)) -> Result<(), Error> {
        // what was stale when this began is gone once the revisions are pruned and their data
        // swept; what goes stale meanwhile stays, still counted, for the next compaction (so
        // the revisions pruned are those of the same snapshot)
        let snap = self.store().read()?;
        let stale = u64_be(snap.get(META, crate::db::STALE)?);
        self.prune_revisions(snap, progress)?;
        self.sweep_blobs(progress)?;
        if stale > 0 {
            let mut w = self.store().write()?;
            let now = u64_be(w.get(META, crate::db::STALE)?);
            w.put(META, crate::db::STALE, &now.saturating_sub(stale).to_be_bytes())?;
            w.commit()?;
        }
        self.resegment_bodies(progress)?;
        self.store()
            .compact_log(&[BODIES, lounge_blobstore::CHUNKS], &mut |d, t| progress("log", d, t))?;
        progress("file", 0, 1);
        self.store_mut().shrink()?;
        progress("file", 1, 1);
        Ok(())
    }

    /// `"bodies"`: large bodies stored whole (compressed as one piece, from before bodies
    /// were stored in segments) rewritten in segments, so that their members are read one by
    /// one. The bytes they hold stay the same.
    fn resegment_bodies(&self, progress: &mut dyn FnMut(&str, u64, u64)) -> Result<(), Error> {
        let mut keys: Vec<Vec<u8>> = Vec::new();
        {
            let r = self.store().read()?;
            r.scan(BODIES, Bound::Unbounded, Bound::Unbounded, false, &mut |k, v| {
                if crate::atts::may_resegment(v) {
                    keys.push(k.to_vec());
                }
                true
            })?;
        }
        let total = keys.len() as u64;
        progress("bodies", 0, total);
        for (i, chunk) in keys.chunks(64).enumerate() {
            let mut w = self.store().write()?;
            for k in chunk {
                // pruned meanwhile: nothing to do
                let Some(v) = w.get(BODIES, k)? else { continue };
                if let Some(nb) = crate::atts::resegmented(&v)? {
                    w.put(BODIES, k, &nb)?;
                }
            }
            w.commit()?;
            progress("bodies", ((i + 1) * 64).min(keys.len()) as u64, total);
        }
        Ok(())
    }

    /// Drops the bodies of the revisions that were not leaves in the snapshot `r` (not those
    /// that stopped being leaves since).
    fn prune_revisions(
        &self,
        r: lounge_storage::ReadTxn,
        progress: &mut dyn FnMut(&str, u64, u64),
    ) -> Result<(), Error> {
        let mut changed: Vec<FullDocInfo> = Vec::new();
        {
            let total = r.len(BY_ID)?;
            let mut done = 0u64;
            let mut err = None;
            r.scan(BY_ID, Bound::Unbounded, Bound::Unbounded, false, &mut |k, v| {
                done += 1;
                if done.is_multiple_of(10_000) {
                    progress("revisions", done, total);
                }
                let id = String::from_utf8_lossy(k);
                match FullDocInfo::decode(&id, v) {
                    Ok(info) => {
                        let inner = keytree::fold(&info.tree, false, |acc, _, _, v, leaf| {
                            acc || (!leaf && v.leaf().is_some())
                        });
                        if inner {
                            changed.push(info);
                        }
                        true
                    }
                    Err(e) => {
                        err = Some(e);
                        false
                    }
                }
            })?;
            if let Some(e) = err {
                return Err(e);
            }
            progress("revisions", total, total);
        }
        drop(r);
        // in runs, so that writers wait for one run at most
        for run in changed.chunks(1000) {
            let mut w = self.store().write()?;
            for then in run {
                // the inner revisions of the snapshot, as the document is now (it may have
                // changed since)
                let inner: HashSet<Rev> = keytree::fold(&then.tree, HashSet::new(), |mut acc, pos, k, v, leaf| {
                    if !leaf && v.leaf().is_some() {
                        acc.insert(Rev::new(pos, k.clone()));
                    }
                    acc
                });
                let Some(old) = load_info(&w, &then.id)? else { continue };
                let tree = keytree::map(&old.tree, |pos, k, v, leaf| {
                    if !leaf && inner.contains(&Rev::new(pos, k.clone())) {
                        RevValue::Missing
                    } else {
                        v.clone()
                    }
                });
                for gone in stored_revs(&old.tree).difference(&stored_revs(&tree)) {
                    w.delete(BODIES, &body_key(&old.id, gone))?;
                }
                let info = FullDocInfo { tree, ..old };
                w.put(BY_ID, info.id.as_bytes(), &info.encode())?;
            }
            w.commit()?;
        }
        Ok(())
    }

    fn sweep_blobs(&self, progress: &mut dyn FnMut(&str, u64, u64)) -> Result<(), Error> {
        // what the stored revisions use, as of a snapshot
        let (mut live, existing, seq) = {
            let r = self.store().read()?;
            let existing = lounge_blobstore::ids(&r)?;
            if existing.is_empty() {
                return Ok(());
            }
            let seq = u64_be(r.get(META, crate::db::UPDATE_SEQ)?);
            let total = r.len(BODIES)?;
            let mut live = std::collections::HashSet::new();
            let (mut done, mut err) = (0u64, None);
            r.scan(BODIES, Bound::Unbounded, Bound::Unbounded, false, &mut |_, v| {
                done += 1;
                if done.is_multiple_of(1000) {
                    progress("attachments", done, total);
                }
                match body_blobs(v, &mut live) {
                    Ok(()) => true,
                    Err(e) => {
                        err = Some(e);
                        false
                    }
                }
            })?;
            if let Some(e) = err {
                return Err(e);
            }
            (live, existing, seq)
        };
        // data stored ahead of its document, lately
        {
            let mut fresh = self.fresh_blobs.lock().unwrap_or_else(|e| e.into_inner());
            fresh.retain(|_, at| at.elapsed() < std::time::Duration::from_secs(3600));
            live.extend(fresh.keys().copied());
        }
        let mut w = self.store().write()?;
        // the documents changed since the snapshot: what their stored revisions use now
        let mut changed = Vec::new();
        w.scan(
            BY_SEQ,
            Bound::Excluded(&seq.to_be_bytes()[..]),
            Bound::Unbounded,
            false,
            &mut |_, v| {
                changed.push(String::from_utf8_lossy(v).into_owned());
                true
            },
        )?;
        for id in changed {
            let Some(info) = load_info(&w, &id)? else { continue };
            for rev in stored_revs(&info.tree) {
                if let Some(b) = w.get(BODIES, &body_key(&id, &rev))? {
                    body_blobs(&b, &mut live)?;
                }
            }
        }
        // only data there at the snapshot: what came since may be for documents to come
        let dead: std::collections::HashSet<lounge_blobstore::BlobId> = existing.difference(&live).copied().collect();
        if !dead.is_empty() {
            lounge_blobstore::remove(&mut w, &dead)?;
        }
        w.commit()?;
        progress("attachments", 1, 1);
        Ok(())
    }
}

/// The blobs a stored body uses: its attachments', and its arrays' data.
fn body_blobs(v: &[u8], live: &mut std::collections::HashSet<lounge_blobstore::BlobId>) -> Result<(), Error> {
    let b = crate::atts::StoredBody::decode(v)?;
    live.extend(b.atts.iter().map(|a| a.blob));
    crate::jdata::blob_refs(&JValue::Object(b.fields), live);
    Ok(())
}

fn encode_purge(p: &PurgeInfo) -> Vec<u8> {
    let mut out = Vec::new();
    for s in [&p.uuid, &p.id] {
        put_varint(&mut out, s.len() as u64);
        out.extend_from_slice(s.as_bytes());
    }
    put_varint(&mut out, p.revs.len() as u64);
    for r in &p.revs {
        put_varint(&mut out, r.pos);
        put_varint(&mut out, r.id.as_bytes().len() as u64);
        out.extend_from_slice(r.id.as_bytes());
    }
    put_varint(&mut out, p.purge_seq);
    out
}

fn decode_purge(b: &[u8]) -> Result<PurgeInfo, Error> {
    let mut r = ByteReader { b, at: 0 };
    let text = |r: &mut ByteReader| -> Result<String, Error> {
        let n = r.varint()? as usize;
        Ok(String::from_utf8_lossy(r.bytes(n)?).into_owned())
    };
    let uuid = text(&mut r)?;
    let id = text(&mut r)?;
    let nrevs = r.varint()?;
    let mut revs = Vec::new();
    for _ in 0..nrevs {
        let pos = r.varint()?;
        let n = r.varint()? as usize;
        revs.push(Rev::new(pos, RevId::from_bytes(r.bytes(n)?)));
    }
    let purge_seq = r.varint()?;
    Ok(PurgeInfo {
        purge_seq,
        uuid,
        id,
        revs,
    })
}
