//! Listings and the reads replication needs: `_all_docs`, the changes since a sequence,
//! `open_revs` (`couch_db:open_doc_revs/3`) and `_revs_diff` (`couch_db:get_missing_revs/2`).

use std::ops::Bound;

use lounge_jvalue::{JValue, Object};
use lounge_revtree::keytree;
use lounge_revtree::{Rev, RevId};
use lounge_storage::Reader;

use crate::atts::{AttData, StoredAtt, StoredBody};
use crate::db::{body_key, doc_json, load_info, read_rev, u64_be, BODIES, BY_ID, BY_SEQ, DOC_COUNT, META, UPDATE_SEQ};
use crate::info::{FullDocInfo, RevValue};
use crate::{Database, Doc, Error, OpenOptions};

/// An `_all_docs` query over document ids (byte order). `start`/`end` are swapped in meaning
/// when `descending`, as in CouchDB: `start` is where the listing begins.
#[derive(Clone, Debug)]
pub struct AllDocsQuery {
    pub start: Option<String>,
    pub end: Option<String>,
    pub inclusive_end: bool,
    pub descending: bool,
    pub skip: u64,
    pub limit: Option<u64>,
    pub include_docs: bool,
    /// With `include_docs`, add `_conflicts`.
    pub conflicts: bool,
    /// With `include_docs`, JData payloads as byte arrays (BJData responses).
    pub binary: bool,
    /// With `include_docs`, attachment data inline (`attachments=true`).
    pub attachments: bool,
    /// With `attachments`, gzip-stored data as stored, with its encoding.
    pub att_encoding_info: bool,
    /// With `include_docs`, add `_times` (LoungeDB).
    pub times: bool,
    /// With `include_docs`: the response budget per document ([`OpenOptions::max_inline`]).
    pub max_inline: Option<u64>,
}

impl Default for AllDocsQuery {
    fn default() -> Self {
        AllDocsQuery {
            start: None,
            end: None,
            inclusive_end: true,
            descending: false,
            skip: 0,
            limit: None,
            include_docs: false,
            conflicts: false,
            binary: false,
            attachments: false,
            att_encoding_info: false,
            times: false,
            max_inline: None,
        }
    }
}

/// One `_all_docs` row.
#[derive(Clone, Debug, PartialEq)]
pub struct DocRow {
    pub id: String,
    /// The winning revision; `None` when the id is not known (`"error": "not_found"`).
    pub rev: Option<Rev>,
    /// Only listed by `keys` lookups.
    pub deleted: bool,
    /// With `include_docs`: the document (`None` for deleted or unknown ids).
    pub doc: Option<Object>,
}

/// An `_all_docs` result.
#[derive(Clone, Debug, PartialEq)]
pub struct AllDocs {
    pub total_rows: u64,
    pub offset: u64,
    pub rows: Vec<DocRow>,
}

/// Which revisions a change lists.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ChangesStyle {
    /// The winning revision.
    #[default]
    MainOnly,
    /// Every leaf, winner first.
    AllDocs,
}

/// One row of the changes since a sequence.
#[derive(Clone, Debug, PartialEq)]
pub struct Change {
    pub seq: u64,
    pub id: String,
    pub revs: Vec<Rev>,
    /// The winner is deleted.
    pub deleted: bool,
    /// When the change was written here (ms since 1970; 0: unknown).
    pub time: u64,
}

/// A change's revisions (the winner first) and whether the winner is deleted; read from
/// the encoding when the tree is one unbranched path.
fn change_revs(
    r: &(impl Reader + ?Sized),
    id: &str,
    style: ChangesStyle,
) -> Result<Option<(Vec<Rev>, bool, u64)>, Error> {
    let Some(b) = r.get(BY_ID, id.as_bytes())? else {
        return Ok(None);
    };
    let (_, time) = FullDocInfo::peek_times(&b)?;
    if let Some((rev, Some(deleted))) = FullDocInfo::peek_last(&b)? {
        return Ok(Some((vec![rev], deleted, time)));
    }
    let leaves = FullDocInfo::decode(id, &b)?.leaves();
    let deleted = leaves.first().is_some_and(|l| l.deleted);
    let revs = match style {
        ChangesStyle::MainOnly => leaves.into_iter().take(1).map(|l| l.rev).collect(),
        ChangesStyle::AllDocs => leaves.into_iter().map(|l| l.rev).collect(),
    };
    Ok(Some((revs, deleted, time)))
}

/// Which revisions `open_revs` reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OpenRevs {
    /// Every leaf, deleted or not.
    All,
    Revs(Vec<Rev>),
}

/// The missing revisions of a document and the leaves that may be their ancestors.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RevsDiff {
    pub missing: Vec<Rev>,
    pub possible_ancestors: Vec<Rev>,
}

impl Database {
    /// `_all_docs` over a range of ids. Deleted documents are skipped.
    pub fn all_docs(&self, q: &AllDocsQuery) -> Result<AllDocs, Error> {
        let r = self.store().read()?;
        // from the same snapshot as the rows
        let total_rows = u64_be(r.get(META, DOC_COUNT)?);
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
        // offset: the live documents before the range, in listing order, from the id blocks
        let blocks = crate::db::id_blocks();
        let rank =
            |k: &[u8], inclusive: bool| -> Result<u64, Error> { Ok(blocks.rank(&r, k, inclusive)?.unwrap_or(0)) };
        let offset = if q.descending {
            match hi {
                Bound::Unbounded => 0,
                Bound::Included(k) => total_rows.saturating_sub(rank(k, true)?),
                Bound::Excluded(k) => total_rows.saturating_sub(rank(k, false)?),
            }
        } else {
            match lo {
                Bound::Unbounded => 0,
                Bound::Included(k) => rank(k, false)?,
                Bound::Excluded(k) => rank(k, true)?,
            }
        };
        let mut rows = Vec::with_capacity(q.limit.map_or(64, |l| l.min(1000) as usize));
        let mut infos = Vec::new();
        let mut skip = q.skip;
        let limit = q.limit.unwrap_or(u64::MAX);
        let mut err = None;
        r.scan(BY_ID, lo, hi, q.descending, &mut |k, v| {
            if rows.len() as u64 >= limit {
                return false;
            }
            match FullDocInfo::peek_deleted(v) {
                Ok(true) => return true,
                Ok(false) => {}
                Err(e) => {
                    err = Some(e);
                    return false;
                }
            }
            if skip > 0 {
                skip -= 1;
                return true;
            }
            let id = String::from_utf8_lossy(k).into_owned();
            if !q.include_docs {
                match FullDocInfo::peek_winner(v) {
                    Ok(Some((rev, _))) => {
                        rows.push(DocRow {
                            rev: Some(rev),
                            id,
                            deleted: false,
                            doc: None,
                        });
                        return true;
                    }
                    Ok(None) => {}
                    Err(e) => {
                        err = Some(e);
                        return false;
                    }
                }
            }
            match FullDocInfo::decode(&id, v) {
                Ok(info) => {
                    rows.push(DocRow {
                        rev: info.winner().map(|w| w.0),
                        id,
                        deleted: false,
                        doc: None,
                    });
                    if q.include_docs {
                        infos.push(info);
                    }
                }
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
        // as fabric_view_all_docs reports it: rows before the range, plus skip, at most total
        let offset = (offset + q.skip).min(total_rows);
        if q.include_docs {
            let o = OpenOptions {
                conflicts: q.conflicts,
                binary: q.binary,
                attachments: q.attachments,
                att_encoding_info: q.att_encoding_info,
                times: q.times,
                max_inline: q.max_inline,
                ..Default::default()
            };
            // in the same snapshot, with the infos already read
            for (row, info) in rows.iter_mut().zip(&infos) {
                let Some(rev) = &row.rev else { continue };
                let (doc, path) = read_rev(&r, info, rev)?.ok_or(Error::NotFound("missing"))?;
                row.doc = Some(doc_json(&r, doc, &path, info, &o)?);
            }
        }
        Ok(AllDocs {
            total_rows,
            offset,
            rows,
        })
    }

    /// The live documents of an id range given in listing order (`end` with whether it is
    /// included), in one read, without decoding their bodies: for each, its id, winning
    /// revision and the BJData of its stored fields (JData payloads stay references), to read
    /// the members needed with `lounge_bjdata::get_path`, e.g. to filter many documents
    /// before rendering the few wanted. Stops when `f` returns false.
    pub fn scan_docs_raw(
        &self,
        start: Option<&str>,
        end: Option<(&str, bool)>,
        descending: bool,
        f: &mut dyn FnMut(String, Rev, &crate::RawFields<'_>) -> bool,
    ) -> Result<(), Error> {
        let r = self.store().read()?;
        let (lo, hi) = id_bounds(start, end, descending);
        let mut err = None;
        // the winners of a run of documents, then their bodies read together
        let mut chunk: Vec<(String, Rev)> = Vec::with_capacity(SCAN_CHUNK);
        let mut stopped = false;
        let mut flush = |chunk: &mut Vec<(String, Rev)>| -> Result<bool, Error> {
            let bodies = bodies_of(&r, chunk)?;
            for ((id, rev), body) in chunk.drain(..).zip(bodies) {
                let Some(body) = body else { continue };
                if !f(id, rev, &crate::RawFields::from_body(&body)?) {
                    return Ok(false);
                }
            }
            Ok(true)
        };
        r.scan(BY_ID, lo, hi, descending, &mut |k, v| {
            match FullDocInfo::peek_deleted(v) {
                Ok(true) => return true,
                Ok(false) => {}
                Err(e) => {
                    err = Some(e);
                    return false;
                }
            }
            let id = String::from_utf8_lossy(k).into_owned();
            let winner = match FullDocInfo::peek_winner(v) {
                Ok(Some(w)) => Some(w),
                Ok(None) => match FullDocInfo::decode(&id, v) {
                    Ok(info) => info.winner(),
                    Err(e) => {
                        err = Some(e);
                        return false;
                    }
                },
                Err(e) => {
                    err = Some(e);
                    return false;
                }
            };
            if let Some((rev, _)) = winner {
                chunk.push((id, rev));
            }
            if chunk.len() < SCAN_CHUNK {
                return true;
            }
            match flush(&mut chunk) {
                Ok(true) => true,
                Ok(false) => {
                    stopped = true;
                    false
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
        if !stopped && !chunk.is_empty() {
            flush(&mut chunk)?;
        }
        Ok(())
    }

    /// `_all_docs` with `keys`: one row per key, in the order given; deleted documents are
    /// listed as such, unknown ids without a revision.
    pub fn all_docs_keys(
        &self,
        keys: &[String],
        include_docs: bool,
        conflicts: bool,
        binary: bool,
    ) -> Result<AllDocs, Error> {
        let o = OpenOptions {
            conflicts,
            binary,
            ..Default::default()
        };
        self.all_docs_keys_with(keys, include_docs, &o)
    }

    /// [`Database::all_docs_keys`], the documents opened with `o`.
    pub fn all_docs_keys_with(&self, keys: &[String], include_docs: bool, o: &OpenOptions) -> Result<AllDocs, Error> {
        let r = self.store().read()?;
        // from the same snapshot as the rows
        let total_rows = u64_be(r.get(META, DOC_COUNT)?);
        let mut rows = Vec::with_capacity(keys.len());
        for id in keys {
            match load_info(&r, id)? {
                Some(info) if !info.tree.is_empty() => {
                    let (rev, deleted) = info.winner().expect("non-empty tree");
                    let doc = if include_docs && !deleted {
                        Some(self.open_doc(id, o)?)
                    } else {
                        None
                    };
                    rows.push(DocRow {
                        id: id.clone(),
                        rev: Some(rev),
                        deleted,
                        doc,
                    });
                }
                _ => rows.push(DocRow {
                    id: id.clone(),
                    rev: None,
                    deleted: false,
                    doc: None,
                }),
            }
        }
        Ok(AllDocs {
            total_rows,
            offset: 0,
            rows,
        })
    }

    /// Calls `f` for each document changed after `since`, in sequence order (or reverse), each
    /// once at its last change; stops when `f` returns false. Returns the database's update
    /// sequence at the time of the read.
    pub fn changes(
        &self,
        since: u64,
        descending: bool,
        style: ChangesStyle,
        f: &mut dyn FnMut(Change) -> bool,
    ) -> Result<u64, Error> {
        let r = self.store().read()?;
        let last = r
            .last(BY_SEQ)?
            .map_or(0, |(k, _)| u64::from_be_bytes(k.try_into().unwrap_or([0; 8])));
        let from = (since.saturating_add(1)).to_be_bytes();
        let mut err = None;
        r.scan(
            BY_SEQ,
            Bound::Included(&from),
            Bound::Unbounded,
            descending,
            &mut |k, v| {
                let seq = u64::from_be_bytes(k.try_into().unwrap_or([0; 8]));
                let id = String::from_utf8_lossy(v).into_owned();
                let (revs, deleted, time) = match change_revs(&r, &id, style) {
                    Ok(Some(found)) => found,
                    Ok(None) => {
                        err = Some(Error::Corrupt(format!("by_seq lists {id}, by_id does not")));
                        return false;
                    }
                    Err(e) => {
                        err = Some(e);
                        return false;
                    }
                };
                f(Change {
                    seq,
                    id,
                    revs,
                    deleted,
                    time,
                })
            },
        )?;
        if let Some(e) = err {
            return Err(e);
        }
        // the update sequence of the same snapshot: a later read could include a change the
        // scan did not see, and a feed continuing from it would skip that change
        Ok(u64_be(r.get(META, UPDATE_SEQ)?).max(last))
    }

    /// A stored revision as a [`Doc`] (attachments as stored): the winner (not found when
    /// deleted), or `rev`.
    pub fn get_doc(&self, id: &str, rev: Option<&Rev>) -> Result<Doc, Error> {
        let r = self.store().read()?;
        let info = load_info(&r, id)?.ok_or(Error::NotFound("missing"))?;
        let rev = match rev {
            Some(r) => r.clone(),
            None => match info.winner() {
                Some((_, true)) => return Err(Error::NotFound("deleted")),
                Some((w, false)) => w,
                None => return Err(Error::NotFound("missing")),
            },
        };
        Ok(read_rev(&r, &info, &rev)?.ok_or(Error::NotFound("missing"))?.0)
    }

    /// One member of a document's fields (of the winner, or of `rev`), read from the stored
    /// bytes without decoding the rest (JData payloads stay references: render them with
    /// [`Database::render_value`]). `Ok(None)` when the path leads nowhere; the document
    /// itself must exist, as for [`Database::get_doc`].
    pub fn get_path(
        &self,
        id: &str,
        rev: Option<&Rev>,
        path: &[lounge_bjdata::Step<'_>],
    ) -> Result<Option<JValue>, Error> {
        let r = self.store().read()?;
        let info = load_info(&r, id)?.ok_or(Error::NotFound("missing"))?;
        let rev = match rev {
            Some(r) => r.clone(),
            None => match info.winner() {
                Some((_, true)) => return Err(Error::NotFound("deleted")),
                Some((w, false)) => w,
                None => return Err(Error::NotFound("missing")),
            },
        };
        let bytes = r.get(BODIES, &body_key(id, &rev))?.ok_or(Error::NotFound("missing"))?;
        crate::RawFields::from_body(&bytes)?.get_path(path, &lounge_bjdata::ReadOptions::default())
    }

    /// The winner's stored fields, to read members from ([`crate::RawFields`]); `None` for a
    /// missing or deleted document.
    pub fn fields_of(&self, id: &str) -> Result<Option<crate::RawFields<'static>>, Error> {
        let r = self.store().read()?;
        let Some(info) = load_info(&r, id)? else {
            return Ok(None);
        };
        let Some((rev, false)) = info.winner() else {
            return Ok(None);
        };
        let Some(bytes) = r.get(BODIES, &body_key(id, &rev))? else {
            return Ok(None);
        };
        Ok(Some(crate::RawFields::from_body(&bytes)?.into_owned()))
    }

    /// The BJData of the winner's stored fields (see [`Database::scan_docs_raw`]); `None`
    /// for a missing or deleted document.
    pub fn raw_fields(&self, id: &str) -> Result<Option<Vec<u8>>, Error> {
        let r = self.store().read()?;
        let Some(info) = load_info(&r, id)? else {
            return Ok(None);
        };
        let Some((rev, false)) = info.winner() else {
            return Ok(None);
        };
        let Some(bytes) = r.get(BODIES, &body_key(id, &rev))? else {
            return Ok(None);
        };
        Ok(Some(StoredBody::fields_bytes(&bytes)?.into_owned()))
    }

    /// An attachment of the winner (or of `rev`).
    pub fn attachment(&self, id: &str, rev: Option<&Rev>, name: &str) -> Result<StoredAtt, Error> {
        let doc = self.get_doc(id, rev)?;
        let a = doc
            .atts
            .into_iter()
            .find(|a| a.name == name)
            .ok_or(Error::NotFound("Document is missing attachment"))?;
        match a.data {
            AttData::Stored(blob) => Ok(StoredAtt {
                name: a.name,
                content_type: a.content_type,
                revpos: a.revpos.unwrap_or(0),
                length: a.length.unwrap_or(0),
                digest: a.digest.unwrap_or_default(),
                blob,
                gzip: a.gzip,
                encoded_length: a.encoded_length.or(a.length).unwrap_or(0),
            }),
            _ => Err(Error::Corrupt("a stored attachment without data".into())),
        }
    }

    /// The (decoded) bytes of an attachment, or `start..end` of them.
    pub fn attachment_data(&self, a: &StoredAtt, range: Option<(u64, u64)>) -> Result<Vec<u8>, Error> {
        let r = self.store().read()?;
        if a.gzip {
            let raw = lounge_blobstore::get(&r, &a.blob)?
                .ok_or_else(|| Error::Corrupt(format!("attachment {} lost its data", a.name)))?;
            let plain = crate::atts::gunzip_data(&a.name, &raw)?;
            let (lo, hi) = range.unwrap_or((0, plain.len() as u64));
            let hi = (hi as usize).min(plain.len());
            return Ok(plain[(lo as usize).min(hi)..hi].to_vec());
        }
        let (lo, hi) = range.unwrap_or((0, a.length));
        Ok(lounge_blobstore::get_range(&r, &a.blob, lo, hi)?)
    }

    /// The bytes of an attachment as stored: gzip-encoded when `a.gzip`.
    pub fn attachment_raw(&self, a: &StoredAtt) -> Result<Vec<u8>, Error> {
        let r = self.store().read()?;
        lounge_blobstore::get(&r, &a.blob)?
            .ok_or_else(|| Error::Corrupt(format!("attachment {} lost its data", a.name)))
    }

    /// How many documents changed after `seq` (`pending` in a `_changes` response).
    pub fn pending_changes(&self, seq: u64) -> Result<u64, Error> {
        // from the count blocks: all the changes, less those up to `seq` (O(n/B + B))
        let r = self.store().read()?;
        let blocks = crate::db::seq_blocks();
        let total = blocks.rank(&r, &u64::MAX.to_be_bytes(), true)?.unwrap_or(0);
        let upto = blocks.rank(&r, &seq.to_be_bytes(), true)?.unwrap_or(0);
        Ok(total.saturating_sub(upto))
    }

    /// `open_revs`: the revisions asked for (with `latest`, the leaves under each), each as a
    /// document or as a missing revision. Found revisions come first, as in CouchDB.
    pub fn open_revs(
        &self,
        id: &str,
        which: &OpenRevs,
        latest: bool,
        o: &OpenOptions,
    ) -> Result<Vec<Result<Object, Rev>>, Error> {
        let r = self.store().read()?;
        let Some(info) = load_info(&r, id)? else {
            return Ok(match which {
                OpenRevs::All => Vec::new(),
                OpenRevs::Revs(revs) => revs.iter().cloned().map(Err).collect(),
            });
        };
        let (found, missing) = match which {
            OpenRevs::All => (keytree::get_all_leafs(&info.tree), Vec::new()),
            OpenRevs::Revs(revs) => {
                let keys: Vec<_> = revs.iter().map(|r| (r.pos, r.id.clone())).collect();
                if latest {
                    keytree::get_key_leafs(&info.tree, &keys)
                } else {
                    keytree::get(&info.tree, &keys)
                }
            }
        };
        let mut out = Vec::new();
        for (value, (pos, path)) in found {
            let rev = Rev::new(pos, path[0].clone());
            match value {
                RevValue::Missing => out.push(Err(rev)),
                RevValue::Leaf(_) => match read_rev(&r, &info, &rev)? {
                    Some((doc, rpath)) => out.push(Ok(doc_json(&r, doc, &rpath, &info, o)?)),
                    None => out.push(Err(rev)),
                },
            }
        }
        out.extend(missing.into_iter().map(|(pos, id)| Err(Rev::new(pos, id))));
        Ok(out)
    }

    /// [`Database::open_revs`] as JSON text.
    pub fn open_revs_text(
        &self,
        id: &str,
        which: &OpenRevs,
        latest: bool,
        o: &OpenOptions,
    ) -> Result<Vec<Result<Vec<u8>, Rev>>, Error> {
        let r = self.store().read()?;
        open_revs_text_in(&r, id, which, latest, o)
    }

    /// [`Database::open_revs_text`] for many documents, in one snapshot.
    pub fn open_revs_texts(
        &self,
        list: &[(String, OpenRevs)],
        latest: bool,
        o: &OpenOptions,
    ) -> Result<Vec<Vec<Result<Vec<u8>, Rev>>>, Error> {
        let r = self.store().read()?;
        list.iter()
            .map(|(id, which)| open_revs_text_in(&r, id, which, latest, o))
            .collect()
    }

    /// `_revs_diff` for one document: which of `revs` are not in its tree, and its leaves
    /// that sort before the deepest missing one (`possible_ancestors/2`).
    pub fn revs_diff(&self, id: &str, revs: &[Rev]) -> Result<RevsDiff, Error> {
        Ok(revs_diff_of(self.doc_info(id)?, revs))
    }

    /// [`Database::revs_diff`] for many documents, in one snapshot.
    pub fn revs_diffs(&self, list: &[(String, Vec<Rev>)]) -> Result<Vec<RevsDiff>, Error> {
        let r = self.store().read()?;
        list.iter()
            .map(|(id, revs)| Ok(revs_diff_of(load_info(&r, id)?, revs)))
            .collect()
    }
}

/// `_revs_diff` for one document, given its revision tree (none when it is missing).
fn revs_diff_of(info: Option<FullDocInfo>, revs: &[Rev]) -> RevsDiff {
    let Some(info) = info else {
        return RevsDiff {
            missing: revs.to_vec(),
            possible_ancestors: Vec::new(),
        };
    };
    let keys: Vec<_> = revs.iter().map(|r| (r.pos, r.id.clone())).collect();
    let missing: Vec<Rev> = keytree::find_missing(&info.tree, &keys)
        .into_iter()
        .map(|(pos, id)| Rev::new(pos, id))
        .collect();
    let possible_ancestors = match missing.iter().map(|r| r.pos).max() {
        None => Vec::new(),
        Some(max) => info
            .leaves()
            .into_iter()
            .map(|l| l.rev)
            .filter(|r| r.pos < max)
            .collect(),
    };
    RevsDiff {
        missing,
        possible_ancestors,
    }
}

/// The by_id bounds of an id range given in listing order (`end` with whether it is included).
fn id_bounds<'a>(
    start: Option<&'a str>,
    end: Option<(&'a str, bool)>,
    descending: bool,
) -> (Bound<&'a [u8]>, Bound<&'a [u8]>) {
    fn lo_hi(k: Option<&str>, inc: bool) -> Bound<&[u8]> {
        match k {
            None => Bound::Unbounded,
            Some(k) if inc => Bound::Included(k.as_bytes()),
            Some(k) => Bound::Excluded(k.as_bytes()),
        }
    }
    let end_inc = end.is_none_or(|e| e.1);
    if descending {
        (lo_hi(end.map(|e| e.0), end_inc), lo_hi(start, true))
    } else {
        (lo_hi(start, true), lo_hi(end.map(|e| e.0), end_inc))
    }
}

/// [`Database::open_revs_text`] in a snapshot.
fn open_revs_text_in(
    r: &(impl Reader + ?Sized),
    id: &str,
    which: &OpenRevs,
    latest: bool,
    o: &OpenOptions,
) -> Result<Vec<Result<Vec<u8>, Rev>>, Error> {
    let Some(b) = r.get(BY_ID, id.as_bytes())? else {
        return Ok(match which {
            OpenRevs::All => Vec::new(),
            OpenRevs::Revs(revs) => revs.iter().cloned().map(Err).collect(),
        });
    };
    // one revision asked for, the last of a tree of one path, with nothing that needs
    // more than that path: the tree is not built
    if let OpenRevs::Revs(revs) = which {
        if let [want] = revs.as_slice() {
            if !o.revs_info && !o.local_seq && !o.times && !o.binary {
                if let Some((last, Some(deleted), ids)) = FullDocInfo::peek_path(&b)? {
                    if last == *want {
                        let mut it = ids.iter();
                        let path: Option<&mut dyn Iterator<Item = &RevId>> = if o.revs { Some(&mut it) } else { None };
                        if let Some(t) = crate::db::body_text(r, id, &last, deleted, path)? {
                            return Ok(vec![Ok(t)]);
                        }
                    }
                }
            }
        }
    }
    let info = FullDocInfo::decode(id, &b)?;
    let (found, missing) = match which {
        OpenRevs::All => (keytree::get_all_leafs(&info.tree), Vec::new()),
        OpenRevs::Revs(revs) => {
            let keys: Vec<_> = revs.iter().map(|r| (r.pos, r.id.clone())).collect();
            if latest {
                keytree::get_key_leafs(&info.tree, &keys)
            } else {
                keytree::get(&info.tree, &keys)
            }
        }
    };
    let mut out = Vec::new();
    for (value, (pos, path)) in found {
        let rev = Rev::new(pos, path[0].clone());
        match value {
            RevValue::Missing => out.push(Err(rev)),
            RevValue::Leaf(_) => match crate::db::rev_text(r, &info, &rev, o)? {
                Some(t) => out.push(Ok(t)),
                None => out.push(Err(rev)),
            },
        }
    }
    out.extend(missing.into_iter().map(|(pos, id)| Err(Rev::new(pos, id))));
    Ok(out)
}

/// Documents [`Database::scan_docs_raw`] reads between reading their bodies.
const SCAN_CHUNK: usize = 64;

/// The stored bodies of revisions (None where one is not stored), in the list's order: read
/// by range rather than one by one. Body keys sort by id length, then id: the revisions of
/// ids of one length are read in one pass over the range between the first and the last.
fn bodies_of(r: &(impl Reader + ?Sized), list: &[(String, Rev)]) -> Result<Vec<Option<Vec<u8>>>, Error> {
    let keys: Vec<Vec<u8>> = list.iter().map(|(id, rev)| body_key(id, rev)).collect();
    let mut order: Vec<usize> = (0..keys.len()).collect();
    order.sort_unstable_by(|&a, &b| keys[a].cmp(&keys[b]));
    let mut out: Vec<Option<Vec<u8>>> = vec![None; keys.len()];
    let mut i = 0;
    while i < order.len() {
        let len = list[order[i]].0.len();
        let j = i + order[i..].iter().take_while(|&&n| list[n].0.len() == len).count();
        let run = &order[i..j];
        if run.len() == 1 {
            out[run[0]] = r.get(BODIES, &keys[run[0]])?;
        } else {
            let (first, last) = (&keys[run[0]], &keys[run[run.len() - 1]]);
            let mut at = 0;
            r.scan(
                BODIES,
                Bound::Included(first),
                Bound::Included(last),
                false,
                &mut |k, v| {
                    while at < run.len() && keys[run[at]].as_slice() < k {
                        at += 1;
                    }
                    if at < run.len() && keys[run[at]].as_slice() == k {
                        out[run[at]] = Some(v.to_vec());
                        at += 1;
                    }
                    at < run.len()
                },
            )?;
        }
        i = j;
    }
    Ok(out)
}
