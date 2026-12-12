//! The copies of one shard (docs/clustering.md, step 3): a [`Range`] is `n` [`Shard`]s, on
//! different nodes, holding the same documents.
//!
//! - **Reads** go to the first copy that answers: a copy whose node is unavailable is
//!   skipped. (CouchDB reads `r` copies and repairs the stale ones; here internal
//!   replication brings copies together.)
//! - **Writes** go to every copy. A document's answer is a success if a copy took it (the
//!   others that missed it get it from internal replication, as in CouchDB), else the first
//!   error that is not "unavailable" (a conflict...), else "unavailable".
//! - **Feeds** read one copy; the sequence they give says which (the copy's tag in the top 16
//!   bits: a mark of its node, so that it still names the same copy after copies are added
//!   or moved). Resumed on another copy (its node gone), a range starts over: sequences of
//!   two copies do not match, so the feed may give a change again but never misses one.
//!
//! With one copy every call goes to it as it is.

use lounge_db::{
    AllDocs, AllDocsQuery, AttCompression, Change, ChangesStyle, DbInfo, Doc, Error, FullDocInfo, OpenOptions,
    OpenRevs, PurgeInfo, RevsDiff, StoredAtt, UpdateOptions, Validator,
};
use lounge_jvalue::{JValue, Object};
use lounge_revtree::Rev;

use crate::remote::Shard;
use crate::wire::R;

/// The bits of a feed's sequence that number the copy it was read from.
const COPY_SHIFT: u32 = 48;
const SEQ_MASK: u64 = (1 << COPY_SHIFT) - 1;

/// A sequence of one range: which copy, and where in it.
pub fn split_seq(tagged: u64) -> (usize, u64) {
    ((tagged >> COPY_SHIFT) as usize, tagged & SEQ_MASK)
}

/// A node's copy tag: 16 bits of its name's crc32, never 0 (a copy on a node of its own is
/// tagged 0, by position).
pub fn copy_tag(node: &str) -> usize {
    (crc32fast::hash(node.as_bytes()) as usize % 0xFFFF) + 1
}

pub fn tag_seq(copy: usize, seq: u64) -> u64 {
    ((copy as u64) << COPY_SHIFT) | (seq & SEQ_MASK)
}

fn unavailable(e: &Error) -> bool {
    matches!(e, Error::Unavailable(_))
}

/// The copies of a shard.
pub struct Range {
    copies: Vec<Shard>,
    /// Each copy's tag in feed sequences (distinct; its position by default).
    tags: Vec<usize>,
}

impl Range {
    /// A range of these copies (at least one), tagged by position.
    pub fn new(copies: Vec<Shard>) -> Range {
        assert!(!copies.is_empty(), "a range has at least one copy");
        let tags = (0..copies.len()).collect();
        Range { copies, tags }
    }

    /// A range of these copies tagged by their nodes' names ([`copy_tag`]): a sequence keeps
    /// naming its copy when the copies change. Tags that collide are told apart in order.
    pub fn with_nodes(copies: Vec<Shard>, nodes: &[String]) -> Range {
        assert!(!copies.is_empty(), "a range has at least one copy");
        let mut tags: Vec<usize> = Vec::with_capacity(copies.len());
        for i in 0..copies.len() {
            let mut t = nodes.get(i).map_or(i, |n| copy_tag(n));
            while tags.contains(&t) {
                t = (t % 0xFFFF) + 1;
            }
            tags.push(t);
        }
        Range { copies, tags }
    }

    pub fn one(s: Shard) -> Range {
        Range {
            copies: vec![s],
            tags: vec![0],
        }
    }

    /// The position of the copy a sequence's tag names.
    fn copy_of(&self, tag: usize) -> Option<usize> {
        self.tags.iter().position(|t| *t == tag)
    }

    pub fn copies(&self) -> &[Shard] {
        &self.copies
    }

    /// The first copy's answer that is not "unavailable" (each copy tried in turn).
    pub fn read<T>(&self, mut f: impl FnMut(&Shard) -> R<T>) -> R<T> {
        let mut last = None;
        for c in &self.copies {
            match f(c) {
                Err(e) if unavailable(&e) => last = Some(e),
                r => return r,
            }
        }
        Err(last.expect("a range has a copy"))
    }

    /// Every copy's answer; "unavailable" when no copy answered.
    fn write<T>(&self, mut f: impl FnMut(&Shard) -> R<T>) -> R<Vec<R<T>>> {
        let all: Vec<R<T>> = self.copies.iter().map(&mut f).collect();
        if all.iter().all(|r| matches!(r, Err(e) if unavailable(e))) {
            return Err(all.into_iter().find_map(Result::err).expect("a copy"));
        }
        Ok(all)
    }

    /// A write's one answer: the first success, else the first error that is not
    /// "unavailable".
    fn first<T>(all: Vec<R<T>>) -> R<T> {
        let mut err = None;
        for r in all {
            match r {
                Ok(v) => return Ok(v),
                Err(e) if unavailable(&e) => {
                    if err.is_none() {
                        err = Some(e)
                    }
                }
                Err(e) => {
                    if err.as_ref().is_none_or(unavailable) {
                        err = Some(e)
                    }
                }
            }
        }
        Err(err.expect("a copy"))
    }

    // reads

    pub fn get_doc(&self, id: &str, rev: Option<&Rev>) -> R<Doc> {
        self.read(|c| c.get_doc(id, rev))
    }

    pub fn open_doc(&self, id: &str, o: &OpenOptions) -> R<Object> {
        self.read(|c| c.open_doc(id, o))
    }

    pub fn open_docs(&self, list: &[(String, Option<Rev>)], o: &OpenOptions) -> R<Vec<Result<Object, Error>>> {
        self.read(|c| c.open_docs(list, o))
    }

    pub fn open_docs_text(&self, list: &[(String, Option<Rev>)], o: &OpenOptions) -> R<Vec<Result<Vec<u8>, Error>>> {
        self.read(|c| c.open_docs_text(list, o))
    }

    pub fn open_doc_text(&self, id: &str, o: &OpenOptions) -> R<lounge_db::DocText> {
        self.read(|c| c.open_doc_text(id, o))
    }

    pub fn open_revs(&self, id: &str, which: &OpenRevs, latest: bool, o: &OpenOptions) -> R<Vec<Result<Object, Rev>>> {
        self.read(|c| c.open_revs(id, which, latest, o))
    }

    pub fn open_revs_text(
        &self,
        id: &str,
        which: &OpenRevs,
        latest: bool,
        o: &OpenOptions,
    ) -> R<Vec<Result<Vec<u8>, Rev>>> {
        self.read(|c| c.open_revs_text(id, which, latest, o))
    }

    pub fn open_revs_texts(
        &self,
        list: &[(String, OpenRevs)],
        latest: bool,
        o: &OpenOptions,
    ) -> R<Vec<Vec<Result<Vec<u8>, Rev>>>> {
        self.read(|c| c.open_revs_texts(list, latest, o))
    }

    pub fn revs_diff(&self, id: &str, revs: &[Rev]) -> R<RevsDiff> {
        self.read(|c| c.revs_diff(id, revs))
    }

    pub fn revs_diffs(&self, list: &[(String, Vec<Rev>)]) -> R<Vec<RevsDiff>> {
        self.read(|c| c.revs_diffs(list))
    }

    pub fn doc_info(&self, id: &str) -> R<Option<FullDocInfo>> {
        self.read(|c| c.doc_info(id))
    }

    pub fn get_path(&self, id: &str, rev: Option<&Rev>, path: &[lounge_bjdata::Step<'_>]) -> R<Option<JValue>> {
        self.read(|c| c.get_path(id, rev, path))
    }

    pub fn raw_fields(&self, id: &str) -> R<Option<Vec<u8>>> {
        self.read(|c| c.raw_fields(id))
    }

    pub fn fields_of(&self, id: &str) -> R<Option<lounge_db::RawFields<'static>>> {
        self.read(|c| c.fields_of(id))
    }

    pub fn doc_size(&self, id: &str, rev: Option<&Rev>) -> R<JValue> {
        self.read(|c| c.doc_size(id, rev))
    }

    pub fn largest(&self, prefix: &str, n: usize) -> R<Vec<JValue>> {
        self.read(|c| c.largest(prefix, n))
    }

    pub fn attachment(&self, id: &str, rev: Option<&Rev>, name: &str) -> R<StoredAtt> {
        self.read(|c| c.attachment(id, rev, name))
    }

    /// (Blobs are named by their content: every copy has the same.)
    pub fn attachment_data(&self, a: &StoredAtt, range: Option<(u64, u64)>) -> R<Vec<u8>> {
        self.read(|c| c.attachment_data(a, range))
    }

    pub fn attachment_raw(&self, a: &StoredAtt) -> R<Vec<u8>> {
        self.read(|c| c.attachment_raw(a))
    }

    pub fn payload_data(&self, v: &JValue) -> R<Vec<u8>> {
        self.read(|c| c.payload_data(v))
    }

    pub fn render_value(&self, v: &mut JValue, binary: bool) -> R<()> {
        let mut out = v.clone();
        self.read(|c| {
            out = v.clone();
            c.render_value(&mut out, binary)
        })?;
        *v = out;
        Ok(())
    }

    pub fn get_local(&self, id: &str) -> R<Object> {
        self.read(|c| c.get_local(id))
    }

    pub fn security(&self) -> R<Option<JValue>> {
        self.read(Shard::security)
    }

    pub fn revs_limit(&self) -> R<u64> {
        self.read(Shard::revs_limit)
    }

    pub fn info(&self) -> R<DbInfo> {
        self.read(Shard::info)
    }

    pub fn space(&self) -> R<(u64, u64)> {
        self.read(Shard::space)
    }

    pub fn purge_seq(&self) -> R<u64> {
        self.read(Shard::purge_seq)
    }

    pub fn purged_infos(&self, since: u64) -> R<Vec<PurgeInfo>> {
        self.read(|c| c.purged_infos(since))
    }

    pub fn all_docs(&self, q: &AllDocsQuery) -> R<AllDocs> {
        self.read(|c| c.all_docs(q))
    }

    pub fn local_docs(&self, q: &AllDocsQuery) -> R<AllDocs> {
        self.read(|c| c.local_docs(q))
    }

    pub fn all_docs_keys_with(&self, keys: &[String], include_docs: bool, o: &OpenOptions) -> R<AllDocs> {
        self.read(|c| c.all_docs_keys_with(keys, include_docs, o))
    }

    pub fn scan_docs_raw(
        &self,
        start: Option<&str>,
        end: Option<(&str, bool)>,
        descending: bool,
        f: &mut dyn FnMut(String, Rev, &lounge_db::RawFields<'_>) -> bool,
    ) -> R<()> {
        // a copy that goes away halfway would give rows twice: the first that answers, whole
        self.read(|c| c.scan_docs_raw(start, end, descending, f))
    }

    /// Changes after a tagged sequence (see [`split_seq`]): each given to `f` with its
    /// sequence tagged with the copy read, and the answer (the copy's update sequence)
    /// tagged too.
    pub fn changes(
        &self,
        since: u64,
        descending: bool,
        style: ChangesStyle,
        f: &mut dyn FnMut(Change) -> bool,
    ) -> R<u64> {
        let (tag, seq) = split_seq(since);
        let copy = self.copy_of(tag);
        // the copy the sequence came from first, then the others from the start
        let mut order: Vec<usize> = (0..self.copies.len()).collect();
        if let Some(copy) = copy {
            order.retain(|c| *c != copy);
            order.insert(0, copy);
        }
        let mut last = None;
        for c in order {
            let from = if Some(c) == copy { seq } else { 0 };
            let t = self.tags[c];
            let mut got = false;
            let r = self.copies[c].changes(from, descending, style, &mut |mut ch| {
                got = true;
                ch.seq = tag_seq(t, ch.seq);
                f(ch)
            });
            match r {
                Ok(upd) => return Ok(tag_seq(t, upd)),
                // gone before it gave anything: the next copy
                Err(e) if unavailable(&e) && !got => last = Some(e),
                Err(e) => return Err(e),
            }
        }
        Err(last.expect("a copy"))
    }

    /// The update sequence of the first copy that answers, tagged.
    pub fn seq(&self) -> R<u64> {
        let mut last = None;
        for (i, c) in self.copies.iter().enumerate() {
            match c.info() {
                Ok(info) => return Ok(tag_seq(self.tags[i], info.update_seq)),
                Err(e) if unavailable(&e) => last = Some(e),
                Err(e) => return Err(e),
            }
        }
        Err(last.expect("a copy"))
    }

    pub fn pending_changes(&self, since: u64) -> R<u64> {
        let (tag, seq) = split_seq(since);
        match self.copy_of(tag).map(|c| &self.copies[c]) {
            Some(c) => match c.pending_changes(seq) {
                Err(e) if unavailable(&e) => self.read(|c| c.pending_changes(0)),
                r => r,
            },
            None => self.read(|c| c.pending_changes(0)),
        }
    }

    // writes

    pub fn update_docs_with(
        &self,
        docs: Vec<Doc>,
        opts: UpdateOptions,
        v: &dyn Validator,
    ) -> R<Vec<Result<Rev, Error>>> {
        if let [c] = self.copies.as_slice() {
            return c.update_docs_with(docs, opts, v);
        }
        let n = docs.len();
        let all = self.write(|c| c.update_docs_with(docs.clone(), opts, v))?;
        // per document: the copies' answers, one way
        let mut per: Vec<Vec<Result<Rev, Error>>> = (0..n).map(|_| Vec::new()).collect();
        for copy in all {
            match copy {
                Ok(list) => {
                    for (i, r) in list.into_iter().enumerate() {
                        per[i].push(r);
                    }
                }
                Err(e) => {
                    for p in &mut per {
                        p.push(Err(e.clone()));
                    }
                }
            }
        }
        Ok(per.into_iter().map(Range::first).collect())
    }

    pub fn purge(&self, reqs: &[(String, Vec<Rev>)]) -> R<Vec<Vec<Rev>>> {
        Range::first(self.write(|c| c.purge(reqs))?)
    }

    pub fn put_local(&self, doc: &Doc) -> R<Rev> {
        Range::first(self.write(|c| c.put_local(doc))?)
    }

    pub fn put_payload(&self, data: &[u8]) -> R<JValue> {
        Range::first(self.write(|c| c.put_payload(data))?)
    }

    pub fn set_security(&self, sec: &JValue) -> R<()> {
        Range::first(self.write(|c| c.set_security(sec))?)
    }

    pub fn set_revs_limit(&self, limit: u64) -> R<()> {
        Range::first(self.write(|c| c.set_revs_limit(limit))?)
    }

    pub fn set_att_compression(&self, c: &AttCompression) {
        for s in self.copies.iter().filter_map(Shard::local) {
            s.set_att_compression(c.clone());
        }
    }

    pub fn compact(&self) -> R<()> {
        Range::first(self.write(Shard::compact)?)
    }
}
