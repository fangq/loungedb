//! Shards on other nodes (docs/clustering.md, step 2).
//!
//! A [`Shard`] is a database on this node or a [`Remote`] one, with the same methods. A
//! remote shard calls its node through an [`Rpc`]: one operation per method, arguments and
//! answer as [`JValue`] trees ([`crate::wire`]), naming the database and the shard's range.
//! The node holding the shard answers with [`serve`]. Feeds and scans go in pages; writes take
//! their validator along as data ([`Validator::wire`]), to run inside the shard's own write.
//!
//! [`Loopback`] is an `Rpc` to shards of this process that sends every call and answer
//! through bytes, as a network would: the tests run sharded databases with remote shards on it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use lounge_db::{
    AllDocs, AllDocsQuery, AttCompression, Change, ChangesStyle, Database, DbInfo, Doc, Error, FullDocInfo,
    OpenOptions, OpenRevs, PurgeInfo, RevsDiff, StoredAtt, UpdateOptions, Validator,
};
use lounge_jvalue::{JValue, Object};
use lounge_revtree::Rev;

use crate::wire::{
    self, as_bytes, as_u64, b, bytes, get, get_bool, get_bytes, get_list, get_str, get_u64, obj, opt, s, u, R,
};

/// Calls an operation on a node.
pub trait Rpc: Send + Sync {
    fn call(&self, op: &str, args: JValue) -> Result<JValue, Error>;
}

/// Rows of a feed or a scan per call.
const PAGE: u64 = 500;

/// A shard on another node.
#[derive(Clone)]
pub struct Remote {
    /// The database.
    pub db: String,
    /// The shard's range, as CouchDB names it (`00000000-3fffffff`).
    pub range: String,
    /// The node that holds it.
    pub node: String,
    pub rpc: Arc<dyn Rpc>,
}

impl Remote {
    /// Compacts the copy on its node.
    pub fn compact(&self) -> R<()> {
        self.call("compact", vec![]).map(|_| ())
    }

    fn call(&self, op: &str, mut args: Vec<(&str, JValue)>) -> R<JValue> {
        args.push(("db", s(&self.db)));
        args.push(("range", s(&self.range)));
        self.rpc.call(op, obj(args))
    }
}

/// A shard: here (shared: a database opened again with another layout keeps the files it
/// has open) or on another node.
pub enum Shard {
    Local(std::sync::Arc<Database>),
    Remote(Remote),
}

impl From<Database> for Shard {
    fn from(d: Database) -> Shard {
        Shard::Local(std::sync::Arc::new(d))
    }
}

fn found(v: &JValue) -> Option<&JValue> {
    if get_bool(v, "found").unwrap_or(false) {
        v.get("value")
    } else {
        None
    }
}

fn some(v: Option<JValue>) -> JValue {
    match v {
        Some(v) => obj(vec![("found", b(true)), ("value", v)]),
        None => obj(vec![("found", b(false))]),
    }
}

fn rev_opt(r: Option<&Rev>) -> JValue {
    r.map_or(JValue::Null, wire::rev)
}

fn obj_of(v: JValue) -> R<Object> {
    match v {
        JValue::Object(o) => Ok(o),
        _ => Err(Error::Corrupt("a shard answer that is not an object".into())),
    }
}

impl Shard {
    /// The database, when it is on this node.
    pub fn local(&self) -> Option<&Database> {
        match self {
            Shard::Local(d) => Some(d),
            Shard::Remote(_) => None,
        }
    }

    /// The database, when it is on this node, to share.
    pub fn local_arc(&self) -> Option<&std::sync::Arc<Database>> {
        match self {
            Shard::Local(d) => Some(d),
            Shard::Remote(_) => None,
        }
    }

    pub fn remote(&self) -> Option<&Remote> {
        match self {
            Shard::Local(_) => None,
            Shard::Remote(r) => Some(r),
        }
    }

    pub fn get_doc(&self, id: &str, rev: Option<&Rev>) -> R<Doc> {
        match self {
            Shard::Local(d) => d.get_doc(id, rev),
            Shard::Remote(r) => wire::doc_of(&r.call("get_doc", vec![("id", s(id)), ("rev", rev_opt(rev))])?),
        }
    }

    pub fn open_doc(&self, id: &str, o: &OpenOptions) -> R<Object> {
        match self {
            Shard::Local(d) => d.open_doc(id, o),
            Shard::Remote(r) => obj_of(r.call("open_doc", vec![("id", s(id)), ("opts", wire::open_options(o))])?),
        }
    }

    pub fn open_docs_text(&self, list: &[(String, Option<Rev>)], o: &OpenOptions) -> R<Vec<Result<Vec<u8>, Error>>> {
        match self {
            Shard::Local(d) => d.open_docs_text(list, o),
            Shard::Remote(_) => Ok(self
                .open_docs(list, o)?
                .into_iter()
                .map(|r| {
                    r.map(|d| {
                        let mut json = Vec::new();
                        JValue::Object(d).write_json(&mut json);
                        json
                    })
                })
                .collect()),
        }
    }

    pub fn open_doc_text(&self, id: &str, o: &OpenOptions) -> R<lounge_db::DocText> {
        match self {
            Shard::Local(d) => d.open_doc_text(id, o),
            Shard::Remote(_) => {
                let d = self.open_doc(id, o)?;
                let rev = d
                    .get("_rev")
                    .and_then(JValue::as_str)
                    .and_then(|r| Rev::parse(r).ok())
                    .ok_or_else(|| Error::Corrupt("a document without its revision".into()))?;
                let mut json = Vec::new();
                JValue::Object(d).write_json(&mut json);
                Ok(lounge_db::DocText { json, rev })
            }
        }
    }

    pub fn open_docs(&self, list: &[(String, Option<Rev>)], o: &OpenOptions) -> R<Vec<Result<Object, Error>>> {
        match self {
            Shard::Local(d) => d.open_docs(list, o),
            Shard::Remote(r) => {
                let items = list
                    .iter()
                    .map(|(id, rev)| obj(vec![("id", s(id)), ("rev", rev_opt(rev.as_ref()))]))
                    .collect();
                let v = r.call(
                    "open_docs",
                    vec![("list", JValue::Array(items)), ("opts", wire::open_options(o))],
                )?;
                v.as_array()
                    .ok_or_else(|| Error::Corrupt("open_docs".into()))?
                    .iter()
                    .map(|x| match opt(x, "ok") {
                        Some(JValue::Object(d)) => Ok(Ok(d.clone())),
                        _ => Ok(Err(wire::error_of(x))),
                    })
                    .collect()
            }
        }
    }

    pub fn open_revs_text(
        &self,
        id: &str,
        which: &OpenRevs,
        latest: bool,
        o: &OpenOptions,
    ) -> R<Vec<Result<Vec<u8>, Rev>>> {
        match self {
            Shard::Local(d) => d.open_revs_text(id, which, latest, o),
            Shard::Remote(_) => Ok(self
                .open_revs(id, which, latest, o)?
                .into_iter()
                .map(|r| {
                    r.map(|d| {
                        let mut json = Vec::new();
                        JValue::Object(d).write_json(&mut json);
                        json
                    })
                })
                .collect()),
        }
    }

    pub fn open_revs_texts(
        &self,
        list: &[(String, OpenRevs)],
        latest: bool,
        o: &OpenOptions,
    ) -> R<Vec<Vec<Result<Vec<u8>, Rev>>>> {
        match self {
            Shard::Local(d) => d.open_revs_texts(list, latest, o),
            Shard::Remote(_) => list
                .iter()
                .map(|(id, which)| self.open_revs_text(id, which, latest, o))
                .collect(),
        }
    }

    pub fn open_revs(&self, id: &str, which: &OpenRevs, latest: bool, o: &OpenOptions) -> R<Vec<Result<Object, Rev>>> {
        match self {
            Shard::Local(d) => d.open_revs(id, which, latest, o),
            Shard::Remote(r) => wire::open_revs_result_of(&r.call(
                "open_revs",
                vec![
                    ("id", s(id)),
                    ("which", wire::open_revs(which)),
                    ("latest", b(latest)),
                    ("opts", wire::open_options(o)),
                ],
            )?),
        }
    }

    pub fn revs_diffs(&self, list: &[(String, Vec<Rev>)]) -> R<Vec<RevsDiff>> {
        match self {
            Shard::Local(d) => d.revs_diffs(list),
            Shard::Remote(_) => list.iter().map(|(id, revs)| self.revs_diff(id, revs)).collect(),
        }
    }

    pub fn revs_diff(&self, id: &str, revs: &[Rev]) -> R<RevsDiff> {
        match self {
            Shard::Local(d) => d.revs_diff(id, revs),
            Shard::Remote(r) => {
                wire::revs_diff_of(&r.call("revs_diff", vec![("id", s(id)), ("revs", wire::revs_list(revs))])?)
            }
        }
    }

    pub fn doc_info(&self, id: &str) -> R<Option<FullDocInfo>> {
        match self {
            Shard::Local(d) => d.doc_info(id),
            Shard::Remote(r) => found(&r.call("doc_info", vec![("id", s(id))])?)
                .map(wire::info_of)
                .transpose(),
        }
    }

    pub fn get_path(&self, id: &str, rev: Option<&Rev>, path: &[lounge_bjdata::Step<'_>]) -> R<Option<JValue>> {
        match self {
            Shard::Local(d) => d.get_path(id, rev, path),
            Shard::Remote(r) => Ok(found(&r.call(
                "get_path",
                vec![("id", s(id)), ("rev", rev_opt(rev)), ("path", wire::path(path))],
            )?)
            .cloned()),
        }
    }

    pub fn raw_fields(&self, id: &str) -> R<Option<Vec<u8>>> {
        match self {
            Shard::Local(d) => d.raw_fields(id),
            Shard::Remote(r) => Ok(found(&r.call("raw_fields", vec![("id", s(id))])?).and_then(as_bytes)),
        }
    }

    pub fn fields_of(&self, id: &str) -> R<Option<lounge_db::RawFields<'static>>> {
        match self {
            Shard::Local(d) => d.fields_of(id),
            Shard::Remote(_) => Ok(self
                .raw_fields(id)?
                .map(|b| lounge_db::RawFields::from_fields(std::borrow::Cow::Owned(b)))),
        }
    }

    pub fn doc_size(&self, id: &str, rev: Option<&Rev>) -> R<JValue> {
        match self {
            Shard::Local(d) => d.doc_size(id, rev),
            Shard::Remote(r) => r.call("doc_size", vec![("id", s(id)), ("rev", rev_opt(rev))]),
        }
    }

    pub fn largest(&self, prefix: &str, n: usize) -> R<Vec<JValue>> {
        match self {
            Shard::Local(d) => d.largest(prefix, n),
            Shard::Remote(r) => Ok(r
                .call("largest", vec![("prefix", s(prefix)), ("n", JValue::UInt(n as u64))])?
                .as_array()
                .unwrap_or_default()
                .to_vec()),
        }
    }

    pub fn attachment(&self, id: &str, rev: Option<&Rev>, name: &str) -> R<StoredAtt> {
        match self {
            Shard::Local(d) => d.attachment(id, rev, name),
            Shard::Remote(r) => wire::stored_att_of(&r.call(
                "attachment",
                vec![("id", s(id)), ("rev", rev_opt(rev)), ("name", s(name))],
            )?),
        }
    }

    pub fn attachment_data(&self, a: &StoredAtt, range: Option<(u64, u64)>) -> R<Vec<u8>> {
        match self {
            Shard::Local(d) => d.attachment_data(a, range),
            Shard::Remote(r) => {
                let range = range.map_or(JValue::Null, |(lo, hi)| JValue::Array(vec![u(lo), u(hi)]));
                let v = r.call("attachment_data", vec![("att", wire::stored_att(a)), ("bytes", range)])?;
                as_bytes(&v).ok_or_else(|| Error::Corrupt("attachment data".into()))
            }
        }
    }

    pub fn attachment_raw(&self, a: &StoredAtt) -> R<Vec<u8>> {
        match self {
            Shard::Local(d) => d.attachment_raw(a),
            Shard::Remote(r) => as_bytes(&r.call("attachment_raw", vec![("att", wire::stored_att(a))])?)
                .ok_or_else(|| Error::Corrupt("attachment data".into())),
        }
    }

    pub fn put_payload(&self, data: &[u8]) -> R<JValue> {
        match self {
            Shard::Local(d) => d.put_payload(data),
            Shard::Remote(r) => r.call("put_payload", vec![("data", bytes(data))]),
        }
    }

    pub fn payload_data(&self, v: &JValue) -> R<Vec<u8>> {
        match self {
            Shard::Local(d) => d.payload_data(v),
            Shard::Remote(r) => as_bytes(&r.call("payload_data", vec![("value", v.clone())])?)
                .ok_or_else(|| Error::Corrupt("payload data".into())),
        }
    }

    pub fn render_value(&self, v: &mut JValue, binary: bool) -> R<()> {
        match self {
            Shard::Local(d) => d.render_value(v, binary),
            Shard::Remote(r) => {
                *v = r.call("render_value", vec![("value", v.clone()), ("binary", b(binary))])?;
                Ok(())
            }
        }
    }

    pub fn get_local(&self, id: &str) -> R<Object> {
        match self {
            Shard::Local(d) => d.get_local(id),
            Shard::Remote(r) => obj_of(r.call("get_local", vec![("id", s(id))])?),
        }
    }

    pub fn put_local(&self, doc: &Doc) -> R<Rev> {
        match self {
            Shard::Local(d) => d.put_local(doc),
            Shard::Remote(r) => wire::rev_of(&r.call("put_local", vec![("doc", wire::doc(doc))])?),
        }
    }

    pub fn update_docs_with(
        &self,
        docs: Vec<Doc>,
        opts: UpdateOptions,
        v: &dyn Validator,
    ) -> R<Vec<Result<Rev, Error>>> {
        match self {
            Shard::Local(d) => d.update_docs_with(docs, opts, v),
            Shard::Remote(r) => {
                let validator = v
                    .wire()
                    .ok_or_else(|| Error::Corrupt("this validation cannot run on another node".into()))?;
                wire::update_results_of(&r.call(
                    "update_docs",
                    vec![
                        ("docs", JValue::Array(docs.iter().map(wire::doc).collect())),
                        ("opts", wire::update_options(&opts)),
                        ("validator", validator),
                    ],
                )?)
            }
        }
    }

    pub fn purge(&self, reqs: &[(String, Vec<Rev>)]) -> R<Vec<Vec<Rev>>> {
        match self {
            Shard::Local(d) => d.purge(reqs),
            Shard::Remote(r) => {
                let list = reqs
                    .iter()
                    .map(|(id, revs)| JValue::Array(vec![s(id), wire::revs_list(revs)]))
                    .collect();
                let v = r.call("purge", vec![("reqs", JValue::Array(list))])?;
                v.as_array()
                    .ok_or_else(|| Error::Corrupt("purge".into()))?
                    .iter()
                    .map(wire::revs_list_of)
                    .collect()
            }
        }
    }

    pub fn security(&self) -> R<Option<JValue>> {
        match self {
            Shard::Local(d) => d.security(),
            Shard::Remote(r) => Ok(found(&r.call("security", vec![])?).cloned()),
        }
    }

    pub fn set_security(&self, sec: &JValue) -> R<()> {
        match self {
            Shard::Local(d) => d.set_security(sec),
            Shard::Remote(r) => r.call("set_security", vec![("sec", sec.clone())]).map(|_| ()),
        }
    }

    pub fn revs_limit(&self) -> R<u64> {
        match self {
            Shard::Local(d) => d.revs_limit(),
            Shard::Remote(r) => {
                as_u64(&r.call("revs_limit", vec![])?).ok_or_else(|| Error::Corrupt("revs_limit".into()))
            }
        }
    }

    pub fn set_revs_limit(&self, limit: u64) -> R<()> {
        match self {
            Shard::Local(d) => d.set_revs_limit(limit),
            Shard::Remote(r) => r.call("set_revs_limit", vec![("limit", u(limit))]).map(|_| ()),
        }
    }

    pub fn set_att_compression(&self, c: AttCompression) -> R<()> {
        match self {
            Shard::Local(d) => {
                d.set_att_compression(c);
                Ok(())
            }
            Shard::Remote(r) => r
                .call("set_att_compression", vec![("c", wire::compression(&c))])
                .map(|_| ()),
        }
    }

    pub fn compact(&self) -> R<()> {
        match self {
            Shard::Local(d) => d.compact(),
            Shard::Remote(r) => r.call("compact", vec![]).map(|_| ()),
        }
    }

    pub fn info(&self) -> R<DbInfo> {
        match self {
            Shard::Local(d) => d.info(),
            Shard::Remote(r) => wire::db_info_of(&r.call("info", vec![])?),
        }
    }

    pub fn space(&self) -> R<(u64, u64)> {
        match self {
            Shard::Local(d) => d.space(),
            Shard::Remote(r) => {
                let v = r.call("space", vec![])?;
                Ok((get_u64(&v, "used")?, get_u64(&v, "free")?))
            }
        }
    }

    pub fn purge_seq(&self) -> R<u64> {
        match self {
            Shard::Local(d) => d.purge_seq(),
            Shard::Remote(r) => as_u64(&r.call("purge_seq", vec![])?).ok_or_else(|| Error::Corrupt("purge_seq".into())),
        }
    }

    pub fn purged_infos(&self, since: u64) -> R<Vec<PurgeInfo>> {
        match self {
            Shard::Local(d) => d.purged_infos(since),
            Shard::Remote(r) => r
                .call("purged_infos", vec![("since", u(since))])?
                .as_array()
                .ok_or_else(|| Error::Corrupt("purged_infos".into()))?
                .iter()
                .map(wire::purge_info_of)
                .collect(),
        }
    }

    pub fn all_docs(&self, q: &AllDocsQuery) -> R<AllDocs> {
        match self {
            Shard::Local(d) => d.all_docs(q),
            Shard::Remote(r) => wire::all_docs_of(&r.call("all_docs", vec![("q", wire::all_docs_query(q))])?),
        }
    }

    pub fn local_docs(&self, q: &AllDocsQuery) -> R<AllDocs> {
        match self {
            Shard::Local(d) => d.local_docs(q),
            Shard::Remote(r) => wire::all_docs_of(&r.call("local_docs", vec![("q", wire::all_docs_query(q))])?),
        }
    }

    pub fn all_docs_keys_with(&self, keys: &[String], include_docs: bool, o: &OpenOptions) -> R<AllDocs> {
        match self {
            Shard::Local(d) => d.all_docs_keys_with(keys, include_docs, o),
            Shard::Remote(r) => wire::all_docs_of(&r.call(
                "all_docs_keys",
                vec![
                    ("keys", JValue::Array(keys.iter().map(|k| s(k)).collect())),
                    ("include_docs", b(include_docs)),
                    ("opts", wire::open_options(o)),
                ],
            )?),
        }
    }

    /// The live documents from `start` (or after `after`, exclusive), in id order (or
    /// reverse); for a remote shard in pages.
    pub fn scan_docs_raw(
        &self,
        start: Option<&str>,
        end: Option<(&str, bool)>,
        descending: bool,
        f: &mut dyn FnMut(String, Rev, &lounge_db::RawFields<'_>) -> bool,
    ) -> R<()> {
        let r = match self {
            Shard::Local(d) => return d.scan_docs_raw(start, end, descending, f),
            Shard::Remote(r) => r,
        };
        let end_v = end.map_or(JValue::Null, |(e, inc)| obj(vec![("id", s(e)), ("inclusive", b(inc))]));
        let mut after: Option<String> = None;
        loop {
            let v = r.call(
                "scan_docs_raw",
                vec![
                    ("start", start.map_or(JValue::Null, s)),
                    ("after", after.as_deref().map_or(JValue::Null, s)),
                    ("end", end_v.clone()),
                    ("descending", b(descending)),
                    ("limit", u(PAGE)),
                ],
            )?;
            let rows = get_list(&v, "rows")?;
            for row in rows {
                let id = get_str(row, "id")?;
                let rev = wire::rev_of(get(row, "rev")?)?;
                let raw = get_bytes(row, "raw")?;
                after = Some(id.clone());
                if !f(
                    id,
                    rev,
                    &lounge_db::RawFields::from_fields(std::borrow::Cow::Owned(raw)),
                ) {
                    return Ok(());
                }
            }
            if (rows.len() as u64) < PAGE {
                return Ok(());
            }
        }
    }

    /// The shard's changes after `since`, to `f` until it answers false; the answer is the
    /// update sequence of the last snapshot read. A remote shard is read in pages.
    pub fn changes(
        &self,
        since: u64,
        descending: bool,
        style: ChangesStyle,
        f: &mut dyn FnMut(Change) -> bool,
    ) -> R<u64> {
        let r = match self {
            Shard::Local(d) => return d.changes(since, descending, style, f),
            Shard::Remote(r) => r,
        };
        let mut from = since;
        loop {
            // descending feeds are read whole (they have no position to go on from)
            let limit = if descending { JValue::Null } else { u(PAGE) };
            let v = r.call(
                "changes",
                vec![
                    ("since", u(from)),
                    ("descending", b(descending)),
                    ("style", wire::style(style)),
                    ("limit", limit),
                ],
            )?;
            let rows = get_list(&v, "changes")?;
            let upd = get_u64(&v, "update_seq")?;
            for row in rows {
                let c = wire::change_of(row)?;
                from = c.seq;
                if !f(c) {
                    return Ok(upd);
                }
            }
            if descending || (rows.len() as u64) < PAGE {
                return Ok(upd);
            }
        }
    }

    pub fn pending_changes(&self, seq: u64) -> R<u64> {
        match self {
            Shard::Local(d) => d.pending_changes(seq),
            Shard::Remote(r) => as_u64(&r.call("pending_changes", vec![("seq", u(seq))])?)
                .ok_or_else(|| Error::Corrupt("pending".into())),
        }
    }
}

/// Builds the validator a write came with ([`Validator::wire`]); `Null` is no validation.
pub type ValidatorOf<'a> = &'a dyn Fn(&JValue) -> R<Box<dyn Validator>>;

/// Answers an operation on a shard of this node (what [`Remote`] calls).
pub fn serve(db: &Database, op: &str, a: &JValue, validator_of: ValidatorOf<'_>) -> R<JValue> {
    let id = || get_str(a, "id");
    let rev = || opt(a, "rev").map(wire::rev_of).transpose();
    Ok(match op {
        "get_doc" => wire::doc(&db.get_doc(&id()?, rev()?.as_ref())?),
        "open_doc" => JValue::Object(db.open_doc(&id()?, &wire::open_options_of(get(a, "opts")?)?)?),
        "open_docs" => {
            let list = get_list(a, "list")?
                .iter()
                .map(|x| Ok((get_str(x, "id")?, opt(x, "rev").map(wire::rev_of).transpose()?)))
                .collect::<R<Vec<_>>>()?;
            JValue::Array(
                db.open_docs(&list, &wire::open_options_of(get(a, "opts")?)?)?
                    .into_iter()
                    .map(|r| match r {
                        Ok(d) => obj(vec![("ok", JValue::Object(d))]),
                        Err(e) => wire::error(&e),
                    })
                    .collect(),
            )
        }
        "open_revs" => wire::open_revs_result(&db.open_revs(
            &id()?,
            &wire::open_revs_of(get(a, "which")?)?,
            get_bool(a, "latest")?,
            &wire::open_options_of(get(a, "opts")?)?,
        )?),
        "revs_diff" => wire::revs_diff(&db.revs_diff(&id()?, &wire::revs_list_of(get(a, "revs")?)?)?),
        "doc_info" => some(db.doc_info(&id()?)?.as_ref().map(wire::info)),
        "get_path" => {
            let p = wire::path_of(get(a, "path")?)?;
            some(db.get_path(&id()?, rev()?.as_ref(), &wire::steps(&p))?)
        }
        "raw_fields" => some(db.raw_fields(&id()?)?.map(|r| bytes(&r))),
        "doc_size" => db.doc_size(&id()?, rev()?.as_ref())?,
        "largest" => JValue::Array(db.largest(
            &get_str(a, "prefix")?,
            opt(a, "n").and_then(as_u64).unwrap_or(10) as usize,
        )?),
        "attachment" => wire::stored_att(&db.attachment(&id()?, rev()?.as_ref(), &get_str(a, "name")?)?),
        "attachment_data" => {
            let att = wire::stored_att_of(get(a, "att")?)?;
            // ("range" names the shard)
            let range = match opt(a, "bytes").and_then(JValue::as_array) {
                Some([lo, hi]) => Some((as_u64(lo).unwrap_or(0), as_u64(hi).unwrap_or(0))),
                _ => None,
            };
            bytes(&db.attachment_data(&att, range)?)
        }
        "attachment_raw" => bytes(&db.attachment_raw(&wire::stored_att_of(get(a, "att")?)?)?),
        "put_payload" => db.put_payload(&get_bytes(a, "data")?)?,
        "payload_data" => bytes(&db.payload_data(get(a, "value")?)?),
        "render_value" => {
            let mut v = get(a, "value")?.clone();
            db.render_value(&mut v, get_bool(a, "binary")?)?;
            v
        }
        "get_local" => JValue::Object(db.get_local(&id()?)?),
        "put_local" => wire::rev(&db.put_local(&wire::doc_of(get(a, "doc")?)?)?),
        "update_docs" => {
            let docs = get_list(a, "docs")?.iter().map(wire::doc_of).collect::<R<Vec<_>>>()?;
            let opts = wire::update_options_of(get(a, "opts")?)?;
            let v = validator_of(a.get("validator").unwrap_or(&JValue::Null))?;
            wire::update_results(&db.update_docs_with(docs, opts, v.as_ref())?)
        }
        "purge" => {
            let reqs = get_list(a, "reqs")?
                .iter()
                .map(|r| match r.as_array() {
                    Some([id, revs]) => Ok((
                        id.as_str()
                            .map(String::from)
                            .ok_or_else(|| Error::Corrupt("purge id".into()))?,
                        wire::revs_list_of(revs)?,
                    )),
                    _ => Err(Error::Corrupt("purge request".into())),
                })
                .collect::<R<Vec<_>>>()?;
            JValue::Array(db.purge(&reqs)?.iter().map(|r| wire::revs_list(r)).collect())
        }
        "security" => some(db.security()?),
        "set_security" => {
            db.set_security(get(a, "sec")?)?;
            JValue::Null
        }
        "revs_limit" => u(db.revs_limit()?),
        "set_revs_limit" => {
            db.set_revs_limit(get_u64(a, "limit")?)?;
            JValue::Null
        }
        "set_att_compression" => {
            db.set_att_compression(wire::compression_of(get(a, "c")?)?);
            JValue::Null
        }
        "compact" => {
            db.compact()?;
            JValue::Null
        }
        "info" => wire::db_info(&db.info()?),
        "space" => {
            let (used, free) = db.space()?;
            obj(vec![("used", u(used)), ("free", u(free))])
        }
        "purge_seq" => u(db.purge_seq()?),
        "purged_infos" => JValue::Array(
            db.purged_infos(get_u64(a, "since")?)?
                .iter()
                .map(wire::purge_info)
                .collect(),
        ),
        "all_docs" => wire::all_docs(&db.all_docs(&wire::all_docs_query_of(get(a, "q")?)?)?),
        "local_docs" => wire::all_docs(&db.local_docs(&wire::all_docs_query_of(get(a, "q")?)?)?),
        "all_docs_keys" => {
            let keys = get_list(a, "keys")?
                .iter()
                .map(|k| k.as_str().map(String::from).ok_or_else(|| Error::Corrupt("key".into())))
                .collect::<R<Vec<_>>>()?;
            wire::all_docs(&db.all_docs_keys_with(
                &keys,
                get_bool(a, "include_docs")?,
                &wire::open_options_of(get(a, "opts")?)?,
            )?)
        }
        "scan_docs_raw" => {
            let start = opt(a, "start").and_then(JValue::as_str).map(String::from);
            let after = opt(a, "after").and_then(JValue::as_str).map(String::from);
            let end = match opt(a, "end") {
                Some(e) => Some((get_str(e, "id")?, get_bool(e, "inclusive")?)),
                None => None,
            };
            let limit = get_u64(a, "limit")? as usize;
            let mut rows = Vec::new();
            db.scan_docs_raw(
                after.as_deref().or(start.as_deref()),
                end.as_ref().map(|(e, i)| (e.as_str(), *i)),
                get_bool(a, "descending")?,
                &mut |id, rev, raw| {
                    if after.as_deref() == Some(id.as_str()) {
                        return true;
                    }
                    let Ok(raw) = raw.bytes() else { return true };
                    rows.push(obj(vec![("id", s(&id)), ("rev", wire::rev(&rev)), ("raw", bytes(raw))]));
                    rows.len() < limit
                },
            )?;
            obj(vec![("rows", JValue::Array(rows))])
        }
        "changes" => {
            let limit = opt(a, "limit").and_then(as_u64).unwrap_or(u64::MAX);
            let mut rows = Vec::new();
            let upd = db.changes(
                get_u64(a, "since")?,
                get_bool(a, "descending")?,
                wire::style_of(get(a, "style")?),
                &mut |c| {
                    if rows.len() as u64 >= limit {
                        return false;
                    }
                    rows.push(wire::change(&c));
                    true
                },
            )?;
            obj(vec![("changes", JValue::Array(rows)), ("update_seq", u(upd))])
        }
        "pending_changes" => u(db.pending_changes(get_u64(a, "seq")?)?),
        _ => return Err(Error::BadRequest(format!("unknown shard operation {op}"))),
    })
}

/// An [`Rpc`] to shards held by this process, through bytes both ways (for tests).
#[derive(Default)]
pub struct Loopback {
    shards: Mutex<HashMap<(String, String), Arc<Database>>>,
    /// Operations of other kinds (views), by the prefix of their name.
    pub extra: Mutex<Vec<(String, ExtraServe)>>,
}

/// Answers operations a [`Loopback`] does not know itself: `(shard, op, args)`.
pub type ExtraServe = Arc<dyn Fn(&Database, &str, &JValue) -> R<JValue> + Send + Sync>;

impl Loopback {
    /// Holds a shard of a database (by its range name).
    pub fn hold(&self, db: &str, range: &str, d: Arc<Database>) {
        self.shards
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert((db.into(), range.into()), d);
    }
}

impl Rpc for Loopback {
    fn call(&self, op: &str, args: JValue) -> R<JValue> {
        let args = wire::decode(&wire::encode(&args)?)?;
        let key = (get_str(&args, "db")?, get_str(&args, "range")?);
        let d = self
            .shards
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
            .cloned()
            .ok_or_else(|| Error::Unavailable(format!("no shard {} of {}", key.1, key.0)))?;
        let extra = self
            .extra
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .find(|(p, _)| op.starts_with(p.as_str()))
            .map(|(_, f)| f.clone());
        let answer = match extra {
            Some(f) => f(&d, op, &args),
            None => serve(&d, op, &args, &|v| {
                if matches!(v, JValue::Null) {
                    Ok(Box::new(lounge_db::NoValidation))
                } else {
                    Err(Error::Corrupt("the loopback knows no validators".into()))
                }
            }),
        };
        // errors cross as their name and reason
        let answer = match answer {
            Ok(v) => obj(vec![("ok", v)]),
            Err(e) => wire::error(&e),
        };
        let back = wire::decode(&wire::encode(&answer)?)?;
        match back.get("ok") {
            Some(v) => Ok(v.clone()),
            None => Err(wire::error_of(&back)),
        }
    }
}
