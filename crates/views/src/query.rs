//! View queries (`couch_mrview_http` parameters): key ranges by collation, descending,
//! skip/limit, include_docs, and reduce with group or group_level.

use std::collections::HashMap;
use std::ops::Bound;
use std::sync::{Mutex, OnceLock};

use lounge_collate::{compare_with, write_sort_key};
use lounge_db::{Database, OpenOptions};
use lounge_jvalue::{JValue, Object};
use lounge_revtree::Rev;
use lounge_storage::Reader;

use crate::index::{decode_row, push_doc_id, reduce_with, Meta, ViewIndex, ROWS};
use crate::Error;

/// When to bring the index up to date (`update`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Update {
    #[default]
    True,
    False,
    Lazy,
}

/// A view query.
#[derive(Clone, Debug)]
pub struct ViewQuery {
    pub keys: Option<Vec<JValue>>,
    pub start_key: Option<JValue>,
    pub start_docid: Option<String>,
    pub end_key: Option<JValue>,
    pub end_docid: Option<String>,
    pub inclusive_end: bool,
    pub descending: bool,
    pub skip: u64,
    pub limit: Option<u64>,
    pub include_docs: bool,
    pub conflicts: bool,
    /// With `include_docs`: attachment data inline.
    pub attachments: bool,
    /// With `include_docs`: which attachments are stored gzip-encoded.
    pub att_encoding_info: bool,
    /// With `include_docs`: `_times` (LoungeDB).
    pub times: bool,
    /// With `include_docs`: the response budget per document (LoungeDB).
    pub max_inline: Option<u64>,
    /// `None`: reduce when the view has a reduce function.
    pub reduce: Option<bool>,
    pub group: bool,
    pub group_level: Option<u64>,
    pub update: Update,
    /// Bounds on the row keys after the view's prefix (collation sort key, doc id, counter),
    /// instead of the key bounds; for Mango's composite-key ranges.
    pub raw_bounds: Option<(Bound<Vec<u8>>, Bound<Vec<u8>>)>,
    /// Reductions as they are before `finalize` (a shard's part, to be rereduced with the
    /// other shards').
    #[doc(hidden)]
    pub unfinalized: bool,
    /// LoungeDB's view `_find`: only the map rows that match, `skip` and `limit` counting
    /// those.
    pub filter: Option<RowFilter>,
}

/// Which map rows a view `_find` keeps.
#[derive(Clone, Debug)]
pub struct RowFilter {
    /// Matched against the row as an object ([`RowFilter::row_json`]).
    pub selector: lounge_mango::Selector,
    /// Names of an array key's items, which the row then has as fields too.
    pub key_names: Vec<String>,
    /// The selector reads `doc`: each row's document is read to match it.
    pub needs_doc: bool,
    /// Where a previous page stopped (a bookmark): this many matching rows at this key and
    /// doc id were returned already, and are passed over.
    pub resume: Option<(JValue, String, u64)>,
}

impl RowFilter {
    /// `{"id": ..., "key": ..., "value": ..., <key names>..., "doc": ...}`.
    pub fn row_json(&self, id: &str, key: &JValue, value: &JValue, doc: Option<&JValue>) -> JValue {
        let mut o = Object::with_capacity(4 + self.key_names.len());
        o.insert("id".into(), JValue::Str(id.into()));
        o.insert("key".into(), key.clone());
        o.insert("value".into(), value.clone());
        if let JValue::Array(items) = key {
            for (name, v) in self.key_names.iter().zip(items) {
                o.entry(name.as_str().into()).or_insert_with(|| v.clone());
            }
        }
        if let Some(d) = doc {
            o.insert("doc".into(), d.clone());
        }
        JValue::Object(o)
    }
}

impl Default for ViewQuery {
    fn default() -> Self {
        ViewQuery {
            keys: None,
            start_key: None,
            start_docid: None,
            end_key: None,
            end_docid: None,
            inclusive_end: true,
            descending: false,
            skip: 0,
            limit: None,
            include_docs: false,
            conflicts: false,
            attachments: false,
            att_encoding_info: false,
            times: false,
            max_inline: None,
            reduce: None,
            group: false,
            group_level: None,
            update: Update::True,
            raw_bounds: None,
            unfinalized: false,
            filter: None,
        }
    }
}

/// A row of a map query.
#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub id: String,
    pub key: JValue,
    pub value: JValue,
    /// With `include_docs`: the document (`Null` when it is gone).
    pub doc: Option<JValue>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ViewResult {
    Map {
        total_rows: u64,
        offset: u64,
        rows: Vec<Row>,
        update_seq: u64,
    },
    Reduce {
        rows: Vec<(JValue, JValue)>,
        update_seq: u64,
    },
}

/// The largest emit counter, closing a row-key range for one document.
const COUNTER_MAX: [u8; 4] = [0xFF; 4];

impl ViewIndex {
    /// The storage bounds of one key range of a view, in ascending storage order.
    fn bounds(&self, prefix: &[u8], q: &ViewQuery) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
        if let Some((lo, hi)) = &q.raw_bounds {
            let with = |b: &Bound<Vec<u8>>, open: Bound<Vec<u8>>| match b {
                Bound::Included(v) => Bound::Included([prefix, v].concat()),
                Bound::Excluded(v) => Bound::Excluded([prefix, v].concat()),
                Bound::Unbounded => open,
            };
            let mut top = prefix.to_vec();
            top.push(0xFF);
            return (
                with(lo, Bound::Included(prefix.to_vec())),
                with(hi, Bound::Excluded(top)),
            );
        }
        let collation = self.views[vi_of(prefix)].collation;
        let with = |key: &JValue, docid: Option<&str>, tail: &[u8]| {
            let mut b = prefix.to_vec();
            write_sort_key(key, collation, &mut b);
            if let Some(d) = docid {
                push_doc_id(&mut b, d);
            }
            b.extend_from_slice(tail);
            b
        };
        // the low end and the high end, as they are written in the query
        let (first, first_id, last, last_id) = (
            &q.start_key,
            q.start_docid.as_deref(),
            &q.end_key,
            q.end_docid.as_deref(),
        );
        // the start (inclusive) and the end (inclusive or not) of the scan, in scan order
        let start = |k: &JValue, id: Option<&str>, asc: bool| {
            if asc {
                Bound::Included(with(k, id, &[]))
            } else {
                Bound::Included(with(k, id, if id.is_some() { &COUNTER_MAX } else { &[0xFF] }))
            }
        };
        let end = |k: &JValue, id: Option<&str>, asc: bool| match (asc, q.inclusive_end) {
            (true, true) => Bound::Included(with(k, id, if id.is_some() { &COUNTER_MAX } else { &[0xFF] })),
            (true, false) => Bound::Excluded(with(k, id, &[])),
            (false, true) => Bound::Included(with(k, id, &[])),
            (false, false) => Bound::Excluded(with(k, id, if id.is_some() { &COUNTER_MAX } else { &[0xFF] })),
        };
        let all_lo = Bound::Included(prefix.to_vec());
        let mut all_hi = prefix.to_vec();
        all_hi.push(0xFF);
        let all_hi = Bound::Excluded(all_hi);
        if q.descending {
            let hi = first.as_ref().map_or(all_hi, |k| start(k, first_id, false));
            let lo = last.as_ref().map_or(all_lo, |k| end(k, last_id, false));
            (lo, hi)
        } else {
            let lo = first.as_ref().map_or(all_lo, |k| start(k, first_id, true));
            let hi = last.as_ref().map_or(all_hi, |k| end(k, last_id, true));
            (lo, hi)
        }
    }

    /// Scans the rows of one range, in query order.
    fn scan(
        &self,
        r: &(impl Reader + ?Sized),
        prefix: &[u8],
        q: &ViewQuery,
        skip: &mut u64,
        f: &mut dyn FnMut(JValue, String, JValue) -> bool,
    ) -> Result<(), Error> {
        let (lo, hi) = self.bounds(prefix, q);
        let mut err = None;
        r.scan(
            ROWS,
            lo.as_ref().map(Vec::as_slice),
            hi.as_ref().map(Vec::as_slice),
            q.descending,
            // skipped rows are not decoded
            &mut |_, v| {
                if *skip > 0 {
                    *skip -= 1;
                    return true;
                }
                match decode_row(v) {
                    Ok((k, id, val)) => f(k, id, val),
                    Err(e) => {
                        err = Some(e);
                        false
                    }
                }
            },
        )?;
        err.map_or(Ok(()), Err)
    }

    /// Runs a query on a view.
    pub fn query(&self, db: &Database, view: &str, q: &ViewQuery) -> Result<ViewResult, Error> {
        let (vi, def) = self
            .view(view)
            .ok_or_else(|| Error::NotFound(format!("missing_named_view: {view}")))?;
        let reduce = match (q.reduce, &def.reduce) {
            (Some(true), None) => return Err(Error::BadRequest("Reduce is invalid for map-only views.".into())),
            (Some(false), _) | (None, None) => None,
            (_, Some(r)) => Some(r.clone()),
        };
        // couch_mrview_util:validate_args/1: keys go alone, and with a reduce only grouped
        if let Some(keys) = &q.keys {
            let alone = match (keys.as_slice(), &q.start_key, &q.end_key) {
                (_, None, None) | ([], _, _) => true,
                ([k], Some(a), Some(b)) => a == k && b == k,
                _ => false,
            };
            if !alone {
                return Err(Error::BadRequest(
                    "`keys` is incompatible with `key`, `start_key` and `end_key`".into(),
                ));
            }
            if reduce.is_some() && !q.group {
                return Err(Error::BadRequest(
                    "Multi-key fetches for reduce views must use `group=true`".into(),
                ));
            }
        }
        // a range that is upside down for its direction
        if let (None, Some(sk), Some(ek)) = (&q.keys, &q.start_key, &q.end_key) {
            let o = lounge_collate::compare_with(sk, ek, def.collation).then_with(|| {
                match (&q.start_docid, &q.end_docid) {
                    (Some(a), Some(b)) => a.cmp(b),
                    _ => std::cmp::Ordering::Equal,
                }
            });
            if (!q.descending && o.is_gt()) || (q.descending && o.is_lt()) {
                return Err(Error::BadRequest(
                    "No rows can match your key range, reverse your start_key and end_key or set descending=true"
                        .into(),
                ));
            }
        }
        if reduce.is_some() && q.include_docs {
            return Err(Error::BadRequest("`include_docs` is invalid for reduce".into()));
        }
        // grouping needs a reduce that runs (a map view, or reduce=false, cannot group)
        if reduce.is_none() && (q.group || q.group_level.is_some()) {
            return Err(Error::BadRequest("Invalid use of grouping on a map view.".into()));
        }
        let seq = match q.update {
            Update::True => self.update(db)?,
            Update::False | Update::Lazy => self.meta(db)?.seq,
        };
        let prefix = {
            let mut p = self.sig.to_vec();
            p.extend_from_slice(&(vi as u16).to_be_bytes());
            p
        };
        let r = self.file(db)?.read()?;
        // one range, or one per key
        // one range per key, in the keys' order (reversed when descending); the doc id
        // bounds apply within each key
        let ranges: Vec<ViewQuery> = match &q.keys {
            Some(keys) => {
                let mut list: Vec<ViewQuery> = keys
                    .iter()
                    .map(|k| ViewQuery {
                        start_key: Some(k.clone()),
                        end_key: Some(k.clone()),
                        inclusive_end: true,
                        keys: None,
                        ..q.clone()
                    })
                    .collect();
                if q.descending {
                    list.reverse();
                }
                list
            }
            None => vec![q.clone()],
        };
        let out = match reduce {
            None => {
                let mut rows = Vec::new();
                let limit = q.limit.unwrap_or(u64::MAX);
                // with a filter, skip counts the rows that match
                let (mut skip, mut matched_skip) = match q.filter {
                    Some(_) => (0, q.skip),
                    None => (q.skip, 0),
                };
                let mut resume_left = q.filter.as_ref().and_then(|f| f.resume.as_ref()).map_or(0, |r| r.2);
                let mut failed = None;
                for rq in &ranges {
                    if rows.len() as u64 >= limit {
                        break;
                    }
                    self.scan(&r, &prefix, rq, &mut skip, &mut |key, id, value| {
                        let mut doc = None;
                        if let Some(f) = &q.filter {
                            if f.needs_doc {
                                let row = Row {
                                    id: id.clone(),
                                    key: key.clone(),
                                    value: value.clone(),
                                    doc: None,
                                };
                                match linked_doc(db, &row, q) {
                                    Ok(d) => doc = Some(d),
                                    Err(e) => {
                                        failed = Some(e);
                                        return false;
                                    }
                                }
                            }
                            if !f.selector.matches(&f.row_json(&id, &key, &value, doc.as_ref())) {
                                return true;
                            }
                            if resume_left > 0 {
                                if let Some((rk, rid, _)) = &f.resume {
                                    if *rid == id && compare_with(rk, &key, def.collation).is_eq() {
                                        resume_left -= 1;
                                        return true;
                                    }
                                }
                            }
                            if matched_skip > 0 {
                                matched_skip -= 1;
                                return true;
                            }
                        }
                        rows.push(Row { id, key, value, doc });
                        (rows.len() as u64) < limit
                    })?;
                    if let Some(e) = failed.take() {
                        return Err(e);
                    }
                }
                let meta = self.read_meta(&r)?;
                let total_rows = meta.counts.get(vi).copied().unwrap_or(0);
                let offset = if q.keys.is_some() {
                    0
                } else {
                    self.offset(&r, &prefix, q)? + q.skip
                }
                .min(total_rows);
                drop(r);
                if q.include_docs {
                    for row in rows.iter_mut().filter(|r| r.doc.is_none()) {
                        row.doc = Some(linked_doc(db, row, q)?);
                    }
                } else {
                    // read only to match
                    for row in &mut rows {
                        row.doc = None;
                    }
                }
                ViewResult::Map {
                    total_rows,
                    offset,
                    rows,
                    update_seq: seq,
                }
            }
            Some(red) => {
                // the same query on an unchanged index has the same answer
                let meta = self.read_meta(&r)?;
                let fingerprint = format!(
                    "{vi}|{:?}|{:?}|{:?}|{:?}|{:?}|{}|{}|{}|{:?}|{}|{:?}|{:?}|{}",
                    q.keys,
                    q.start_key,
                    q.start_docid,
                    q.end_key,
                    q.end_docid,
                    q.inclusive_end,
                    q.descending,
                    q.skip,
                    q.limit,
                    q.group,
                    q.group_level,
                    q.raw_bounds,
                    q.unfinalized
                );
                let cache_key = (db.instance(), self.sig);
                if let Some(rows) = reduce_cache_get(&cache_key, &meta, &fingerprint) {
                    drop(r);
                    if q.update == Update::Lazy {
                        let _ = self.update(db);
                    }
                    return Ok(ViewResult::Reduce { rows, update_seq: seq });
                }
                let level = if q.group {
                    None
                } else {
                    Some(q.group_level.unwrap_or(0))
                };
                let mut groups: Vec<(JValue, Vec<JValue>, Vec<JValue>)> = Vec::new();
                let collation = def.collation;
                for rq in &ranges {
                    // groups never span two keys of `keys`
                    let range_start = groups.len();
                    self.scan(&r, &prefix, rq, &mut 0, &mut |key, id, value| {
                        let gk = group_key(&key, level);
                        // a JavaScript reduce gets [key, doc id] pairs, as from CouchDB
                        let pair = JValue::Array(vec![key, JValue::Str(id.into())]);
                        let same = groups.len() > range_start
                            && groups
                                .last()
                                .is_some_and(|(k, _, _)| compare_with(k, &gk, collation).is_eq());
                        if same {
                            let (_, ks, vs) = groups.last_mut().expect("non-empty");
                            ks.push(pair);
                            vs.push(value);
                        } else {
                            groups.push((gk, vec![pair], vec![value]));
                        }
                        true
                    })?;
                }
                drop(r);
                let mut js = None;
                let mut rows = Vec::new();
                for (k, ks, vs) in groups
                    .into_iter()
                    .skip(q.skip as usize)
                    .take(q.limit.unwrap_or(u64::MAX) as usize)
                {
                    rows.push((k, reduce_with(&red, &mut js, self, &ks, &vs, !q.unfinalized)?));
                }
                reduce_cache_put(cache_key, &meta, fingerprint, &rows);
                ViewResult::Reduce { rows, update_seq: seq }
            }
        };
        if q.update == Update::Lazy {
            // after the answer: bring the index up to date for the next query
            let _ = self.update(db);
        }
        Ok(out)
    }

    /// Rows before the query's range, in its order (CouchDB's offset), from the count
    /// blocks.
    fn offset(&self, r: &(impl Reader + ?Sized), prefix: &[u8], q: &ViewQuery) -> Result<u64, Error> {
        if q.start_key.is_none() {
            return Ok(0);
        }
        let (lo, hi) = self.bounds(prefix, q);
        let rank =
            |k: &[u8], inclusive: bool| -> Result<u64, Error> { Ok(crate::index::rank(r, k, inclusive)?.unwrap_or(0)) };
        Ok(if q.descending {
            // the rows above the range's top
            let total = self.read_meta(r)?.counts.get(vi_of(prefix)).copied().unwrap_or(0);
            match &hi {
                Bound::Unbounded => 0,
                Bound::Included(k) => total.saturating_sub(rank(k, true)?),
                Bound::Excluded(k) => total.saturating_sub(rank(k, false)?),
            }
        } else {
            // the rows below the range's bottom
            match &lo {
                Bound::Unbounded => 0,
                Bound::Included(k) => rank(k, false)?,
                Bound::Excluded(k) => rank(k, true)?,
            }
        })
    }
}

fn vi_of(prefix: &[u8]) -> usize {
    u16::from_be_bytes([prefix[16], prefix[17]]) as usize
}

fn group_key(key: &JValue, level: Option<u64>) -> JValue {
    match level {
        None => key.clone(),
        Some(0) => JValue::Null,
        Some(n) => match key {
            JValue::Array(a) => JValue::Array(a.iter().take(n as usize).cloned().collect()),
            k => k.clone(),
        },
    }
}

/// `include_docs`: the row's document, or the one its value links to (`{"_id": ...}`).
fn linked_doc(db: &Database, row: &Row, q: &ViewQuery) -> Result<JValue, Error> {
    let (id, rev) = match &row.value {
        // {"_id": ...} links another document; a "_rev" (with or without "_id") picks the revision
        JValue::Object(o) if o.contains_key("_id") || o.contains_key("_rev") => (
            o.get("_id")
                .and_then(JValue::as_str)
                .map_or_else(|| row.id.clone(), String::from),
            o.get("_rev").and_then(JValue::as_str).and_then(|r| Rev::parse(r).ok()),
        ),
        _ => (row.id.clone(), None),
    };
    match db.open_doc(
        &id,
        &OpenOptions {
            rev,
            conflicts: q.conflicts,
            attachments: q.attachments,
            att_encoding_info: q.att_encoding_info,
            times: q.times,
            max_inline: q.max_inline,
            ..Default::default()
        },
    ) {
        Ok(d) => Ok(JValue::Object(d)),
        Err(lounge_db::Error::NotFound(_)) => Ok(JValue::Null),
        Err(e) => Err(e.into()),
    }
}

/// A map query's result as JSON.
pub fn result_json(r: &ViewResult, with_seq: bool) -> JValue {
    let mut o = Object::new();
    match r {
        ViewResult::Map {
            total_rows,
            offset,
            rows,
            update_seq,
        } => {
            o.insert("total_rows".into(), JValue::Int(*total_rows as i64));
            o.insert("offset".into(), JValue::Int(*offset as i64));
            if with_seq {
                o.insert("update_seq".into(), JValue::Int(*update_seq as i64));
            }
            let list = rows
                .iter()
                .map(|row| {
                    let mut m = Object::new();
                    m.insert("id".into(), JValue::Str(row.id.as_str().into()));
                    m.insert("key".into(), row.key.clone());
                    m.insert("value".into(), row.value.clone());
                    if let Some(d) = &row.doc {
                        m.insert("doc".into(), d.clone());
                    }
                    JValue::Object(m)
                })
                .collect();
            o.insert("rows".into(), JValue::Array(list));
        }
        ViewResult::Reduce { rows, update_seq } => {
            if with_seq {
                o.insert("update_seq".into(), JValue::Int(*update_seq as i64));
            }
            let list = rows
                .iter()
                .map(|(k, v)| {
                    let mut m = Object::new();
                    m.insert("key".into(), k.clone());
                    match v.as_object().and_then(|o| o.get(crate::index::OVERFLOW)) {
                        Some(reason) => {
                            m.insert("error".into(), JValue::Str("reduce_overflow_error".into()));
                            m.insert("reason".into(), reason.clone());
                        }
                        None => {
                            m.insert("value".into(), v.clone());
                        }
                    }
                    JValue::Object(m)
                })
                .collect();
            o.insert("rows".into(), JValue::Array(list));
        }
    }
    JValue::Object(o)
}

/// [`result_json`] written as JSON text without building it, `update_seq` (when given)
/// shown as the text it is.
pub fn write_result_json(r: &ViewResult, update_seq: Option<&str>, out: &mut Vec<u8>) {
    use lounge_jvalue::write_json_str;
    let seq = |out: &mut Vec<u8>| {
        if let Some(q) = update_seq {
            out.extend_from_slice(b"\"update_seq\":");
            write_json_str(q, out);
            out.push(b',');
        }
    };
    match r {
        ViewResult::Map {
            total_rows,
            offset,
            rows,
            ..
        } => {
            out.extend_from_slice(format!("{{\"total_rows\":{total_rows},\"offset\":{offset},").as_bytes());
            seq(out);
            out.extend_from_slice(b"\"rows\":[");
            for (i, row) in rows.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                out.extend_from_slice(b"{\"id\":");
                write_json_str(&row.id, out);
                out.extend_from_slice(b",\"key\":");
                row.key.write_json(out);
                out.extend_from_slice(b",\"value\":");
                row.value.write_json(out);
                if let Some(d) = &row.doc {
                    out.extend_from_slice(b",\"doc\":");
                    d.write_json(out);
                }
                out.push(b'}');
            }
        }
        ViewResult::Reduce { rows, .. } => {
            out.push(b'{');
            seq(out);
            out.extend_from_slice(b"\"rows\":[");
            for (i, (k, v)) in rows.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                out.extend_from_slice(b"{\"key\":");
                k.write_json(out);
                match v.as_object().and_then(|o| o.get(crate::index::OVERFLOW)) {
                    Some(reason) => {
                        out.extend_from_slice(b",\"error\":\"reduce_overflow_error\",\"reason\":");
                        reason.write_json(out);
                    }
                    None => {
                        out.extend_from_slice(b",\"value\":");
                        v.write_json(out);
                    }
                }
                out.push(b'}');
            }
        }
    }
    out.extend_from_slice(b"]}");
}

/// Reduce results by (database, index signature), valid while the index stays at the same
/// sequence and purge sequence; by query.
struct CachedReduces {
    seq: u64,
    purge_seq: u64,
    by_query: HashMap<String, Vec<(JValue, JValue)>>,
}

type ReduceCache = Mutex<HashMap<(u64, [u8; 16]), CachedReduces>>;

fn reduce_cache() -> &'static ReduceCache {
    static C: OnceLock<ReduceCache> = OnceLock::new();
    C.get_or_init(|| Mutex::new(HashMap::new()))
}

fn reduce_cache_get(key: &(u64, [u8; 16]), meta: &Meta, q: &str) -> Option<Vec<(JValue, JValue)>> {
    let c = reduce_cache().lock().unwrap_or_else(|e| e.into_inner());
    let e = c.get(key)?;
    if e.seq != meta.seq || e.purge_seq != meta.purge_seq {
        return None;
    }
    e.by_query.get(q).cloned()
}

fn reduce_cache_put(key: (u64, [u8; 16]), meta: &Meta, q: String, rows: &[(JValue, JValue)]) {
    // only small answers are worth keeping
    if rows.len() > 10_000 {
        return;
    }
    let mut c = reduce_cache().lock().unwrap_or_else(|e| e.into_inner());
    if c.len() > 1000 {
        c.clear();
    }
    let e = c.entry(key).or_insert_with(|| CachedReduces {
        seq: meta.seq,
        purge_seq: meta.purge_seq,
        by_query: HashMap::new(),
    });
    if e.seq != meta.seq || e.purge_seq != meta.purge_seq {
        *e = CachedReduces {
            seq: meta.seq,
            purge_seq: meta.purge_seq,
            by_query: HashMap::new(),
        };
    }
    if e.by_query.len() > 256 {
        e.by_query.clear();
    }
    e.by_query.insert(q, rows.to_vec());
}

#[cfg(test)]
mod tests {
    use super::*;

    fn j(t: &str) -> JValue {
        serde_json::from_str::<JValue>(t).unwrap()
    }

    #[test]
    fn results_written_directly_match_their_values() {
        let row = |id: &str, k: &str, v: &str, doc: Option<&str>| Row {
            id: id.into(),
            key: j(k),
            value: j(v),
            doc: doc.map(j),
        };
        let mut overflow = Object::new();
        overflow.insert(crate::index::OVERFLOW.into(), j(r#""too big""#));
        let results = [
            ViewResult::Map {
                total_rows: 3,
                offset: 1,
                rows: vec![
                    row("a\"b", r#"[1,"x"]"#, "null", None),
                    row("c", "{\"k\":2.5}", "\"v\"", Some(r#"{"_id":"c"}"#)),
                    row("d", "1", "1", Some("null")),
                ],
                update_seq: 7,
            },
            ViewResult::Map {
                total_rows: 0,
                offset: 0,
                rows: vec![],
                update_seq: 0,
            },
            ViewResult::Reduce {
                rows: vec![(j("null"), j("3")), (j("[\"a\"]"), JValue::Object(overflow))],
                update_seq: 9,
            },
            ViewResult::Reduce {
                rows: vec![],
                update_seq: 0,
            },
        ];
        for r in &results {
            for seq in [None, Some("9-abc")] {
                let mut built = result_json(r, seq.is_some());
                if let (Some(q), JValue::Object(o)) = (seq, &mut built) {
                    o.insert("update_seq".into(), JValue::Str(q.into()));
                }
                let mut out = Vec::new();
                write_result_json(r, seq, &mut out);
                assert_eq!(String::from_utf8(out).unwrap(), built.to_json_string());
            }
        }
    }
}
