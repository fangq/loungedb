//! Where the shards of a database of several live (docs/clustering.md, step 1: all on this
//! node).
//!
//! The shard map is the `_dbs` database (`<data>/_dbs.redb`), one document per database of
//! several shards, in CouchDB's form (`mem3_util`): `shard_suffix`, `by_range` (range → nodes),
//! `by_node` (node → ranges), `props`. A shard's file is
//! `<data>/shards/<lo>-<hi>/<db file stem><suffix>.redb`; the suffix (`.<seconds>`) keeps a
//! database made again under an old name from meeting old files. A database of one shard
//! keeps its single file `<data>/<db>.redb` and has no entry.

use std::path::PathBuf;

use lounge_db::{Database, Doc, UpdateOptions};
use lounge_jvalue::{JValue, Object};

use crate::couch::Couch;
use crate::util::ApiError;

/// The shard map's database.
pub const DBS: &str = "_dbs";

/// A database's shards.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardMap {
    /// The ranges, in order, covering the hash space (equal ones until a range is split).
    pub ranges: Vec<(u32, u32)>,
    /// Ends the shard file names: `.<creation seconds>`.
    pub suffix: String,
    /// The nodes holding each range's copies, in range order (all this node's on one node).
    pub placement: Vec<Vec<String>>,
}

fn internal(e: impl std::fmt::Display) -> ApiError {
    ApiError::new(500, "internal_server_error", e.to_string())
}

impl ShardMap {
    /// How many ranges.
    pub fn q(&self) -> usize {
        self.ranges.len()
    }

    /// The nodes of range `i`'s copies (this one when the map names none).
    pub fn nodes_of(&self, i: usize, me: &str) -> Vec<String> {
        match self.placement.get(i) {
            Some(n) if !n.is_empty() => n.clone(),
            _ => vec![me.to_string()],
        }
    }

    /// Whether this node holds a copy of range `i`.
    pub fn holds(&self, i: usize, me: &str) -> bool {
        self.nodes_of(i, me).iter().any(|n| n == me)
    }
}

impl Couch {
    /// The shard map's database (opened on first use); `None` in memory.
    pub(crate) fn dbs_db(&self) -> Result<Option<&Database>, ApiError> {
        Ok(self.dbs_shard()?.and_then(lounge_fabric::Shard::local))
    }

    /// The shard map's database as a shard (internal replication syncs it between nodes).
    pub(crate) fn dbs_shard(&self) -> Result<Option<&lounge_fabric::Shard>, ApiError> {
        let Some(dir) = &self.config.data_dir else {
            return Ok(None);
        };
        if let Some(d) = self.shard_dbs.get() {
            return Ok(Some(d));
        }
        let d = Database::open(DBS, dir.join(format!("{DBS}.redb")))?;
        Ok(Some(self.shard_dbs.get_or_init(|| lounge_fabric::Shard::from(d))))
    }

    /// The shards of a database of several, if it is one.
    pub(crate) fn shard_map(&self, name: &str) -> Result<Option<ShardMap>, ApiError> {
        let Some(d) = self.dbs_db()? else { return Ok(None) };
        let doc = match d.get_doc(name, None) {
            Ok(doc) => doc,
            Err(lounge_db::Error::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        Ok(map_of(&doc.body))
    }

    /// Records a database's shard map: a new one, or a change of an existing one's (a copy
    /// added or moved, a range split).
    pub(crate) fn put_shard_map(&self, name: &str, map: &ShardMap) -> Result<(), ApiError> {
        let Some(d) = self.dbs_db()? else { return Ok(()) };
        let mut by_range = Object::new();
        let mut by_node: std::collections::BTreeMap<String, Vec<JValue>> = Default::default();
        for (i, r) in map.ranges.iter().enumerate() {
            let n = lounge_fabric::range_name(*r);
            let nodes = map.nodes_of(i, &self.config.node_name);
            by_range.insert(
                n.as_str().into(),
                JValue::Array(nodes.iter().map(|x| JValue::Str(x.as_str().into())).collect()),
            );
            for node in nodes {
                by_node.entry(node).or_default().push(JValue::Str(n.as_str().into()));
            }
        }
        let by_node: Object = by_node.into_iter().map(|(k, v)| (k.into(), JValue::Array(v))).collect();
        let mut body = Object::new();
        body.insert("shard_suffix".into(), JValue::Str(map.suffix.as_str().into()));
        body.insert("by_range".into(), JValue::Object(by_range));
        body.insert("by_node".into(), JValue::Object(by_node));
        body.insert("props".into(), JValue::Object(Object::new()));
        put_map_doc(d, name, body)
    }
}

/// Writes a database's entry of the shard map (a new revision of a live one; a deleted one
/// starts over, as a deleted document is made again).
pub(crate) fn put_map_doc(d: &Database, name: &str, body: Object) -> Result<(), ApiError> {
    let revs = match d.doc_info(name)?.as_ref().and_then(|i| i.winner()) {
        Some((r, false)) => lounge_db::Revs {
            start: r.pos,
            ids: vec![r.id],
        },
        _ => Default::default(),
    };
    let doc = Doc {
        id: name.into(),
        revs,
        body,
        ..Default::default()
    };
    d.update_docs(vec![doc], UpdateOptions::default())?.remove(0)?;
    Ok(())
}

/// A shard map from its document (`by_range`, `shard_suffix`); `None` when its ranges do not
/// cover the hash space once.
pub(crate) fn map_of(body: &Object) -> Option<ShardMap> {
    {
        // by_range in range order: the nodes of each range's copies
        let mut by_range: Vec<((u32, u32), Vec<String>)> = body
            .get("by_range")
            .and_then(JValue::as_object)
            .map(|o| {
                o.iter()
                    .filter_map(|(r, nodes)| {
                        let nodes = nodes
                            .as_array()
                            .unwrap_or_default()
                            .iter()
                            .filter_map(|n| n.as_str().map(String::from))
                            .collect();
                        Some((lounge_fabric::parse_range(r)?, nodes))
                    })
                    .collect()
            })
            .unwrap_or_default();
        by_range.sort();
        let suffix = body
            .get("shard_suffix")
            .and_then(JValue::as_str)
            .unwrap_or_default()
            .to_string();
        let (ranges, placement): (Vec<_>, Vec<_>) = by_range.into_iter().unzip();
        lounge_fabric::covers(&ranges).then_some(ShardMap {
            ranges,
            suffix,
            placement,
        })
    }
}

impl Couch {
    /// Forgets a database of several shards.
    pub(crate) fn remove_shard_map(&self, name: &str) -> Result<(), ApiError> {
        let Some(d) = self.dbs_db()? else { return Ok(()) };
        if let Ok(cur) = d.get_doc(name, None) {
            let r = cur.rev().expect("a stored document has a revision");
            let doc = Doc {
                id: name.into(),
                revs: lounge_db::Revs {
                    start: r.pos,
                    ids: vec![r.id],
                },
                deleted: true,
                ..Default::default()
            };
            d.update_docs(vec![doc], UpdateOptions::default())?.remove(0)?;
        }
        Ok(())
    }

    /// The databases of several shards.
    pub(crate) fn sharded_names(&self) -> Result<Vec<String>, ApiError> {
        let Some(d) = self.dbs_db()? else { return Ok(Vec::new()) };
        Ok(d.all_docs(&Default::default())?
            .rows
            .into_iter()
            .map(|r| r.id)
            .collect())
    }

    /// The files of this node's shards of a database, with their range numbers.
    pub(crate) fn shard_paths(&self, name: &str, map: &ShardMap) -> Option<Vec<(usize, PathBuf)>> {
        let dir = self.config.data_dir.as_ref()?;
        let file = crate::couch::file_name(name);
        let stem = file.strip_suffix(".redb").unwrap_or(&file);
        Some(
            map.ranges
                .iter()
                .enumerate()
                .filter(|(i, _)| map.holds(*i, &self.config.node_name))
                .map(|(i, r)| (i, shard_file(dir, stem, *r, &map.suffix)))
                .collect(),
        )
    }

    /// Opens (or creates) the shards of a database: this node's files, and the others'
    /// shards through their nodes.
    pub(crate) fn open_shards(&self, name: &str, map: &ShardMap) -> Result<lounge_fabric::Db, ApiError> {
        self.open_shards_reusing(name, map, &Default::default())
    }

    /// [`Couch::open_shards`], taking the files already open in `reuse` (by path) as they
    /// are: a database opened again with a changed map (a file is opened once at a time).
    pub(crate) fn open_shards_reusing(
        &self,
        name: &str,
        map: &ShardMap,
        reuse: &std::collections::HashMap<PathBuf, std::sync::Arc<Database>>,
    ) -> Result<lounge_fabric::Db, ApiError> {
        let mut local: std::collections::HashMap<usize, std::sync::Arc<Database>> = Default::default();
        match self.shard_paths(name, map) {
            Some(paths) => {
                for (i, p) in paths {
                    if let Some(d) = reuse.get(&p) {
                        local.insert(i, d.clone());
                        continue;
                    }
                    if let Some(dir) = p.parent() {
                        std::fs::create_dir_all(dir).map_err(internal)?;
                    }
                    local.insert(i, std::sync::Arc::new(Database::open(name, &p)?));
                }
            }
            None => {
                for i in 0..map.q() {
                    if map.holds(i, &self.config.node_name) {
                        local.insert(i, std::sync::Arc::new(Database::in_memory(name)?));
                    }
                }
            }
        }
        // each range's copies in the map's order: this node's file, the others through theirs
        let mut copies = Vec::with_capacity(map.q());
        for (i, r) in map.ranges.iter().copied().enumerate() {
            let mut list = Vec::new();
            let nodes = map.nodes_of(i, &self.config.node_name);
            for node in nodes.clone() {
                if node == self.config.node_name {
                    if let Some(d) = local.remove(&i) {
                        list.push(lounge_fabric::Shard::Local(d));
                    }
                } else {
                    list.push(lounge_fabric::Shard::Remote(lounge_fabric::Remote {
                        db: name.into(),
                        range: lounge_fabric::range_name(r),
                        rpc: self.rpc_for(&node)?,
                        node,
                    }));
                }
            }
            copies.push((list, nodes));
        }
        Ok(lounge_fabric::Db::with_layout(name, map.ranges.clone(), copies)?)
    }

    /// Removes a database's shard files (and their indexes).
    pub(crate) fn remove_shards(&self, name: &str, map: &ShardMap) -> Result<(), ApiError> {
        for (_, p) in self.shard_paths(name, map).unwrap_or_default() {
            lounge_views::files::forget(0, Some(&p), true);
            match std::fs::remove_file(&p) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(internal(e)),
            }
        }
        Ok(())
    }
}

/// The file of a database's shard of a range: `<data>/shards/<lo>-<hi>/<stem><suffix>.redb`.
pub(crate) fn shard_file(dir: &std::path::Path, stem: &str, r: (u32, u32), suffix: &str) -> PathBuf {
    dir.join("shards")
        .join(lounge_fabric::range_name(r))
        .join(format!("{stem}{suffix}.redb"))
}

/// `GET /_node/{node}/_dbs`, `GET/PUT /_node/{node}/_dbs/{db}`: the shard map's documents,
/// as CouchDB's node-local `_dbs` database gives them. A `PUT` changes where a database's
/// ranges are (`by_range`; `by_node` is made from it): a copy added on a node fills from the
/// others by internal replication, and a copy dropped from a node is drained into the ones
/// left, then removed. The ranges must cover the hash space and the suffix stay as it is (a
/// database of one file gets its first map this way: its file is then drained into it).
pub(crate) fn dbs_req(couch: &Couch, rest: &[&str], req: &crate::util::Req) -> crate::util::ApiResult {
    use crate::util::{json, obj, s};
    use axum::http::Method;
    let Some(d) = couch.dbs_db()? else {
        return Err(ApiError::not_found("no shard map in memory"));
    };
    match (rest, &req.method) {
        ([], &Method::GET) => {
            let all = d.all_docs(&lounge_db::AllDocsQuery {
                include_docs: true,
                ..Default::default()
            })?;
            let rows: Vec<JValue> = all
                .rows
                .into_iter()
                .map(|r| {
                    obj(vec![
                        ("id", s(&r.id)),
                        ("doc", r.doc.map_or(JValue::Null, JValue::Object)),
                    ])
                })
                .collect();
            Ok(json(200, &obj(vec![("rows", JValue::Array(rows))])))
        }
        ([db], &Method::GET) => {
            let doc = d
                .open_doc(db, &Default::default())
                .map_err(|_| ApiError::not_found("missing"))?;
            Ok(json(200, &JValue::Object(doc)))
        }
        ([db], &Method::PUT) => {
            let body = req.json_object()?;
            let map = map_of(&body).ok_or_else(|| {
                ApiError::bad_request("`by_range` must name ranges covering the hash space once, each on a node")
            })?;
            let known: Vec<String> = couch.cluster_nodes().into_iter().map(|(n, _)| n).collect();
            for nodes in &map.placement {
                if nodes.is_empty() {
                    return Err(ApiError::bad_request("A range needs at least one node"));
                }
                for n in nodes {
                    if *n != couch.config.node_name && !known.contains(n) {
                        return Err(ApiError::bad_request(format!("Unknown node `{n}`")));
                    }
                }
            }
            let current = couch.shard_map(db)?;
            let single = couch.path_of_db(db).filter(|p| p.is_file());
            match (&current, &single) {
                (Some(cur), _) => {
                    if cur.suffix != map.suffix {
                        return Err(ApiError::bad_request("`shard_suffix` cannot change"));
                    }
                    let rev = d.doc_info(db)?.and_then(|i| i.winner()).map(|(r, _)| r.to_string());
                    if body.get("_rev").and_then(JValue::as_str) != rev.as_deref() {
                        return Err(ApiError::new(409, "conflict", "Document update conflict."));
                    }
                }
                (None, Some(_)) => {}
                (None, None) => return Err(ApiError::not_found("Database does not exist.")),
            }
            couch.put_shard_map(db, &map)?;
            if let Some(p) = single {
                // the database's one file, drained into its shards then removed
                couch
                    .retired
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(p, (db.to_string(), std::time::Instant::now()));
            }
            couch.reconcile_shards();
            let rev = d.doc_info(db)?.and_then(|i| i.winner()).map(|(r, _)| r.to_string());
            Ok(json(
                201,
                &obj(vec![
                    ("ok", JValue::Bool(true)),
                    ("id", s(*db)),
                    ("rev", rev.map_or(JValue::Null, s)),
                ]),
            ))
        }
        ([_], _) => Err(ApiError::method_not_allowed("GET,PUT")),
        ([], _) => Err(ApiError::method_not_allowed("GET")),
        _ => Err(ApiError::not_found("missing")),
    }
}

/// `GET /{db}/_shards` (`{"shards": {range: [nodes]}}`), `GET /{db}/_shards/{docid}`
/// (`{"range", "nodes"}`) and `POST /{db}/_sync_shards` (a round of internal replication now:
/// 202).
pub(crate) fn shards_req(
    couch: &Couch,
    h: &crate::couch::DbHandle,
    rest: &[&str],
    req: &crate::util::Req,
) -> crate::util::ApiResult {
    use crate::util::{json, obj, s};
    use axum::http::Method;
    let me = couch.config.node_name.clone();
    let layout: Vec<((u32, u32), Vec<String>)> = match &h.map {
        Some(m) => m
            .ranges
            .iter()
            .enumerate()
            .map(|(i, r)| (*r, m.nodes_of(i, &me)))
            .collect(),
        None => vec![((0, u32::MAX), vec![me])],
    };
    let nodes_json = |n: &[String]| JValue::Array(n.iter().map(s).collect());
    match (rest, &req.method) {
        (["_shards"], &Method::GET) => {
            let shards: Object = layout
                .iter()
                .map(|(r, n)| (lounge_fabric::range_name(*r).into(), nodes_json(n)))
                .collect();
            Ok(json(200, &obj(vec![("shards", JValue::Object(shards))])))
        }
        (["_shards", id @ ..], &Method::GET) if !id.is_empty() => {
            let (r, n) = &layout[h.db.shard_index(&id.join("/")).min(layout.len() - 1)];
            Ok(json(
                200,
                &obj(vec![
                    ("range", s(lounge_fabric::range_name(*r))),
                    ("nodes", nodes_json(n)),
                ]),
            ))
        }
        (["_sync_shards"], &Method::POST) => {
            crate::access::check_server_admin(req)?;
            if let Some(c) = couch.me.upgrade() {
                std::thread::spawn(move || {
                    if c.cluster_nodes().len() > 1 {
                        c.sync_round();
                    } else {
                        c.reconcile_shards();
                    }
                });
            }
            Ok(json(202, &obj(vec![("ok", JValue::Bool(true))])))
        }
        (["_sync_shards"], _) => Err(ApiError::method_not_allowed("POST")),
        _ => Err(ApiError::method_not_allowed("GET")),
    }
}
