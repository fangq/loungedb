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
    pub q: usize,
    /// Ends the shard file names: `.<creation seconds>`.
    pub suffix: String,
    /// The nodes holding each range's copies, in range order (all this node's on one node).
    pub placement: Vec<Vec<String>>,
}

fn internal(e: impl std::fmt::Display) -> ApiError {
    ApiError::new(500, "internal_server_error", e.to_string())
}

impl ShardMap {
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
        Ok(Some(self.shard_dbs.get_or_init(|| lounge_fabric::Shard::Local(d))))
    }

    /// The shards of a database of several, if it is one.
    pub(crate) fn shard_map(&self, name: &str) -> Result<Option<ShardMap>, ApiError> {
        let Some(d) = self.dbs_db()? else { return Ok(None) };
        let doc = match d.get_doc(name, None) {
            Ok(doc) => doc,
            Err(lounge_db::Error::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        // by_range in range order: the nodes of each range's copies
        let mut by_range: Vec<(String, Vec<String>)> = doc
            .body
            .get("by_range")
            .and_then(JValue::as_object)
            .map(|o| {
                o.iter()
                    .map(|(r, nodes)| {
                        let nodes = nodes
                            .as_array()
                            .unwrap_or_default()
                            .iter()
                            .filter_map(|n| n.as_str().map(String::from))
                            .collect();
                        (r.to_string(), nodes)
                    })
                    .collect()
            })
            .unwrap_or_default();
        by_range.sort();
        let q = by_range.len();
        let suffix = doc
            .body
            .get("shard_suffix")
            .and_then(JValue::as_str)
            .unwrap_or_default()
            .to_string();
        let placement = by_range.into_iter().map(|(_, n)| n).collect();
        Ok((q > 0).then_some(ShardMap { q, suffix, placement }))
    }

    /// Records a new database of several shards.
    pub(crate) fn put_shard_map(&self, name: &str, map: &ShardMap) -> Result<(), ApiError> {
        let Some(d) = self.dbs_db()? else { return Ok(()) };
        let mut by_range = Object::new();
        let mut by_node: std::collections::BTreeMap<String, Vec<JValue>> = Default::default();
        for (i, r) in lounge_fabric::ranges(map.q).into_iter().enumerate() {
            let n = lounge_fabric::range_name(r);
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
        // a live entry is updated; after a deleted one (a database made again under its
        // name) the document starts over, as a deleted document is made again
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
            lounge_fabric::ranges(map.q)
                .into_iter()
                .enumerate()
                .filter(|(i, _)| map.holds(*i, &self.config.node_name))
                .map(|(i, r)| {
                    (
                        i,
                        dir.join("shards")
                            .join(lounge_fabric::range_name(r))
                            .join(format!("{stem}{}.redb", map.suffix)),
                    )
                })
                .collect(),
        )
    }

    /// Opens (or creates) the shards of a database: this node's files, and the others'
    /// shards through their nodes.
    pub(crate) fn open_shards(&self, name: &str, map: &ShardMap) -> Result<lounge_fabric::Db, ApiError> {
        let mut local: std::collections::HashMap<usize, Database> = Default::default();
        match self.shard_paths(name, map) {
            Some(paths) => {
                for (i, p) in paths {
                    if let Some(dir) = p.parent() {
                        std::fs::create_dir_all(dir).map_err(internal)?;
                    }
                    local.insert(i, Database::open(name, &p)?);
                }
            }
            None => {
                for i in 0..map.q {
                    if map.holds(i, &self.config.node_name) {
                        local.insert(i, Database::in_memory(name)?);
                    }
                }
            }
        }
        // each range's copies in the map's order: this node's file, the others through theirs
        let mut copies = Vec::with_capacity(map.q);
        for (i, r) in lounge_fabric::ranges(map.q).into_iter().enumerate() {
            let mut list = Vec::new();
            for node in map.nodes_of(i, &self.config.node_name) {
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
            copies.push(list);
        }
        Ok(lounge_fabric::Db::with_copies(name, copies)?)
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
