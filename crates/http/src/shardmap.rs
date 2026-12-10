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
}

fn internal(e: impl std::fmt::Display) -> ApiError {
    ApiError::new(500, "internal_server_error", e.to_string())
}

impl Couch {
    /// The shard map's database (opened on first use); `None` in memory.
    fn dbs_db(&self) -> Result<Option<&Database>, ApiError> {
        let Some(dir) = &self.config.data_dir else {
            return Ok(None);
        };
        if let Some(d) = self.shard_dbs.get() {
            return Ok(Some(d));
        }
        let d = Database::open(DBS, dir.join(format!("{DBS}.redb")))?;
        Ok(Some(self.shard_dbs.get_or_init(|| d)))
    }

    /// The shards of a database of several, if it is one.
    pub(crate) fn shard_map(&self, name: &str) -> Result<Option<ShardMap>, ApiError> {
        let Some(d) = self.dbs_db()? else { return Ok(None) };
        let doc = match d.get_doc(name, None) {
            Ok(doc) => doc,
            Err(lounge_db::Error::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let q = doc
            .body
            .get("by_range")
            .and_then(JValue::as_object)
            .map_or(0, |o| o.len());
        let suffix = doc
            .body
            .get("shard_suffix")
            .and_then(JValue::as_str)
            .unwrap_or_default()
            .to_string();
        Ok((q > 0).then_some(ShardMap { q, suffix }))
    }

    /// Records a new database of several shards.
    pub(crate) fn put_shard_map(&self, name: &str, map: &ShardMap) -> Result<(), ApiError> {
        let Some(d) = self.dbs_db()? else { return Ok(()) };
        let node = JValue::Str(self.config.node_name.as_str().into());
        let mut by_range = Object::new();
        let mut ranges = Vec::new();
        for r in lounge_fabric::ranges(map.q) {
            let n = lounge_fabric::range_name(r);
            by_range.insert(n.as_str().into(), JValue::Array(vec![node.clone()]));
            ranges.push(JValue::Str(n.into()));
        }
        let mut by_node = Object::new();
        by_node.insert(self.config.node_name.as_str().into(), JValue::Array(ranges));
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

    /// The files of a database's shards, in range order.
    pub(crate) fn shard_paths(&self, name: &str, map: &ShardMap) -> Option<Vec<PathBuf>> {
        let dir = self.config.data_dir.as_ref()?;
        let file = crate::couch::file_name(name);
        let stem = file.strip_suffix(".redb").unwrap_or(&file);
        Some(
            lounge_fabric::ranges(map.q)
                .into_iter()
                .map(|r| {
                    dir.join("shards")
                        .join(lounge_fabric::range_name(r))
                        .join(format!("{stem}{}.redb", map.suffix))
                })
                .collect(),
        )
    }

    /// Opens (or creates) the shards of a database.
    pub(crate) fn open_shards(&self, name: &str, map: &ShardMap) -> Result<lounge_fabric::Db, ApiError> {
        let shards = match self.shard_paths(name, map) {
            Some(paths) => paths
                .iter()
                .map(|p| {
                    if let Some(dir) = p.parent() {
                        std::fs::create_dir_all(dir).map_err(internal)?;
                    }
                    Database::open(name, p).map_err(ApiError::from)
                })
                .collect::<Result<Vec<_>, _>>()?,
            None => (0..map.q)
                .map(|_| Database::in_memory(name).map_err(ApiError::from))
                .collect::<Result<Vec<_>, _>>()?,
        };
        Ok(lounge_fabric::Db::sharded(name, shards)?)
    }

    /// Removes a database's shard files (and their indexes).
    pub(crate) fn remove_shards(&self, name: &str, map: &ShardMap) -> Result<(), ApiError> {
        for p in self.shard_paths(name, map).unwrap_or_default() {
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
