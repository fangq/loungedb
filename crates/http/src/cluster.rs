//! Several nodes (docs/clustering.md, step 2: each shard on one node).
//!
//! - **Membership** is static: `[cluster] nodes = n1@host=http://host:5984, n2@...` on every
//!   node (this node among them, by its `[couchdb] node_name`), and a shared
//!   `[cluster] secret`.
//! - **Placement**: a new database's ranges go to the nodes in turn (sorted by name); the
//!   shard map (`_dbs`, [`crate::shardmap`]) is sent to every node, which makes its own shard
//!   files. Deleting a database deletes it on every node.
//! - **Shard calls** go to `POST /_cluster/rpc/<op>`: BJData both ways, the body signed with
//!   HMAC-SHA256 of the secret (`X-Lounge-Cluster`). The node answers with the shard it holds
//!   (`lounge_fabric::remote::serve`, `lounge_views::remote::serve`), as the database's
//!   handle on this node has it open, and wakes the database's feeds after a write.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue};
use axum::response::Response;
use hmac::{Hmac, Mac};
use lounge_db::Error;
use lounge_fabric::wire;
use lounge_jvalue::JValue;
use sha2::Sha256;

use crate::couch::Couch;
use crate::shardmap::ShardMap;
use crate::util::ApiError;

/// The header with a call's signature.
const SIGNATURE: &str = "x-lounge-cluster";

/// How long a node may take to answer one call.
const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

fn sign(secret: &str, op: &str, body: &[u8]) -> String {
    let mut m = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC takes any key");
    m.update(op.as_bytes());
    m.update(b"\0");
    m.update(body);
    m.finalize().into_bytes().iter().map(|b| format!("{b:02x}")).collect()
}

/// Calls to one node over HTTP.
pub struct HttpRpc {
    url: String,
    secret: String,
    client: reqwest::blocking::Client,
}

impl lounge_fabric::Rpc for HttpRpc {
    fn call(&self, op: &str, args: JValue) -> Result<JValue, Error> {
        let body = wire::encode(&args)?;
        let sig = sign(&self.secret, op, &body);
        let resp = self
            .client
            .post(format!("{}/_cluster/rpc/{op}", self.url.trim_end_matches('/')))
            .header(SIGNATURE, sig)
            .header("content-type", "application/bjdata")
            .body(body)
            .send()
            .map_err(|e| Error::Unavailable(format!("{}: {e}", self.url)))?;
        let status = resp.status();
        let bytes = resp
            .bytes()
            .map_err(|e| Error::Unavailable(format!("{}: {e}", self.url)))?;
        let v = wire::decode(&bytes).map_err(|_| {
            Error::Unavailable(format!(
                "{} answered {status}: {}",
                self.url,
                String::from_utf8_lossy(&bytes)
            ))
        })?;
        match v.get("ok") {
            Some(x) => Ok(x.clone()),
            None => Err(wire::error_of(&v)),
        }
    }
}

impl Couch {
    /// `[cluster] nodes`: `(name, url)`, sorted by name; empty on a node of its own.
    pub(crate) fn cluster_nodes(&self) -> Vec<(String, String)> {
        let text = crate::node::setting(self, "cluster", "nodes").unwrap_or_default();
        let mut out: Vec<(String, String)> = text
            .split(',')
            .filter_map(|e| {
                let (n, u) = e.split_once('=')?;
                Some((n.trim().to_string(), u.trim().to_string()))
            })
            .filter(|(n, u)| !n.is_empty() && !u.is_empty())
            .collect();
        out.sort();
        out.dedup_by(|a, b| a.0 == b.0);
        out
    }

    fn cluster_secret(&self) -> Option<String> {
        crate::node::setting(self, "cluster", "secret").filter(|s| !s.is_empty())
    }

    /// The nodes of the `n` copies of each range of a new database of `q` shards: range `i`
    /// on nodes `i`, `i + 1`, ... (by name, around).
    pub(crate) fn placement(&self, q: usize, n: usize) -> Vec<Vec<String>> {
        let mut nodes: Vec<String> = self.cluster_nodes().into_iter().map(|(n, _)| n).collect();
        if nodes.is_empty() {
            nodes.push(self.config.node_name.clone());
        }
        let n = n.clamp(1, nodes.len());
        (0..q)
            .map(|i| (0..n).map(|k| nodes[(i + k) % nodes.len()].clone()).collect())
            .collect()
    }

    /// The client of a node.
    pub(crate) fn rpc_for(&self, node: &str) -> Result<Arc<dyn lounge_fabric::Rpc>, ApiError> {
        let mut m = self.rpcs.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(r) = m.get(node) {
            return Ok(r.clone());
        }
        let url = self
            .cluster_nodes()
            .into_iter()
            .find(|(n, _)| n == node)
            .map(|(_, u)| u)
            .ok_or_else(|| ApiError::new(503, "unavailable", format!("no node {node} in [cluster] nodes")))?;
        let secret = self
            .cluster_secret()
            .ok_or_else(|| ApiError::new(500, "internal_server_error", "[cluster] secret is not set"))?;
        // built on a thread of its own: a blocking client may not be made on the runtime's
        let client = std::thread::spawn(|| reqwest::blocking::Client::builder().timeout(TIMEOUT).build())
            .join()
            .map_err(|_| ApiError::new(500, "internal_server_error", "no HTTP client"))?
            .map_err(|e| ApiError::new(500, "internal_server_error", e.to_string()))?;
        let r: Arc<dyn lounge_fabric::Rpc> = Arc::new(HttpRpc { url, secret, client });
        m.insert(node.to_string(), r.clone());
        Ok(r)
    }

    /// The other nodes.
    fn peers(&self) -> Vec<String> {
        self.cluster_nodes()
            .into_iter()
            .map(|(n, _)| n)
            .filter(|n| *n != self.config.node_name)
            .collect()
    }

    /// Tells every other node of a new database (they make their shards of it).
    pub(crate) fn announce_db(&self, name: &str, map: &ShardMap) -> Result<(), ApiError> {
        let args = wire::obj(vec![
            ("db", wire::s(name)),
            ("q", wire::u(map.q as u64)),
            ("suffix", wire::s(&map.suffix)),
            (
                "placement",
                JValue::Array(
                    map.placement
                        .iter()
                        .map(|c| JValue::Array(c.iter().map(|n| wire::s(n)).collect()))
                        .collect(),
                ),
            ),
        ]);
        for node in self.peers() {
            // a node that is gone learns of it from the shard map when it is back
            match self.rpc_for(&node)?.call("cluster_create_db", args.clone()) {
                Ok(_) | Err(Error::Unavailable(_)) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    /// Tells every other node a database is gone.
    pub(crate) fn announce_delete(&self, name: &str) -> Result<(), ApiError> {
        for node in self.peers() {
            match self
                .rpc_for(&node)?
                .call("cluster_delete_db", wire::obj(vec![("db", wire::s(name))]))
            {
                Ok(_) | Err(Error::Unavailable(_)) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
}

fn reply(v: Result<JValue, Error>) -> Response {
    let body = match v {
        Ok(v) => wire::obj(vec![("ok", v)]),
        Err(e) => wire::error(&e),
    };
    let bytes = wire::encode(&body).unwrap_or_else(|e| wire::encode(&wire::error(&e)).expect("an error encodes"));
    let mut r = Response::new(Body::from(bytes));
    r.headers_mut()
        .insert("content-type", HeaderValue::from_static("application/bjdata"));
    r
}

/// `POST /_cluster/rpc/<op>`: a call from another node.
pub async fn rpc(couch: Arc<Couch>, op: String, headers: &HeaderMap, body: axum::body::Bytes) -> Response {
    let Some(secret) = couch.cluster_secret() else {
        return reply(Err(Error::Forbidden("this node is in no cluster".into())));
    };
    let given = headers.get(SIGNATURE).and_then(|v| v.to_str().ok()).unwrap_or_default();
    // constant-time, as the MAC check does
    let mut m = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC takes any key");
    m.update(op.as_bytes());
    m.update(b"\0");
    m.update(&body);
    let given_bytes: Option<Vec<u8>> = (0..given.len())
        .step_by(2)
        .map(|i| given.get(i..i + 2).and_then(|h| u8::from_str_radix(h, 16).ok()))
        .collect();
    if given_bytes.is_none_or(|g| m.verify_slice(&g).is_err()) {
        return reply(Err(Error::Unauthorized(
            "a cluster call without the cluster's signature".into(),
        )));
    }
    let r = tokio::task::spawn_blocking(move || serve(&couch, &op, &body))
        .await
        .unwrap_or_else(|e| Err(Error::Corrupt(e.to_string())));
    reply(r)
}

/// Writes: the database's feeds on this node are woken after them.
fn is_write(op: &str) -> bool {
    matches!(
        op,
        "update_docs" | "purge" | "put_local" | "set_security" | "set_revs_limit" | "put_payload"
    )
}

fn serve(couch: &Couch, op: &str, body: &[u8]) -> Result<JValue, Error> {
    let a = wire::decode(body)?;
    let to_db = |e: ApiError| Error::from_parts(&e.error, &e.reason);
    match op {
        "cluster_create_db" => {
            let name = wire::get_str(&a, "db")?;
            let map = ShardMap {
                q: wire::get_u64(&a, "q")? as usize,
                suffix: wire::get_str(&a, "suffix")?,
                placement: wire::get_list(&a, "placement")?
                    .iter()
                    .map(|c| {
                        c.as_array()
                            .unwrap_or_default()
                            .iter()
                            .map(|n| n.as_str().unwrap_or_default().to_string())
                            .collect()
                    })
                    .collect(),
            };
            couch.adopt_db(&name, &map).map_err(to_db)?;
            return Ok(JValue::Null);
        }
        "cluster_delete_db" => {
            let name = wire::get_str(&a, "db")?;
            return match couch.delete_db_here(&name) {
                Ok(()) => Ok(JValue::Null),
                Err(e) if e.status == 404 => Ok(JValue::Null),
                Err(e) => Err(to_db(e)),
            };
        }
        _ => {}
    }
    let name = wire::get_str(&a, "db")?;
    let range = wire::get_str(&a, "range")?;
    // the shard map itself, which internal replication keeps the same on every node
    if name == crate::shardmap::DBS {
        let d = couch
            .dbs_db()
            .map_err(to_db)?
            .ok_or_else(|| Error::Unavailable("this node keeps no shard map".into()))?;
        return lounge_fabric::remote::serve(d, op, &a, &crate::access::validator_of);
    }
    let h = couch.get_db(&name).map_err(to_db)?;
    let i =
        h.db.shard_ranges()
            .iter()
            .position(|r| lounge_fabric::range_name(*r) == range)
            .ok_or_else(|| Error::NotFound("missing"))?;
    let d =
        h.db.local_copy(i)
            .ok_or_else(|| Error::Unavailable(format!("shard {range} of {name} is not on this node")))?;
    if op == "update_docs" {
        // this node's [attachments] settings for the shards it holds
        d.set_att_compression(lounge_db::AttCompression::from_settings(
            crate::node::setting(couch, "attachments", "compression_level").as_deref(),
            crate::node::setting(couch, "attachments", "compressible_types").as_deref(),
        ));
    }
    let out = if op.starts_with("view_") {
        lounge_views::remote::serve(d, op, &a)
    } else {
        lounge_fabric::remote::serve(d, op, &a, &crate::access::validator_of)
    }?;
    if is_write(op) {
        h.notifier.poke();
        couch.db_event("updated", &name);
    }
    Ok(out)
}

/// How often each node pushes its copies to the others (`[cluster] sync_interval_ms`).
const SYNC_INTERVAL: std::time::Duration = std::time::Duration::from_secs(2);

impl Couch {
    /// One round of internal replication: every copy this node holds, pushed to the range's
    /// other copies from the checkpoint of the last round. A node that does not answer is
    /// tried again next round. Answers the revisions sent.
    pub fn sync_round(&self) -> u64 {
        let mut sent = 0;
        // the shard map first: a node that missed a database's making or deletion learns of
        // it (deletions travel as the map's deleted documents)
        if let Ok(Some(mine)) = self.dbs_shard() {
            for node in self.peers() {
                let Ok(rpc) = self.rpc_for(&node) else { continue };
                let other = lounge_fabric::Shard::Remote(lounge_fabric::Remote {
                    db: crate::shardmap::DBS.into(),
                    range: crate::shardmap::DBS.into(),
                    node: node.clone(),
                    rpc,
                });
                let since = lounge_fabric::sync::checkpoint(mine, &node);
                if let Ok(done) = lounge_fabric::sync::sync(mine, &other, since) {
                    sent += done.sent;
                    if done.seq != since {
                        let _ = lounge_fabric::sync::save_checkpoint(mine, &node, done.seq);
                    }
                }
            }
            self.reconcile_shards();
        }
        for name in self.sharded_names().unwrap_or_default() {
            let Ok(h) = self.get_db(&name) else { continue };
            for range in h.db.shards() {
                let copies = range.copies();
                let Some(mine) = copies.iter().find(|c| c.local().is_some()) else {
                    continue;
                };
                for other in copies {
                    let Some(r) = other.remote() else { continue };
                    let since = lounge_fabric::sync::checkpoint(mine, &r.node);
                    match lounge_fabric::sync::sync(mine, other, since) {
                        Ok(done) => {
                            sent += done.sent;
                            if done.seq != since {
                                let _ = lounge_fabric::sync::save_checkpoint(mine, &r.node, done.seq);
                            }
                        }
                        Err(_) => continue,
                    }
                }
            }
        }
        sent
    }
}

impl Couch {
    /// After the shard map changed through another node: databases it no longer has are
    /// closed here, and shard files no database of the map uses are removed (a database
    /// made through another node gets its files here when first opened).
    fn reconcile_shards(&self) {
        // all of it under the lock of the open databases: making a database (here or for
        // another node) holds it from its first file to its map entry
        let mut dbs = self.lock();
        let live: std::collections::HashSet<String> = self.sharded_names().unwrap_or_default().into_iter().collect();
        // open databases of several shards that are gone from the map
        let gone: Vec<String> = dbs
            .iter()
            .filter(|(n, h)| !live.contains(*n) && (h.db.q() > 1 || h.db.has_remote()))
            .map(|(n, _)| n.clone())
            .collect();
        for n in &gone {
            if let Some(h) = dbs.remove(n) {
                h.notifier.close();
                for d in h.db.local_shards() {
                    lounge_views::files::forget(d.instance(), None, false);
                }
            }
        }
        // files no live map names and no open database uses
        let Some(dir) = &self.config.data_dir else { return };
        let mut keep = std::collections::HashSet::new();
        for n in &live {
            if let Ok(Some(map)) = self.shard_map(n) {
                for (_, p) in self.shard_paths(n, &map).unwrap_or_default() {
                    keep.insert(p);
                }
            }
        }
        for h in dbs.values() {
            for d in h.db.local_shards() {
                if let Some(p) = d.path() {
                    keep.insert(p.to_path_buf());
                }
            }
        }
        if let Ok(rd) = std::fs::read_dir(dir.join("shards")) {
            for range in rd.flatten() {
                let Ok(files) = std::fs::read_dir(range.path()) else {
                    continue;
                };
                for f in files.flatten() {
                    let p = f.path();
                    if p.extension().is_some_and(|e| e == "redb") && !keep.contains(&p) {
                        lounge_views::files::forget(0, Some(&p), true);
                        let _ = std::fs::remove_file(&p);
                    }
                }
            }
        }
        drop(dbs);
        for n in &gone {
            self.db_event("deleted", n);
        }
    }
}

/// Starts internal replication on this node: a round every `[cluster] sync_interval_ms`
/// (2000), while the server runs. Nothing to do on a node of its own.
pub fn start_sync(couch: &Arc<Couch>) {
    let me = Arc::downgrade(couch);
    let _ = std::thread::Builder::new()
        .name("shard-sync".into())
        .spawn(move || loop {
            let interval = match me.upgrade() {
                Some(c) => {
                    if c.cluster_nodes().len() > 1 {
                        c.sync_round();
                    }
                    crate::node::setting(&c, "cluster", "sync_interval_ms")
                        .and_then(|v| v.parse().ok())
                        .map_or(SYNC_INTERVAL, std::time::Duration::from_millis)
                }
                None => return,
            };
            std::thread::sleep(interval);
        });
}
