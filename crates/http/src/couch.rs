//! The server state: configuration, the open databases, and database names and files.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use lounge_changes::Notifier;
use lounge_db::{Database, Doc};
use lounge_jvalue::JValue;

use crate::ApiError;

/// Server settings (CouchDB's ini sections, the parts used so far).
#[derive(Clone, Debug)]
pub struct Config {
    /// Where database files live; `None` keeps everything in memory (tests).
    pub data_dir: Option<PathBuf>,
    /// Server admins (`[admins]`). Empty: no authentication ("admin party").
    pub admins: Vec<(String, String)>,
    /// `[couchdb] max_document_size`, bytes of JSON.
    pub max_document_size: usize,
    /// `[chttpd] max_http_request_size`.
    pub max_http_request_size: usize,
    /// Log each request (method, path, status, time) to stderr.
    pub log_requests: bool,
    /// `[chttpd_auth] iterations`: pbkdf2 rounds for new `_users` passwords.
    pub iterations: u64,
    /// `[chttpd_auth] public_fields`: user document fields everyone may read.
    pub public_fields: Vec<String>,
    /// `[chttpd] require_valid_user`: refuse anonymous requests (but `/_session`, `/_up`).
    pub require_valid_user: bool,
    /// `[couchdb] default_security`: `admin_only`, or `everyone`/`admin_local` for new
    /// databases open to all.
    pub default_security: String,
    /// `[chttpd] port` and `bind_address`, as the server listens.
    pub port: u16,
    pub bind_address: String,
    /// This node's name in `/_membership` and `/_node/{name}` (`[couchdb] node_name`; CouchDB
    /// takes it from vm.args).
    pub node_name: String,
    /// Every `(section, key, value)` the ini files gave, in order: the runtime configuration
    /// starts from them (the fields above win where they say otherwise).
    pub ini: Vec<(String, String, String)>,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            data_dir: None,
            admins: Vec::new(),
            max_document_size: 8_000_000,
            max_http_request_size: 256 << 20,
            log_requests: false,
            iterations: lounge_auth::password::DEFAULT_ITERATIONS,
            public_fields: Vec::new(),
            require_valid_user: false,
            node_name: crate::node::NODE.to_string(),
            default_security: "admin_only".into(),
            port: 5984,
            bind_address: "127.0.0.1".into(),
            ini: Vec::new(),
        }
    }
}

/// An open database and its change notifier.
pub struct DbHandle {
    /// The database, of one shard or several.
    pub db: lounge_fabric::Db,
    pub notifier: Notifier,
    /// A `_compact` runs (`compact_running` in the database's info).
    pub(crate) compacting: std::sync::atomic::AtomicBool,
    /// What was read from the design documents (parsed indexes), by purpose, with the
    /// design key it was read at.
    design_cache: std::sync::Mutex<DesignCache>,
    name: String,
    couch: std::sync::Weak<Couch>,
    /// The shard map it was opened with (none for a database of one file): a change of the
    /// map makes it open again.
    pub(crate) map: Option<crate::shardmap::ShardMap>,
}

type DesignCache = std::collections::HashMap<String, (Vec<(u64, u64)>, Arc<dyn std::any::Any + Send + Sync>)>;

impl DbHandle {
    /// What `make` reads from the design documents, kept until one of them changes (made
    /// anew each time while a shard copy is on another node).
    pub(crate) fn design_read<T: std::any::Any + Send + Sync>(
        &self,
        what: &str,
        make: impl FnOnce() -> Result<T, crate::util::ApiError>,
    ) -> Result<Arc<T>, crate::util::ApiError> {
        let Some(key) = self.db.design_key() else {
            return make().map(Arc::new);
        };
        let lock = || self.design_cache.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((k, v)) = lock().get(what) {
            if *k == key {
                if let Ok(v) = v.clone().downcast::<T>() {
                    return Ok(v);
                }
            }
        }
        // read after the key: a change in between is seen by the next call
        let v = Arc::new(make()?);
        lock().insert(what.to_string(), (key, v.clone()));
        Ok(v)
    }

    /// The server this database belongs to, while it runs.
    pub(crate) fn server(&self) -> Option<Arc<Couch>> {
        self.couch.upgrade()
    }

    /// Announces a new update sequence to the database's feeds, and records the update for
    /// `/_db_updates`.
    pub fn notify(&self, seq: u64) {
        self.notifier.notify(seq);
        if let Some(c) = self.couch.upgrade() {
            c.db_event("updated", &self.name);
            c.smoosh.touch(&self.name);
            c.hooks.touch(&self.name);
        }
    }
}

/// The server.
pub struct Couch {
    pub config: Config,
    pub uuid: String,
    /// Signs session cookies (`[chttpd_auth] secret`).
    pub secret: String,
    dbs: Mutex<HashMap<String, Arc<DbHandle>>>,
    counter: AtomicU64,
    /// Passwords already checked: name -> (the stored hash checked against, sha256 of the
    /// password), so that pbkdf2 runs once per password (`couch_passwords_cache`).
    pub(crate) pw_cache: Mutex<HashMap<String, (String, [u8; 32])>>,
    pub(crate) uuid_state: crate::uuids::UuidState,
    /// Authentication failures by name, and since when (`couch_auth_lockout`).
    pub(crate) lockouts: Mutex<HashMap<String, (u32, std::time::Instant)>>,
    /// The validation functions of each database, with the design revisions they come from.
    pub(crate) vdus: Mutex<HashMap<String, (Vec<(String, String)>, Arc<Vec<(String, lounge_jvalue::Object)>>)>>,
    /// The running replications.
    pub replicator: lounge_replicator::Scheduler,
    /// This server, for tasks that outlive a request.
    pub(crate) me: std::sync::Weak<Couch>,
    /// `/_node/_local/_config` (made on first use).
    pub(crate) node_config: crate::node::NodeConfig,
    /// Database events for `/_db_updates`, not yet written.
    pub(crate) db_events: Arc<crate::db_updates::Events>,
    /// `_stats` and `_prometheus`.
    pub(crate) stats: crate::stats::Stats,
    /// Usage counts of databases, documents and attachments (LoungeDB).
    pub(crate) usage: Arc<crate::usage::Usage>,
    /// The shard map (`_dbs`), opened on first use.
    pub(crate) shard_dbs: std::sync::OnceLock<lounge_fabric::Shard>,
    /// The clients of the other nodes of the cluster.
    pub(crate) rpcs: Mutex<HashMap<String, Arc<dyn lounge_fabric::Rpc>>>,
    /// Shard files this node no longer holds (a copy moved away, a range split), with when
    /// they were let go: after a moment they are drained into the shards that hold their
    /// range now, then removed.
    pub(crate) retired: Mutex<HashMap<std::path::PathBuf, (String, std::time::Instant)>>,
    /// Shard splits (`/_reshard`).
    pub(crate) reshard: crate::reshard::Reshard,
    /// Automatic compaction, and the compactions under way.
    pub(crate) smoosh: crate::smoosh::Smoosh,
    /// Change hooks (`hooks` of design documents).
    pub(crate) hooks: crate::hooks::Hooks,
    started: std::time::Instant,
}

/// `couch_db:validate_dbname/1`: a letter first, then a-z 0-9 _ $ ( ) + - /; or one of the
/// system databases.
pub fn validate_db_name(name: &str) -> Result<(), ApiError> {
    const SYSTEM: [&str; 3] = ["_users", "_replicator", "_global_changes"];
    let ok = SYSTEM.contains(&name)
        || (name.as_bytes().first().is_some_and(|c| c.is_ascii_lowercase())
            && name
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || b"_$()+-/".contains(&c)));
    if ok && name.len() <= 238 {
        Ok(())
    } else {
        Err(ApiError::new(
            400,
            "illegal_database_name",
            format!(
                "Name: '{name}'. Only lowercase characters (a-z), digits (0-9), and any of the characters _, $, (, ), +, -, and / are allowed. Must begin with a letter."
            ),
        ))
    }
}

/// A database name as a file name: characters other than a-z 0-9 _ - as %XX.
pub(crate) fn file_name(db: &str) -> String {
    let mut out = String::with_capacity(db.len() + 5);
    for c in db.bytes() {
        if c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_' || c == b'-' {
            out.push(c as char);
        } else {
            out.push_str(&format!("%{c:02X}"));
        }
    }
    out.push_str(".redb");
    out
}

fn db_name_of(file: &str) -> Option<String> {
    let stem = file.strip_suffix(".redb")?;
    let bytes = percent_encoding::percent_decode_str(stem).collect::<Vec<u8>>();
    String::from_utf8(bytes).ok()
}

impl Couch {
    pub fn new(config: Config) -> std::io::Result<Arc<Couch>> {
        if let Some(dir) = &config.data_dir {
            std::fs::create_dir_all(dir)?;
        }
        let usage = crate::usage::Usage::new(config.data_dir.as_deref());
        // `[loungedb] usage_stats = false`: no usage counts
        let off = config
            .ini
            .iter()
            .rev()
            .find(|(s, k, _)| s == "loungedb" && k == "usage_stats")
            .is_some_and(|(_, _, v)| v.trim() == "false");
        usage.enabled.store(!off, std::sync::atomic::Ordering::Relaxed);
        // `[loungedb] usage_days`: days of daily counts kept
        if let Some(n) = config
            .ini
            .iter()
            .rev()
            .find(|(s, k, _)| s == "loungedb" && k == "usage_days")
            .and_then(|(_, _, v)| v.trim().parse::<u32>().ok())
        {
            usage.keep_days.store(n, std::sync::atomic::Ordering::Relaxed);
        }
        let couch = Couch {
            config,
            usage,
            uuid: String::new(),
            secret: String::new(),
            dbs: Mutex::new(HashMap::new()),
            counter: AtomicU64::new(0),
            pw_cache: Mutex::new(HashMap::new()),
            uuid_state: Default::default(),
            lockouts: Mutex::new(HashMap::new()),
            vdus: Mutex::new(HashMap::new()),
            replicator: lounge_replicator::Scheduler::new(),
            me: std::sync::Weak::new(),
            node_config: crate::node::NodeConfig::new(),
            db_events: Default::default(),
            stats: Default::default(),
            shard_dbs: Default::default(),
            rpcs: Default::default(),
            retired: Default::default(),
            reshard: Default::default(),
            smoosh: Default::default(),
            hooks: Default::default(),
            started: std::time::Instant::now(),
        };
        // kept in the data directory, so they survive restarts
        let persistent = |file: &str| -> std::io::Result<String> {
            match &couch.config.data_dir {
                Some(dir) => {
                    let p = dir.join(file);
                    match std::fs::read_to_string(&p) {
                        Ok(u) if u.trim().len() == 32 => Ok(u.trim().to_string()),
                        _ => {
                            let u = couch.new_uuid();
                            std::fs::write(&p, &u)?;
                            Ok(u)
                        }
                    }
                }
                None => Ok(couch.new_uuid()),
            }
        };
        let uuid = persistent(".server_uuid")?;
        let secret = persistent(".secret")?;
        Ok(Arc::new_cyclic(|me| Couch {
            uuid,
            secret,
            me: me.clone(),
            ..couch
        }))
    }

    /// A server with everything in memory, for tests.
    pub fn in_memory() -> Arc<Couch> {
        Couch::new(Config::default()).expect("no files involved")
    }

    /// 32 random hex digits (`[uuids] algorithm = random`).
    /// `[chttpd_auth] iterations` now: the pbkdf2 rounds for new password hashes.
    pub fn iterations(&self) -> u64 {
        crate::node::setting(self, "chttpd_auth", "iterations")
            .and_then(|v| v.parse().ok())
            .filter(|n| *n >= 1)
            .unwrap_or(self.config.iterations)
    }

    /// `[chttpd_auth] pbkdf2_prf` now: the PRF of new password hashes (sha256 by default).
    pub fn pbkdf2_prf(&self) -> lounge_auth::password::Prf {
        crate::node::setting(self, "chttpd_auth", "pbkdf2_prf")
            .and_then(|v| lounge_auth::password::Prf::parse(v.trim()))
            .unwrap_or(lounge_auth::password::Prf::Sha256)
    }

    /// The database of users (`[chttpd_auth] authentication_db`, or the older
    /// `[couch_httpd_auth]` one; `_users` by default).
    pub fn users_db(&self) -> String {
        crate::node::hot(self).users_db.clone()
    }

    /// Whether a database gets the users rules (`fabric_util:is_users_db/1`): the
    /// authentication database, or one whose last path segment is `_users`.
    pub fn is_users_db(&self, name: &str) -> bool {
        name.rsplit('/').next() == Some(lounge_auth::users::DB) || name == crate::node::hot(self).users_db
    }

    /// Makes sure an authentication database has `_design/_auth` with the users validation
    /// function (`chttpd_auth_cache:ensure_auth_ddoc_exists/2`).
    pub fn ensure_auth_ddoc(&self, h: &DbHandle) {
        const ID: &str = "_design/_auth";
        let vdu = lounge_auth::users::VALIDATE;
        let current = h.db.get_doc(ID, None).ok().filter(|d| !d.deleted);
        if current
            .as_ref()
            .is_some_and(|d| d.body.get("validate_doc_update").and_then(JValue::as_str) == Some(vdu))
        {
            return;
        }
        let mut doc = current.unwrap_or_else(|| Doc {
            id: ID.into(),
            ..Default::default()
        });
        if let Some(r) = doc.rev() {
            doc.revs = lounge_db::Revs {
                start: r.pos,
                ids: vec![r.id],
            };
        }
        doc.body.insert("language".into(), JValue::Str("javascript".into()));
        doc.body.insert("validate_doc_update".into(), JValue::Str(vdu.into()));
        // a conflict means another request made it first
        if h.db.update_docs(vec![doc], Default::default()).is_ok() {
            if let Ok(i) = h.db.info() {
                h.notify(i.update_seq);
            }
        }
    }

    pub fn new_uuid(&self) -> String {
        self.counter.fetch_add(1, Ordering::Relaxed);
        lounge_auth::password::random_salt()
    }

    /// Where a database of one file keeps it.
    pub(crate) fn path_of_db(&self, name: &str) -> Option<PathBuf> {
        self.path_of(name)
    }

    fn path_of(&self, name: &str) -> Option<PathBuf> {
        self.config.data_dir.as_ref().map(|d| d.join(file_name(name)))
    }

    pub(crate) fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<DbHandle>>> {
        self.dbs.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// A handle of a database opened with these shards (the shard map's).
    pub(crate) fn handle_for(
        &self,
        name: &str,
        db: lounge_fabric::Db,
        map: Option<crate::shardmap::ShardMap>,
    ) -> Result<Arc<DbHandle>, ApiError> {
        self.handle(name, db, map)
    }

    fn handle(
        &self,
        name: &str,
        db: lounge_fabric::Db,
        map: Option<crate::shardmap::ShardMap>,
    ) -> Result<Arc<DbHandle>, ApiError> {
        // the feeds' starting point, from this node's shards: opening a database asks no other
        // node (one might be waiting on this node: it is announcing the database)
        let mut seq = 0;
        for d in db.local_shards() {
            seq += d.info()?.update_seq;
        }
        Ok(Arc::new(DbHandle {
            db,
            notifier: Notifier::new(seq),
            compacting: Default::default(),
            design_cache: Default::default(),
            name: name.into(),
            couch: self.me.clone(),
            map,
        }))
    }

    /// Records a database event (`created`, `updated`, `deleted`) for `/_db_updates`.
    pub(crate) fn db_event(&self, kind: &str, name: &str) {
        self.db_events.record(&self.me, kind, name);
    }

    /// An existing database (opened on first use), or `not_found`.
    pub fn get_db(&self, name: &str) -> Result<Arc<DbHandle>, ApiError> {
        let mut dbs = self.lock();
        if let Some(h) = dbs.get(name) {
            return Ok(h.clone());
        }
        // a shard map first: a database of one file that was split keeps that file until it
        // has been drained into its shards
        if let Some(map) = self.shard_map(name)? {
            let db = self.open_shards(name, &map)?;
            let h = self.handle(name, db, Some(map))?;
            dbs.insert(name.into(), h.clone());
            return Ok(h);
        }
        match self.path_of(name) {
            Some(p) if p.is_file() => {
                let h = self.handle(name, lounge_fabric::Db::single(Database::open(name, &p)?), None)?;
                dbs.insert(name.into(), h.clone());
                Ok(h)
            }
            _ => Err(ApiError::new(404, "not_found", "Database does not exist.")),
        }
    }

    /// Creates a database (of `[cluster] q` shards, else `LOUNGEDB_Q`, else 1);
    /// `file_exists` when it already does.
    pub fn create_db(&self, name: &str) -> Result<Arc<DbHandle>, ApiError> {
        self.create_db_q(name, None)
    }

    /// Creates a database of `q` shards (`PUT /db?q=..`), or the default.
    pub fn create_db_q(&self, name: &str, q: Option<usize>) -> Result<Arc<DbHandle>, ApiError> {
        self.create_db_qn(name, q, None)
    }

    /// Creates a database of `q` shards with `n` copies of each (`PUT /db?q=..&n=..`;
    /// `[cluster] n`, else 3, at most the cluster's nodes).
    pub fn create_db_qn(&self, name: &str, q: Option<usize>, n: Option<usize>) -> Result<Arc<DbHandle>, ApiError> {
        let nodes = self.cluster_nodes().len().max(1);
        let n = n
            .or_else(|| crate::node::setting(self, "cluster", "n").and_then(|v| v.trim().parse().ok()))
            .unwrap_or(3)
            .clamp(1, nodes);
        validate_db_name(name)?;
        let q = q
            .or_else(|| crate::node::setting(self, "cluster", "q").and_then(|v| v.trim().parse().ok()))
            // the default for a whole server (and for running the tests on sharded databases)
            .or_else(|| std::env::var("LOUNGEDB_Q").ok().and_then(|v| v.trim().parse().ok()))
            .unwrap_or(1)
            .max(1);
        // system databases keep one shard (they are small, and their names are no document
        // ids for the shard map)
        let q = if name.starts_with('_') { 1 } else { q };
        let n = if name.starts_with('_') { 1 } else { n };
        let mut dbs = self.lock();
        let exists =
            dbs.contains_key(name) || self.path_of(name).is_some_and(|p| p.exists()) || self.shard_map(name)?.is_some();
        if exists {
            return Err(ApiError::new(
                412,
                "file_exists",
                "The database could not be created, the file already exists.",
            ));
        }
        // several shards, or copies of one on several nodes
        let mut opened_map = None;
        let db = if q > 1 || n > 1 {
            let secs = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs());
            let map = crate::shardmap::ShardMap {
                ranges: lounge_fabric::ranges(q),
                suffix: format!(".{secs}"),
                // over the cluster's nodes, in turn (all here on a node of its own)
                placement: self.placement(q, n),
            };
            let db = self.open_shards(name, &map)?;
            self.put_shard_map(name, &map)?;
            // the other nodes make their shards before anything is written to them
            if let Err(e) = self.announce_db(name, &map) {
                let _ = self.announce_delete(name);
                drop(db);
                let _ = self.remove_shards(name, &map);
                let _ = self.remove_shard_map(name);
                return Err(e);
            }
            opened_map = Some(map);
            db
        } else {
            lounge_fabric::Db::single(match self.path_of(name) {
                Some(p) => {
                    // indexes left by a database of this name that is gone
                    lounge_views::files::forget(0, Some(&p), true);
                    Database::open(name, &p)?
                }
                None => Database::in_memory(name)?,
            })
        };
        let h = self.handle(name, db, opened_map)?;
        dbs.insert(name.into(), h.clone());
        drop(dbs);
        self.db_event("created", name);
        // the default security object is the new database's own (couch_db_updater:
        // default_security_object/1): admin_only, or open with everyone/admin_local
        let open = matches!(
            crate::node::setting(self, "couchdb", "default_security").as_deref(),
            Some("everyone" | "admin_local")
        );
        let sec = if open {
            JValue::Object(Default::default())
        } else {
            crate::access::default_security()
        };
        h.db.set_security(&sec)?;
        if self.is_users_db(name) {
            self.ensure_auth_ddoc(&h);
        }
        Ok(h)
    }

    pub fn delete_db(&self, name: &str) -> Result<(), ApiError> {
        // a database over several nodes goes on every node
        let spread = self
            .shard_map(name)?
            .is_some_and(|m| m.placement.iter().flatten().any(|n| n != &self.config.node_name));
        let r = self.delete_db_inner(name);
        if r.is_ok() && spread {
            self.announce_delete(name)?;
        }
        // the authentication database's watcher starts over when the db it watched goes
        // (chttpd_auth_cache), making sure the current one has _design/_auth
        if r.is_ok() && self.is_users_db(name) && name != self.users_db() {
            if let Ok(h) = self.get_db(&self.users_db()) {
                self.ensure_auth_ddoc(&h);
            }
        }
        r
    }

    /// A database made on another node of the cluster: its map recorded, this node's shards
    /// made and opened.
    pub(crate) fn adopt_db(&self, name: &str, map: &crate::shardmap::ShardMap) -> Result<(), ApiError> {
        let mut dbs = self.lock();
        if dbs.contains_key(name) {
            return Ok(());
        }
        let db = self.open_shards(name, map)?;
        self.put_shard_map(name, map)?;
        let h = self.handle(name, db, Some(map.clone()))?;
        dbs.insert(name.into(), h);
        drop(dbs);
        self.db_event("created", name);
        Ok(())
    }

    /// Deletes a database on this node only (another node of the cluster asks).
    pub(crate) fn delete_db_here(&self, name: &str) -> Result<(), ApiError> {
        self.delete_db_inner(name)
    }

    fn delete_db_inner(&self, name: &str) -> Result<(), ApiError> {
        let r = self.delete_db_files(name);
        if r.is_ok() {
            self.usage.forget(name);
        }
        r
    }

    fn delete_db_files(&self, name: &str) -> Result<(), ApiError> {
        let mut dbs = self.lock();
        let open = dbs.remove(name);
        let was_open = open.is_some();
        // its feeds end with it, and its indexes
        if let Some(h) = &open {
            h.notifier.close();
            for d in h.db.local_shards() {
                lounge_views::files::forget(d.instance(), None, false);
                lounge_search::engine::forget(d.instance());
            }
        }
        if let Some(p) = self.path_of(name) {
            lounge_views::files::forget(0, Some(&p), true);
        }
        if let Some(map) = self.shard_map(name)? {
            drop(open);
            self.remove_shards(name, &map)?;
            self.remove_shard_map(name)?;
            // the file of one it was split from, not drained yet
            if let Some(p) = self.path_of(name).filter(|p| p.exists()) {
                self.retired.lock().unwrap_or_else(|e| e.into_inner()).remove(&p);
                let _ = lounge_storage::remove_files(&p);
            }
            drop(dbs);
            self.db_event("deleted", name);
            return Ok(());
        }
        match self.path_of(name) {
            Some(p) if p.exists() => {
                lounge_storage::remove_files(&p)
                    .map_err(|e| ApiError::new(500, "internal_server_error", e.to_string()))?;
                drop(dbs);
                self.db_event("deleted", name);
                Ok(())
            }
            _ if was_open && self.config.data_dir.is_none() => {
                drop(dbs);
                self.db_event("deleted", name);
                Ok(())
            }
            _ => Err(ApiError::new(404, "not_found", "Database does not exist.")),
        }
    }

    /// Every database name, sorted.
    pub fn all_dbs(&self) -> Vec<String> {
        let mut names: Vec<String> = self.lock().keys().cloned().collect();
        if let Some(dir) = &self.config.data_dir {
            if let Ok(rd) = std::fs::read_dir(dir) {
                names.extend(
                    rd.flatten()
                        .filter_map(|e| db_name_of(&e.file_name().to_string_lossy()))
                        .filter(|n| n != crate::shardmap::DBS),
                );
            }
        }
        names.extend(self.sharded_names().unwrap_or_default());
        names.sort();
        names.dedup();
        names
    }

    /// How many databases are open.
    pub fn open_count(&self) -> usize {
        self.lock().len()
    }

    /// Seconds since the server started.
    pub fn uptime(&self) -> u64 {
        self.started.elapsed().as_secs()
    }

    /// The size of a database's files: the database file and its value log (0 in memory).
    pub fn file_size(&self, name: &str) -> u64 {
        let size = |p: &std::path::Path| lounge_storage::disk_size(p);
        if let Some(p) = self.path_of(name).filter(|p| p.is_file()) {
            return size(&p);
        }
        match self.shard_map(name) {
            Ok(Some(map)) => self
                .shard_paths(name, &map)
                .unwrap_or_default()
                .iter()
                .map(|(_, p)| size(p))
                .sum(),
            _ => 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_and_files() {
        for ok in ["a", "abc", "a1_$()+-/x", "_users", "_replicator"] {
            assert!(validate_db_name(ok).is_ok(), "{ok}");
        }
        for bad in ["", "A", "1a", "_foo", "a b", "a.b", "aé"] {
            assert!(validate_db_name(bad).is_err(), "{bad}");
        }
        for n in ["a", "a/b", "x$(y)+z-_", "_users"] {
            assert_eq!(db_name_of(&file_name(n)).as_deref(), Some(n));
        }
        assert_eq!(file_name("a/b"), "a%2Fb.redb");
    }
}
