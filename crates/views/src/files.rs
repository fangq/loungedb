//! Where each index lives: a file of its own next to the database's, as CouchDB keeps one
//! file per design document signature (`.shards/.../<db>_design/mrview/<sig>.view`). Here:
//! `<data dir>/.<db file stem>_design/<signature>.redb`, or a store in memory for a database
//! in memory.
//!
//! Keeping indexes apart gives them sizes of their own (`_info`), lets `_compact/{ddoc}` and
//! `_view_cleanup` work on files, and keeps database compaction from rewriting them.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use lounge_db::Database;
use lounge_storage::{ReadTxn, Store, WriteTxn};

use crate::Error;

/// An index's store.
pub struct IndexFile {
    /// Shared by transactions; taken exclusively to compact.
    store: RwLock<Store>,
    path: Option<PathBuf>,
    compacting: AtomicBool,
}

impl IndexFile {
    pub fn read(&self) -> Result<ReadTxn, Error> {
        Ok(self.store.read().unwrap_or_else(|e| e.into_inner()).read()?)
    }

    pub fn write(&self) -> Result<WriteTxn, Error> {
        Ok(self.store.read().unwrap_or_else(|e| e.into_inner()).write()?)
    }

    /// `(file, active)` bytes: the file's length (in memory: what it holds, free space
    /// included) and the data in it.
    pub fn sizes(&self) -> Result<(u64, u64), Error> {
        let (active, free) = self.store.read().unwrap_or_else(|e| e.into_inner()).space()?;
        let file = match &self.path {
            Some(p) => std::fs::metadata(p).map_or(active + free, |m| m.len()),
            None => active + free,
        };
        Ok((file, active))
    }

    /// Whether a compaction runs.
    pub fn compacting(&self) -> bool {
        self.compacting.load(Ordering::Relaxed)
    }

    /// Gives the free space back (`POST /{db}/_compact/{ddoc}`). Waits for the transactions
    /// under way.
    pub fn compact(&self) -> Result<(), Error> {
        self.compacting.store(true, Ordering::Relaxed);
        let r = self.store.write().unwrap_or_else(|e| e.into_inner()).compact();
        self.compacting.store(false, Ordering::Relaxed);
        r.map(|_| ()).map_err(Error::from)
    }
}

type Registry = Mutex<HashMap<(u64, [u8; 16]), Arc<IndexFile>>>;

fn registry() -> &'static Registry {
    static R: OnceLock<Registry> = OnceLock::new();
    R.get_or_init(Default::default)
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// The directory of a database file's indexes.
pub fn index_dir(db_file: &Path) -> PathBuf {
    let stem = db_file
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default();
    db_file.with_file_name(format!(".{stem}_design"))
}

/// The store of an index (opened, or made, on first use).
pub fn file(db: &Database, sig: &[u8; 16]) -> Result<Arc<IndexFile>, Error> {
    let mut reg = registry().lock().unwrap_or_else(|e| e.into_inner());
    if let Some(f) = reg.get(&(db.instance(), *sig)) {
        return Ok(f.clone());
    }
    let (store, path) = match db.path() {
        Some(p) => {
            let dir = index_dir(p);
            std::fs::create_dir_all(&dir).map_err(|e| Error::Corrupt(format!("{}: {e}", dir.display())))?;
            let path = dir.join(format!("{}.redb", hex(sig)));
            (Store::open(&path)?, Some(path))
        }
        None => (Store::in_memory()?, None),
    };
    let f = Arc::new(IndexFile {
        store: RwLock::new(store),
        path,
        compacting: AtomicBool::new(false),
    });
    reg.insert((db.instance(), *sig), f.clone());
    Ok(f)
}

/// The signatures that have a store, open or on disk.
pub fn signatures(db: &Database) -> Vec<[u8; 16]> {
    let mut out: Vec<[u8; 16]> = registry()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .keys()
        .filter(|(i, _)| *i == db.instance())
        .map(|(_, s)| *s)
        .collect();
    if let Some(p) = db.path() {
        if let Ok(rd) = std::fs::read_dir(index_dir(p)) {
            for e in rd.flatten() {
                let name = e.file_name().to_string_lossy().into_owned();
                let Some(h) = name.strip_suffix(".redb") else { continue };
                if h.len() != 32 {
                    continue;
                }
                let mut sig = [0u8; 16];
                if (0..16).all(|i| u8::from_str_radix(&h[2 * i..2 * i + 2], 16).map(|b| sig[i] = b).is_ok())
                    && !out.contains(&sig)
                {
                    out.push(sig);
                }
            }
        }
    }
    out
}

/// Removes an index's store (and its file).
pub fn remove(db: &Database, sig: &[u8; 16]) -> Result<(), Error> {
    let f = registry()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&(db.instance(), *sig));
    let path = f
        .as_ref()
        .and_then(|f| f.path.clone())
        .or_else(|| db.path().map(|p| index_dir(p).join(format!("{}.redb", hex(sig)))));
    drop(f);
    if let Some(p) = path {
        match std::fs::remove_file(&p) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(Error::Corrupt(format!("{}: {e}", p.display()))),
        }
    }
    Ok(())
}

/// Forgets every index of a database going away (deleted or closed), and with `delete`
/// removes their files: a database made again with the same name starts with none.
pub fn forget(instance: u64, db_file: Option<&Path>, delete: bool) {
    registry()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .retain(|(i, _), _| *i != instance);
    if let (true, Some(p)) = (delete, db_file) {
        let _ = std::fs::remove_dir_all(index_dir(p));
    }
}
