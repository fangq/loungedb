//! lounge-storage: the ordered key-value layer under loungedb, over redb.
//!
//! The interface is deliberately narrow, so that another engine (an append-only B-tree in the
//! style of couch_btree, for instance) could take redb's place: named tables of byte keys and
//! byte values, sorted by bytes; snapshot reads; one writer at a time, committed atomically.
//!
//! - [`Store`] is one database file (or an in-memory database, for tests).
//! - [`ReadTxn`] sees the snapshot taken when it began, however long it lives.
//! - [`WriteTxn`] sees its own changes; [`WriteTxn::commit`] makes them durable and visible to
//!   later readers at once, and dropping it without committing discards them.
//! - Both implement [`Reader`]: `get`, `scan` (forward or reverse over a key range), `len`.
//!
//! A table that was never written reads as empty.
//!
//! A table made with [`Table::spilled`] keeps its large values (from [`SPILL_MIN`] bytes) in
//! an append-only value log next to the database file rather than in the B-tree, byte for
//! byte: redb rounds a large value up to a power of two (see the `log` module). Readers see
//! the values either way.

mod blocks;
mod log;
pub use blocks::CountBlocks;
pub use log::{log_files, SPILL_MIN};

use log::{Files, Logs, Marker, TxnLog};

use std::ops::Bound;
use std::path::Path;

use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition, TableError};

/// A table: a name, constant for the life of the data, and whether its large values go to
/// the value log.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Table {
    pub name: &'static str,
    pub spill: bool,
}

impl Table {
    /// A table whose values all live in the B-tree.
    pub const fn new(name: &'static str) -> Table {
        Table { name, spill: false }
    }

    /// A table whose large values live in the value log.
    pub const fn spilled(name: &'static str) -> Table {
        Table { name, spill: true }
    }

    fn def(self) -> TableDefinition<'static, &'static [u8], &'static [u8]> {
        TableDefinition::new(self.name)
    }
}

/// The files of a database at `path`: the database file and its value logs.
pub fn files_of(path: &Path) -> Vec<std::path::PathBuf> {
    let mut out = vec![path.to_path_buf()];
    out.extend(log_files(path).into_iter().map(|(_, p)| p));
    out
}

/// Bytes on disk of the database at `path` (its file and its value logs).
pub fn disk_size(path: &Path) -> u64 {
    files_of(path)
        .iter()
        .map(|p| std::fs::metadata(p).map_or(0, |m| m.len()))
        .sum()
}

/// Removes the database at `path`: its file and its value logs. An error when the database
/// file could not be removed (a missing one is not an error).
pub fn remove_files(path: &Path) -> std::io::Result<()> {
    for (_, p) in log_files(path) {
        let _ = std::fs::remove_file(p);
    }
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// A storage failure (I/O, corruption, a database already open elsewhere, ...).
#[derive(Debug, thiserror::Error)]
#[error("storage: {0}")]
pub struct Error(#[from] Box<redb::Error>);

macro_rules! from_redb {
    ($($t:ty),*) => {$(
        impl From<$t> for Error {
            fn from(e: $t) -> Self {
                Error(Box::new(e.into()))
            }
        }
    )*};
}
from_redb!(
    redb::Error,
    redb::DatabaseError,
    redb::TransactionError,
    redb::TableError,
    redb::StorageError,
    redb::CommitError,
    redb::CompactionError,
    redb::SetDurabilityError
);

pub type Result<T> = std::result::Result<T, Error>;

/// One database file.
pub struct Store {
    db: std::sync::Arc<redb::Database>,
    idle: std::sync::Arc<std::sync::Mutex<Idle>>,
    group: std::sync::Arc<Group>,
    logs: std::sync::Arc<Logs>,
}

/// Group commit, as `couch_db_updater` gathers the updates waiting for it into one write: a
/// durable commit is made as a commit that does not wait for the disk, then one disk sync (an
/// empty durable commit, which makes every commit before it durable) serves every writer
/// whose commit came before it. With one writer at a time that is a sync per commit, as
/// before; with many, writers that committed while a sync was under way share the next one.
#[derive(Default)]
struct Group {
    /// Commits made so far (numbered from 1).
    committed: std::sync::atomic::AtomicU64,
    /// The highest commit number known durable; held while a sync is made.
    synced: std::sync::Mutex<u64>,
}

/// Tables a read transaction has opened (opening one is a lookup in redb's table tree).
type Opened = Vec<(&'static str, Option<std::sync::Arc<RoTable>>)>;

/// Read transactions of the latest commit, with the tables they opened, kept for the next
/// readers: a reader takes one rather than beginning its own and opening its tables again.
/// A commit ends them (its `generation` moves on): an idle transaction never sees less than
/// every commit made so far.
#[derive(Default)]
struct Idle {
    generation: u64,
    txns: Vec<(redb::ReadTransaction, Opened, Files)>,
}

/// Idle read transactions kept at most.
const IDLE_MAX: usize = 16;

fn lock(idle: &std::sync::Mutex<Idle>) -> std::sync::MutexGuard<'_, Idle> {
    idle.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Store {
    /// Opens the file at `path`, creating it when it does not exist.
    pub fn open(path: impl AsRef<Path>) -> Result<Store> {
        let db = redb::Database::create(path.as_ref())?;
        let logs = Logs::open(Some(path.as_ref()), &db.begin_read()?)?;
        Store::with(db, logs)
    }

    /// A database held in memory, gone when dropped.
    pub fn in_memory() -> Result<Store> {
        let db = redb::Database::builder().create_with_backend(redb::backends::InMemoryBackend::new())?;
        let logs = Logs::open(None, &db.begin_read()?)?;
        Store::with(db, logs)
    }

    fn with(db: redb::Database, logs: Logs) -> Result<Store> {
        let fresh = logs.fresh;
        let s = Store {
            db: std::sync::Arc::new(db),
            idle: Default::default(),
            group: Default::default(),
            logs: std::sync::Arc::new(logs),
        };
        if fresh {
            // a new store: of the current layout, recorded as such
            let mut w = s.write()?;
            w.log.get_mut().changed = true;
            w.commit()?;
        }
        Ok(s)
    }

    /// A snapshot of everything committed so far.
    pub fn read(&self) -> Result<ReadTxn> {
        let (generation, kept) = {
            let mut idle = lock(&self.idle);
            (idle.generation, idle.txns.pop())
        };
        let (txn, tables, files) = match kept {
            Some(k) => k,
            None => {
                // the snapshot and the log files it may meet, taken together (a compaction
                // changes both at once)
                let files = self
                    .logs
                    .files
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // begun after the generation was read: no older than its commit
                (self.db.begin_read()?, Vec::new(), files.clone())
            }
        };
        Ok(ReadTxn {
            txn: Some(txn),
            tables: std::cell::RefCell::new(tables),
            files,
            home: Some((self.idle.clone(), generation)),
        })
    }

    /// Starts the write transaction (waits while another one is open).
    pub fn write(&self) -> Result<WriteTxn> {
        let txn = self.db.begin_write()?;
        Ok(WriteTxn {
            txn,
            idle: self.idle.clone(),
            durable: true,
            db: self.db.clone(),
            group: self.group.clone(),
            log: std::cell::RefCell::new(TxnLog::new(self.logs.clone())),
            finish: None,
        })
    }

    /// The bytes holding data (stored and metadata) and the free ones (fragmented). Briefly
    /// takes the write transaction.
    pub fn space(&self) -> Result<(u64, u64)> {
        let w = self.db.begin_write()?;
        let st = w.stats()?;
        let log = self.logs.state();
        let out = (
            st.stored_bytes() + st.metadata_bytes() + log.live,
            st.fragmented_bytes() + log.total().saturating_sub(log.live),
        );
        w.abort()?;
        Ok(out)
    }

    /// Gives free space back to the file system: [`Store::compact_log`], then
    /// [`Store::shrink`]. False when there was nothing to do.
    pub fn compact(&mut self, spilled: &[Table]) -> Result<bool> {
        let moved = self.compact_log(spilled, &mut |_, _| {})?;
        Ok(self.shrink()? || moved)
    }

    /// Gives the B-tree's free pages back to the file system, when they are a quarter of the
    /// file or more. Needs exclusive access; a reader still open (one that began before) holds
    /// pages, and leaves this for later. False when there was nothing to do.
    pub fn shrink(&mut self) -> Result<bool> {
        let (used, free) = {
            let w = self.db.begin_write()?;
            let st = w.stats()?;
            let out = (st.stored_bytes() + st.metadata_bytes(), st.fragmented_bytes());
            w.abort()?;
            out
        };
        if free < 1 << 20 && free.saturating_mul(4) < used + free {
            return Ok(false);
        }
        lock(&self.idle).txns.clear();
        // a write transaction holds the database too (for its group sync): with one open,
        // there is nothing this may do
        Ok(match std::sync::Arc::get_mut(&mut self.db) {
            Some(db) => match db.compact(redb::CompactionMode::Balanced) {
                Err(redb::CompactionError::TransactionInProgress) => false,
                r => r?,
            },
            None => false,
        })
    }

    /// Whether the store is of a layout from before the value log (large values in the
    /// B-tree): [`Store::compact_log`] moves them.
    pub fn needs_upgrade(&self) -> bool {
        !self.logs.state().layout
    }

    /// Compacts the value log while readers and writers go on, when a quarter of it or more
    /// is no longer in use, or when the store needs an upgrade ([`Store::needs_upgrade`]):
    ///
    /// 1. Writers move to a new generation, and another one is made for the copies; the older
    ///    generations are written no more.
    /// 2. From a snapshot taken then, the values of the older generations (and, for `spilled`,
    ///    the tables that spill, large values still in the B-tree) are copied into the new
    ///    one, without a lock. Each run of copies is then committed in a short transaction:
    ///    an entry gets its copy if it has not changed since the snapshot (one that did holds
    ///    a value written after the switch, in the writers' generation).
    /// 3. Nothing refers to the older generations any more: a last commit drops them, and
    ///    their files go once no reader begins with them.
    ///
    /// `progress(done, total)` follows the bytes of the older generations. A crash at any point
    /// leaves generations the next compaction takes up. One compaction at a time: false when
    /// another runs, or when there is nothing to do.
    pub fn compact_log(&self, spilled: &[Table], progress: &mut dyn FnMut(u64, u64)) -> Result<bool> {
        let Ok(_one) = self.logs.compacting.try_lock() else {
            return Ok(false);
        };
        let tables = self.spilled_tables(spilled);
        let st = self.logs.state();
        let garbage = st.total().saturating_sub(st.live);
        if st.layout && (st.total() == 0 || garbage.saturating_mul(4) < st.total()) {
            return Ok(false);
        }
        // 1. the writers' generation, and the copies'
        let (old, w, t) = {
            let mut tx = self.write()?;
            let l = tx.log.get_mut();
            let mut old: Vec<u32> = l.state.ends.keys().copied().collect();
            if !old.contains(&l.state.gen) {
                old.push(l.state.gen);
            }
            let w = old.iter().max().copied().unwrap_or(0) + 1;
            let t = w + 1;
            l.state.gen = w;
            l.state.ends.insert(w, 0);
            l.state.ends.insert(t, 0);
            l.changed = true;
            tx.commit()?;
            (old, w, t)
        };
        let copies = self.logs.file_for_append(t)?;
        // 2. the copies, from a snapshot taken after the switch
        let snap = self.read()?;
        let total: u64 = self
            .logs
            .state()
            .ends
            .iter()
            .filter(|(g, _)| old.contains(g))
            .map(|(_, e)| e)
            .sum();
        let mut done = 0u64;
        let mut cursor = 0u64;
        progress(0, total);
        for tab in &tables {
            let Some(table) = snap.table(*tab)? else { continue };
            let mut from: Option<Vec<u8>> = None;
            loop {
                // entry, value as it was, its copy's marker, and the bytes moved into the log
                let mut run: Vec<(Vec<u8>, Vec<u8>, [u8; log::MARKER_LEN], u64)> = Vec::new();
                let (mut bytes, mut more, mut err) = (0u64, false, None);
                let start = from.take();
                let mut last: Option<Vec<u8>> = None;
                let lo = start.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
                scan_table(&*table, lo, Bound::Unbounded, false, &mut |k, v| {
                    last = Some(k.to_vec());
                    let (value, inline) = match Marker::decode(v) {
                        Some(m) if old.contains(&m.gen) => match log::read(&snap.files, &m) {
                            Ok(x) => (x, false),
                            Err(e) => {
                                err = Some(e);
                                return false;
                            }
                        },
                        Some(_) => return true,
                        None if log::spills(v) => (v.to_vec(), true),
                        None => return true,
                    };
                    let len = value.len() as u64;
                    let m = Marker {
                        gen: t,
                        off: cursor,
                        len: len as u32,
                        crc: crc32fast::hash(&value),
                    };
                    if let Err(e) = copies.write_at(cursor, &value) {
                        err = Some(e);
                        return false;
                    }
                    cursor += len;
                    bytes += len;
                    if !inline {
                        done += len;
                    }
                    run.push((k.to_vec(), v.to_vec(), m.encode(), if inline { len } else { 0 }));
                    more = run.len() < 1000 && bytes < 64 << 20;
                    more
                })?;
                if let Some(e) = err {
                    return Err(e);
                }
                if !run.is_empty() {
                    let mut tx = self.write()?;
                    {
                        let WriteTxn { txn, log, .. } = &mut tx;
                        let l = log.get_mut();
                        let mut table = txn.open_table(tab.def())?;
                        for (k, was, m, inline) in &run {
                            let now = table.get(&k[..])?.map(|v| v.value().to_vec());
                            if now.as_deref() == Some(&was[..]) {
                                table.insert(&k[..], &m[..])?;
                                // a large value of an older layout: now counted in the log
                                l.state.live += inline;
                            }
                        }
                        l.note_table(*tab);
                        l.state.ends.insert(t, cursor);
                        l.changed = true;
                    }
                    tx.commit()?;
                    progress(done.min(total), total);
                }
                // the scan stops early only when a run is full
                if run.is_empty() || more {
                    break;
                }
                from = last;
            }
        }
        drop(snap);
        // 3. the older generations are no longer referred to
        let mut tx = self.write()?;
        {
            let l = tx.log.get_mut();
            l.state.ends.retain(|g, _| !old.contains(g));
            l.state.layout = true;
            l.changed = true;
        }
        tx.finish = Some(vec![w, t]);
        tx.commit()?;
        progress(total, total);
        Ok(true)
    }

    /// The tables that spill: those given, and those the store has spilled to.
    fn spilled_tables(&self, spilled: &[Table]) -> Vec<Table> {
        let mut tables: Vec<Table> = spilled.iter().copied().filter(|t| t.spill).collect();
        for name in self
            .logs
            .tables
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
        {
            if !tables.iter().any(|t| t.name == *name) {
                tables.push(Table::spilled(name));
            }
        }
        tables
    }

    /// Bytes of the value log's files.
    pub fn log_size(&self) -> u64 {
        self.logs.size()
    }
}

/// A stored value's size: a spilled one's from its marker.
fn raw_len(t: Table, v: &[u8]) -> u64 {
    match Marker::decode(v).filter(|_| t.spill) {
        Some(m) => m.len as u64,
        None => v.len() as u64,
    }
}

/// A value as stored to the value it stands for: a spilled value read from the log.
fn resolve(
    files: &std::collections::HashMap<u32, std::sync::Arc<log::LogFile>>,
    t: Table,
    v: Vec<u8>,
) -> Result<Vec<u8>> {
    if t.spill {
        if let Some(m) = Marker::decode(&v) {
            return log::read(files, &m);
        }
    }
    Ok(v)
}

/// `scan_bytes`, with spilled values read from the log.
fn scan_resolved(
    files: &std::collections::HashMap<u32, std::sync::Arc<log::LogFile>>,
    t: Table,
    f: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    raw: impl FnOnce(&mut dyn FnMut(&[u8], &[u8]) -> bool) -> Result<()>,
) -> Result<()> {
    if !t.spill {
        return raw(f);
    }
    let mut err = None;
    raw(&mut |k, v| match Marker::decode(v) {
        Some(m) => match log::read(files, &m) {
            Ok(val) => f(k, &val),
            Err(e) => {
                err = Some(e);
                false
            }
        },
        None => f(k, v),
    })?;
    err.map_or(Ok(()), Err)
}

/// Reading a table, in a read or a write transaction.
pub trait Reader {
    /// The value of `key`, or `None`.
    fn get(&self, t: Table, key: &[u8]) -> Result<Option<Vec<u8>>>;

    /// Calls `f(key, value)` for the entries with `lo <= key <= hi` (per the bounds), in key
    /// order or, with `rev`, in reverse; stops when `f` returns false.
    fn scan(
        &self,
        t: Table,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        rev: bool,
        f: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<()>;

    /// Number of entries.
    fn len(&self, t: Table) -> Result<u64>;

    /// Bytes a value takes in the store (a spilled one's in the log), without reading a
    /// spilled value; `None` when there is no such key.
    fn stored_len(&self, t: Table, key: &[u8]) -> Result<Option<u64>>;

    /// [`Reader::scan`] of the keys alone: spilled values are not read from the log.
    fn scan_keys(
        &self,
        t: Table,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        rev: bool,
        f: &mut dyn FnMut(&[u8]) -> bool,
    ) -> Result<()>;

    /// Whether the table has no entries.
    fn is_empty(&self, t: Table) -> Result<bool> {
        Ok(self.len(t)? == 0)
    }

    /// The last entry (highest key).
    fn last(&self, t: Table) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        let mut out = None;
        self.scan(t, Bound::Unbounded, Bound::Unbounded, true, &mut |k, v| {
            out = Some((k.to_vec(), v.to_vec()));
            false
        })?;
        Ok(out)
    }

    /// Every entry with `lo <= key <= hi` (per the bounds), in order, up to `limit`.
    fn collect(
        &self,
        t: Table,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        rev: bool,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        if limit > 0 {
            self.scan(t, lo, hi, rev, &mut |k, v| {
                out.push((k.to_vec(), v.to_vec()));
                out.len() < limit
            })?;
        }
        Ok(out)
    }
}

/// Whether a range holds no key at all (redb rejects ranges whose start is past their end).
fn empty_range(lo: Bound<&[u8]>, hi: Bound<&[u8]>) -> bool {
    match (lo, hi) {
        (Bound::Included(a), Bound::Included(b)) => a > b,
        (Bound::Included(a) | Bound::Excluded(a), Bound::Excluded(b)) | (Bound::Excluded(a), Bound::Included(b)) => {
            a >= b
        }
        _ => false,
    }
}

fn scan_table<T: ReadableTable<&'static [u8], &'static [u8]>>(
    table: &T,
    lo: Bound<&[u8]>,
    hi: Bound<&[u8]>,
    rev: bool,
    f: &mut dyn FnMut(&[u8], &[u8]) -> bool,
) -> Result<()> {
    if empty_range(lo, hi) {
        return Ok(());
    }
    let range = table.range((lo, hi))?;
    if rev {
        for e in range.rev() {
            let (k, v) = e?;
            if !f(k.value(), v.value()) {
                break;
            }
        }
    } else {
        for e in range {
            let (k, v) = e?;
            if !f(k.value(), v.value()) {
                break;
            }
        }
    }
    Ok(())
}

/// A read-only snapshot.
type RoTable = redb::ReadOnlyTable<&'static [u8], &'static [u8]>;

pub struct ReadTxn {
    /// Always there; taken only when dropped.
    txn: Option<redb::ReadTransaction>,
    /// The tables opened so far (opening one is a lookup in redb's table tree: a reader that
    /// reads many entries opens each once).
    tables: std::cell::RefCell<Opened>,
    /// The value log files its snapshot may refer to.
    files: Files,
    /// Where it goes back to when dropped, and the generation it was taken at.
    home: Option<(std::sync::Arc<std::sync::Mutex<Idle>>, u64)>,
}

impl Drop for ReadTxn {
    /// Kept for the next reader while no commit came after it was taken.
    fn drop(&mut self) {
        let (Some((idle, generation)), Some(txn)) = (self.home.take(), self.txn.take()) else {
            return;
        };
        let mut idle = lock(&idle);
        if idle.generation == generation && idle.txns.len() < IDLE_MAX {
            idle.txns
                .push((txn, std::mem::take(self.tables.get_mut()), self.files.clone()));
        }
    }
}

impl ReadTxn {
    fn table(&self, t: Table) -> Result<Option<std::sync::Arc<RoTable>>> {
        if let Some((_, tab)) = self.tables.borrow().iter().find(|(n, _)| *n == t.name) {
            return Ok(tab.clone());
        }
        let txn = self.txn.as_ref().expect("a read transaction until dropped");
        let tab = match txn.open_table(t.def()) {
            Ok(table) => Some(std::sync::Arc::new(table)),
            Err(TableError::TableDoesNotExist(_)) => None,
            Err(e) => return Err(e.into()),
        };
        self.tables.borrow_mut().push((t.name, tab.clone()));
        Ok(tab)
    }
}

impl Reader for ReadTxn {
    fn get(&self, t: Table, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let Some(table) = self.table(t)? else { return Ok(None) };
        let v = table.get(key)?.map(|v| v.value().to_vec());
        v.map(|v| resolve(&self.files, t, v)).transpose()
    }

    fn scan(
        &self,
        t: Table,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        rev: bool,
        f: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<()> {
        match self.table(t)? {
            Some(table) => scan_resolved(&self.files, t, f, |f| scan_table(&*table, lo, hi, rev, f)),
            None => Ok(()),
        }
    }

    fn len(&self, t: Table) -> Result<u64> {
        match self.table(t)? {
            Some(table) => Ok(table.len()?),
            None => Ok(0),
        }
    }

    fn stored_len(&self, t: Table, key: &[u8]) -> Result<Option<u64>> {
        let Some(table) = self.table(t)? else { return Ok(None) };
        let n = table.get(key)?.map(|v| raw_len(t, v.value()));
        Ok(n)
    }

    fn scan_keys(
        &self,
        t: Table,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        rev: bool,
        f: &mut dyn FnMut(&[u8]) -> bool,
    ) -> Result<()> {
        match self.table(t)? {
            Some(table) => scan_table(&*table, lo, hi, rev, &mut |k, _| f(k)),
            None => Ok(()),
        }
    }
}

/// The write transaction.
pub struct WriteTxn {
    txn: redb::WriteTransaction,
    idle: std::sync::Arc<std::sync::Mutex<Idle>>,
    durable: bool,
    db: std::sync::Arc<redb::Database>,
    group: std::sync::Arc<Group>,
    /// Its appends to the value log, and the log's state as they change it.
    log: std::cell::RefCell<TxnLog>,
    /// A compaction's last transaction: the generations whose files remain after it.
    finish: Option<Vec<u32>>,
}

/// Inserts a value into a table, spilling it to the log when the table spills and the value
/// is large, and releasing the spilled value it replaces.
fn insert(log: &std::cell::RefCell<TxnLog>, table: &mut RwTable<'_>, t: Table, key: &[u8], value: &[u8]) -> Result<()> {
    if !t.spill {
        table.insert(key, value)?;
        return Ok(());
    }
    let mut l = log.borrow_mut();
    if let Some(old) = table.get(key)?.map(|v| v.value().to_vec()) {
        l.release(&old);
    }
    if log::spills(value) {
        let m = l.append(t, value)?;
        table.insert(key, &m[..])?;
    } else {
        table.insert(key, value)?;
    }
    Ok(())
}

/// Removes a key, releasing its spilled value.
fn remove(log: &std::cell::RefCell<TxnLog>, table: &mut RwTable<'_>, t: Table, key: &[u8]) -> Result<bool> {
    let old = table.remove(key)?.map(|v| v.value().to_vec());
    if t.spill {
        if let Some(old) = &old {
            log.borrow_mut().release(old);
        }
    }
    Ok(old.is_some())
}

impl WriteTxn {
    /// Sets the value of `key`.
    pub fn put(&mut self, t: Table, key: &[u8], value: &[u8]) -> Result<()> {
        let mut table = self.txn.open_table(t.def())?;
        insert(&self.log, &mut table, t, key, value)
    }

    /// Removes `key`; true when it was there.
    pub fn delete(&mut self, t: Table, key: &[u8]) -> Result<bool> {
        let mut table = self.txn.open_table(t.def())?;
        remove(&self.log, &mut table, t, key)
    }

    /// Removes every entry of a table.
    pub fn clear(&mut self, t: Table) -> Result<()> {
        if t.spill {
            let table = self.txn.open_table(t.def())?;
            let mut l = self.log.borrow_mut();
            scan_table(&table, Bound::Unbounded, Bound::Unbounded, false, &mut |_, v| {
                l.release(v);
                true
            })?;
        }
        self.txn.delete_table(t.def())?;
        Ok(())
    }

    fn files(&self) -> Files {
        self.log.borrow().logs.files()
    }

    /// Commits without waiting for the disk (for tests and bulk loads); a later durable commit
    /// makes it durable too.
    pub fn set_durable(&mut self, durable: bool) -> Result<()> {
        self.durable = durable;
        Ok(())
    }

    /// Makes the changes visible, and durable (unless [`WriteTxn::set_durable`] said not to)
    /// before it returns: see [`Group`].
    pub fn commit(mut self) -> Result<()> {
        use std::sync::atomic::Ordering::SeqCst;
        self.log.get_mut().save(&self.txn)?;
        if let Some(keep) = self.finish.take() {
            return self.commit_finish(keep);
        }
        self.txn.set_durability(redb::Durability::None)?;
        let logs = self.log.get_mut().logs.clone();
        {
            let _publish = logs.publish.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            self.txn.commit()?;
            self.log.get_mut().committed();
        }
        let me = self.group.committed.fetch_add(1, SeqCst) + 1;
        {
            // the idle readers saw less than this commit
            let mut idle = lock(&self.idle);
            idle.generation += 1;
            idle.txns.clear();
        }
        if !self.durable {
            return Ok(());
        }
        let mut synced = self
            .group
            .synced
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *synced >= me {
            // a sync begun after this commit has been made
            return Ok(());
        }
        // with the write transaction held no one appends to the log or commits: every commit
        // numbered up to here is made, and every value they spilled is in the log
        let sync = self.db.begin_write()?;
        let upto = self.group.committed.load(SeqCst);
        // the values spilled before the B-tree that points at them
        self.log.get_mut().logs.sync()?;
        sync.commit()?;
        *synced = upto;
        Ok(())
    }

    /// A compaction's last commit: durable, after which the set of log files is that of the
    /// generations `keep`, and the other files are removed. A reader takes its snapshot and
    /// its set of files together: one with the new set began after this commit, and refers to
    /// those generations only; one with the old set has those files open until it ends.
    fn commit_finish(mut self, keep: Vec<u32>) -> Result<()> {
        use std::sync::atomic::Ordering::SeqCst;
        let logs = self.log.get_mut().logs.clone();
        logs.sync()?;
        self.txn.set_durability(redb::Durability::Immediate)?;
        let gone = {
            let _publish = logs.publish.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            self.txn.commit()?;
            let gone = logs.retain(&keep);
            self.log.get_mut().committed();
            gone
        };
        let n = self.group.committed.fetch_add(1, SeqCst) + 1;
        {
            let mut synced = self
                .group
                .synced
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *synced = (*synced).max(n);
        }
        {
            let mut idle = lock(&self.idle);
            idle.generation += 1;
            idle.txns.clear();
        }
        for f in gone {
            f.remove();
        }
        Ok(())
    }

    /// Discards the changes (as dropping does).
    pub fn abort(self) -> Result<()> {
        self.txn.abort()?;
        Ok(())
    }
}

/// Writing a table: a [`WriteTxn`], or a [`Writer`] of one.
pub trait Write: Reader {
    /// Sets the value of `key`.
    fn put(&mut self, t: Table, key: &[u8], value: &[u8]) -> Result<()>;
    /// Removes `key`; true when it was there.
    fn delete(&mut self, t: Table, key: &[u8]) -> Result<bool>;
}

impl Write for WriteTxn {
    fn put(&mut self, t: Table, key: &[u8], value: &[u8]) -> Result<()> {
        WriteTxn::put(self, t, key, value)
    }

    fn delete(&mut self, t: Table, key: &[u8]) -> Result<bool> {
        WriteTxn::delete(self, t, key)
    }
}

type RwTable<'a> = redb::Table<'a, &'static [u8], &'static [u8]>;

/// A [`WriteTxn`]'s tables, each opened once (redb looks a table up when it is opened and
/// writes its root back when it is closed: for many writes, once). Made by
/// [`WriteTxn::writer`]; dropped before the transaction commits.
pub struct Writer<'a> {
    txn: &'a redb::WriteTransaction,
    tables: std::cell::RefCell<Vec<(&'static str, RwTable<'a>)>>,
    log: &'a std::cell::RefCell<TxnLog>,
}

impl WriteTxn {
    /// A writer of this transaction that keeps its tables open.
    pub fn writer(&self) -> Writer<'_> {
        Writer {
            txn: &self.txn,
            tables: Default::default(),
            log: &self.log,
        }
    }
}

impl<'a> Writer<'a> {
    fn slot(&self, t: Table) -> Option<usize> {
        self.tables.borrow().iter().position(|(n, _)| *n == t.name)
    }

    /// The index of a table in the cache, opening it (when the cache is free to change).
    fn open(&self, t: Table) -> Result<Option<usize>> {
        if let Some(i) = self.slot(t) {
            return Ok(Some(i));
        }
        let Ok(mut tabs) = self.tables.try_borrow_mut() else {
            return Ok(None);
        };
        tabs.push((t.name, self.txn.open_table(t.def())?));
        Ok(Some(tabs.len() - 1))
    }

    /// Runs `f` on a table for reading: the cached one, or (inside a scan of another table,
    /// when the cache is in use) one opened for this read alone.
    fn read<T>(&self, t: Table, f: impl FnOnce(&dyn ReadOnly) -> Result<T>) -> Result<T> {
        match self.open(t)? {
            Some(i) => {
                let tabs = self.tables.borrow();
                f(&tabs[i].1)
            }
            None => {
                let tab = self.txn.open_table(t.def())?;
                f(&tab)
            }
        }
    }

    fn with_mut<T>(&mut self, t: Table, f: impl FnOnce(&mut RwTable<'a>) -> Result<T>) -> Result<T> {
        let i = match self.open(t)? {
            Some(i) => i,
            None => unreachable!("a writer is not written to inside its own scans"),
        };
        f(&mut self.tables.get_mut()[i].1)
    }
}

/// What reading a table needs, for read-only and writable tables alike.
trait ReadOnly {
    fn get_bytes(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    fn scan_bytes(
        &self,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        rev: bool,
        f: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<()>;
    fn count(&self) -> Result<u64>;
}

impl<T: ReadableTable<&'static [u8], &'static [u8]>> ReadOnly for T {
    fn get_bytes(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.get(key)?.map(|v| v.value().to_vec()))
    }

    fn scan_bytes(
        &self,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        rev: bool,
        f: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<()> {
        scan_table(self, lo, hi, rev, f)
    }

    fn count(&self) -> Result<u64> {
        Ok(self.len()?)
    }
}

impl Reader for Writer<'_> {
    fn get(&self, t: Table, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let v = self.read(t, |tab| tab.get_bytes(key))?;
        v.map(|v| resolve(&self.log.borrow().logs.files(), t, v)).transpose()
    }

    fn scan(
        &self,
        t: Table,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        rev: bool,
        f: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<()> {
        let files = self.log.borrow().logs.files();
        scan_resolved(&files, t, f, |f| self.read(t, |tab| tab.scan_bytes(lo, hi, rev, f)))
    }

    fn len(&self, t: Table) -> Result<u64> {
        self.read(t, |tab| tab.count())
    }

    fn stored_len(&self, t: Table, key: &[u8]) -> Result<Option<u64>> {
        Ok(self.read(t, |tab| tab.get_bytes(key))?.map(|v| raw_len(t, &v)))
    }

    fn scan_keys(
        &self,
        t: Table,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        rev: bool,
        f: &mut dyn FnMut(&[u8]) -> bool,
    ) -> Result<()> {
        self.read(t, |tab| tab.scan_bytes(lo, hi, rev, &mut |k, _| f(k)))
    }
}

impl Write for Writer<'_> {
    fn put(&mut self, t: Table, key: &[u8], value: &[u8]) -> Result<()> {
        let log = self.log;
        self.with_mut(t, |tab| insert(log, tab, t, key, value))
    }

    fn delete(&mut self, t: Table, key: &[u8]) -> Result<bool> {
        let log = self.log;
        self.with_mut(t, |tab| remove(log, tab, t, key))
    }
}

impl Reader for WriteTxn {
    fn get(&self, t: Table, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let table = self.txn.open_table(t.def())?;
        let v = table.get(key)?.map(|v| v.value().to_vec());
        v.map(|v| resolve(&self.files(), t, v)).transpose()
    }

    fn scan(
        &self,
        t: Table,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        rev: bool,
        f: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<()> {
        let table = self.txn.open_table(t.def())?;
        scan_resolved(&self.files(), t, f, |f| scan_table(&table, lo, hi, rev, f))
    }

    fn len(&self, t: Table) -> Result<u64> {
        let table = self.txn.open_table(t.def())?;
        let n = table.len()?;
        Ok(n)
    }

    fn stored_len(&self, t: Table, key: &[u8]) -> Result<Option<u64>> {
        let table = self.txn.open_table(t.def())?;
        let n = table.get(key)?.map(|v| raw_len(t, v.value()));
        Ok(n)
    }

    fn scan_keys(
        &self,
        t: Table,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        rev: bool,
        f: &mut dyn FnMut(&[u8]) -> bool,
    ) -> Result<()> {
        let table = self.txn.open_table(t.def())?;
        scan_table(&table, lo, hi, rev, &mut |k, _| f(k))
    }
}
