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
        Ok(Store::with(db, logs))
    }

    /// A database held in memory, gone when dropped.
    pub fn in_memory() -> Result<Store> {
        let db = redb::Database::builder().create_with_backend(redb::backends::InMemoryBackend::new())?;
        let logs = Logs::open(None, &db.begin_read()?)?;
        Ok(Store::with(db, logs))
    }

    fn with(db: redb::Database, logs: Logs) -> Store {
        Store {
            db: std::sync::Arc::new(db),
            idle: Default::default(),
            group: Default::default(),
            logs: std::sync::Arc::new(logs),
        }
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
            st.fragmented_bytes() + log.end.saturating_sub(log.live),
        );
        w.abort()?;
        Ok(out)
    }

    /// Gives free space back to the file system: the value log rewritten without the values
    /// no longer in use (when they are a quarter of it or more, or when `spilled`, the tables
    /// that spill, still hold large values in the B-tree, as files from before the value log
    /// do), then the B-tree's free pages. False when there was nothing to do. Needs exclusive
    /// access: no transaction may be open.
    pub fn compact(&mut self, spilled: &[Table]) -> Result<bool> {
        let rewrote = self.compact_log(spilled)?;
        lock(&self.idle).txns.clear();
        // a write transaction holds the database too (for its group sync): with one open,
        // there is nothing this may do
        let shrank = match std::sync::Arc::get_mut(&mut self.db) {
            // a reader still open (one that began before) holds pages: their turn comes later
            Some(db) => match db.compact(redb::CompactionMode::Balanced) {
                Err(redb::CompactionError::TransactionInProgress) => false,
                r => r?,
            },
            None => false,
        };
        Ok(rewrote || shrank)
    }

    /// Copies the values in use into a new generation of the log, in one transaction.
    fn compact_log(&mut self, spilled: &[Table]) -> Result<bool> {
        let st = self.logs.state();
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
        let garbage = st.end.saturating_sub(st.live);
        let mut w = self.write()?;
        // the entries to copy: every spilled value, and large values still in the B-tree
        let mut moves: Vec<(Table, Vec<u8>)> = Vec::new();
        let mut inline = false;
        for t in &tables {
            let table = match w.txn.open_table(t.def()) {
                Ok(tab) => tab,
                Err(e) => return Err(e.into()),
            };
            scan_table(&table, Bound::Unbounded, Bound::Unbounded, false, &mut |k, v| {
                let marked = Marker::decode(v).is_some();
                if marked || log::spills(v) {
                    inline |= !marked;
                    moves.push((*t, k.to_vec()));
                }
                true
            })?;
        }
        if !inline && garbage.saturating_mul(4) < st.end.max(1) {
            w.abort()?;
            return Ok(false);
        }
        {
            let mut l = w.log.borrow_mut();
            let gen = st.gen + 1;
            l.rewrite = Some(gen);
            l.state = log::State { gen, end: 0, live: 0 };
            l.changed = true;
        }
        for (t, k) in &moves {
            if let Some(v) = w.get(*t, k)? {
                w.put(*t, k, &v)?;
            }
        }
        w.commit()?;
        Ok(true)
    }

    /// Bytes of the value log's files.
    pub fn log_size(&self) -> u64 {
        self.logs.size()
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
}

/// Inserts a value into a table, spilling it to the log when the table spills and the value
/// is large, and releasing the spilled value it replaces.
fn insert(log: &std::cell::RefCell<TxnLog>, table: &mut RwTable<'_>, t: Table, key: &[u8], value: &[u8]) -> Result<()> {
    if !t.spill {
        table.insert(key, value)?;
        return Ok(());
    }
    let mut l = log.borrow_mut();
    let old = if l.rewrite.is_none() {
        table.get(key)?.map(|v| v.value().to_vec())
    } else {
        // a compaction's copy: the old value is in the old generation, not counted anew
        None
    };
    if let Some(old) = old {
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
        if self.log.get_mut().rewrite.is_some() {
            return self.commit_rewrite();
        }
        self.txn.set_durability(redb::Durability::None)?;
        self.txn.commit()?;
        self.log.get_mut().committed();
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

    /// A compaction's commit: the new generation synced, then committed durably while no
    /// reader takes a snapshot, then the old generations' files dropped (readers that began
    /// before keep them open until they end) and removed.
    fn commit_rewrite(mut self) -> Result<()> {
        use std::sync::atomic::Ordering::SeqCst;
        let logs = self.log.get_mut().logs.clone();
        let gen = self.log.get_mut().rewrite.expect("a rewrite");
        logs.sync()?;
        let old: Vec<std::sync::Arc<log::LogFile>> = {
            let mut files = logs.files.write().unwrap_or_else(std::sync::PoisonError::into_inner);
            self.txn.set_durability(redb::Durability::Immediate)?;
            self.txn.commit()?;
            let (keep, old): (Vec<_>, Vec<_>) =
                files.iter().map(|(g, f)| (*g, f.clone())).partition(|(g, _)| *g == gen);
            *files = std::sync::Arc::new(keep.into_iter().collect());
            old.into_iter().map(|(_, f)| f).collect()
        };
        self.log.get_mut().committed();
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
        for f in old {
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
}
