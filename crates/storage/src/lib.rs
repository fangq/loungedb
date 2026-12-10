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

mod blocks;
pub use blocks::CountBlocks;

use std::ops::Bound;
use std::path::Path;

use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition, TableError};

/// A table: a name, constant for the life of the data.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Table(pub &'static str);

impl Table {
    fn def(self) -> TableDefinition<'static, &'static [u8], &'static [u8]> {
        TableDefinition::new(self.0)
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
    txns: Vec<(redb::ReadTransaction, Opened)>,
}

/// Idle read transactions kept at most.
const IDLE_MAX: usize = 16;

fn lock(idle: &std::sync::Mutex<Idle>) -> std::sync::MutexGuard<'_, Idle> {
    idle.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Store {
    /// Opens the file at `path`, creating it when it does not exist.
    pub fn open(path: impl AsRef<Path>) -> Result<Store> {
        Ok(Store {
            db: std::sync::Arc::new(redb::Database::create(path)?),
            idle: Default::default(),
            group: Default::default(),
        })
    }

    /// A database held in memory, gone when dropped.
    pub fn in_memory() -> Result<Store> {
        let db = redb::Database::builder().create_with_backend(redb::backends::InMemoryBackend::new())?;
        Ok(Store {
            db: std::sync::Arc::new(db),
            idle: Default::default(),
            group: Default::default(),
        })
    }

    /// A snapshot of everything committed so far.
    pub fn read(&self) -> Result<ReadTxn> {
        let (generation, kept) = {
            let mut idle = lock(&self.idle);
            (idle.generation, idle.txns.pop())
        };
        let (txn, tables) = match kept {
            Some(k) => k,
            // begun after the generation was read: no older than its commit
            None => (self.db.begin_read()?, Vec::new()),
        };
        Ok(ReadTxn {
            txn: Some(txn),
            tables: std::cell::RefCell::new(tables),
            home: Some((self.idle.clone(), generation)),
        })
    }

    /// Starts the write transaction (waits while another one is open).
    pub fn write(&self) -> Result<WriteTxn> {
        Ok(WriteTxn {
            txn: self.db.begin_write()?,
            idle: self.idle.clone(),
            durable: true,
            db: self.db.clone(),
            group: self.group.clone(),
        })
    }

    /// The bytes holding data (stored and metadata) and the free ones (fragmented). Briefly
    /// takes the write transaction.
    pub fn space(&self) -> Result<(u64, u64)> {
        let w = self.db.begin_write()?;
        let st = w.stats()?;
        let out = (st.stored_bytes() + st.metadata_bytes(), st.fragmented_bytes());
        w.abort()?;
        Ok(out)
    }

    /// Gives free space back to the file system. False when there was nothing to do.
    /// Needs exclusive access: no transaction may be open.
    pub fn compact(&mut self) -> Result<bool> {
        lock(&self.idle).txns.clear();
        // a write transaction holds the database too (for its group sync): with one open,
        // there is nothing this may do
        match std::sync::Arc::get_mut(&mut self.db) {
            Some(db) => Ok(db.compact(redb::CompactionMode::Balanced)?),
            None => Ok(false),
        }
    }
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
            idle.txns.push((txn, std::mem::take(self.tables.get_mut())));
        }
    }
}

impl ReadTxn {
    fn table(&self, t: Table) -> Result<Option<std::sync::Arc<RoTable>>> {
        if let Some((_, tab)) = self.tables.borrow().iter().find(|(n, _)| *n == t.0) {
            return Ok(tab.clone());
        }
        let txn = self.txn.as_ref().expect("a read transaction until dropped");
        let tab = match txn.open_table(t.def()) {
            Ok(table) => Some(std::sync::Arc::new(table)),
            Err(TableError::TableDoesNotExist(_)) => None,
            Err(e) => return Err(e.into()),
        };
        self.tables.borrow_mut().push((t.0, tab.clone()));
        Ok(tab)
    }
}

impl Reader for ReadTxn {
    fn get(&self, t: Table, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let Some(table) = self.table(t)? else { return Ok(None) };
        let v = table.get(key)?.map(|v| v.value().to_vec());
        Ok(v)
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
            Some(table) => scan_table(&*table, lo, hi, rev, f),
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
}

impl WriteTxn {
    /// Sets the value of `key`.
    pub fn put(&mut self, t: Table, key: &[u8], value: &[u8]) -> Result<()> {
        let mut table = self.txn.open_table(t.def())?;
        table.insert(key, value)?;
        Ok(())
    }

    /// Removes `key`; true when it was there.
    pub fn delete(&mut self, t: Table, key: &[u8]) -> Result<bool> {
        let mut table = self.txn.open_table(t.def())?;
        let was = table.remove(key)?.is_some();
        Ok(was)
    }

    /// Removes every entry of a table.
    pub fn clear(&mut self, t: Table) -> Result<()> {
        self.txn.delete_table(t.def())?;
        Ok(())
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
        self.txn.set_durability(redb::Durability::None)?;
        self.txn.commit()?;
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
        // every commit numbered up to here was made before this sync begins
        let upto = self.group.committed.load(SeqCst);
        self.db.begin_write()?.commit()?;
        *synced = upto;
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
}

impl WriteTxn {
    /// A writer of this transaction that keeps its tables open.
    pub fn writer(&self) -> Writer<'_> {
        Writer {
            txn: &self.txn,
            tables: Default::default(),
        }
    }
}

impl<'a> Writer<'a> {
    fn slot(&self, t: Table) -> Option<usize> {
        self.tables.borrow().iter().position(|(n, _)| *n == t.0)
    }

    /// The index of a table in the cache, opening it (when the cache is free to change).
    fn open(&self, t: Table) -> Result<Option<usize>> {
        if let Some(i) = self.slot(t) {
            return Ok(Some(i));
        }
        let Ok(mut tabs) = self.tables.try_borrow_mut() else {
            return Ok(None);
        };
        tabs.push((t.0, self.txn.open_table(t.def())?));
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
        self.read(t, |tab| tab.get_bytes(key))
    }

    fn scan(
        &self,
        t: Table,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        rev: bool,
        f: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<()> {
        self.read(t, |tab| tab.scan_bytes(lo, hi, rev, f))
    }

    fn len(&self, t: Table) -> Result<u64> {
        self.read(t, |tab| tab.count())
    }
}

impl Write for Writer<'_> {
    fn put(&mut self, t: Table, key: &[u8], value: &[u8]) -> Result<()> {
        self.with_mut(t, |tab| {
            tab.insert(key, value)?;
            Ok(())
        })
    }

    fn delete(&mut self, t: Table, key: &[u8]) -> Result<bool> {
        self.with_mut(t, |tab| Ok(tab.remove(key)?.is_some()))
    }
}

impl Reader for WriteTxn {
    fn get(&self, t: Table, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let table = self.txn.open_table(t.def())?;
        let v = table.get(key)?.map(|v| v.value().to_vec());
        Ok(v)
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
        scan_table(&table, lo, hi, rev, f)
    }

    fn len(&self, t: Table) -> Result<u64> {
        let table = self.txn.open_table(t.def())?;
        let n = table.len()?;
        Ok(n)
    }
}
