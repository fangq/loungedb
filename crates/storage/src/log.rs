//! The value log: large values of "spilled" tables kept outside the B-tree, in an append-only
//! file next to the database file, as CouchDB's and jdai's files keep data: byte for byte,
//! appended. The B-tree holds a marker in their place (where the value is, how long, its
//! CRC-32).
//!
//! redb gives every value a run of pages whose size is a power of two, so a value just over
//! a power of two takes twice its size, and compressed values (of any size) a quarter to a
//! third more on average; compaction cannot give that back. The log has no such rounding.
//!
//! - **Files**: `<database file>.log.<generation>`; the generation changes when compaction
//!   copies the live values into a new file. A store that never spilled a value has none.
//! - **What is committed**: the generation, the end of the log and the bytes in use are kept
//!   in the store's own table, written by the commit that adds the markers. On open, a log
//!   longer than its committed end (appends of a commit that did not happen) is cut back, and
//!   files of other generations (a compaction cut short) are removed.
//! - **Durability**: a durable commit syncs the log before the B-tree, so a marker never
//!   points at bytes that did not reach the disk (see `Group`).
//! - **Snapshots**: a reader keeps the files of the generations it may meet; a compaction
//!   removes the old file only after its commit, and readers that began before it keep the
//!   file open until they end.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use crate::{Error, Result, Table};

/// A spilled value's marker starts with this byte. A value of a spilled table that starts
/// with it is always spilled (whatever its size), so a marker is never mistaken for a value.
pub(crate) const MARK: u8 = 0xB1;
/// Marker: MARK, generation (u32), offset (u64), length (u32), CRC-32 (u32); big-endian.
pub(crate) const MARKER_LEN: usize = 21;
/// Values of spilled tables this long or longer go to the log: a value that cannot share a
/// 4 KiB page with others gets pages of its own in redb, rounded up to a power of two.
pub const SPILL_MIN: usize = 4000;

/// The store's own table: the log's state, and the spilled tables' names.
pub(crate) const STATE: Table = Table::new("lounge_log");
const GEN: &[u8] = b"gen";
const END: &[u8] = b"end";
const LIVE: &[u8] = b"live";
const TABLE_PREFIX: &[u8] = b"t:";

/// Where a spilled value is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Marker {
    pub gen: u32,
    pub off: u64,
    pub len: u32,
    pub crc: u32,
}

impl Marker {
    pub fn encode(&self) -> [u8; MARKER_LEN] {
        let mut m = [0u8; MARKER_LEN];
        m[0] = MARK;
        m[1..5].copy_from_slice(&self.gen.to_be_bytes());
        m[5..13].copy_from_slice(&self.off.to_be_bytes());
        m[13..17].copy_from_slice(&self.len.to_be_bytes());
        m[17..21].copy_from_slice(&self.crc.to_be_bytes());
        m
    }

    pub fn decode(v: &[u8]) -> Option<Marker> {
        if v.len() != MARKER_LEN || v[0] != MARK {
            return None;
        }
        Some(Marker {
            gen: u32::from_be_bytes(v[1..5].try_into().ok()?),
            off: u64::from_be_bytes(v[5..13].try_into().ok()?),
            len: u32::from_be_bytes(v[13..17].try_into().ok()?),
            crc: u32::from_be_bytes(v[17..21].try_into().ok()?),
        })
    }
}

/// Whether a value of a spilled table goes to the log.
pub(crate) fn spills(value: &[u8]) -> bool {
    value.len() >= SPILL_MIN || value.first() == Some(&MARK)
}

fn corrupt(m: impl Into<String>) -> Error {
    Error::from(redb::StorageError::Corrupted(m.into()))
}

fn io(e: std::io::Error) -> Error {
    Error::from(redb::StorageError::Io(e))
}

/// One generation's file (or, for a store in memory, its bytes).
pub(crate) struct LogFile {
    backing: Backing,
    /// Appended to since its last sync.
    dirty: AtomicBool,
    /// Where it is, to remove it when a compaction replaces it.
    path: Option<PathBuf>,
}

enum Backing {
    File(std::fs::File),
    Mem(RwLock<Vec<u8>>),
}

impl LogFile {
    fn open(path: &Path) -> Result<LogFile> {
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(io)?;
        Ok(LogFile {
            backing: Backing::File(f),
            dirty: AtomicBool::new(false),
            path: Some(path.to_path_buf()),
        })
    }

    fn mem() -> LogFile {
        LogFile {
            backing: Backing::Mem(RwLock::new(Vec::new())),
            dirty: AtomicBool::new(false),
            path: None,
        }
    }

    fn write_at(&self, off: u64, data: &[u8]) -> Result<()> {
        self.dirty.store(true, Ordering::Release);
        match &self.backing {
            Backing::File(f) => write_all_at(f, data, off).map_err(io),
            Backing::Mem(m) => {
                let mut m = m.write().unwrap_or_else(std::sync::PoisonError::into_inner);
                let end = off as usize + data.len();
                if m.len() < end {
                    m.resize(end, 0);
                }
                m[off as usize..end].copy_from_slice(data);
                Ok(())
            }
        }
    }

    fn read_at(&self, off: u64, len: usize) -> Result<Vec<u8>> {
        let mut out = vec![0u8; len];
        match &self.backing {
            Backing::File(f) => read_exact_at(f, &mut out, off).map_err(io)?,
            Backing::Mem(m) => {
                let m = m.read().unwrap_or_else(std::sync::PoisonError::into_inner);
                let src = m
                    .get(off as usize..off as usize + len)
                    .ok_or_else(|| corrupt("a spilled value past the end of the log"))?;
                out.copy_from_slice(src);
            }
        }
        Ok(out)
    }

    /// Makes what was appended durable (nothing to do when nothing was).
    fn sync(&self) -> Result<()> {
        if self.dirty.swap(false, Ordering::AcqRel) {
            if let Backing::File(f) = &self.backing {
                if let Err(e) = f.sync_data() {
                    self.dirty.store(true, Ordering::Release);
                    return Err(io(e));
                }
            }
        }
        Ok(())
    }

    fn truncate(&self, len: u64) -> Result<()> {
        match &self.backing {
            Backing::File(f) => {
                if f.metadata().map_err(io)?.len() > len {
                    f.set_len(len).map_err(io)?;
                    f.sync_all().map_err(io)?;
                }
            }
            Backing::Mem(m) => m
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .truncate(len as usize),
        }
        Ok(())
    }

    /// Removes the file (its handle stays usable by whoever still holds it).
    pub fn remove(&self) {
        if let Some(p) = &self.path {
            let _ = std::fs::remove_file(p);
        }
    }

    fn size(&self) -> u64 {
        match &self.backing {
            Backing::File(f) => f.metadata().map_or(0, |m| m.len()),
            Backing::Mem(m) => m.read().unwrap_or_else(std::sync::PoisonError::into_inner).len() as u64,
        }
    }
}

#[cfg(unix)]
fn write_all_at(f: &std::fs::File, data: &[u8], off: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(f, data, off)
}

#[cfg(unix)]
fn read_exact_at(f: &std::fs::File, buf: &mut [u8], off: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(f, buf, off)
}

#[cfg(windows)]
fn write_all_at(f: &std::fs::File, mut data: &[u8], mut off: u64) -> std::io::Result<()> {
    while !data.is_empty() {
        let n = std::os::windows::fs::FileExt::seek_write(f, data, off)?;
        data = &data[n..];
        off += n as u64;
    }
    Ok(())
}

#[cfg(windows)]
fn read_exact_at(f: &std::fs::File, mut buf: &mut [u8], mut off: u64) -> std::io::Result<()> {
    while !buf.is_empty() {
        let n = std::os::windows::fs::FileExt::seek_read(f, buf, off)?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf = &mut buf[n..];
        off += n as u64;
    }
    Ok(())
}

/// Syncs the directory holding `path`, so that a file just made there stays after a crash
/// (where the system allows opening a directory: not on Windows).
fn sync_dir(path: &Path) {
    #[cfg(unix)]
    if let Some(d) = path.parent() {
        let d = if d.as_os_str().is_empty() { Path::new(".") } else { d };
        if let Ok(f) = std::fs::File::open(d) {
            let _ = f.sync_all();
        }
    }
    #[cfg(not(unix))]
    let _ = path;
}

/// The files a reader may meet, by generation.
pub(crate) type Files = Arc<HashMap<u32, Arc<LogFile>>>;

/// The committed state of the log.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct State {
    pub gen: u32,
    pub end: u64,
    pub live: u64,
}

/// A store's log, shared by its transactions.
pub(crate) struct Logs {
    /// The database file (none in memory).
    base: Option<PathBuf>,
    /// The files of the generations in use; replaced (not changed) when that set changes, so
    /// a reader can keep the set it began with. Held for reading while a reader takes its
    /// snapshot, and for writing while a compaction commits and changes it.
    pub files: RwLock<Files>,
    /// As of the last commit (write transactions run one at a time).
    pub state: Mutex<State>,
    /// The spilled tables (their names are kept in [`STATE`] for compaction).
    pub tables: Mutex<Vec<&'static str>>,
}

/// The path of a generation's file.
pub(crate) fn log_path(base: &Path, gen: u32) -> PathBuf {
    let mut name = base.file_name().unwrap_or_default().to_os_string();
    name.push(format!(".log.{gen}"));
    base.with_file_name(name)
}

/// The log files next to a database file, with their generations.
pub fn log_files(base: &Path) -> Vec<(u32, PathBuf)> {
    let (Some(dir), Some(name)) = (base.parent(), base.file_name()) else {
        return Vec::new();
    };
    let prefix = format!("{}.log.", name.to_string_lossy());
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter_map(|e| {
            let n = e.file_name().to_string_lossy().into_owned();
            let g = n.strip_prefix(&prefix)?.parse().ok()?;
            Some((g, base.with_file_name(n)))
        })
        .collect()
}

fn u64_of(v: Option<Vec<u8>>) -> u64 {
    v.and_then(|v| v.try_into().ok()).map(u64::from_be_bytes).unwrap_or(0)
}

impl Logs {
    /// The log of a store just opened: its committed state read, the current file cut back
    /// to its committed end, other generations' files removed.
    pub fn open(base: Option<&Path>, txn: &redb::ReadTransaction) -> Result<Logs> {
        let mut state = State::default();
        let mut tables = Vec::new();
        match txn.open_table(STATE.def()) {
            Ok(t) => {
                use redb::ReadableTable;
                let get = |k: &[u8]| -> Result<Option<Vec<u8>>> { Ok(t.get(k)?.map(|v| v.value().to_vec())) };
                state.gen = u64_of(get(GEN)?) as u32;
                state.end = u64_of(get(END)?);
                state.live = u64_of(get(LIVE)?);
                for e in t.range(TABLE_PREFIX..)? {
                    let (k, _) = e?;
                    let Some(name) = k.value().strip_prefix(TABLE_PREFIX) else {
                        break;
                    };
                    // names live as long as the store: a handful, leaked once per open
                    let name: &'static str = Box::leak(String::from_utf8_lossy(name).into_owned().into_boxed_str());
                    tables.push(name);
                }
            }
            Err(redb::TableError::TableDoesNotExist(_)) => {}
            Err(e) => return Err(e.into()),
        }
        let mut files = HashMap::new();
        match base {
            Some(base) => {
                for (g, p) in log_files(base) {
                    if g != state.gen || state.end == 0 {
                        // a compaction cut short, or a log nothing refers to
                        let _ = std::fs::remove_file(&p);
                    }
                }
                if state.end > 0 {
                    let p = log_path(base, state.gen);
                    if !p.exists() {
                        return Err(corrupt(format!("the value log {} is missing", p.display())));
                    }
                    let f = LogFile::open(&p)?;
                    if f.size() < state.end {
                        return Err(corrupt(format!(
                            "the value log {} is shorter than committed",
                            p.display()
                        )));
                    }
                    f.truncate(state.end)?;
                    files.insert(state.gen, Arc::new(f));
                }
            }
            None => {
                files.insert(state.gen, Arc::new(LogFile::mem()));
            }
        }
        Ok(Logs {
            base: base.map(Path::to_path_buf),
            files: RwLock::new(Arc::new(files)),
            state: Mutex::new(state),
            tables: Mutex::new(tables),
        })
    }

    pub fn files(&self) -> Files {
        self.files
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// The file of generation `gen`, made (and added to the set) when there is none yet.
    pub fn file_for_append(&self, gen: u32) -> Result<Arc<LogFile>> {
        if let Some(f) = self.files().get(&gen) {
            return Ok(f.clone());
        }
        let f = Arc::new(match &self.base {
            Some(b) => {
                let p = log_path(b, gen);
                let f = LogFile::open(&p)?;
                // the new file's name, durable as its contents will be
                sync_dir(&p);
                f
            }
            None => LogFile::mem(),
        });
        let mut files = self.files.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut set = (**files).clone();
        set.insert(gen, f.clone());
        *files = Arc::new(set);
        Ok(f)
    }

    /// Syncs every file appended to since its last sync.
    pub fn sync(&self) -> Result<()> {
        for f in self.files().values() {
            f.sync()?;
        }
        Ok(())
    }

    /// Bytes of the log files.
    pub fn size(&self) -> u64 {
        self.files().values().map(|f| f.size()).sum()
    }

    pub fn state(&self) -> State {
        *self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Reads a spilled value from the files a transaction may meet.
pub(crate) fn read(files: &HashMap<u32, Arc<LogFile>>, m: &Marker) -> Result<Vec<u8>> {
    let f = files
        .get(&m.gen)
        .ok_or_else(|| corrupt(format!("no value log of generation {}", m.gen)))?;
    let v = f.read_at(m.off, m.len as usize)?;
    if crc32fast::hash(&v) != m.crc {
        return Err(corrupt(format!(
            "a spilled value (generation {}, offset {}) fails its checksum",
            m.gen, m.off
        )));
    }
    Ok(v)
}

/// A write transaction's view of the log: where its appends go, and what it changes.
pub(crate) struct TxnLog {
    pub logs: Arc<Logs>,
    /// The state the transaction began with, then as its appends and removals change it.
    pub state: State,
    pub changed: bool,
    /// Tables spilled to for the first time by this transaction.
    pub new_tables: Vec<&'static str>,
    /// A compaction's transaction: appends go to a new generation.
    pub rewrite: Option<u32>,
}

impl TxnLog {
    pub fn new(logs: Arc<Logs>) -> TxnLog {
        let state = logs.state();
        TxnLog {
            logs,
            state,
            changed: false,
            new_tables: Vec::new(),
            rewrite: None,
        }
    }

    /// Appends a value; its marker.
    pub fn append(&mut self, t: Table, value: &[u8]) -> Result<[u8; MARKER_LEN]> {
        let len = u32::try_from(value.len()).map_err(|_| corrupt("a value of 4 GiB or more"))?;
        if !self
            .logs
            .tables
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(&t.name)
            && !self.new_tables.contains(&t.name)
        {
            self.new_tables.push(t.name);
        }
        let gen = self.rewrite.unwrap_or(self.state.gen);
        let f = self.logs.file_for_append(gen)?;
        let off = self.state.end;
        f.write_at(off, value)?;
        self.state.end += value.len() as u64;
        self.state.live += value.len() as u64;
        self.changed = true;
        Ok(Marker {
            gen,
            off,
            len,
            crc: crc32fast::hash(value),
        }
        .encode())
    }

    /// A spilled value removed or replaced: its bytes are no longer in use.
    pub fn release(&mut self, old: &[u8]) {
        if let Some(m) = Marker::decode(old).filter(|m| m.gen == self.rewrite.unwrap_or(self.state.gen)) {
            self.state.live = self.state.live.saturating_sub(m.len as u64);
            self.changed = true;
        }
    }

    /// Writes the transaction's changes to the log's state into the store's table.
    pub fn save(&mut self, txn: &redb::WriteTransaction) -> Result<()> {
        if !self.changed {
            return Ok(());
        }
        let mut t = txn.open_table(STATE.def())?;
        t.insert(GEN, &(self.rewrite.unwrap_or(self.state.gen) as u64).to_be_bytes()[..])?;
        t.insert(END, &self.state.end.to_be_bytes()[..])?;
        t.insert(LIVE, &self.state.live.to_be_bytes()[..])?;
        for name in &self.new_tables {
            let mut k = TABLE_PREFIX.to_vec();
            k.extend_from_slice(name.as_bytes());
            t.insert(&k[..], &[][..])?;
        }
        Ok(())
    }

    /// After the commit: the log's state is the transaction's.
    pub fn committed(&mut self) {
        if !self.changed {
            return;
        }
        let mut st = self
            .logs
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *st = self.state;
        if let Some(g) = self.rewrite {
            st.gen = g;
        }
        self.logs
            .tables
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend(self.new_tables.drain(..));
    }
}
