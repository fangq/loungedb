//! The value log: large values of "spilled" tables kept outside the B-tree, in an append-only
//! file next to the database file, as CouchDB's and jdai's files keep data: byte for byte,
//! appended. The B-tree holds a marker in their place (where the value is, how long, its
//! CRC-32).
//!
//! redb gives every value a run of pages whose size is a power of two, so a value just over
//! a power of two takes twice its size, and compressed values (of any size) a quarter to a
//! third more on average; compaction cannot give that back. The log has no such rounding.
//!
//! - **Files**: `<database file>.log.<generation>`, one per generation in use. Writers append
//!   to the current generation; compaction moves them to a new one and copies the values
//!   still in use from the older ones into another, then removes the older files. A store
//!   that never spilled a value has none.
//! - **What is committed**: the generations in use with the end of each, the one writers
//!   append to, and the bytes in use are kept in the store's own table, written by the commit
//!   that adds the markers. On open, a file longer than its committed end (appends of a
//!   commit that did not happen) is cut back, and files of other generations are removed.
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
/// The generations in use and their ends: (u32, u64) each.
const ENDS: &[u8] = b"ends";
const LIVE: &[u8] = b"live";
/// Present once the store's large values are all in the log (a store made with the log, or
/// compacted since): a file of an earlier layout "needs an upgrade" until then.
const LAYOUT: &[u8] = b"layout";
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

    pub(crate) fn write_at(&self, off: u64, data: &[u8]) -> Result<()> {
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
#[derive(Clone, Debug, Default)]
pub(crate) struct State {
    /// The generation writers append to.
    pub gen: u32,
    /// The generations in use, and where each ends.
    pub ends: std::collections::BTreeMap<u32, u64>,
    /// Bytes of spilled values in use, in all generations.
    pub live: u64,
    /// Whether the store is of the current layout (see [`LAYOUT`]).
    pub layout: bool,
}

impl State {
    /// Bytes of all generations.
    pub fn total(&self) -> u64 {
        self.ends.values().sum()
    }

    fn encode_ends(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.ends.len() * 12);
        for (g, e) in &self.ends {
            out.extend_from_slice(&g.to_be_bytes());
            out.extend_from_slice(&e.to_be_bytes());
        }
        out
    }

    fn decode_ends(b: &[u8]) -> std::collections::BTreeMap<u32, u64> {
        b.as_chunks::<12>()
            .0
            .iter()
            .map(|c| {
                (
                    u32::from_be_bytes(c[..4].try_into().expect("4 bytes")),
                    u64::from_be_bytes(c[4..].try_into().expect("8 bytes")),
                )
            })
            .collect()
    }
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
    /// Held by a commit from before redb's commit (which lets the next write transaction
    /// begin) until `state` is the committed one, and by a new write transaction to read
    /// `state`: otherwise the next transaction could begin with the state before that commit,
    /// and append over the values it committed.
    pub publish: Mutex<()>,
    /// The spilled tables (their names are kept in [`STATE`] for compaction).
    pub tables: Mutex<Vec<&'static str>>,
    /// Held while a compaction runs (one at a time).
    pub compacting: Mutex<()>,
    /// A new store, whose layout is to be recorded.
    pub fresh: bool,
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
        let mut fresh = false;
        match txn.open_table(STATE.def()) {
            Ok(t) => {
                use redb::ReadableTable;
                let get = |k: &[u8]| -> Result<Option<Vec<u8>>> { Ok(t.get(k)?.map(|v| v.value().to_vec())) };
                state.gen = u64_of(get(GEN)?) as u32;
                state.ends = match get(ENDS)? {
                    Some(b) => State::decode_ends(&b),
                    // the first layout: one generation
                    None => [(state.gen, u64_of(get(END)?))].into_iter().collect(),
                };
                state.live = u64_of(get(LIVE)?);
                state.layout = get(LAYOUT)?.is_some();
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
            Err(redb::TableError::TableDoesNotExist(_)) => {
                // a store made with the log is of the current layout from the start
                state.layout = txn.list_tables()?.next().is_none();
                fresh = state.layout;
            }
            Err(e) => return Err(e.into()),
        }
        state.ends.retain(|_, e| *e > 0);
        let mut files = HashMap::new();
        match base {
            Some(base) => {
                for (g, p) in log_files(base) {
                    if !state.ends.contains_key(&g) {
                        // a generation no longer in use, or that nothing refers to
                        let _ = std::fs::remove_file(&p);
                    }
                }
                for (g, end) in &state.ends {
                    let p = log_path(base, *g);
                    if !p.exists() {
                        return Err(corrupt(format!("the value log {} is missing", p.display())));
                    }
                    let f = LogFile::open(&p)?;
                    if f.size() < *end {
                        return Err(corrupt(format!(
                            "the value log {} is shorter than committed",
                            p.display()
                        )));
                    }
                    f.truncate(*end)?;
                    files.insert(*g, Arc::new(f));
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
            publish: Mutex::new(()),
            tables: Mutex::new(tables),
            compacting: Mutex::new(()),
            fresh,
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
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Keeps the files of the generations `keep` only (a compaction's end); the others are
    /// returned, for removal once the set without them is in place.
    pub fn retain(&self, keep: &[u32]) -> Vec<Arc<LogFile>> {
        let mut files = self.files.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        let (kept, old): (HashMap<u32, Arc<LogFile>>, HashMap<u32, Arc<LogFile>>) = files
            .iter()
            .map(|(g, f)| (*g, f.clone()))
            .partition(|(g, _)| keep.contains(g));
        *files = Arc::new(kept);
        old.into_values().collect()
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
}

impl TxnLog {
    /// The log of a write transaction just begun: the state the last commit left.
    pub fn new(logs: Arc<Logs>) -> TxnLog {
        let state = {
            let _published = logs.publish.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            logs.state()
        };
        TxnLog {
            logs,
            state,
            changed: false,
            new_tables: Vec::new(),
        }
    }

    /// Appends a value; its marker.
    pub fn append(&mut self, t: Table, value: &[u8]) -> Result<[u8; MARKER_LEN]> {
        let len = u32::try_from(value.len()).map_err(|_| corrupt("a value of 4 GiB or more"))?;
        self.note_table(t);
        let gen = self.state.gen;
        let f = self.logs.file_for_append(gen)?;
        let end = self.state.ends.entry(gen).or_insert(0);
        let off = *end;
        f.write_at(off, value)?;
        *end += value.len() as u64;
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

    /// Records that `t` spills (once per table), for compaction to find it.
    pub fn note_table(&mut self, t: Table) {
        if !self.new_tables.contains(&t.name)
            && !self
                .logs
                .tables
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains(&t.name)
        {
            self.new_tables.push(t.name);
            self.changed = true;
        }
    }

    /// A spilled value removed or replaced: its bytes are no longer in use.
    pub fn release(&mut self, old: &[u8]) {
        if let Some(m) = Marker::decode(old) {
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
        t.insert(GEN, &(self.state.gen as u64).to_be_bytes()[..])?;
        t.insert(ENDS, &self.state.encode_ends()[..])?;
        t.insert(LIVE, &self.state.live.to_be_bytes()[..])?;
        if self.state.layout {
            t.insert(LAYOUT, &[1u8][..])?;
        }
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
        *self
            .logs
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = self.state.clone();
        self.logs
            .tables
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend(self.new_tables.drain(..));
    }
}
