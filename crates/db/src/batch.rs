//! Group updates: concurrent `update_docs` calls share one write transaction and one commit,
//! as `couch_db_updater` merges the updates queued for a database into one write.
//!
//! A caller applies its documents itself, in its own thread (with its own validator), to the
//! open transaction. While other callers are queued to apply theirs, it leaves the transaction
//! open and waits; the last one applied commits for all, and tells the others how it went. A
//! durable commit holds the store's write lock while the disk syncs, so the callers that arrive
//! meanwhile make the next batch, and one sync serves them all, where each would otherwise
//! begin a sync of its own.

use std::collections::HashMap;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Condvar, Mutex, MutexGuard};

use lounge_storage::WriteTxn;

use crate::Error;

/// At most this many calls share a commit.
const MAX_BATCH: usize = 256;

#[derive(Default)]
pub(crate) struct Batcher {
    state: Mutex<State>,
    finished: Condvar,
    /// Callers waiting to apply their documents.
    queued: AtomicUsize,
}

#[derive(Default)]
struct State {
    /// The open batch's transaction.
    txn: Option<WriteTxn>,
    /// The open batch's number.
    batch: u64,
    /// Calls applied to the open batch.
    members: usize,
    /// How each batch with callers waiting ended, and how many have yet to read it.
    outcomes: HashMap<u64, (Result<(), Error>, usize)>,
}

impl Batcher {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Runs `apply` in the open batch (or a new one, from `begin`), and returns once the batch
    /// is committed. An error from `apply`, or its panic, aborts the whole batch: the calls
    /// applied before it fail with that error too.
    pub(crate) fn run<T>(
        &self,
        begin: impl FnOnce() -> Result<WriteTxn, Error>,
        apply: impl FnOnce(&WriteTxn) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.queued.fetch_add(1, SeqCst);
        let mut st = self.lock();
        if st.txn.is_none() {
            match begin() {
                Ok(t) => st.txn = Some(t),
                Err(e) => {
                    self.queued.fetch_sub(1, SeqCst);
                    return Err(e);
                }
            }
        }
        let me = st.batch;
        let out = catch_unwind(AssertUnwindSafe(|| apply(st.txn.as_ref().expect("open"))));
        self.queued.fetch_sub(1, SeqCst);
        st.members += 1;
        let out = match out {
            Ok(Ok(t)) => t,
            Ok(Err(e)) => {
                self.end(&mut st, &e.to_string());
                return Err(e);
            }
            Err(p) => {
                self.end(&mut st, "an update panicked");
                drop(st);
                resume_unwind(p);
            }
        };
        if self.queued.load(SeqCst) > 0 && st.members < MAX_BATCH {
            // another caller will apply to this batch, and the last commits it
            loop {
                if let Some(o) = st.outcomes.get_mut(&me) {
                    let r = o.0.clone();
                    o.1 -= 1;
                    if o.1 == 0 {
                        st.outcomes.remove(&me);
                    }
                    return r.map(|_| out);
                }
                st = self.finished.wait(st).unwrap_or_else(|e| e.into_inner());
            }
        }
        // the last: commit for all, outside the lock (callers that come meanwhile begin the
        // next batch, once this commit lets them)
        let txn = st.txn.take().expect("open");
        let waiting = st.members - 1;
        st.members = 0;
        st.batch += 1;
        drop(st);
        let r = txn.commit().map_err(Error::from);
        if waiting > 0 {
            self.lock().outcomes.insert(me, (r.clone(), waiting));
            self.finished.notify_all();
        }
        r.map(|_| out)
    }

    /// Aborts the open batch (dropping its transaction) for the reason `why`: the calls
    /// waiting in it fail.
    fn end(&self, st: &mut State, why: &str) {
        st.txn = None;
        let waiting = st.members - 1;
        if waiting > 0 {
            let e = Error::Other {
                status: 500,
                error: "internal_server_error",
                reason: format!("an update committed with this one failed: {why}"),
            };
            st.outcomes.insert(st.batch, (Err(e), waiting));
        }
        st.members = 0;
        st.batch += 1;
        self.finished.notify_all();
    }
}
