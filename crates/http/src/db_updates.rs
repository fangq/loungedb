//! `/_db_updates`, as CouchDB's global_changes application gives it: database events
//! (`created`, `updated`, `deleted`) are written as documents `<event>:<db>` with empty bodies
//! into `_global_changes`, in batches, and the feed is that database's changes, each row
//! turned into `{"db_name", "type", "seq"}` (`global_changes_httpd`).
//!
//! Without a `_global_changes` database nothing is recorded and the feed is `not_found`, as in
//! CouchDB; `[global_changes] update_db = false` stops the recording.

use std::collections::BTreeSet;
use std::sync::{Condvar, Mutex, OnceLock, Weak};
use std::time::Duration;

use lounge_db::{Doc, Revs};

use crate::couch::Couch;

/// The database the events go to.
pub const DB: &str = "_global_changes";

/// How long events gather before they are written (`[global_changes] max_write_delay` in
/// CouchDB, which waits longer: one write per batch is cheap here).
const BATCH_DELAY: Duration = Duration::from_millis(25);

/// The events not yet written, and the writer thread's wake-up.
#[derive(Default)]
pub struct Events {
    pending: Mutex<BTreeSet<String>>,
    wake: Condvar,
    started: OnceLock<()>,
}

impl Events {
    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeSet<String>> {
        self.pending.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Records `kind` (`created`, `updated`, `deleted`) for a database, starting the writer on
    /// first use. The events database's own updates are not recorded.
    pub fn record(&self, couch: &Weak<Couch>, kind: &str, db: &str) {
        if db == DB {
            return;
        }
        self.started.get_or_init(|| {
            let me = couch.clone();
            let _ = std::thread::Builder::new()
                .name("db-updates".into())
                .spawn(move || writer(me));
        });
        let mut p = self.lock();
        if p.insert(format!("{kind}:{db}")) && p.len() == 1 {
            self.wake.notify_one();
        }
    }

    /// Waits for events, then gathers them for a moment and takes them. `None` once the server
    /// is gone.
    fn take(&self, couch: &Weak<Couch>) -> Option<Vec<String>> {
        let mut p = self.lock();
        while p.is_empty() {
            if couch.strong_count() == 0 {
                return None;
            }
            p = self
                .wake
                .wait_timeout(p, Duration::from_secs(1))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
        drop(p);
        std::thread::sleep(BATCH_DELAY);
        Some(std::mem::take(&mut *self.lock()).into_iter().collect())
    }
}

fn writer(couch: Weak<Couch>) {
    loop {
        let Some(events) = couch.upgrade().map(|c| c.db_events.clone()) else {
            return;
        };
        let Some(ids) = events.take(&couch) else { return };
        let Some(c) = couch.upgrade() else { return };
        write(&c, ids);
    }
}

/// Writes a batch: each event document gets a new revision.
fn write(couch: &Couch, ids: Vec<String>) {
    if crate::node::setting(couch, "global_changes", "update_db").as_deref() == Some("false") {
        return;
    }
    let Ok(h) = couch.get_db(DB) else { return };
    let docs = ids
        .into_iter()
        .map(|id| {
            let revs = match h.db.get_doc(&id, None).ok().and_then(|d| d.rev()) {
                Some(r) => Revs {
                    start: r.pos,
                    ids: vec![r.id],
                },
                None => Revs::default(),
            };
            Doc {
                id,
                revs,
                ..Default::default()
            }
        })
        .collect();
    if h.db.update_docs(docs, Default::default()).is_ok() {
        if let Ok(i) = h.db.info() {
            h.notifier.notify(i.update_seq);
        }
    }
}

/// An event document's id as a feed row's `(db_name, type)`; `None` for other documents.
pub fn event_of(id: &str) -> Option<(&str, &str)> {
    let (kind, db) = id.split_once(':')?;
    matches!(kind, "created" | "updated" | "deleted").then_some((db, kind))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_ids() {
        assert_eq!(event_of("created:a/b"), Some(("a/b", "created")));
        assert_eq!(event_of("updated:x:y"), Some(("x:y", "updated")));
        assert_eq!(event_of("_design/x"), None);
        assert_eq!(event_of("other:x"), None);
    }
}
