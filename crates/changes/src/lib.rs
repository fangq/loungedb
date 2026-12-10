//! lounge-changes: update sequences as clients see them, and update notification for
//! `_changes` feeds.
//!
//! **Sequences.** CouchDB 2+ answers with opaque strings, even on one node: `"<sum>-<opaque>"`
//! (`fabric_view_changes:pack_seqs/1`). Clients pass them back unchanged; some read the numeric
//! prefix. loungedb writes `"<n>-<opaque>"` with base64url of a versioned payload, so a later
//! clustered form can carry more, and reads back anything CouchDB clients send: that form,
//! plain integers, numeric strings, `now`, and (as CouchDB does) any undecodable value as 0.
//!
//! **Notification.** A [`Notifier`] per database broadcasts its latest update sequence;
//! longpoll and continuous feeds wait on a [`Notifier::subscribe`] receiver.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use tokio::sync::watch;

/// The version byte of the opaque part.
const SEQ_V1: u8 = 1;

/// A sequence as loungedb writes it: `"<n>-<opaque>"`.
pub fn format_seq(n: u64) -> String {
    let mut payload = vec![SEQ_V1];
    payload.extend_from_slice(&n.to_be_bytes());
    format!("{n}-{}", URL_SAFE_NO_PAD.encode(payload))
}

/// Where a feed starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Since {
    /// After this sequence (0: from the start).
    Seq(u64),
    /// From the current end (`since=now`).
    Now,
}

/// Reads a `since` (or `last_seq`) value as a query parameter gives it: `now`, an integer, a
/// JSON string holding one of these, or a sequence as [`format_seq`] writes it (or CouchDB's
/// own `"<n>-<opaque>"`, by its numeric prefix). Anything else is 0, as CouchDB rewinds.
pub fn parse_since(text: &str) -> Since {
    let t = text.trim();
    let t = t.strip_prefix('"').and_then(|x| x.strip_suffix('"')).unwrap_or(t);
    if t == "now" {
        return Since::Now;
    }
    if let Ok(n) = t.parse::<u64>() {
        return Since::Seq(n);
    }
    if let Some((n, opaque)) = t.split_once('-') {
        if let Ok(n) = n.parse::<u64>() {
            // ours: check the payload agrees; CouchDB's (or anything else): trust the prefix
            if let Ok(p) = URL_SAFE_NO_PAD.decode(opaque) {
                if p.len() == 9 && p[0] == SEQ_V1 {
                    let mine = u64::from_be_bytes(p[1..].try_into().expect("8 bytes"));
                    return Since::Seq(mine);
                }
            }
            return Since::Seq(n);
        }
    }
    Since::Seq(0)
}

/// Broadcasts a database's update sequence.
#[derive(Debug)]
pub struct Notifier {
    tx: watch::Sender<u64>,
    closed: std::sync::atomic::AtomicBool,
}

impl Notifier {
    pub fn new(seq: u64) -> Notifier {
        Notifier {
            tx: watch::channel(seq).0,
            closed: Default::default(),
        }
    }

    /// The database is gone: wakes every feed, which then ends (as CouchDB's feeds end when
    /// their database is deleted).
    pub fn close(&self) {
        self.closed.store(true, std::sync::atomic::Ordering::Release);
        self.tx.send_modify(|_| {});
    }

    /// Whether [`Notifier::close`] was called.
    pub fn is_closed(&self) -> bool {
        self.closed.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Records a new update sequence and wakes the waiting feeds.
    pub fn notify(&self, seq: u64) {
        self.tx.send_if_modified(|cur| {
            if seq > *cur {
                *cur = seq;
                true
            } else {
                false
            }
        });
    }

    /// The latest sequence announced.
    pub fn current(&self) -> u64 {
        *self.tx.borrow()
    }

    /// A receiver for feeds: `changed().await` returns at the next update.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.tx.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sequences_round_trip() {
        for n in [0, 1, 42, u64::MAX] {
            let s = format_seq(n);
            assert!(s.starts_with(&format!("{n}-")));
            assert_eq!(parse_since(&s), Since::Seq(n));
            assert_eq!(parse_since(&format!("\"{s}\"")), Since::Seq(n));
        }
    }

    #[test]
    fn reads_what_clients_send() {
        assert_eq!(parse_since("now"), Since::Now);
        assert_eq!(parse_since("\"now\""), Since::Now);
        assert_eq!(parse_since("17"), Since::Seq(17));
        assert_eq!(parse_since("\"17\""), Since::Seq(17));
        // CouchDB 3's opaque sequences: the numeric prefix
        assert_eq!(parse_since("23-g1AAAACbeJzLYWBgYMpgTmHgz8tPSTV0MDQy1zMAQsMcoEQiQ1L9____szKYE5lzgQLsBkkWqZYmFti04DEoyQFIJtVDTWEEm2KQZG5mmoxNDx5j8liAJEMDkPoPN4kBbFKaiWmymakFNj1ZAP8uKG8"), Since::Seq(23));
        // anything else rewinds to the start
        for junk in ["", "abc", "-5", "x-y", "[1]"] {
            assert_eq!(parse_since(junk), Since::Seq(0), "{junk}");
        }
    }

    #[tokio::test]
    async fn feeds_wake_on_updates() {
        let n = Notifier::new(3);
        let mut rx = n.subscribe();
        n.notify(2); // older: ignored
        assert_eq!(n.current(), 3);
        let waiter = tokio::spawn(async move {
            rx.changed().await.unwrap();
            *rx.borrow()
        });
        tokio::task::yield_now().await;
        n.notify(5);
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
                .await
                .unwrap()
                .unwrap(),
            5
        );
    }
}
