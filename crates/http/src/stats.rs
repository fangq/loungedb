//! Server statistics: `/_node/{node}/_stats` (as `couch_stats` reports them) and
//! `/_node/{node}/_prometheus` (as `couch_prometheus` writes them, text format 2.0).
//!
//! Kept: HTTP requests, by method and by status code; request time (a histogram over the
//! latest requests); open databases; clients reading feeds; uptime.

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use lounge_jvalue::{JValue, Object};

use crate::couch::Couch;
use crate::util::{obj, s};

const METHODS: [&str; 7] = ["COPY", "DELETE", "GET", "HEAD", "OPTIONS", "POST", "PUT"];
/// The status codes CouchDB counts (`stats_descriptions.cfg`).
const CODES: [u16; 24] = [
    200, 201, 202, 204, 206, 301, 302, 304, 400, 401, 403, 404, 405, 406, 409, 412, 413, 414, 415, 416, 417, 500, 501,
    503,
];
/// Request times kept for the percentiles.
const WINDOW: usize = 1024;

#[derive(Default)]
pub struct Stats {
    requests: AtomicU64,
    methods: [AtomicU64; METHODS.len()],
    codes: [AtomicU64; CODES.len()],
    /// Clients reading a longpoll, continuous or eventsource feed now.
    feeds: AtomicI64,
    times: Mutex<Times>,
    /// Passwords checked against the cache (a fast hash), and against their stored hash (a
    /// slow one), as CouchDB's `password_hashing_fast` and `password_hashing_slow` count them.
    pub(crate) password_fast: AtomicU64,
    pub(crate) password_slow: AtomicU64,
}

#[derive(Default)]
struct Times {
    /// The latest request times in ms, as a ring.
    recent: Vec<f64>,
    next: usize,
    n: u64,
    sum: f64,
}

impl Stats {
    /// Counts a finished request.
    pub fn request(&self, method: &str, status: u16, took: Duration) {
        self.requests.fetch_add(1, Ordering::Relaxed);
        if let Some(i) = METHODS.iter().position(|m| *m == method) {
            self.methods[i].fetch_add(1, Ordering::Relaxed);
        }
        if let Some(i) = CODES.iter().position(|c| *c == status) {
            self.codes[i].fetch_add(1, Ordering::Relaxed);
        }
        let ms = took.as_secs_f64() * 1000.0;
        let mut t = self.times.lock().unwrap_or_else(|e| e.into_inner());
        if t.recent.len() < WINDOW {
            t.recent.push(ms);
        } else {
            let at = t.next;
            t.recent[at] = ms;
        }
        t.next = (t.next + 1) % WINDOW;
        t.n += 1;
        t.sum += ms;
    }

    /// A feed started; the guard counts it until dropped.
    pub fn feed(&self) -> FeedGuard<'_> {
        self.feeds.fetch_add(1, Ordering::Relaxed);
        FeedGuard(self)
    }

    fn histogram(&self) -> Histogram {
        let t = self.times.lock().unwrap_or_else(|e| e.into_inner());
        let mut v = t.recent.clone();
        v.sort_by(f64::total_cmp);
        let pct = |p: f64| -> f64 {
            if v.is_empty() {
                0.0
            } else {
                v[(((v.len() - 1) as f64) * p).round() as usize]
            }
        };
        let mean = if v.is_empty() {
            0.0
        } else {
            v.iter().sum::<f64>() / v.len() as f64
        };
        Histogram {
            n: v.len(),
            min: v.first().copied().unwrap_or(0.0),
            max: v.last().copied().unwrap_or(0.0),
            mean,
            percentiles: [(50, 0.5), (75, 0.75), (90, 0.9), (95, 0.95), (99, 0.99), (999, 0.999)]
                .map(|(k, p)| (k, pct(p))),
            total_n: t.n,
            total_sum: t.sum,
        }
    }
}

pub struct FeedGuard<'a>(&'a Stats);

impl Drop for FeedGuard<'_> {
    fn drop(&mut self) {
        self.0.feeds.fetch_sub(1, Ordering::Relaxed);
    }
}

struct Histogram {
    n: usize,
    min: f64,
    max: f64,
    mean: f64,
    percentiles: [(u32, f64); 6],
    /// Every request since the start (for Prometheus' `_sum` and `_count`).
    total_n: u64,
    total_sum: f64,
}

fn num(x: f64) -> JValue {
    JValue::Float(x)
}

fn stat(value: JValue, kind: &str, desc: &str) -> JValue {
    obj(vec![("value", value), ("type", s(kind)), ("desc", s(desc))])
}

fn count(n: u64) -> JValue {
    JValue::UInt(n)
}

/// `_stats`: `{"couchdb": {...}}` with each statistic's value, type and description.
pub fn to_json(couch: &Couch) -> JValue {
    let st = &couch.stats;
    let mut methods = Object::new();
    for (i, m) in METHODS.iter().enumerate() {
        methods.insert(
            (*m).into(),
            stat(
                count(st.methods[i].load(Ordering::Relaxed)),
                "counter",
                &format!("number of HTTP {m} requests"),
            ),
        );
    }
    let mut codes = Object::new();
    for (i, c) in CODES.iter().enumerate() {
        codes.insert(
            c.to_string().into(),
            stat(
                count(st.codes[i].load(Ordering::Relaxed)),
                "counter",
                &format!("number of HTTP {c} responses"),
            ),
        );
    }
    let h = st.histogram();
    let hist = obj(vec![
        ("min", num(h.min)),
        ("max", num(h.max)),
        ("arithmetic_mean", num(h.mean)),
        ("median", num(h.percentiles[0].1)),
        (
            "percentile",
            JValue::Array(
                h.percentiles
                    .iter()
                    .map(|(k, v)| JValue::Array(vec![JValue::UInt(u64::from(*k)), num(*v)]))
                    .collect(),
            ),
        ),
        ("n", JValue::UInt(h.n as u64)),
    ]);
    obj(vec![(
        "couchdb",
        obj(vec![
            (
                "httpd",
                obj(vec![
                    (
                        "requests",
                        stat(
                            count(st.requests.load(Ordering::Relaxed)),
                            "counter",
                            "number of HTTP requests",
                        ),
                    ),
                    (
                        "clients_requesting_changes",
                        stat(
                            JValue::Int(st.feeds.load(Ordering::Relaxed)),
                            "gauge",
                            "number of clients for continuous _changes",
                        ),
                    ),
                ]),
            ),
            ("httpd_request_methods", JValue::Object(methods)),
            ("httpd_status_codes", JValue::Object(codes)),
            (
                "request_time",
                stat(hist, "histogram", "length of a request inside CouchDB without MochiWeb"),
            ),
            (
                "open_databases",
                stat(
                    JValue::UInt(couch.open_count() as u64),
                    "counter",
                    "number of open databases",
                ),
            ),
            (
                "password_hashing_fast",
                stat(
                    count(st.password_fast.load(Ordering::Relaxed)),
                    "counter",
                    "number of fast password hashes (cached)",
                ),
            ),
            (
                "password_hashing_slow",
                stat(
                    count(st.password_slow.load(Ordering::Relaxed)),
                    "counter",
                    "number of slow password hashes (uncached)",
                ),
            ),
        ]),
    )])
}

/// `_prometheus`: the same statistics in Prometheus' text format, with CouchDB's names.
pub fn to_prometheus(couch: &Couch) -> String {
    use std::fmt::Write;
    let st = &couch.stats;
    let mut out = String::new();
    let head = |out: &mut String, name: &str, kind: &str, desc: &str| {
        let _ = write!(out, "\n# HELP couchdb_{name} {desc}\n# TYPE couchdb_{name} {kind}\n");
    };
    head(&mut out, "httpd_requests_total", "counter", "number of HTTP requests");
    let _ = writeln!(
        out,
        "couchdb_httpd_requests_total {}",
        st.requests.load(Ordering::Relaxed)
    );
    head(
        &mut out,
        "httpd_request_methods",
        "counter",
        "number of HTTP requests by method",
    );
    for (i, m) in METHODS.iter().enumerate() {
        let _ = writeln!(
            out,
            "couchdb_httpd_request_methods{{method=\"{m}\"}} {}",
            st.methods[i].load(Ordering::Relaxed)
        );
    }
    head(
        &mut out,
        "httpd_status_codes",
        "counter",
        "number of HTTP responses by status code",
    );
    for (i, c) in CODES.iter().enumerate() {
        let _ = writeln!(
            out,
            "couchdb_httpd_status_codes{{code=\"{c}\"}} {}",
            st.codes[i].load(Ordering::Relaxed)
        );
    }
    head(
        &mut out,
        "httpd_clients_requesting_changes",
        "gauge",
        "number of clients for continuous _changes",
    );
    let _ = writeln!(
        out,
        "couchdb_httpd_clients_requesting_changes {}",
        st.feeds.load(Ordering::Relaxed)
    );
    let h = st.histogram();
    head(
        &mut out,
        "request_time_seconds",
        "summary",
        "length of a request inside CouchDB without MochiWeb",
    );
    for ((_, v), q) in h
        .percentiles
        .iter()
        .zip(["0.5", "0.75", "0.9", "0.95", "0.99", "0.999"])
    {
        let _ = writeln!(out, "couchdb_request_time_seconds{{quantile=\"{q}\"}} {}", v / 1000.0);
    }
    let _ = writeln!(out, "couchdb_request_time_seconds_sum {}", h.total_sum / 1000.0);
    let _ = writeln!(out, "couchdb_request_time_seconds_count {}", h.total_n);
    head(&mut out, "open_databases", "gauge", "number of open databases");
    let _ = writeln!(out, "couchdb_open_databases {}", couch.open_count());
    head(&mut out, "uptime_seconds", "counter", "couchdb uptime");
    let _ = writeln!(out, "couchdb_uptime_seconds {}", couch.uptime());
    head(&mut out, "dbs", "gauge", "number of databases");
    let _ = writeln!(out, "couchdb_dbs {}", couch.all_dbs().len());
    // LoungeDB: each database's usage counts
    let usage = crate::usage::all_db_totals(couch);
    if !usage.is_empty() {
        let _ = write!(
            out,
            "\n# HELP loungedb_db_usage_total usage counts of a database, by metric\n# TYPE loungedb_db_usage_total counter\n"
        );
        for (db, metric, n) in usage {
            let db = db.replace('\\', "\\\\").replace('"', "\\\"");
            let _ = writeln!(out, "loungedb_db_usage_total{{db=\"{db}\",metric=\"{metric}\"}} {n}");
        }
    }
    out
}
