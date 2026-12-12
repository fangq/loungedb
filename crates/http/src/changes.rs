//! `GET/POST /{db}/_changes`: the normal, longpoll, continuous and eventsource feeds, as
//! `chttpd_db:changes_callback/2` writes them.

use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::http::{header, HeaderValue, Method};
use axum::response::Response;
use lounge_changes::{parse_since_vec, SeqVec, SinceVec};
use lounge_db::{ChangesStyle, OpenOptions};
use lounge_jvalue::{write_json_str, JValue, Object};
use tokio::sync::mpsc;

use crate::couch::{Couch, DbHandle};
use crate::util::{obj, s, ApiError, Req};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Feed {
    Normal,
    Longpoll,
    Continuous,
    EventSource,
}

#[derive(Clone, Debug)]
enum Filter {
    None,
    /// `/_db_updates`: the event documents of `_global_changes`, as event rows.
    DbEvents,
    DocIds(Vec<String>),
    Design,
    /// `_selector`: Mango.
    Selector(lounge_mango::Selector),
    /// A design document's filter function (or, for `_view`, a map function: the document
    /// passes when it emits). With the design document, for `require`.
    Js {
        ddoc: String,
        src: String,
        map: bool,
        req: String,
    },
}

/// A `_changes` request's arguments.
#[derive(Clone, Debug)]
struct Args {
    feed: Feed,
    /// A sequence per shard.
    since: SeqVec,
    limit: Option<u64>,
    descending: bool,
    include_docs: bool,
    /// With `include_docs`: attachment data inline.
    attachments: bool,
    att_encoding_info: bool,
    conflicts: bool,
    /// `times=true` (LoungeDB): each row's `time`, and `_times` in its document.
    times: bool,
    /// `since_time` (LoungeDB): only the changes written then or later (ms since 1970).
    since_time: Option<u64>,
    /// `folder` (LoungeDB): only the documents under this id prefix.
    folder: Option<String>,
    /// The response budget per document.
    max_inline: Option<u64>,
    style: ChangesStyle,
    filter: Filter,
    /// Heartbeat interval; with one, the feed runs until the client leaves.
    heartbeat: Option<Duration>,
    /// `heartbeat_seq=true`: heartbeats carry the sequence when it moved on.
    heartbeat_seq: bool,
    timeout: Duration,
    /// Documents with readers the user is not among are left out (`doc_readers`).
    doc_filter: Option<std::sync::Arc<crate::access::DocFilter>>,
}

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);
/// How often a feed of a database with shards on other nodes reads again.
const REMOTE_POLL: Duration = Duration::from_millis(500);

fn parse_args(h: &DbHandle, req: &Req) -> Result<Args, ApiError> {
    let feed = match req.param("feed").unwrap_or("normal") {
        "normal" => Feed::Normal,
        "longpoll" => Feed::Longpoll,
        "continuous" | "live" => Feed::Continuous,
        "eventsource" => Feed::EventSource,
        _ => {
            return Err(ApiError::bad_request(
                "Supported `feed` types: normal, continuous, live, longpoll, eventsource",
            ))
        }
    };
    let since_text = req.header("last-event-id").or(req.param("since")).unwrap_or("0");
    let since = match parse_since_vec(since_text, h.db.q()) {
        SinceVec::Seq(v) => v,
        SinceVec::Now => h.db.seq()?,
    };
    let style = match req.param("style").unwrap_or("main_only") {
        "main_only" => ChangesStyle::MainOnly,
        "all_docs" => ChangesStyle::AllDocs,
        _ => return Err(ApiError::bad_request("Invalid style: use main_only or all_docs")),
    };
    let body = if req.method == Method::POST && !req.body.is_empty() {
        req.json_object()?
    } else {
        Object::new()
    };
    let filter = match req.param("filter") {
        None => Filter::None,
        Some("_doc_ids") => {
            let ids = match req.json_param("doc_ids")? {
                Some(v) => Some(v),
                None => body.get("doc_ids").cloned(),
            };
            match ids {
                Some(JValue::Array(a)) if a.iter().all(|x| x.as_str().is_some()) => {
                    Filter::DocIds(a.iter().filter_map(|x| x.as_str().map(String::from)).collect())
                }
                _ => {
                    return Err(ApiError::bad_request(
                        "`doc_ids` filter parameter is not a list of doc ids.",
                    ))
                }
            }
        }
        Some("_design") => Filter::Design,
        // couch_changes:check_selector/1: every selector error is a bad_request
        Some("_selector") => match body.get("selector") {
            Some(sel @ JValue::Object(_)) => {
                Filter::Selector(crate::find::selector_of(sel).map_err(|e| ApiError::bad_request(e.reason))?)
            }
            Some(_) => return Err(ApiError::bad_request("Selector error: expected a JSON object")),
            None => return Err(ApiError::bad_request("Selector must be specified in POST payload")),
        },
        Some("_view") => {
            let v = req
                .param("view")
                .ok_or_else(|| ApiError::bad_request("`view` filter parameter is not provided."))?;
            let (d, name) = v
                .split_once('/')
                .ok_or_else(|| ApiError::bad_request("`view` must be of the form `designname/viewname`"))?;
            let ddoc =
                h.db.open_doc(&format!("_design/{d}"), &lounge_db::OpenOptions::default())
                    .map_err(|_| ApiError::not_found(format!("missing design document _design/{d}")))?;
            let src = ddoc
                .get("views")
                .and_then(|vs| vs.get(name))
                .and_then(|x| x.get("map"))
                .and_then(JValue::as_str);
            let src = src
                .ok_or_else(|| ApiError::not_found(format!("missing view {name} in _design/{d}")))?
                .to_string();
            Filter::Js {
                ddoc: to_json(&JValue::Object(ddoc)),
                src,
                map: true,
                req: String::new(),
            }
        }
        Some(f) => {
            let (d, name) = f
                .split_once('/')
                .ok_or_else(|| ApiError::bad_request("`filter` must be of the form `designname/filtername`"))?;
            let ddoc =
                h.db.open_doc(&format!("_design/{d}"), &lounge_db::OpenOptions::default())
                    .map_err(|_| ApiError::not_found(format!("missing design document _design/{d}")))?;
            let src = ddoc.get("filters").and_then(|fs| fs.get(name)).and_then(JValue::as_str);
            let src = src
                .ok_or_else(|| ApiError::not_found(format!("missing json key: {name}")))?
                .to_string();
            // the request object a filter sees: query parameters (and the body, when there is one)
            let mut query = Object::new();
            for (k, v) in &req.query {
                query.insert(k.as_str().into(), JValue::Str(v.as_str().into()));
            }
            let mut r = Object::new();
            r.insert("query".into(), JValue::Object(query));
            r.insert("body".into(), JValue::Object(body.clone()));
            r.insert("method".into(), JValue::Str(req.method.as_str().into()));
            Filter::Js {
                ddoc: to_json(&JValue::Object(ddoc)),
                src,
                map: false,
                req: to_json(&JValue::Object(r)),
            }
        }
    };
    let ms = |name: &str| -> Result<Option<Duration>, ApiError> {
        match req.param(name) {
            None => Ok(None),
            Some("true") => Ok(Some(DEFAULT_TIMEOUT)),
            Some(v) => v
                .parse::<u64>()
                .map(|n| Some(Duration::from_millis(n.max(1))))
                .map_err(|_| ApiError::bad_request(format!("Invalid {name}"))),
        }
    };
    Ok(Args {
        doc_filter: crate::access::doc_filter(h, req)?.map(std::sync::Arc::new),
        feed,
        since,
        limit: req.uint("limit")?,
        descending: req.flag_or("descending", false)?,
        include_docs: req.flag_or("include_docs", false)?,
        attachments: req.flag_or("attachments", false)?,
        att_encoding_info: req.flag_or("att_encoding_info", false)?,
        conflicts: req.flag_or("conflicts", false)?,
        times: req.flag_or("times", false)?,
        max_inline: req.max_inline,
        folder: match req.param("folder") {
            None => None,
            Some(f) => Some(crate::tree::folder_prefix(f, &crate::tree::delimiter(req)?)).filter(|p| !p.is_empty()),
        },
        since_time: match req.param("since_time") {
            None => None,
            Some(t) => Some(lounge_db::time::parse_since(t).ok_or_else(|| {
                ApiError::bad_request(
                    "since_time must be an ISO 8601 time (2026-12-10T09:30:00Z) or a span back from now (30s, 15m, 2h, 7d, 1w)",
                )
            })?),
        },
        style,
        filter,
        heartbeat: match req.param("heartbeat") {
            None => None,
            Some("true") => Some(DEFAULT_TIMEOUT),
            Some(v) => match v.parse::<i64>() {
                Ok(n) if n > 0 => Some(Duration::from_millis(n as u64)),
                Ok(_) => {
                    return Err(ApiError::bad_request(
                        "The heartbeat value should be a positive integer (in milliseconds).",
                    ))
                }
                Err(_) => {
                    return Err(ApiError::bad_request(
                        "Invalid heartbeat value. Expecting a positive integer value (in milliseconds).",
                    ))
                }
            },
        },
        heartbeat_seq: req.param("heartbeat_seq") == Some("true"),
        timeout: ms("timeout")?.unwrap_or(DEFAULT_TIMEOUT),
    })
}

/// One batch of change rows after `since`.
struct Batch {
    /// Each row with its sequence (as clients see it).
    rows: Vec<(String, String)>,
    /// The sequence to report or continue from.
    last_seq: SeqVec,
    pending: u64,
}

fn collect(h: &DbHandle, a: &Args, since: &SeqVec, limit: u64) -> Result<Batch, ApiError> {
    // the changes kept, each with the feed's sequence at it: where it was, with its shard's
    // part at the change
    let mut found: Vec<(SeqVec, lounge_db::Change)> = Vec::new();
    let mut progress = if a.descending {
        SeqVec::zero(h.db.q())
    } else {
        since.clone()
    };
    // descending: each shard's last row
    let mut last_found = SeqVec::zero(h.db.q());
    // a filter function's context, for this batch
    let js = match &a.filter {
        Filter::Js { ddoc, src, .. } => {
            let js = lounge_js::Js::with_defaults().map_err(js_error)?;
            js.set_ddoc(ddoc).map_err(js_error)?;
            let f = js.compile(src).map_err(js_error)?;
            Some((js, f))
        }
        _ => None,
    };
    let mut failed = None;
    let start = if a.descending {
        SeqVec::zero(h.db.q())
    } else {
        since.clone()
    };
    let resume = h.db.changes(&start, a.descending, a.style, &mut |shard, c| {
        if (found.len() as u64) >= limit {
            return false;
        }
        progress.0[shard] = c.seq;
        // changes are timed in sequence order: those before since_time are passed over
        if a.since_time.is_some_and(|t| c.time < t) {
            return true;
        }
        if a.folder.as_ref().is_some_and(|p| !c.id.starts_with(p.as_str())) {
            return true;
        }
        if let Some(f) = &a.doc_filter {
            if !c.deleted && !f.admits_id(h, &c.id) {
                return true;
            }
        }
        let keep = match &a.filter {
            Filter::None => true,
            Filter::DbEvents => crate::db_updates::event_of(&c.id).is_some(),
            Filter::DocIds(ids) => ids.contains(&c.id),
            Filter::Design => c.id.starts_with("_design/"),
            Filter::Selector(sel) => {
                let rev = c.revs.first().cloned();
                match h.db.open_doc(
                    &c.id,
                    &lounge_db::OpenOptions {
                        rev,
                        ..Default::default()
                    },
                ) {
                    Ok(d) => sel.matches(&JValue::Object(d)),
                    Err(_) => false,
                }
            }
            Filter::Js { map, req, .. } => {
                let (js, f) = js.as_ref().expect("compiled");
                let rev = c.revs.first().cloned();
                let doc = match h.db.open_doc(
                    &c.id,
                    &lounge_db::OpenOptions {
                        rev,
                        ..Default::default()
                    },
                ) {
                    Ok(d) => to_json(&JValue::Object(d)),
                    Err(_) => return true,
                };
                let r = if *map {
                    js.map(&[*f], &doc)
                        .map(|v| v.first().is_some_and(|x| x.as_ref().is_ok_and(|rows| !rows.is_empty())))
                } else {
                    js.filter(*f, &doc, req)
                };
                match r {
                    Ok(b) => b,
                    Err(e) => {
                        failed = Some(js_error(e));
                        return false;
                    }
                }
            }
        };
        if keep {
            last_found.0[shard] = c.seq;
            found.push((progress.clone(), c));
        }
        true
    })?;
    if let Some(e) = failed {
        return Err(e);
    }
    // ascending: where the shards' reads ended (the last change taken where the limit
    // stopped them); descending: the last rows
    let last_seq = if a.descending { last_found } else { resume };
    let mut rows = Vec::with_capacity(found.len());
    if matches!(a.filter, Filter::DbEvents) {
        for (seq, c) in found {
            let (db, kind) = crate::db_updates::event_of(&c.id).expect("filtered");
            let seq = seq.format();
            let row = obj(vec![("db_name", s(db)), ("type", s(kind)), ("seq", s(&seq))]);
            rows.push((seq, to_json(&row)));
        }
        return Ok(Batch {
            rows,
            last_seq,
            pending: 0,
        });
    }
    // include_docs: the page's documents read together, in one snapshot per shard
    let mut docs = if a.include_docs {
        let o = OpenOptions {
            conflicts: a.conflicts,
            attachments: a.attachments,
            att_encoding_info: a.att_encoding_info,
            times: a.times,
            max_inline: a.max_inline,
            ..Default::default()
        };
        let list: Vec<(String, Option<lounge_revtree::Rev>)> = found
            .iter()
            .map(|(_, c)| (c.id.clone(), c.revs.first().cloned()))
            .collect();
        h.db.open_docs_text(&list, &o)?.into_iter()
    } else {
        Vec::new().into_iter()
    };
    let mut rev_text = String::new();
    for (seq, c) in found {
        let seq = seq.format();
        let doc = if a.include_docs {
            match docs.next() {
                Some(Ok(d)) => Some(d),
                // over the response budget: said, not shown as a missing document
                Some(Err(e @ lounge_db::Error::Other { status: 413, .. })) => return Err(e.into()),
                _ => None,
            }
        } else {
            None
        };
        let mut text = Vec::with_capacity(96 + seq.len() + c.id.len() + doc.as_ref().map_or(0, Vec::len));
        text.extend_from_slice(b"{\"seq\":");
        write_json_str(&seq, &mut text);
        text.extend_from_slice(b",\"id\":");
        write_json_str(&c.id, &mut text);
        text.extend_from_slice(b",\"changes\":[");
        for (i, r) in c.revs.iter().enumerate() {
            if i > 0 {
                text.push(b',');
            }
            text.extend_from_slice(b"{\"rev\":");
            rev_text.clear();
            r.write_text(&mut rev_text);
            write_json_str(&rev_text, &mut text);
            text.push(b'}');
        }
        text.push(b']');
        if c.deleted {
            text.extend_from_slice(b",\"deleted\":true");
        }
        if a.times {
            text.extend_from_slice(b",\"time\":");
            if c.time == 0 {
                text.extend_from_slice(b"null");
            } else {
                write_json_str(&lounge_db::time::iso(c.time), &mut text);
            }
        }
        if a.include_docs {
            // the document's text goes in as it was read
            text.extend_from_slice(b",\"doc\":");
            match doc {
                Some(d) => text.extend_from_slice(&d),
                None => text.extend_from_slice(b"null"),
            }
        }
        text.push(b'}');
        rows.push((seq, String::from_utf8(text).expect("JSON text is UTF-8")));
    }
    let pending = if a.descending {
        0
    } else {
        h.db.pending_changes(&last_seq)?
    };
    Ok(Batch {
        rows,
        last_seq,
        pending,
    })
}

fn js_error(e: lounge_js::Error) -> ApiError {
    ApiError::new(500, "os_process_error", e.to_string())
}

fn to_json(v: &JValue) -> String {
    v.to_json_string()
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T, ApiError> + Send + 'static) -> Result<T, ApiError> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| ApiError::new(500, "internal_server_error", e.to_string()))?
}

/// Answers a `_changes` request.
pub async fn changes(couch: Arc<Couch>, db: String, req: Req) -> Result<Response, ApiError> {
    if req.method != Method::GET && req.method != Method::POST && req.method != Method::HEAD {
        return Err(ApiError::method_not_allowed("GET,POST,HEAD"));
    }
    let (h, args) = blocking(move || {
        let h = couch.get_db(&db)?;
        let a = parse_args(&h, &req)?;
        Ok((h, a))
    })
    .await?;
    stream_or_normal(h, args).await
}

/// The normal feed's one response, or a streamed one for the others.
async fn stream_or_normal(h: Arc<DbHandle>, args: Args) -> Result<Response, ApiError> {
    if args.feed == Feed::Normal {
        let (h2, a2) = (h.clone(), args.clone());
        let b = blocking(move || collect(&h2, &a2, &a2.since, a2.limit.unwrap_or(u64::MAX))).await?;
        let rows: Vec<&str> = b.rows.iter().map(|(_, r)| r.as_str()).collect();
        let text = format!(
            "{{\"results\":[\n{}\n],\n\"last_seq\":{}{}}}\n",
            rows.join(",\n"),
            to_json(&s(b.last_seq.format())),
            pending_field(&args, b.pending)
        );
        return Ok(respond(Body::from(text), false));
    }
    let (tx, rx) = mpsc::channel::<Bytes>(64);
    let eventsource = args.feed == Feed::EventSource;
    tokio::spawn(feed(h, args, tx));
    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|b| (Ok::<Bytes, std::convert::Infallible>(b), rx))
    });
    Ok(respond(Body::from_stream(stream), eventsource))
}

/// `,"pending":n` after `last_seq`; `/_db_updates` has none.
fn pending_field(a: &Args, pending: u64) -> String {
    if matches!(a.filter, Filter::DbEvents) {
        String::new()
    } else {
        format!(",\"pending\":{pending}")
    }
}

/// `GET /_db_updates` (`global_changes_httpd:handle_global_changes_req/1`): server admins
/// only; `feed`, `since`, `limit`, `descending`, `heartbeat` and `timeout` as for `_changes`.
pub async fn db_updates(couch: Arc<Couch>, req: Req) -> Result<Response, ApiError> {
    if req.method != Method::GET && req.method != Method::HEAD {
        return Err(ApiError::method_not_allowed("GET"));
    }
    crate::access::check_server_admin(&req)?;
    let (h, args) = blocking(move || {
        let h = couch.get_db(crate::db_updates::DB)?;
        let feed = match req.param("feed").unwrap_or("normal") {
            "normal" => Feed::Normal,
            "longpoll" => Feed::Longpoll,
            "continuous" => Feed::Continuous,
            "eventsource" => Feed::EventSource,
            _ => {
                return Err(ApiError::bad_request(
                    "Supported `feed` types: normal, continuous, longpoll, eventsource",
                ))
            }
        };
        let int = |name: &str| -> Result<Option<u64>, ApiError> {
            match req.param(name) {
                None => Ok(None),
                Some(v) => v
                    .parse::<u64>()
                    .map(Some)
                    .map_err(|_| ApiError::bad_request("invalid_integer")),
            }
        };
        let since = match parse_since_vec(req.param("since").unwrap_or("0"), h.db.q()) {
            SinceVec::Seq(v) => v,
            SinceVec::Now => h.db.seq()?,
        };
        let heartbeat = match req.param("heartbeat") {
            None | Some("false") => None,
            Some("true") => Some(DEFAULT_TIMEOUT),
            Some(_) => int("heartbeat")?.map(|n| Duration::from_millis(n.max(1))),
        };
        let a = Args {
            doc_filter: crate::access::doc_filter(&h, &req)?.map(std::sync::Arc::new),
            feed,
            since,
            limit: int("limit")?,
            descending: req.param("descending") == Some("true"),
            include_docs: false,
            attachments: false,
            att_encoding_info: false,
            conflicts: false,
            times: false,
            since_time: None,
            folder: None,
            max_inline: None,
            style: ChangesStyle::MainOnly,
            filter: Filter::DbEvents,
            heartbeat,
            heartbeat_seq: false,
            timeout: int("timeout")?.map_or(DEFAULT_TIMEOUT, |n| Duration::from_millis(n.max(1))),
        };
        Ok((h, a))
    })
    .await?;
    if args.limit == Some(0) && args.feed == Feed::Normal {
        let text = format!(
            "{{\"results\":[\n\n],\n\"last_seq\":{}}}\n",
            to_json(&s(args.since.format()))
        );
        return Ok(respond(Body::from(text), false));
    }
    stream_or_normal(h, args).await
}

fn respond(body: Body, eventsource: bool) -> Response {
    let mut r = Response::new(body);
    let h = r.headers_mut();
    let ct = if eventsource {
        "text/event-stream"
    } else {
        "application/json"
    };
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(ct));
    h.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(if eventsource { "no-cache" } else { "must-revalidate" }),
    );
    r
}

/// Streams a longpoll, continuous or eventsource feed until it is done or the client leaves.
async fn feed(h: Arc<DbHandle>, a: Args, tx: mpsc::Sender<Bytes>) {
    let server = h.server();
    let _counted = server.as_ref().map(|c| c.stats.feed());
    let send = |t: String| {
        let tx = tx.clone();
        async move { tx.send(Bytes::from(t)).await.is_ok() }
    };
    let mut updates = h.notifier.subscribe();
    updates.borrow_and_update();
    let deadline = (a.heartbeat.is_none()).then(|| tokio::time::Instant::now() + a.timeout);
    let mut since = a.since.clone();
    let mut sent = 0u64;
    let limit = a.limit.unwrap_or(u64::MAX);
    let mut last_seq = since.clone();
    let mut pending = 0;
    let mut beat_seq: Option<SeqVec> = None;
    if a.feed == Feed::Longpoll && !send("{\"results\":[\n".into()).await {
        return;
    }
    'outer: loop {
        let (h2, a2) = (h.clone(), a.clone());
        let s2 = since.clone();
        let batch = match blocking(move || collect(&h2, &a2, &s2, limit - sent)).await {
            Ok(b) => b,
            Err(_) => break,
        };
        for (seq, row) in &batch.rows {
            let line = match a.feed {
                Feed::Continuous => format!("{row}\n"),
                Feed::EventSource => format!("data: {}\nid: {}\n\n", row, to_json(&s(seq))),
                _ => format!("{}{}", if sent > 0 { ",\n" } else { "" }, row),
            };
            if !send(line).await {
                return;
            }
            sent += 1;
        }
        since = SeqVec(batch.last_seq.0.iter().zip(&since.0).map(|(a, b)| *a.max(b)).collect());
        last_seq = since.clone();
        pending = batch.pending;
        if sent >= limit || (a.feed == Feed::Longpoll && sent > 0) {
            break;
        }
        // wait for an update, a heartbeat or the end
        loop {
            let beat = a.heartbeat.map(tokio::time::sleep);
            let until = deadline.map(tokio::time::sleep_until);
            // biased: an update already waiting is sent before the timeout ends the feed
            tokio::select! {
                biased;
                r = updates.changed() => {
                    if r.is_err() || h.notifier.is_closed() {
                        break 'outer;
                    }
                    continue 'outer;
                }
                _ = async { beat.expect("guarded").await }, if a.heartbeat.is_some() => {
                    // chttpd_db:heartbeat_seq_due/2: the sequence once it differs from the last sent
                    let with_seq = a.heartbeat_seq && beat_seq.as_ref() != Some(&last_seq);
                    let seq_json = || to_json(&s(last_seq.format()));
                    let hb = match (a.feed, with_seq) {
                        (Feed::EventSource, true) => format!("event: heartbeat\ndata: \nid: {}\n\n", seq_json()),
                        (Feed::EventSource, false) => "event: heartbeat\ndata: \n\n".to_string(),
                        (Feed::Continuous, true) => {
                            format!("{{\"seq\":{},\"id\":null,\"changes\":[]}}\n", seq_json())
                        }
                        _ => "\n".to_string(),
                    };
                    if with_seq {
                        beat_seq = Some(last_seq.clone());
                    }
                    if !send(hb).await {
                        return;
                    }
                }
                _ = async { until.expect("guarded").await }, if deadline.is_some() => break 'outer,
                // shards on other nodes change with no notification here: look again
                _ = tokio::time::sleep(REMOTE_POLL), if h.db.has_remote() => continue 'outer,
                _ = tx.closed() => return,
            }
        }
    }
    let end = match a.feed {
        Feed::Continuous => format!(
            "{{\"last_seq\":{}{}}}\n",
            to_json(&s(last_seq.format())),
            pending_field(&a, pending)
        ),
        Feed::Longpoll => format!(
            "\n],\n\"last_seq\":{}{}}}\n",
            to_json(&s(last_seq.format())),
            pending_field(&a, pending)
        ),
        _ => String::new(),
    };
    if !end.is_empty() {
        send(end).await;
    }
}
