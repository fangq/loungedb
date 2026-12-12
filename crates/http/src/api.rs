//! The endpoints, dispatched by path as `chttpd` does (`chttpd_db:db_req/2`,
//! `db_doc_req/3`, `chttpd_misc`).

use axum::http::{header, HeaderValue, Method};
use lounge_changes::format_seq;
use lounge_db::{AllDocs, AllDocsQuery, AttData, Doc, OpenOptions, OpenRevs, UpdateOptions};
use lounge_jvalue::{JValue, Object};
use lounge_revtree::Rev;

use lounge_search::analyzer::Flavor;

use crate::access;
use crate::couch::{validate_db_name, Couch, DbHandle};
use crate::multipart;
use crate::util::{json, obj, ok_with, s, with_etag, ApiError, ApiResult, Req};

/// The CouchDB version loungedb answers as (also in the `Server` header, lib.rs).
const VERSION: &str = "3.5.0";

/// `couch_util:url_encode`: all but letters, digits and `_.-:` as `%XX`.
pub(crate) fn url_encode(t: &str) -> String {
    let mut out = String::with_capacity(t.len());
    for b in t.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-' | b':') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// `chttpd:absolute_uri/2`: the request's scheme and host (`X-Forwarded-Host`, or the header
/// `[chttpd] x_forwarded_host` names, then `Host`) before `path`.
pub(crate) fn absolute_uri(couch: &Couch, req: &Req, path: &str) -> Option<HeaderValue> {
    let xhost = crate::node::setting(couch, "chttpd", "x_forwarded_host").unwrap_or_else(|| "X-Forwarded-Host".into());
    let host = req.header(&xhost).or_else(|| req.header("host")).unwrap_or("127.0.0.1");
    let xssl = crate::node::setting(couch, "chttpd", "x_forwarded_ssl").unwrap_or_else(|| "X-Forwarded-Ssl".into());
    let xproto =
        crate::node::setting(couch, "chttpd", "x_forwarded_proto").unwrap_or_else(|| "X-Forwarded-Proto".into());
    let scheme = if req.header(&xssl) == Some("on") || req.header(&xproto) == Some("https") {
        "https"
    } else {
        "http"
    };
    HeaderValue::from_str(&format!("{scheme}://{host}{path}")).ok()
}

/// Answers every request but the streaming `_changes` feeds.
pub fn dispatch(couch: &Couch, req: Req) -> ApiResult {
    // `/db/_design%2Fname/...` is `/db/_design/name/...` (with more after the id)
    let split: Option<Vec<&str>> = match req.path.as_slice() {
        [db, id, rest @ ..] if !rest.is_empty() && id.starts_with("_design/") && id.len() > 8 => {
            let mut p = vec![db.as_str(), "_design", &id[8..]];
            p.extend(rest.iter().map(String::as_str));
            Some(p)
        }
        _ => None,
    };
    let path: Vec<&str> = split.unwrap_or_else(|| req.path.iter().map(String::as_str).collect());
    match path.as_slice() {
        [] => welcome(couch, &req),
        ["_up"] => only(&req, &[Method::GET], || Ok(json(200, &obj(vec![("status", s("ok"))])))),
        ["_uuids"] => uuids(couch, &req),
        ["_node", rest @ ..] => crate::node::node(couch, rest, &req),
        ["_membership"] => crate::node::membership(couch, &req),
        ["_cluster_setup"] => crate::node::cluster_setup(couch, &req),
        ["_reshard", rest @ ..] => reshard_req(couch, rest, &req),
        ["_dbs_info"] => crate::node::dbs_info(couch, &req),
        ["_access"] => crate::levels::server_access(couch, &req),
        ["_find"] => crate::crossfind::cross_find(couch, &req),
        ["_search_analyze"] => crate::search::analyze_req(Flavor::Search, &req),
        ["_nouveau_analyze"] => crate::search::analyze_req(Flavor::Nouveau, &req),
        ["_cas", spec] => crate::raw::cas_req(couch, &req, Some(spec)),
        ["_snapshots", "_pinned"] => crate::snapshot::pinned(couch, &req),
        // the address NeuroJSON's digests link (`/io/cas.cgi?action=get&hash=...`)
        ["io", "cas.cgi"] => crate::raw::cas_req(couch, &req, None),
        ["_active_tasks"] | ["_scheduler", ..] => crate::replicate::scheduler(couch, &path, &req),
        ["_all_dbs"] => only(&req, &[Method::GET], || {
            access::check_server_admin(&req)?;
            let names = crate::node::list_dbs(couch, &req)?;
            Ok(json(200, &JValue::Array(names.into_iter().map(s).collect())))
        }),
        // the global endpoints have nothing under them
        ["_all_dbs" | "_dbs_info" | "_uuids" | "_up" | "_membership" | "_session" | "_replicate" | "_access" | "_find", _, ..] | ["_cas", _, _, ..] => {
            Err(ApiError::not_found("missing"))
        }
        [first, ..] if first.starts_with('_') && validate_db_name(first).is_err() => {
            Err(ApiError::new(400, "illegal_database_name", format!("Name: '{first}'. Only lowercase characters (a-z), digits (0-9), and any of the characters _, $, (, ), +, -, and / are allowed. Must begin with a letter.")))
        }
        [db] => db_req(couch, db, &req),
        [db, rest @ ..] => {
            let h = couch.get_db(db)?;
            // usage counts: who may see them is the database's own setting
            match rest {
                ["_stats"] => return crate::usage::db_stats(couch, &h, &req),
                [id, "_stats"] if !id.starts_with('_') => return crate::usage::doc_stats(couch, &h, id, &req),
                ["_design", d, "_stats"] => return crate::usage::doc_stats(couch, &h, &format!("_design/{d}"), &req),
                // a folder of files' counts
                [id, "_files", steps @ ..] if !id.starts_with('_') && req.param("stats").is_some() => {
                    return crate::files::files_req(couch, &h, id, steps, &req);
                }
                ["_design", d, "_files", steps @ ..] if req.param("stats").is_some() => {
                    return crate::files::files_req(couch, &h, &format!("_design/{d}"), steps, &req);
                }
                // a folder's counts: seen as the database's are
                ["_tree", steps @ ..]
                    if req.param("stats").is_some() && steps.last().is_none_or(|l| l.is_empty()) =>
                {
                    return crate::tree::tree_req(couch, &h, steps, &req);
                }
                _ => {}
            }
            access::check_member(couch, &h, &req)?;
            if matches!(rest, ["_all_docs", ..]) {
                access::check_users_listing(couch, &h, &req)?;
            }
            let reading = matches!(
                rest,
                ["_design_docs" | "_local_docs" | "_find" | "_aggregate" | "_explain" | "_bulk_get" | "_index", ..]
            ) || (req.method == Method::GET && req.param("open_revs").is_some());
            let view = matches!(rest, ["_design", _, "_view" | "_list" | "_search" | "_nouveau", ..]);
            if reading || view {
                access::check_users_reading(couch, &h, &req, view)?;
            }
            // a document with readers (doc_readers) the user is not among: not there, to read
            // it in any form, or to patch it (a patch's `test` reads it)
            if let [id, more @ ..] = rest {
                let reads = matches!(req.method, Method::GET | Method::HEAD | Method::PATCH)
                    || req.method.as_str() == "COPY"
                    || more.first() == Some(&"_jpath");
                if reads && !id.starts_with('_') {
                    if let Some(f) = access::doc_filter(&h, &req)? {
                        if !f.admits_id(&h, id) {
                            return Err(access::hidden());
                        }
                    }
                }
            }
            let admin_only = matches!(
                rest,
                ["_compact", ..] | ["_view_cleanup"] | ["_search_cleanup"] | ["_nouveau_cleanup"] | ["_purge"]
            ) || (matches!(rest, ["_revs_limit"]) && req.method == Method::PUT);
            if admin_only {
                access::check_db_admin(&h, &req)?;
            }
            match rest {
                ["_shards", ..] | ["_sync_shards"] => crate::shardmap::shards_req(couch, &h, rest, &req),
                ["_all_docs"] => all_docs(&h, &req, Listing::All),
                ["_design_docs"] => all_docs(&h, &req, Listing::Design),
                ["_local_docs"] => all_docs(&h, &req, Listing::Local),
                ["_all_docs", "queries"] => all_docs_queries(&h, &req, Listing::All),
                ["_design_docs", "queries"] => all_docs_queries(&h, &req, Listing::Design),
                ["_local_docs", "queries"] => all_docs_queries(&h, &req, Listing::Local),
                ["_bulk_docs"] => only(&req, &[Method::POST], || bulk_docs(couch, &h, &req)),
                ["_index", rest @ ..] => crate::find::index_req(couch, &h, rest, &req),
                ["_find"] => crate::find::find(&h, &req),
                ["_aggregate"] => crate::aggregate::aggregate(couch, &h, &req),
                ["_aggregate", "_explain"] => crate::aggregate::explain(couch, &h, &req),
                ["_design", name, "_aggregate", a] => {
                    crate::aggregate::named_aggregate(couch, &h, &format!("_design/{name}"), a, &req)
                }
                ["_design", name, "_view", v, "_search"] => {
                    crate::search::view_search_req(couch, &h, &format!("_design/{name}"), v, &req)
                }
                ["_explain"] => crate::find::explain(&h, &req),
                ["_revs_diff"] => only(&req, &[Method::POST], || revs_diff(&h, &req, false)),
                ["_missing_revs"] => only(&req, &[Method::POST], || revs_diff(&h, &req, true)),
                ["_bulk_get"] => only(&req, &[Method::POST], || {
                    let r = bulk_get(&h, &req)?;
                    count_bulk_get(couch, db, &req);
                    Ok(r)
                }),
                ["_security"] => security(couch, &h, &req),
                ["_access"] => crate::levels::db_access(couch, &h, &req),
                ["_sizes"] => crate::sizes::db_sizes(&h, &req),
                [id, "_raw", steps @ ..] if !id.starts_with('_') => crate::raw::raw_req(couch, &h, id, steps, &req),
                [id, "_snapshot"] if !id.starts_with('_') => crate::snapshot::create(couch, &h, id, &req),
                [id, "_bundle"] if !id.starts_with('_') => crate::bundle::doc_bundle(couch, &h, id, &req),
                [id, "_snapshots", rest @ ..] if !id.starts_with('_') => {
                    crate::snapshot::snapshots_req(couch, &h, id, rest, &req)
                }
                ["_tree", steps @ ..] => crate::tree::tree_req(couch, &h, steps, &req),
                ["_revs_limit"] => revs_limit(&h, &req),
                ["_ensure_full_commit"] => only(&req, &[Method::POST], || {
                    Ok(json(201, &ok_with(vec![("instance_start_time", s("0"))])))
                }),
                ["_compact"] => only(&req, &[Method::POST], || {
                    // running from now on (set before this answers): a client polling
                    // compact_running waits for the end
                    if let Some(c) = couch.me.upgrade() {
                        crate::smoosh::compact_now(&c, &h, db);
                    }
                    // the shards of other nodes compact there
                    let remote: Vec<lounge_fabric::Remote> = h
                        .db
                        .shards()
                        .iter()
                        .flat_map(|r| r.copies().iter().filter_map(|s| s.remote().cloned()))
                        .collect();
                    if !remote.is_empty() {
                        std::thread::spawn(move || remote.iter().try_for_each(|r| r.compact()));
                    }
                    Ok(json(202, &ok_with(vec![])))
                }),
                // a design document's index, in its own file
                ["_compact", ddoc] => only(&req, &[Method::POST], || {
                    let ix = crate::views::index_of(&h, &format!("_design/{ddoc}"))?;
                    // made when missing, so that there is a file to compact
                    for d in h.db.local_shards() {
                        ix.file(d).map_err(crate::views::view_error)?;
                    }
                    if let Some(c) = couch.me.upgrade() {
                        crate::smoosh::compact_view_now(&c, &h, db, ix.sig);
                    }
                    // the shards of other nodes compact there
                    let remotes: Vec<lounge_fabric::Remote> =
                        h.db.shards()
                            .iter()
                            .flat_map(|r| r.copies().iter().filter_map(|s| s.remote().cloned()))
                            .collect();
                    if !remotes.is_empty() {
                        let ix = ix.clone();
                        std::thread::spawn(move || {
                            for r in remotes {
                                let _ = lounge_views::remote::remote_compact(&r, &ix);
                            }
                        });
                    }
                    Ok(json(202, &ok_with(vec![])))
                }),
                ["_view_cleanup"] => crate::views::cleanup(&h, &req),
                ["_temp_view"] => Err(ApiError::new(410, "gone", "Temporary views are not supported in CouchDB")),
                ["_purge"] => only(&req, &[Method::POST], || purge(&h, &req)),
                ["_purged_infos"] => only(&req, &[Method::GET], || purged_infos(&h)),
                ["_design", name] if req.method == Method::PATCH => {
                    crate::patch::patch_doc(couch, &h, &format!("_design/{name}"), &req)
                }
                ["_design", name] => doc_req(couch, &h, &format!("_design/{name}"), &req),
                ["_design", name, "_view", v] => crate::views::view(&h, &format!("_design/{name}"), v, &req),
                ["_design", name, "_view", v, "queries"] => crate::views::queries(&h, &format!("_design/{name}"), v, &req),
                ["_design", name, "_view", v, "_find"] => {
                    crate::viewfind::view_find(&h, &format!("_design/{name}"), v, &req)
                }
                ["_design", name, "_info"] => crate::views::info(&h, &format!("_design/{name}"), &req),
                ["_design", name, "_search", ix] => {
                    crate::search::search_req(couch, &h, &format!("_design/{name}"), ix, Flavor::Search, &req)
                }
                ["_design", name, "_nouveau", ix] => {
                    crate::search::search_req(couch, &h, &format!("_design/{name}"), ix, Flavor::Nouveau, &req)
                }
                ["_design", name, "_search_info", ix] => {
                    crate::search::info_req(&h, &format!("_design/{name}"), ix, Flavor::Search, false, &req)
                }
                ["_design", name, "_search_disk_size", ix] => {
                    crate::search::info_req(&h, &format!("_design/{name}"), ix, Flavor::Search, true, &req)
                }
                ["_design", name, "_nouveau_info", ix] => {
                    crate::search::info_req(&h, &format!("_design/{name}"), ix, Flavor::Nouveau, false, &req)
                }
                ["_search_cleanup"] => crate::search::cleanup_req(&h, Flavor::Search, &req),
                ["_nouveau_cleanup"] => crate::search::cleanup_req(&h, Flavor::Nouveau, &req),
                ["_index_info"] => crate::search::index_info_req(&h, &req),
                ["_hooks", rest @ ..] => crate::hooks::hooks_req(couch, &h, db, rest, &req),
                ["_local"] | ["_local/"] => Err(ApiError::bad_request("Invalid _local document id.")),
                ["_local", name] => doc_req(couch, &h, &format!("_local/{name}"), &req),
                ["_local", _, ..] => Err(ApiError::bad_request("_local documents do not accept attachments.")),
                // any other _-name is a document id to chttpd, refused when written
                [special, att @ ..]
                    if special.starts_with('_')
                        && !matches!(*special, "_design" | "_local")
                        && !special.starts_with("_design/")
                        && !special.starts_with("_local/")
                        && !matches!(req.method, Method::GET | Method::HEAD) =>
                {
                    if att.is_empty() {
                        doc_req(couch, &h, special, &req)
                    } else {
                        att_req(couch, &h, special, &att.join("/"), &req)
                    }
                }
                // an id sent as one encoded segment (_design%2Ffoo) is a document
                [special, ..]
                    if special.starts_with('_')
                        && !matches!(*special, "_design" | "_local")
                        && !special.starts_with("_design/")
                        && !special.starts_with("_local/") =>
                {
                    Err(ApiError::not_found(format!("unsupported endpoint {special}")))
                }
                [id] if req.method == Method::PATCH => crate::patch::patch_doc(couch, &h, id, &req),
                [id] => doc_req(couch, &h, id, &req),
                [id, "_jpath", p @ ..] if !id.starts_with('_') && matches!(req.method, Method::PUT | Method::DELETE) => {
                    crate::patch::jpath_write(couch, &h, id, &p.join("/"), &req)
                }
                [id, "_jpath", p @ ..] if !id.starts_with('_') => crate::ndarray::jpath(&h, id, &p.join("/"), &req),
                [id, "_region", p @ ..] if !id.starts_with('_') => crate::ndarray::region(couch, &h, id, &p.join("/"), &req),
                ["_design", name, "_update", rest @ ..] => {
                    crate::updates::update(couch, &h, &format!("_design/{name}"), rest, &req)
                }
                ["_design", name, "_show", rest @ ..] => {
                    crate::updates::show(couch, &h, &format!("_design/{name}"), rest, &req)
                }
                ["_design", name, "_list", rest @ ..] => {
                    crate::updates::list(couch, &h, &format!("_design/{name}"), rest, &req)
                }
                ["_design", name, "_jpath", p @ ..] => crate::ndarray::jpath(&h, &format!("_design/{name}"), &p.join("/"), &req),
                ["_design", name, "_files", steps @ ..] => {
                    crate::files::files_req(couch, &h, &format!("_design/{name}"), steps, &req)
                }
                ["_design", name, att @ ..] if !att[0].starts_with('_') => {
                    att_req(couch, &h, &format!("_design/{name}"), &att.join("/"), &req)
                }
                [id, "_size"] if !id.starts_with('_') => crate::sizes::doc_size(&h, id, &req),
                ["_design", name, "_size"] => crate::sizes::doc_size(&h, &format!("_design/{name}"), &req),
                [id, "_files", steps @ ..] if !id.starts_with('_') => crate::files::files_req(couch, &h, id, steps, &req),
                [id, att @ ..] if !id.starts_with('_') => att_req(couch, &h, id, &att.join("/"), &req),
                _ => Err(ApiError::not_found("design document handlers are not supported yet")),
            }
        }
    }
}

fn only(req: &Req, methods: &[Method], f: impl FnOnce() -> ApiResult) -> ApiResult {
    let m = if req.method == Method::HEAD {
        Method::GET
    } else {
        req.method.clone()
    };
    if methods.contains(&m) {
        f()
    } else {
        let names: Vec<&str> = methods.iter().map(Method::as_str).collect();
        Err(ApiError::method_not_allowed(&names.join(",")))
    }
}

fn welcome(couch: &Couch, req: &Req) -> ApiResult {
    only(req, &[Method::GET], || {
        Ok(json(
            200,
            &obj(vec![
                ("couchdb", s("Welcome")),
                ("version", s(VERSION)),
                ("git_sha", s("loungedb")),
                ("uuid", s(&couch.uuid)),
                ("features", JValue::Array(vec![])),
                (
                    "vendor",
                    obj(vec![("name", s("loungedb")), ("version", s(env!("CARGO_PKG_VERSION")))]),
                ),
            ]),
        ))
    })
}

fn uuids(couch: &Couch, req: &Req) -> ApiResult {
    only(req, &[Method::GET], || {
        let max = crate::node::setting(couch, "uuids", "max_count")
            .and_then(|m| m.parse().ok())
            .unwrap_or(1000u64);
        let n = match req.param("count") {
            None => 1,
            Some(c) => c
                .parse::<u64>()
                .map_err(|_| ApiError::bad_request("count must be a positive integer"))?,
        };
        if n > max {
            return Err(ApiError::bad_request("count parameter too large"));
        }
        let ids: Vec<String> = (0..n).map(|_| couch.doc_uuid()).collect();
        let etag: String = {
            use md5::Digest;
            md5::Md5::digest(ids.join(",").as_bytes())
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect()
        };
        let list = ids.into_iter().map(s).collect();
        let mut r = json(200, &obj(vec![("uuids", JValue::Array(list))]));
        let hs = r.headers_mut();
        hs.insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("must-revalidate, no-cache"),
        );
        hs.insert(
            header::EXPIRES,
            HeaderValue::from_static("Mon, 01 Jan 1990 00:00:00 GMT"),
        );
        hs.insert(header::PRAGMA, HeaderValue::from_static("no-cache"));
        Ok(with_etag(r, &etag))
    })
}

// ---- databases --------------------------------------------------------------------------------

pub(crate) fn db_info(couch: &Couch, h: &DbHandle) -> Result<JValue, ApiError> {
    let info = h.db.info()?;
    let file = couch.file_size(h.db.name()) as i64;
    // in use: what redb holds data in (CouchDB's active); never more than the file
    let active = h.db.space().map(|(used, _)| used as i64).unwrap_or(file);
    let active = if file > 0 { active.min(file - 1).max(0) } else { active };
    let purge_seq = h.db.purge_seq()?;
    Ok(obj(vec![
        ("instance_start_time", s("0")),
        ("db_name", s(h.db.name())),
        ("purge_seq", s(format_seq(purge_seq))),
        // a sequence per shard: what a feed resumes from
        ("update_seq", s(h.db.seq()?.format())),
        (
            "sizes",
            obj(vec![
                ("file", JValue::Int(file)),
                ("external", JValue::Int(active)),
                ("active", JValue::Int(active)),
            ]),
        ),
        // the keys before "sizes" (CouchDB 1.x), still given
        ("data_size", JValue::Int(active)),
        ("disk_size", JValue::Int(file)),
        ("props", obj(vec![])),
        ("doc_del_count", JValue::Int(info.doc_del_count as i64)),
        ("doc_count", JValue::Int(info.doc_count as i64)),
        ("disk_format_version", JValue::Int(8)),
        (
            "compact_running",
            JValue::Bool(h.compacting.load(std::sync::atomic::Ordering::Acquire)),
        ),
        ("cluster", {
            // q: the ranges; n: the copies of each (the most of any); w and r: as many
            // as answer (a write and a read need one copy)
            let n = h
                .map
                .as_ref()
                .and_then(|m| m.placement.iter().map(Vec::len).max())
                .unwrap_or(1)
                .max(1);
            obj(vec![
                ("q", JValue::Int(h.db.q() as i64)),
                ("n", JValue::Int(n as i64)),
                ("w", JValue::Int(1)),
                ("r", JValue::Int(1)),
            ])
        }),
        // what a LoungeDB replicator may ask of this database beyond CouchDB's protocol
        ("loungedb", obj(vec![("features", JValue::Array(vec![s("times")]))])),
    ]))
}

fn db_req(couch: &Couch, db: &str, req: &Req) -> ApiResult {
    if matches!(req.method, Method::PUT | Method::DELETE) {
        access::check_server_admin(req)?;
    } else {
        access::check_member(couch, &*couch.get_db(db)?, req)?;
    }
    match req.method {
        Method::GET | Method::HEAD => Ok(json(200, &db_info(couch, &*couch.get_db(db)?)?)),
        Method::PUT => {
            // ?q=: the number of shards (n, the copies of each, is 1 on one node)
            let q = match req.param("q") {
                None => None,
                Some(v) => match v.parse::<usize>() {
                    Ok(n) if (1..=256).contains(&n) => Some(n),
                    _ => return Err(ApiError::bad_request("q must be a positive integer")),
                },
            };
            let n = match req.param("n") {
                None => None,
                Some(v) => match v.parse::<usize>() {
                    Ok(x) if (1..=16).contains(&x) => Some(x),
                    _ => return Err(ApiError::bad_request("n must be a positive integer")),
                },
            };
            couch.create_db_qn(db, q, n)?;
            let mut r = json(201, &ok_with(vec![]));
            if let Some(v) = absolute_uri(couch, req, &format!("/{}", url_encode(db))) {
                r.headers_mut().insert(header::LOCATION, v);
            }
            Ok(r)
        }
        Method::DELETE => {
            if req.param("rev").is_some() {
                return Err(ApiError::bad_request(
                    "You tried to DELETE a database with a ?=rev parameter. Did you mean to DELETE a document instead?",
                ));
            }
            couch.delete_db(db)?;
            Ok(json(200, &ok_with(vec![])))
        }
        Method::POST => {
            let h = couch.get_db(db)?;
            let mut body = req.json_object()?;
            if !body.contains_key("_id") {
                body.insert("_id".into(), s(couch.doc_uuid()));
            }
            let id = body.get("_id").and_then(JValue::as_str).unwrap_or_default().to_string();
            let body = JValue::Object(body);
            let len = req.body.len().saturating_sub(lounge_db::jdata::payload_len(&body));
            put_doc(couch, &h, &id, Doc::from_json(body)?, len, req, None)
        }
        _ => Err(ApiError::method_not_allowed("DELETE,GET,HEAD,POST,PUT")),
    }
}

fn security(couch: &Couch, h: &DbHandle, req: &Req) -> ApiResult {
    match req.method {
        Method::GET | Method::HEAD => Ok(json(200, &access::sec_json(h)?)),
        Method::PUT => {
            // `[couchdb] users_db_security_editable` (chttpd_db:check_users_db_security_editable/2)
            let editable =
                crate::node::setting(couch, "couchdb", "users_db_security_editable").as_deref() == Some("true");
            if couch.is_users_db(h.db.name()) && !editable {
                return Err(ApiError::new(
                    403,
                    "forbidden",
                    "You can't edit the security object of the user database.",
                ));
            }
            access::check_db_admin(h, req)?;
            h.db.set_security(&req.json_body()?)?;
            Ok(json(200, &ok_with(vec![])))
        }
        _ => Err(ApiError::method_not_allowed("GET,PUT")),
    }
}

fn revs_limit(h: &DbHandle, req: &Req) -> ApiResult {
    match req.method {
        Method::GET | Method::HEAD => Ok(json(200, &JValue::Int(h.db.revs_limit()? as i64))),
        Method::PUT => match req.json_body()? {
            JValue::Int(n) if n > 0 => {
                h.db.set_revs_limit(n as u64)?;
                Ok(json(200, &ok_with(vec![])))
            }
            _ => Err(ApiError::bad_request("Rev limit has to be an integer")),
        },
        _ => Err(ApiError::method_not_allowed("GET,PUT")),
    }
}

pub(crate) fn parse_rev(text: &str) -> Result<Rev, ApiError> {
    Rev::parse(text).map_err(|_| ApiError::bad_request("Invalid rev format"))
}

fn purge(h: &DbHandle, req: &Req) -> ApiResult {
    let body = req.json_object()?;
    let mut reqs = Vec::new();
    for (id, revs) in &body {
        let JValue::Array(revs) = revs else {
            return Err(ApiError::bad_request("revs must be a list"));
        };
        let revs: Result<Vec<Rev>, ApiError> = revs
            .iter()
            .map(|r| {
                r.as_str()
                    .ok_or_else(|| ApiError::bad_request("Invalid rev format"))
                    .and_then(parse_rev)
            })
            .collect();
        reqs.push((id.to_string(), revs?));
    }
    let purged = h.db.purge(&reqs)?;
    h.notify(h.db.info()?.update_seq);
    let mut out = Object::new();
    for ((id, _), revs) in reqs.iter().zip(purged) {
        out.insert(
            id.as_str().into(),
            JValue::Array(revs.iter().map(|r| s(r.to_string())).collect()),
        );
    }
    Ok(json(
        201,
        &obj(vec![("purge_seq", JValue::Null), ("purged", JValue::Object(out))]),
    ))
}

fn purged_infos(h: &DbHandle) -> ApiResult {
    let infos = h.db.purged_infos(0)?;
    let list = infos
        .iter()
        .map(|p| {
            obj(vec![
                ("id", s(&p.id)),
                ("revs", JValue::Array(p.revs.iter().map(|r| s(r.to_string())).collect())),
            ])
        })
        .collect();
    Ok(json(
        200,
        &obj(vec![
            ("purge_seq", s(format_seq(h.db.purge_seq()?))),
            ("purged_infos", JValue::Array(list)),
        ]),
    ))
}

// ---- documents --------------------------------------------------------------------------------

pub(crate) fn doc_req(couch: &Couch, h: &DbHandle, id: &str, req: &Req) -> ApiResult {
    let local = id.starts_with("_local/");
    match req.method {
        Method::GET | Method::HEAD if local => {
            let d = h.db.get_local(id)?;
            Ok(json(200, &JValue::Object(d)))
        }
        Method::GET | Method::HEAD => get_doc(couch, h, id, req),
        Method::PUT => {
            let (doc, json_len) = doc_from_put(req)?;
            put_doc(couch, h, id, doc, json_len, req, explicit_rev(req)?)
        }
        ref m if m.as_str() == "COPY" => copy_doc(couch, h, id, req),
        Method::POST if !local => form_post(couch, h, id, req),
        Method::DELETE => {
            let rev = explicit_rev(req)?;
            let mut o = Object::new();
            o.insert("_id".into(), s(id));
            if let Some(r) = &rev {
                o.insert("_rev".into(), s(r.to_string()));
            }
            o.insert("_deleted".into(), JValue::Bool(true));
            if local {
                // as chttpd_db: the document is opened first, a missing one is 404
                h.db.get_local(id)?;
            } else {
                // chttpd_db opens the document first: a missing (or deleted) one is 404, as is
                // one this user may not read (another user's, in a users database)
                let mut seen = h.db.open_doc(id, &OpenOptions::default())?;
                access::after_read(couch, h, req, &mut seen)?;
                if rev.is_none() {
                    return Err(lounge_db::Error::Conflict.into());
                }
            }
            put_doc(couch, h, id, Doc::from_json(JValue::Object(o))?, 0, req, None).map(|r| {
                let mut r = r;
                *r.status_mut() = axum::http::StatusCode::OK;
                r
            })
        }
        _ => Err(ApiError::method_not_allowed("DELETE,GET,HEAD,PUT")),
    }
}

/// `POST /{db}/{doc}` with `multipart/form-data` (chttpd_db:db_doc_req/3, an HTML form):
/// a `_doc` field (the document) or a `_rev` one, and files in `_attachments` fields.
fn form_post(couch: &Couch, h: &DbHandle, id: &str, req: &Req) -> ApiResult {
    lounge_db::validate_doc_id(id)?;
    let ct = req.header("content-type").unwrap_or_default();
    if !multipart::is_type(ct, "multipart/form-data") {
        return Err(ApiError::new(
            415,
            "bad_content_type",
            "Content-Type must be multipart/form-data",
        ));
    }
    let boundary =
        multipart::boundary(ct).ok_or_else(|| ApiError::bad_request("multipart/form-data without a boundary"))?;
    let parts = multipart::parse(&req.body, &boundary)?;
    let field = |n: &str| parts.iter().find(|p| p.form_name().as_deref() == Some(n));
    let mut doc = match (field("_doc"), field("_rev")) {
        (Some(d), _) => {
            let v: serde_json::Value =
                serde_json::from_slice(d.body).map_err(|_| ApiError::bad_request("_doc must be a JSON object"))?;
            let mut d = Doc::from_json(v.into())?;
            d.id = id.to_string();
            d
        }
        (None, Some(r)) => {
            let rev = parse_rev(std::str::from_utf8(r.body).unwrap_or_default().trim())?;
            let mut d = h.db.get_doc(id, Some(&rev))?;
            d.revs = lounge_db::Revs {
                start: rev.pos,
                ids: vec![rev.id.clone()],
            };
            d
        }
        (None, None) => Doc {
            id: id.to_string(),
            ..Default::default()
        },
    };
    for p in parts
        .iter()
        .filter(|p| p.form_name().as_deref() == Some("_attachments"))
    {
        let Some(name) = p.filename().filter(|n| !n.is_empty()) else {
            continue;
        };
        let att = lounge_db::Att {
            name: name.clone(),
            content_type: p
                .header("content-type")
                .unwrap_or(lounge_db::atts::DEFAULT_CONTENT_TYPE)
                .to_string(),
            revpos: None,
            length: Some(p.body.len() as u64),
            digest: None,
            gzip: false,
            encoded_length: None,
            data: AttData::Inline(p.body.to_vec()),
        };
        match doc.atts.iter().position(|a| a.name == name) {
            Some(i) => doc.atts[i] = att,
            None => doc.atts.push(att),
        }
    }
    validate_att_names(&doc)?;
    let rev = crate::access::update(couch, h, req, vec![doc], UpdateOptions::default())?.remove(0)?;
    h.notify(h.db.info()?.update_seq);
    Ok(with_etag(
        json(201, &ok_with(vec![("id", s(id)), ("rev", s(rev.to_string()))])),
        &rev.to_string(),
    ))
}

/// `COPY /{db}/{doc}` with `Destination: target[?rev=...]`: the source revision (`?rev=` or
/// the winner), attachments and all, as a new revision of the target.
fn copy_doc(couch: &Couch, h: &DbHandle, id: &str, req: &Req) -> ApiResult {
    let dest = req
        .header("destination")
        .ok_or_else(|| ApiError::bad_request("Destination header is mandatory for COPY."))?;
    if dest.contains("://") {
        return Err(ApiError::bad_request("Destination URL must be relative."));
    }
    let (target, target_rev) = match dest.split_once('?') {
        Some((t, q)) => {
            let rev = form_urlencoded::parse(q.as_bytes())
                .find(|(k, _)| k == "rev")
                .map(|(_, v)| parse_rev(&v))
                .transpose()?;
            (t, rev)
        }
        None => (dest, None),
    };
    let target = percent_encoding::percent_decode_str(target)
        .decode_utf8_lossy()
        .to_string();
    let src_rev = req.param("rev").map(parse_rev).transpose()?;
    let mut doc = copy_of(h, id, src_rev.as_ref(), &target)?;
    if let Some(r) = target_rev {
        doc.revs = lounge_db::Revs {
            start: r.pos,
            ids: vec![r.id],
        };
    }
    let new_rev = access::update(couch, h, req, vec![doc], UpdateOptions::default())?.remove(0)?;
    h.notify(h.db.info()?.update_seq);
    let rev = new_rev.to_string();
    Ok(with_etag(
        json(201, &ok_with(vec![("id", s(&target)), ("rev", s(&rev))])),
        &rev,
    ))
}

/// A new document `target` with the body and attachments of `id` (at `src_rev`, or its
/// winner): COPY's, and a folder move's.
pub(crate) fn copy_of(h: &DbHandle, id: &str, src_rev: Option<&Rev>, target: &str) -> Result<Doc, ApiError> {
    let mut src = h.db.get_doc(id, src_rev)?;
    // attachments are blobs of the source's shard: to another shard their bytes go along
    // (as stored, gzip-encoded ones encoded, with their digests)
    if h.db.shard_index(target) != h.db.shard_index(id) {
        let rev = src.rev();
        for a in &mut src.atts {
            if let AttData::Stored(_) = a.data {
                let stored = h.db.attachment(id, rev.as_ref(), &a.name)?;
                a.data = AttData::Inline(h.db.attachment_raw(id, &stored)?);
            }
        }
        // and so do N-D array payloads: as JData, stored again by the target's shard
        let mut body = JValue::Object(std::mem::take(&mut src.body));
        h.db.render_value(id, &mut body, false)?;
        if let JValue::Object(o) = body {
            src.body = o;
        }
    }
    let doc = Doc {
        id: target.to_string(),
        revs: lounge_db::Revs::default(),
        deleted: false,
        body: src.body,
        atts: src.atts,
        times: None,
    };
    Ok(doc)
}

/// The revision a request names outside its body: `?rev=`, or an `If-Match` ETag.
pub(crate) fn explicit_rev(req: &Req) -> Result<Option<Rev>, ApiError> {
    let q = req.param("rev").map(parse_rev).transpose()?;
    let h = req
        .header("if-match")
        .map(|v| parse_rev(v.trim_matches('"')))
        .transpose()?;
    match (q, h) {
        (Some(a), Some(b)) if a != b => Err(ApiError::bad_request("Document rev and etag have different values")),
        (q, h) => Ok(q.or(h)),
    }
}

/// A query parameter holding a JSON list of revisions (`atts_since`).
fn rev_list_param(req: &Req, name: &str) -> Result<Option<Vec<Rev>>, ApiError> {
    match req.json_param(name)? {
        None => Ok(None),
        Some(JValue::Array(list)) => list
            .iter()
            .map(|r| {
                r.as_str()
                    .ok_or_else(|| ApiError::bad_request("Invalid rev format"))
                    .and_then(parse_rev)
            })
            .collect::<Result<Vec<Rev>, ApiError>>()
            .map(Some),
        Some(_) => Err(ApiError::bad_request(format!(
            "`{name}` must be a JSON list of revisions"
        ))),
    }
}

fn get_doc(couch: &Couch, h: &DbHandle, id: &str, req: &Req) -> ApiResult {
    let meta = req.flag_or("meta", false)?;
    let mut o = OpenOptions {
        rev: req.param("rev").map(parse_rev).transpose()?,
        revs: req.flag_or("revs", false)?,
        revs_info: req.flag_or("revs_info", false)? || meta,
        conflicts: req.flag_or("conflicts", false)? || meta,
        deleted_conflicts: req.flag_or("deleted_conflicts", false)? || meta,
        local_seq: req.flag_or("local_seq", false)?,
        attachments: req.flag_or("attachments", false)?,
        atts_since: rev_list_param(req, "atts_since")?,
        att_follows: false,
        binary: req.wants_bjdata(),
        att_encoding_info: req.flag_or("att_encoding_info", false)?,
        times: req.flag_or("times", false)?,
        atts_under: req.param("atts_under").map(String::from),
        max_inline: req.max_inline,
    };
    if let Some(open_revs) = req.param("open_revs") {
        let which = if open_revs == "all" {
            OpenRevs::All
        } else {
            let JValue::Array(list) = req.json_param("open_revs")?.unwrap_or(JValue::Null) else {
                return Err(ApiError::bad_request(
                    "open_revs must be \"all\" or a JSON list of revisions",
                ));
            };
            let revs: Result<Vec<Rev>, ApiError> = list
                .iter()
                .map(|r| {
                    r.as_str()
                        .ok_or_else(|| ApiError::bad_request("Invalid rev format"))
                        .and_then(parse_rev)
                })
                .collect();
            OpenRevs::Revs(revs?)
        };
        o.rev = None;
        let latest = req.flag_or("latest", false)?;
        if req.accepts("multipart/mixed") {
            // send_docs_multipart: each revision with its attachments' data following
            o.attachments = true;
            o.att_follows = true;
            let found = h.db.open_revs(id, &which, latest, &o)?;
            let inner = couch.new_uuid();
            let mut parts = Vec::with_capacity(found.len());
            for r in found {
                parts.push(match r {
                    Ok(d) => related_doc(h, id, &d, &inner)?,
                    Err(rev) => (
                        "application/json; error=\"true\"".to_string(),
                        to_bytes(&obj(vec![("missing", s(rev.to_string()))])),
                    ),
                });
            }
            let outer = couch.new_uuid();
            return Ok(raw(
                200,
                &format!("multipart/mixed; boundary=\"{outer}\""),
                multipart::mixed(&outer, &parts),
            ));
        }
        let found = h.db.open_revs(id, &which, latest, &o)?;
        let list = found
            .into_iter()
            .map(|r| match r {
                Ok(d) => obj(vec![("ok", JValue::Object(d))]),
                Err(rev) => obj(vec![("missing", s(rev.to_string()))]),
            })
            .collect();
        return Ok(req.reply(200, &JValue::Array(list)));
    }
    // ?rev=..&latest=true: the leaf that revision leads to (chttpd_db: open_revs with
    // latest for the one revision; deleted leaves too)
    if req.flag_or("latest", false)? {
        if let Some(rev) = o.rev.take() {
            let leaf =
                h.db.open_revs(id, &OpenRevs::Revs(vec![rev]), true, &OpenOptions::default())?
                    .into_iter()
                    .find_map(Result::ok)
                    .and_then(|d| d.get("_rev").and_then(JValue::as_str).map(parse_rev))
                    .transpose()?;
            o.rev = Some(leaf.ok_or_else(|| ApiError::not_found("missing"))?);
        }
    }
    let wants_data = o.attachments || o.atts_since.is_some();
    if wants_data && req.accepts("multipart/related") {
        o.att_follows = true;
        let d = h.db.open_doc(id, &o)?;
        let rev = d.get("_rev").and_then(JValue::as_str).unwrap_or_default().to_string();
        let (ct, body) = related_doc(h, id, &d, &couch.new_uuid())?;
        return Ok(with_etag(raw(200, &ct, body), &rev));
    }
    // a JSON answer that reading leaves as stored: its text written straight from the store
    let (d, rev) = if !req.wants_bjdata() && !couch.is_users_db(h.db.name()) {
        let t = h.db.open_doc_text(id, &o)?;
        let mut rev = String::with_capacity(48);
        t.rev.write_text(&mut rev);
        (Err(t.json), rev)
    } else {
        let mut d = h.db.open_doc(id, &o)?;
        access::after_read(couch, h, req, &mut d)?;
        let rev = d.get("_rev").and_then(JValue::as_str).unwrap_or_default().to_string();
        (Ok(d), rev)
    };
    // the plain document's ETag is its revision (chttpd_db:db_doc_req/3, etag_respond)
    let plain = req.query.iter().all(|(k, _)| k == "rev");
    // a weak ETag (W/"...") matches too, as in couch_httpd:etag_match/2
    let matches = req.header("if-none-match").is_some_and(|v| {
        let tag = format!("\"{rev}\"");
        v.split(',')
            .map(|t| t.trim())
            .any(|t| t == tag || t.strip_prefix("W/") == Some(tag.as_str()) || t == "*")
    });
    if plain && matches {
        return Ok(with_etag(crate::util::not_modified("application/json"), &rev));
    }
    let r = match d {
        Ok(d) => req.reply(200, &JValue::Object(d)),
        Err(mut json) => {
            json.push(b'\n');
            crate::util::json_bytes(200, json)
        }
    };
    Ok(with_etag(r, &rev))
}

fn to_bytes(v: &JValue) -> Vec<u8> {
    {
        let mut out = Vec::new();
        v.write_json(&mut out);
        out
    }
}

/// A response with a body of a given type.
pub(crate) fn raw(status: u16, content_type: &str, body: Vec<u8>) -> axum::response::Response {
    let mut r = axum::response::Response::new(axum::body::Body::from(body));
    *r.status_mut() = axum::http::StatusCode::from_u16(status).unwrap_or(axum::http::StatusCode::OK);
    if let Ok(v) = HeaderValue::from_str(content_type) {
        r.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    r
}

/// A document (as opened with `att_follows`) and the data of its attachments that follow,
/// as `multipart/related` (or plain JSON when none follows).
fn related_doc(h: &DbHandle, id: &str, d: &Object, boundary: &str) -> Result<(String, Vec<u8>), ApiError> {
    let rev = d.get("_rev").and_then(JValue::as_str).map(parse_rev).transpose()?;
    let mut atts = Vec::new();
    if let Some(JValue::Object(list)) = d.get("_attachments") {
        for (name, a) in list {
            if a.get("follows") == Some(&JValue::Bool(true)) {
                let stored = h.db.attachment(id, rev.as_ref(), name)?;
                // encoded when the document says so (att_encoding_info), else decoded
                let data = if a.get("encoding").is_some() {
                    h.db.attachment_raw(id, &stored)?
                } else {
                    h.db.attachment_data(id, &stored, None)?
                };
                atts.push((name.to_string(), stored.content_type, data));
            }
        }
    }
    let out: Vec<multipart::OutAtt> = atts
        .iter()
        .map(|(n, ct, data)| multipart::OutAtt {
            name: n,
            content_type: ct,
            data,
        })
        .collect();
    Ok(multipart::related(
        boundary,
        &to_bytes(&JValue::Object(d.clone())),
        &out,
    ))
}

// ---- standalone attachments -------------------------------------------------------------------

/// `/{db}/{doc}/{attachment}` (`db_attachment_req/4`).
fn att_req(couch: &Couch, h: &DbHandle, id: &str, name: &str, req: &Req) -> ApiResult {
    match req.method {
        Method::GET | Method::HEAD => get_att(h, id, name, req),
        Method::PUT | Method::DELETE => {
            let rev = explicit_rev(req)?;
            let deleting = req.method == Method::DELETE;
            let mut doc = match &rev {
                Some(r) => h.db.get_doc(id, Some(r)).map_err(|e| match e {
                    // as chttpd answers it: 409, but not_found/missing_rev
                    lounge_db::Error::NotFound(_) if deleting => ApiError::new(409, "not_found", "missing_rev"),
                    lounge_db::Error::NotFound(_) => lounge_db::Error::Conflict.into(),
                    e => e.into(),
                })?,
                None if req.method == Method::DELETE => return Err(lounge_db::Error::Conflict.into()),
                // a new document, unless one is there (then a rev is needed)
                None => match h.db.get_doc(id, None) {
                    Ok(_) => return Err(lounge_db::Error::Conflict.into()),
                    Err(_) => Doc {
                        id: id.to_string(),
                        ..Default::default()
                    },
                },
            };
            if let Some(r) = &rev {
                doc.revs = lounge_db::Revs {
                    start: r.pos,
                    ids: vec![r.id.clone()],
                };
            }
            let existing = doc.atts.iter().position(|a| a.name == name);
            if req.method == Method::DELETE {
                let i = existing.ok_or_else(|| ApiError::not_found("Document is missing attachment"))?;
                doc.atts.remove(i);
            } else {
                let att = lounge_db::Att {
                    name: name.to_string(),
                    content_type: req
                        .header("content-type")
                        .unwrap_or(lounge_db::atts::DEFAULT_CONTENT_TYPE)
                        .to_string(),
                    revpos: None,
                    length: Some(req.body.len() as u64),
                    digest: None,
                    // a body sent gzip-encoded is stored as it is (couch_db:with_stream/3)
                    gzip: req
                        .header("content-encoding")
                        .is_some_and(|e| e.trim().eq_ignore_ascii_case("gzip")),
                    encoded_length: None,
                    data: AttData::Inline(req.body.to_vec()),
                };
                match existing {
                    Some(i) => doc.atts[i] = att,
                    None => doc.atts.push(att),
                }
            }
            let new_rev = crate::access::update(couch, h, req, vec![doc], UpdateOptions::default())?.remove(0)?;
            h.notify(h.db.info()?.update_seq);
            let status = if req.method == Method::PUT { 201 } else { 200 };
            let mut r = json(status, &ok_with(vec![("id", s(id)), ("rev", s(new_rev.to_string()))]));
            if req.method == Method::PUT {
                let path = format!("/{}/{}/{}", h.db.name(), url_encode(id), url_encode(name));
                if let Some(v) = absolute_uri(couch, req, &path) {
                    r.headers_mut().insert(header::LOCATION, v);
                }
            }
            Ok(with_etag(r, &new_rev.to_string()))
        }
        _ => Err(ApiError::method_not_allowed("DELETE,GET,HEAD,PUT")),
    }
}

/// A `Range: bytes=...` header as one range within `len` bytes: `Ok(None)` for the whole,
/// `Err` when unsatisfiable. Several ranges are answered whole.
fn byte_range(header: Option<&str>, len: u64) -> Result<Option<(u64, u64)>, ()> {
    let Some(spec) = header.and_then(|h| h.trim().strip_prefix("bytes=")) else {
        return Ok(None);
    };
    if spec.contains(',') {
        return Ok(None);
    }
    let (a, b) = spec.split_once('-').ok_or(())?;
    let (lo, hi) = match (a.trim(), b.trim()) {
        ("", n) => {
            let n: u64 = n.parse().map_err(|_| ())?;
            (len.saturating_sub(n), len)
        }
        // "bytes=0-" asks for all of it: a plain 200, as CouchDB answers
        ("0", "") => return Ok(None),
        (a, "") => (a.parse().map_err(|_| ())?, len),
        (a, b) => (
            a.parse().map_err(|_| ())?,
            b.parse::<u64>().map_err(|_| ())?.saturating_add(1).min(len),
        ),
    };
    if lo >= hi || lo >= len {
        return Err(());
    }
    Ok(Some((lo, hi)))
}

/// Whether `Accept-Encoding` takes gzip (and does not refuse it with `q=0`).
fn accepts_gzip(req: &Req) -> bool {
    req.header("accept-encoding").is_some_and(|v| {
        v.split(',').any(|e| {
            let mut parts = e.split(';').map(str::trim);
            let coding = parts.next().unwrap_or_default();
            let refused =
                parts.any(|p| matches!(p.strip_prefix("q="), Some(q) if q.parse::<f32>().is_ok_and(|q| q == 0.0)));
            (coding.eq_ignore_ascii_case("gzip") || coding == "*") && !refused
        })
    })
}

fn get_att(h: &DbHandle, id: &str, name: &str, req: &Req) -> ApiResult {
    let rev = req.param("rev").map(parse_rev).transpose()?;
    let a = h.db.attachment(id, rev.as_ref(), name)?;
    let digest = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, a.digest);
    let etag = format!("\"{digest}\"");
    if req.header("if-none-match") == Some(etag.as_str()) {
        let mut r = crate::util::not_modified(&a.content_type);
        r.headers_mut()
            .insert(header::ETAG, HeaderValue::from_str(&etag).expect("base64 is ASCII"));
        return Ok(r);
    }
    let range = byte_range(req.header("range"), a.length);
    let mut r = match range {
        Err(()) => {
            let mut r = raw(416, &a.content_type, Vec::new());
            if let Ok(v) = HeaderValue::from_str(&format!("bytes */{}", a.length)) {
                r.headers_mut().insert(header::CONTENT_RANGE, v);
            }
            return Ok(r);
        }
        Ok(Some((lo, hi))) => {
            let mut r = raw(206, &a.content_type, h.db.attachment_data(id, &a, Some((lo, hi)))?);
            if let Ok(v) = HeaderValue::from_str(&format!("bytes {lo}-{}/{}", hi - 1, a.length)) {
                r.headers_mut().insert(header::CONTENT_RANGE, v);
            }
            r
        }
        // a client that takes gzip gets the stored bytes (chttpd_db:db_attachment_req/4)
        Ok(None) if a.gzip && accepts_gzip(req) => {
            let mut r = raw(200, &a.content_type, h.db.attachment_raw(id, &a)?);
            r.headers_mut()
                .insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
            r
        }
        Ok(None) => raw(200, &a.content_type, h.db.attachment_data(id, &a, None)?),
    };
    let hd = r.headers_mut();
    hd.insert(header::ETAG, HeaderValue::from_str(&etag).expect("base64 is ASCII"));
    hd.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    if let Ok(v) = HeaderValue::from_str(&digest) {
        hd.insert("content-md5", v);
    }
    Ok(r)
}

/// Writes one document from a request body (PUT /db/doc, POST /db, DELETE).
/// The document of a PUT: a JSON body, or a `multipart/related` one (the JSON, then the data
/// of the attachments marked `follows`, matched by filename or in order). Also returns the
/// size of the JSON, for the document size limit.
fn doc_from_put(req: &Req) -> Result<(Doc, usize), ApiError> {
    let ct = req.header("content-type").unwrap_or_default();
    if !multipart::is_type(ct, "multipart/related") {
        let v = req.json_body()?;
        // JData array payloads are stored apart: the limit is for the rest
        let len = req.body.len().saturating_sub(lounge_db::jdata::payload_len(&v));
        return Ok((Doc::from_json(v)?, len));
    }
    let boundary =
        multipart::boundary(ct).ok_or_else(|| ApiError::bad_request("multipart/related without a boundary"))?;
    let parts = multipart::parse(&req.body, &boundary)?;
    let first = parts
        .first()
        .ok_or_else(|| ApiError::bad_request("an empty multipart body"))?;
    let json: serde_json::Value = serde_json::from_slice(first.body)
        .map_err(|_| ApiError::bad_request("the first part must be the JSON document"))?;
    let json: JValue = json.into();
    let json_len = first.body.len().saturating_sub(lounge_db::jdata::payload_len(&json));
    let mut doc = Doc::from_json(json)?;
    let mut in_order = doc
        .atts
        .iter()
        .enumerate()
        .filter(|(_, a)| a.data == AttData::Follows)
        .map(|(i, _)| i)
        .collect::<Vec<_>>()
        .into_iter();
    for part in &parts[1..] {
        let i = match part.filename() {
            Some(name) => doc
                .atts
                .iter()
                .position(|a| a.name == name && a.data == AttData::Follows),
            None => in_order.find(|&i| doc.atts[i].data == AttData::Follows),
        }
        .ok_or_else(|| ApiError::bad_request("a multipart part matches no attachment that follows"))?;
        doc.atts[i].data = AttData::Inline(part.body.to_vec());
    }
    Ok((doc, json_len))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn put_doc(
    couch: &Couch,
    h: &DbHandle,
    id: &str,
    mut doc: Doc,
    json_len: usize,
    req: &Req,
    rev: Option<Rev>,
) -> ApiResult {
    if json_len > couch.config.max_document_size {
        return Err(ApiError::new(413, "document_too_large", id));
    }
    doc.id = id.to_string();
    lounge_db::validate_doc_id(id)?;
    validate_att_names(&doc)?;
    match (&rev, doc.rev()) {
        (Some(a), Some(b)) if *a != b => {
            return Err(ApiError::bad_request(
                if req.param("rev").is_none() && req.header("if-match").is_some() {
                    "Document rev and etag have different values"
                } else {
                    "Document rev from request body and query string have different values"
                },
            ));
        }
        (Some(a), None) => {
            doc.revs = lounge_db::Revs {
                start: a.pos,
                ids: vec![a.id.clone()],
            }
        }
        _ => {}
    }
    let new_rev = if id.starts_with("_local/") {
        h.db.put_local(&doc)?
    } else {
        let new_edits = req.flag_or("new_edits", true)?;
        validate_revs(&doc, new_edits)?;
        let r = crate::access::update(
            couch,
            h,
            req,
            vec![doc],
            UpdateOptions {
                new_edits,
                all_or_nothing: false,
            },
        )?
        .remove(0);
        h.notify(h.db.info()?.update_seq);
        match r {
            Ok(r) => r,
            // batch=ok is accepted before it is written: its failures are not reported
            // (chttpd_db spawns the update and answers 202)
            Err(_) if req.param("batch") == Some("ok") => {
                return Ok(json(202, &ok_with(vec![("id", s(id))])));
            }
            Err(e) => return Err(e.into()),
        }
    };
    let rev = new_rev.to_string();
    let batch = req.param("batch") == Some("ok");
    let resp = if batch {
        json(202, &ok_with(vec![("id", s(id))]))
    } else {
        json(201, &ok_with(vec![("id", s(id)), ("rev", s(&rev))]))
    };
    let mut resp = with_etag(resp, &rev);
    let path = format!("/{}/{}", url_encode(h.db.name()), url_encode(id));
    if let Some(v) = absolute_uri(couch, req, &path) {
        resp.headers_mut().insert(header::LOCATION, v);
    }
    Ok(resp)
}

/// `chttpd_db:validate_revs/2`: a replicated document says which revision it is.
fn validate_revs(d: &Doc, new_edits: bool) -> Result<(), ApiError> {
    if !new_edits && d.revs.ids.is_empty() {
        return Err(ApiError::bad_request(
            "When `new_edits: false`, the document needs `_rev` or `_revisions` specified",
        ));
    }
    Ok(())
}

/// `chttpd_db:validate_attachment_names/1`: no name starts with `_`.
fn validate_att_names(d: &Doc) -> Result<(), ApiError> {
    match d.atts.iter().find(|a| a.name.starts_with('_')) {
        Some(a) => Err(ApiError::bad_request(format!(
            "Attachment name '{}' starts with prohibited character '_'",
            a.name
        ))),
        None => Ok(()),
    }
}

fn bulk_docs(couch: &Couch, h: &DbHandle, req: &Req) -> ApiResult {
    let body = req.json_object()?;
    let list = match body.get("docs") {
        Some(JValue::Array(list)) => list,
        Some(_) => return Err(ApiError::bad_request("`docs` parameter must be an array.")),
        None => return Err(ApiError::bad_request("POST body must include `docs` parameter.")),
    };
    let flag = |k: &str, d: bool| match body.get(k) {
        None => Ok(d),
        Some(JValue::Bool(b)) => Ok(*b),
        Some(_) => Err(ApiError::bad_request(format!("`{k}` parameter must be a boolean."))),
    };
    let new_edits = flag("new_edits", true)?;
    // CouchDB 3 refuses all_or_nothing, every document (fabric_doc_update:validate_atomic_update/3)
    if new_edits && flag("all_or_nothing", false)? {
        let refused = list
            .iter()
            .map(|d| {
                let mut o = Object::new();
                o.insert(
                    "id".into(),
                    d.as_object().and_then(|o| o.get("_id")).cloned().unwrap_or(s("")),
                );
                o.insert("error".into(), s("not_implemented"));
                o.insert("reason".into(), s("all_or_nothing is not supported"));
                JValue::Object(o)
            })
            .collect();
        return Ok(json(417, &JValue::Array(refused)));
    }
    // documents in order; _local ones apart
    let mut docs = Vec::new();
    let mut slots: Vec<Result<usize, Doc>> = Vec::new();
    for d in list {
        let mut d = Doc::from_json(d.clone())?;
        validate_att_names(&d)?;
        if d.id.is_empty() {
            if !new_edits {
                return Err(ApiError::bad_request("Document id must not be empty"));
            }
            d.id = couch.doc_uuid();
        }
        if !d.id.starts_with("_local/") {
            validate_revs(&d, new_edits)?;
        }
        if d.id.starts_with("_local/") {
            slots.push(Err(d));
        } else {
            slots.push(Ok(docs.len()));
            docs.push(d);
        }
    }
    let ids: Vec<String> = docs.iter().map(|d| d.id.clone()).collect();
    let results = crate::access::update(
        couch,
        h,
        req,
        docs,
        UpdateOptions {
            new_edits,
            all_or_nothing: false,
        },
    )?;
    h.notify(h.db.info()?.update_seq);
    let mut out = Vec::new();
    for slot in slots {
        let row = match slot {
            Ok(i) => match &results[i] {
                Ok(_) if !new_edits => continue,
                Ok(rev) => ok_with(vec![("id", s(&ids[i])), ("rev", s(rev.to_string()))]),
                Err(e) => error_row(&ids[i], e),
            },
            Err(local) => match h.db.put_local(&local) {
                Ok(rev) => ok_with(vec![("id", s(&local.id)), ("rev", s(rev.to_string()))]),
                Err(e) => error_row(&local.id, &e),
            },
        };
        out.push(row);
    }
    Ok(json(201, &JValue::Array(out)))
}

fn error_row(id: &str, e: &lounge_db::Error) -> JValue {
    obj(vec![("id", s(id)), ("error", s(e.error())), ("reason", s(e.reason()))])
}

// ---- replication ------------------------------------------------------------------------------

/// `{id: [rev, ...]}` from a request body.
fn id_revs(req: &Req) -> Result<Vec<(String, Vec<Rev>)>, ApiError> {
    let body = req.json_object()?;
    let mut out = Vec::with_capacity(body.len());
    for (id, revs) in body {
        let JValue::Array(revs) = revs else {
            return Err(ApiError::bad_request("revs must be a list"));
        };
        let revs: Result<Vec<Rev>, ApiError> = revs
            .iter()
            .map(|r| {
                r.as_str()
                    .ok_or_else(|| ApiError::bad_request("Invalid rev format"))
                    .and_then(parse_rev)
            })
            .collect();
        out.push((id.to_string(), revs?));
    }
    Ok(out)
}

/// `_revs_diff` (and the older `_missing_revs`): the revisions this database lacks. Documents
/// missing none are left out.
fn revs_diff(h: &DbHandle, req: &Req, missing_revs_form: bool) -> ApiResult {
    let mut out = Object::new();
    let list = id_revs(req)?;
    let diffs = h.db.revs_diffs(&list)?;
    for ((id, _), d) in list.iter().zip(diffs) {
        if d.missing.is_empty() {
            continue;
        }
        let list = |v: &[Rev]| JValue::Array(v.iter().map(|r| s(r.to_string())).collect());
        let entry = if missing_revs_form {
            list(&d.missing)
        } else {
            let mut m = vec![("missing", list(&d.missing))];
            if !d.possible_ancestors.is_empty() {
                m.push(("possible_ancestors", list(&d.possible_ancestors)));
            }
            obj(m)
        };
        out.insert(id.as_str().into(), entry);
    }
    let body = if missing_revs_form {
        obj(vec![("missing_revs", JValue::Object(out))])
    } else {
        JValue::Object(out)
    };
    Ok(json(200, &body))
}

/// `_bulk_get`: each `{id, rev}` as `{"ok": doc}` or `{"error": ...}`, grouped by request.
/// The documents a `_bulk_get` asked for, counted as reads ([`crate::usage`]).
fn count_bulk_get(couch: &Couch, db: &str, req: &Req) {
    let u = &couch.usage;
    if !u.enabled() {
        return;
    }
    let Ok(body) = req.json_object() else { return };
    let replicated = crate::usage::is_replication(req);
    let (dm, m) = if replicated {
        ("replicated_doc_reads", "replicated_reads")
    } else {
        ("doc_reads", "reads")
    };
    for d in body.get("docs").and_then(JValue::as_array).unwrap_or_default() {
        if let Some(id) = d.get("id").and_then(JValue::as_str) {
            u.add(db, crate::usage::Scope::Db, dm, 1);
            u.add(db, crate::usage::Scope::Doc(id), m, 1);
        }
    }
}

fn bulk_get(h: &DbHandle, req: &Req) -> ApiResult {
    let body = req.json_object()?;
    let Some(JValue::Array(docs)) = body.get("docs") else {
        return Err(ApiError::bad_request("Missing JSON list of 'docs'."));
    };
    let base = OpenOptions {
        revs: req.flag_or("revs", false)?,
        attachments: req.flag_or("attachments", false)?,
        att_encoding_info: req.flag_or("att_encoding_info", false)?,
        binary: req.wants_bjdata(),
        times: req.flag_or("times", false)?,
        max_inline: req.max_inline,
        ..Default::default()
    };
    let latest = req.flag_or("latest", false)?;
    let filter = access::doc_filter(h, req)?;
    let mut results = Vec::with_capacity(docs.len());
    let mut texts: Vec<(Option<String>, Vec<Found>)> = Vec::with_capacity(docs.len());
    // the winners asked for as JSON with the common options: read together, below, in one
    // snapshot per shard (their places in `texts` hold an empty list until then)
    let mut winners: Vec<(usize, (String, Option<Rev>))> = Vec::new();
    // and the revisions asked for as JSON, the same way
    let mut revisions: Vec<(usize, (String, OpenRevs))> = Vec::new();
    for d in docs {
        let id = d.get("id").and_then(JValue::as_str);
        let rev = d.get("rev").and_then(JValue::as_str);
        let mut o = base.clone();
        if let Some(JValue::Array(since)) = d.get("atts_since") {
            o.atts_since = Some(
                since
                    .iter()
                    .filter_map(|r| r.as_str().and_then(|r| Rev::parse(r).ok()))
                    .collect(),
            );
        }
        let o = &o;
        let err = |id: &str, rev: Option<&str>, e: &str, reason: &str| {
            obj(vec![(
                "error",
                obj(vec![
                    ("id", s(id)),
                    ("rev", rev.map_or(JValue::Null, s)),
                    ("error", s(e)),
                    ("reason", s(reason)),
                ]),
            )])
        };
        let Some(id) = id else {
            texts.push((
                None,
                vec![Found::Value(err("", rev, "bad_request", "document id missed"))],
            ));
            continue;
        };
        // a document with readers the user is not among: not there
        if filter.as_ref().is_some_and(|f| !f.admits_id(h, id)) {
            texts.push((
                Some(id.to_string()),
                vec![Found::Value(err(id, rev, "not_found", "missing"))],
            ));
            continue;
        }
        // JSON: each document's text as read; BJData: the values
        let as_text = !o.binary;
        if as_text && o.atts_since.is_none() {
            match rev.map(Rev::parse) {
                None => winners.push((texts.len(), (id.to_string(), None))),
                Some(Ok(rev)) => revisions.push((texts.len(), (id.to_string(), OpenRevs::Revs(vec![rev])))),
                Some(Err(_)) => {
                    texts.push((
                        Some(id.to_string()),
                        vec![Found::Value(err(id, rev, "bad_request", "Invalid rev format"))],
                    ));
                    continue;
                }
            }
            texts.push((Some(id.to_string()), Vec::new()));
            continue;
        }
        let found: Vec<Found> = match rev {
            None if as_text => match h.db.open_doc_text(id, o) {
                Ok(t) => vec![Found::Text(t.json)],
                Err(e) => vec![Found::Value(err(id, None, e.error(), &e.reason()))],
            },
            None => match h.db.open_doc(id, o) {
                Ok(doc) => vec![Found::Value(obj(vec![("ok", JValue::Object(doc))]))],
                Err(e) => vec![Found::Value(err(id, None, e.error(), &e.reason()))],
            },
            Some(r) => match Rev::parse(r) {
                Err(_) => vec![Found::Value(err(id, Some(r), "bad_request", "Invalid rev format"))],
                Ok(rev) if as_text => {
                    h.db.open_revs_text(id, &OpenRevs::Revs(vec![rev]), latest, o)?
                        .into_iter()
                        .map(|x| match x {
                            Ok(t) => Found::Text(t),
                            Err(missing) => Found::Value(err(id, Some(&missing.to_string()), "not_found", "missing")),
                        })
                        .collect()
                }
                Ok(rev) => {
                    h.db.open_revs(id, &OpenRevs::Revs(vec![rev]), latest, o)?
                        .into_iter()
                        .map(|x| {
                            Found::Value(match x {
                                Ok(doc) => obj(vec![("ok", JValue::Object(doc))]),
                                Err(missing) => err(id, Some(&missing.to_string()), "not_found", "missing"),
                            })
                        })
                        .collect()
                }
            },
        };
        texts.push((Some(id.to_string()), found));
    }
    if !winners.is_empty() {
        let list: Vec<(String, Option<Rev>)> = winners.iter().map(|(_, l)| l.clone()).collect();
        for ((at, (id, _)), got) in winners.into_iter().zip(h.db.open_docs_text(&list, &base)?) {
            texts[at].1.push(match got {
                Ok(t) => Found::Text(t),
                Err(e) => Found::Value(obj(vec![(
                    "error",
                    obj(vec![
                        ("id", s(&id)),
                        ("rev", JValue::Null),
                        ("error", s(e.error())),
                        ("reason", s(e.reason())),
                    ]),
                )])),
            });
        }
    }
    if !revisions.is_empty() {
        let list: Vec<(String, OpenRevs)> = revisions.iter().map(|(_, l)| l.clone()).collect();
        for ((at, (id, _)), got) in revisions.into_iter().zip(h.db.open_revs_texts(&list, latest, &base)?) {
            texts[at].1 = got
                .into_iter()
                .map(|x| match x {
                    Ok(t) => Found::Text(t),
                    Err(missing) => Found::Value(obj(vec![(
                        "error",
                        obj(vec![
                            ("id", s(&id)),
                            ("rev", s(missing.to_string())),
                            ("error", s("not_found")),
                            ("reason", s("missing")),
                        ]),
                    )])),
                })
                .collect();
        }
    }
    if req.wants_bjdata() {
        for (id, found) in texts {
            let docs = found
                .into_iter()
                .map(|f| match f {
                    Found::Value(v) => v,
                    Found::Text(_) => unreachable!("BJData answers are read as values"),
                })
                .collect();
            results.push(obj(vec![
                ("id", id.map_or(JValue::Null, s)),
                ("docs", JValue::Array(docs)),
            ]));
        }
        return Ok(req.reply(200, &obj(vec![("results", JValue::Array(results))])));
    }
    // {"results":[...]} as the values would write it, the documents' text put in place
    let mut out = b"{\"results\":[".to_vec();
    for (n, (id, found)) in texts.into_iter().enumerate() {
        if n > 0 {
            out.push(b',');
        }
        out.extend_from_slice(b"{\"id\":");
        match id {
            Some(id) => lounge_jvalue::write_json_str(&id, &mut out),
            None => out.extend_from_slice(b"null"),
        }
        out.extend_from_slice(b",\"docs\":[");
        for (i, f) in found.into_iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            match f {
                Found::Value(v) => v.write_json(&mut out),
                Found::Text(t) => {
                    out.extend_from_slice(b"{\"ok\":");
                    out.extend_from_slice(&t);
                    out.push(b'}');
                }
            }
        }
        out.extend_from_slice(b"]}");
    }
    out.extend_from_slice(b"]}\n");
    Ok(crate::util::json_bytes(200, out))
}

/// One answer of `_bulk_get` for a document: its text, or a value (an error, or a
/// document read as a value).
enum Found {
    Text(Vec<u8>),
    Value(JValue),
}

// ---- _all_docs --------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum Listing {
    All,
    Design,
    Local,
}

/// A string-valued key parameter, from the query or a POST body.
fn key_param(req: &Req, body: &Object, names: &[&str]) -> Result<Option<String>, ApiError> {
    for n in names {
        let v = match req.json_param(n)? {
            Some(v) => Some(v),
            None => body.get(*n).cloned(),
        };
        match v {
            None => continue,
            Some(JValue::Str(t)) => return Ok(Some(t.into())),
            Some(_) => {
                return Err(ApiError::bad_request(format!(
                    "Invalid `{n}`: _all_docs keys are document ids (strings)"
                )))
            }
        }
    }
    Ok(None)
}

fn all_docs(h: &DbHandle, req: &Req, listing: Listing) -> ApiResult {
    let max = req.max_inline;
    // LoungeDB: each row's size
    if req.flag_or("sizes", false)? {
        let listed = all_docs_listed(h, req, listing, false, max)?;
        let mut v = listed.value(h)?;
        if let JValue::Object(o) = &mut v {
            if let Some(JValue::Array(rows)) = o.get_mut("rows") {
                crate::sizes::add_to_rows(h, rows, "id")?;
            }
        }
        return Ok(req.reply(200, &v));
    }
    let listed = all_docs_listed(h, req, listing, !req.wants_bjdata(), max)?;
    if req.wants_bjdata() {
        return Ok(req.reply(200, &listed.value(h)?));
    }
    // JSON written straight from the rows
    let mut out = Vec::with_capacity(64 + listed.res.rows.len() * 96);
    listed.write_json(h, &mut out)?;
    out.push(b'\n');
    Ok(crate::util::json_bytes(200, out))
}

/// `POST /{db}/_all_docs/queries` (and `_design_docs`, `_local_docs`): one result per query
/// object, which takes the parameters a body may have.
fn all_docs_queries(h: &DbHandle, req: &Req, listing: Listing) -> ApiResult {
    let max = req.max_inline;
    if req.method != Method::POST {
        return Err(ApiError::method_not_allowed("POST"));
    }
    let body = req.json_object()?;
    let Some(JValue::Array(list)) = body.get("queries") else {
        return Err(ApiError::bad_request("`queries` member must be an array"));
    };
    let mut results = Vec::with_capacity(list.len());
    for q in list {
        let JValue::Object(_) = q else {
            return Err(ApiError::bad_request("each query must be an object"));
        };
        let one = Req {
            query: Vec::new(),
            body: serde_json::Value::from(q).to_string().into(),
            ..req.clone()
        };
        results.push(all_docs_value(h, &one, listing, max)?);
    }
    Ok(req.reply(200, &obj(vec![("results", JValue::Array(results))])))
}

/// `_all_docs` as a value, for a list function to read.
pub(crate) fn all_docs_result(h: &DbHandle, req: &Req) -> Result<JValue, ApiError> {
    all_docs_value(h, req, Listing::All, None)
}

fn all_docs_value(h: &DbHandle, req: &Req, listing: Listing, max: Option<u64>) -> Result<JValue, ApiError> {
    all_docs_listed(h, req, listing, false, max)?.value(h)
}

/// The rows of a listing, and how they are shown.
struct Listed {
    res: AllDocs,
    /// The keys asked for, one per row.
    keys: Option<Vec<JValue>>,
    /// The documents as JSON text, one per row (None for a row without one), when they
    /// were read so.
    texts: Option<Vec<Option<Vec<u8>>>>,
    include_docs: bool,
    listing: Listing,
    with_seq: bool,
}

/// With `as_text`, the documents (of `_all_docs` and `_design_docs`) are read as JSON text,
/// for [`Listed::write_json`].
/// `max_inline`: the response budget per document ([`crate::util::max_inline`]).
fn all_docs_listed(
    h: &DbHandle,
    req: &Req,
    listing: Listing,
    as_text: bool,
    max_inline: Option<u64>,
) -> Result<Listed, ApiError> {
    let mut l = all_docs_listed_all(h, req, listing, as_text, max_inline)?;
    // documents with readers the user is not among: not there (a `keys` row says so)
    if let (Some(f), false) = (access::doc_filter(h, req)?, listing == Listing::Local) {
        let keep: Vec<bool> = l
            .res
            .rows
            .iter()
            .map(|r| match &r.doc {
                Some(d) => f.admits_doc(d),
                None => r.rev.is_none() || r.deleted || f.admits_id(h, &r.id),
            })
            .collect();
        if l.keys.is_some() {
            for (r, k) in l.res.rows.iter_mut().zip(&keep) {
                if !k {
                    r.rev = None;
                    r.doc = None;
                    r.deleted = false;
                }
            }
            if let Some(texts) = &mut l.texts {
                for (t, k) in texts.iter_mut().zip(&keep) {
                    if !k {
                        *t = None;
                    }
                }
            }
        } else {
            let mut i = 0;
            l.res.rows.retain(|_| {
                i += 1;
                keep[i - 1]
            });
            if let Some(texts) = &mut l.texts {
                let mut j = 0;
                texts.retain(|_| {
                    j += 1;
                    keep[j - 1]
                });
            }
        }
    }
    Ok(l)
}

fn all_docs_listed_all(
    h: &DbHandle,
    req: &Req,
    listing: Listing,
    as_text: bool,
    max_inline: Option<u64>,
) -> Result<Listed, ApiError> {
    let as_text = as_text && listing != Listing::Local;
    let body = match req.method {
        Method::GET | Method::HEAD => Object::new(),
        Method::POST => {
            if req.body.is_empty() {
                Object::new()
            } else {
                req.json_object()?
            }
        }
        _ => return Err(ApiError::method_not_allowed("GET,HEAD,POST")),
    };
    // a query parameter wins over the same one in the body
    let bool_of = |name: &str, d: bool| -> Result<bool, ApiError> {
        match req.flag(name)? {
            Some(b) => Ok(b),
            None => match body.get(name) {
                Some(JValue::Bool(b)) => Ok(*b),
                None => Ok(d),
                Some(_) => Err(ApiError::bad_request(format!("Invalid boolean parameter: {name}"))),
            },
        }
    };
    let uint_of = |name: &str| -> Result<Option<u64>, ApiError> {
        match req.uint(name)? {
            Some(n) => Ok(Some(n)),
            None => match body.get(name) {
                Some(JValue::Int(n)) if *n >= 0 => Ok(Some(*n as u64)),
                None => Ok(None),
                Some(_) => Err(ApiError::bad_request(format!(
                    "Invalid value for unsigned integer: {name}"
                ))),
            },
        }
    };
    let include_docs = bool_of("include_docs", false)?;
    let conflicts = bool_of("conflicts", false)?;
    let limit = uint_of("limit")?;
    let keys = match req.json_param("keys")? {
        Some(k) => Some(k),
        None => body.get("keys").cloned(),
    };
    if let Some(keys) = keys {
        let JValue::Array(mut keys) = keys else {
            return Err(ApiError::bad_request("`keys` body member must be an array."));
        };
        // couch_mrview_util:validate_args/1: keys go alone (or with key, start and end all
        // equal to the one key)
        let key = key_param(req, &body, &["key"])?;
        let start = key.clone().or(key_param(req, &body, &["startkey", "start_key"])?);
        let end = key.or(key_param(req, &body, &["endkey", "end_key"])?);
        let alone = match (keys.as_slice(), &start, &end) {
            ([], _, _) | (_, None, None) => true,
            ([k], Some(a), Some(b)) => k.as_str() == Some(a.as_str()) && a == b,
            _ => false,
        };
        if !alone {
            return Err(ApiError::new(
                400,
                "query_parse_error",
                "`keys` is incompatible with `key`, `start_key` and `end_key`",
            ));
        }
        // in the keys' order, reversed when descending, then skip and limit
        if bool_of("descending", false)? {
            keys.reverse();
        }
        let skip = (uint_of("skip")?.unwrap_or(0) as usize).min(keys.len());
        keys.drain(..skip);
        if let Some(l) = limit {
            keys.truncate(l as usize);
        }
        let ids: Vec<String> = keys.iter().map(|k| k.as_str().unwrap_or("").to_string()).collect();
        let mut texts = None;
        let res = if listing == Listing::Local {
            let mut rows = Vec::new();
            for id in &ids {
                let d = h.db.get_local(id).ok();
                rows.push(lounge_db::DocRow {
                    id: id.clone(),
                    rev: d
                        .as_ref()
                        .and_then(|d| d.get("_rev"))
                        .and_then(JValue::as_str)
                        .and_then(|r| Rev::parse(r).ok()),
                    deleted: false,
                    doc: if include_docs { d } else { None },
                });
            }
            AllDocs {
                total_rows: 0,
                offset: 0,
                rows,
            }
        } else {
            let o = lounge_db::OpenOptions {
                conflicts,
                binary: req.wants_bjdata(),
                attachments: bool_of("attachments", false)?,
                att_encoding_info: bool_of("att_encoding_info", false)?,
                max_inline,
                ..Default::default()
            };
            let mut res = h.db.all_docs_keys_with(&ids, include_docs && !as_text, &o)?;
            if include_docs && as_text {
                texts = Some(doc_texts(h, &res, &o)?);
            }
            res.offset = 0;
            res
        };
        return Ok(Listed {
            res,
            keys: Some(keys),
            texts,
            include_docs,
            listing,
            with_seq: bool_of("update_seq", false)?,
        });
    }
    let key = key_param(req, &body, &["key"])?;
    let mut q = AllDocsQuery {
        start: key.clone().or(key_param(req, &body, &["startkey", "start_key"])?),
        end: key.or(key_param(req, &body, &["endkey", "end_key"])?),
        inclusive_end: bool_of("inclusive_end", true)?,
        descending: bool_of("descending", false)?,
        skip: uint_of("skip")?.unwrap_or(0),
        limit,
        include_docs,
        conflicts,
        binary: req.wants_bjdata(),
        attachments: bool_of("attachments", false)?,
        att_encoding_info: bool_of("att_encoding_info", false)?,
        times: bool_of("times", false)?,
        max_inline,
    };
    // LoungeDB: the documents under a folder (`folder=a/b`, `delimiter=` as for `_tree`)
    let folder = req
        .param("folder")
        .map(String::from)
        .or_else(|| body.get("folder").and_then(JValue::as_str).map(String::from));
    if let Some(f) = folder {
        let delim = crate::tree::delimiter(req)?;
        crate::tree::folder_range(&mut q, &crate::tree::folder_prefix(&f, &delim));
    }
    if listing == Listing::Design {
        // _design_docs: the range within _design/...
        let (lo, hi) = ("_design/".to_string(), "_design0".to_string());
        let clamp_lo = |k: Option<String>| Some(k.map_or(lo.clone(), |k| k.max(lo.clone())));
        let clamp_hi = |k: Option<String>| Some(k.map_or(hi.clone(), |k| k.min(hi.clone())));
        if q.descending {
            q.start = clamp_hi(q.start);
            q.end = clamp_lo(q.end);
        } else {
            q.start = clamp_lo(q.start);
            q.end = clamp_hi(q.end);
        }
    }
    let mut texts = None;
    let mut res = if listing == Listing::Local {
        h.db.local_docs(&q)?
    } else if include_docs && as_text {
        let res = h.db.all_docs(&AllDocsQuery {
            include_docs: false,
            ..q.clone()
        })?;
        let o = lounge_db::OpenOptions {
            conflicts: q.conflicts,
            attachments: q.attachments,
            att_encoding_info: q.att_encoding_info,
            times: q.times,
            max_inline: q.max_inline,
            ..Default::default()
        };
        texts = Some(doc_texts(h, &res, &o)?);
        res
    } else {
        h.db.all_docs(&q)?
    };
    if listing == Listing::Design {
        // total_rows counts the design documents (couch_mrview:get_total_rows/2)
        let rank = |k: &str| -> Result<u64, ApiError> {
            Ok(h.db
                .all_docs(&AllDocsQuery {
                    start: Some(k.to_string()),
                    limit: Some(0),
                    ..Default::default()
                })?
                .offset)
        };
        res.total_rows = rank("_design0")?.saturating_sub(rank("_design/")?);
    }
    Ok(Listed {
        res,
        keys: None,
        texts,
        include_docs,
        listing,
        with_seq: bool_of("update_seq", false)?,
    })
}

/// The rows' documents (each at the row's revision) as JSON text, in one call per shard;
/// none for a row without a revision, a deleted one, or one gone since.
fn doc_texts(h: &DbHandle, res: &AllDocs, o: &lounge_db::OpenOptions) -> Result<Vec<Option<Vec<u8>>>, ApiError> {
    let mut list = Vec::new();
    let mut at = Vec::with_capacity(res.rows.len());
    for r in &res.rows {
        match &r.rev {
            Some(rev) if !r.deleted => {
                at.push(Some(list.len()));
                list.push((r.id.clone(), Some(rev.clone())));
            }
            _ => at.push(None),
        }
    }
    let mut found: Vec<Option<Vec<u8>>> = Vec::with_capacity(list.len());
    for t in h.db.open_docs_text(&list, o)? {
        match t {
            Ok(t) => found.push(Some(t)),
            Err(lounge_db::Error::NotFound(_)) => found.push(None),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(at.into_iter().map(|i| i.and_then(|i| found[i].take())).collect())
}

impl Listed {
    /// The listing as [`Listed::value`] shows it, written as JSON without building it.
    fn write_json(self, h: &DbHandle, out: &mut Vec<u8>) -> Result<(), ApiError> {
        use lounge_jvalue::write_json_str;
        use std::fmt::Write as _;
        let Listed {
            res,
            keys,
            mut texts,
            include_docs,
            listing,
            with_seq,
        } = self;
        if listing == Listing::Local {
            out.extend_from_slice(b"{\"total_rows\":null,\"offset\":null,\"rows\":[");
        } else {
            let _ = write!(
                Utf8(out),
                "{{\"total_rows\":{},\"offset\":{},\"rows\":[",
                res.total_rows,
                res.offset
            );
        }
        let mut rev_text = String::new();
        for (i, r) in res.rows.into_iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            let key = |out: &mut Vec<u8>| match &keys {
                Some(k) => k[i].write_json(out),
                None => write_json_str(&r.id, out),
            };
            let Some(rev) = &r.rev else {
                out.extend_from_slice(b"{\"key\":");
                key(out);
                out.extend_from_slice(b",\"error\":\"not_found\"}");
                continue;
            };
            out.extend_from_slice(b"{\"id\":");
            write_json_str(&r.id, out);
            out.extend_from_slice(b",\"key\":");
            key(out);
            out.extend_from_slice(b",\"value\":{\"rev\":");
            rev_text.clear();
            rev.write_text(&mut rev_text);
            write_json_str(&rev_text, out);
            if r.deleted {
                out.extend_from_slice(b",\"deleted\":true");
            }
            out.push(b'}');
            if include_docs {
                out.extend_from_slice(b",\"doc\":");
                match (texts.as_mut().and_then(|t| t[i].take()), r.doc) {
                    (Some(t), _) => out.extend_from_slice(&t),
                    (None, Some(d)) => JValue::Object(d).write_json(out),
                    (None, None) => out.extend_from_slice(b"null"),
                }
            }
            out.push(b'}');
        }
        out.push(b']');
        if with_seq {
            out.extend_from_slice(b",\"update_seq\":");
            write_json_str(&h.db.seq()?.format(), out);
        }
        out.push(b'}');
        Ok(())
    }

    fn value(self, h: &DbHandle) -> Result<JValue, ApiError> {
        all_docs_json(
            h,
            self.res,
            self.keys.as_deref(),
            self.include_docs,
            self.listing,
            self.with_seq,
        )
    }
}

/// `write!` into a byte buffer.
struct Utf8<'a>(&'a mut Vec<u8>);

impl std::fmt::Write for Utf8<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0.extend_from_slice(s.as_bytes());
        Ok(())
    }
}

fn all_docs_json(
    h: &DbHandle,
    res: AllDocs,
    keys: Option<&[JValue]>,
    include_docs: bool,
    listing: Listing,
    with_seq: bool,
) -> Result<JValue, ApiError> {
    let mut rows = Vec::with_capacity(res.rows.len());
    // the documents moved into the rows, not copied
    for (i, r) in res.rows.into_iter().enumerate() {
        let key = keys.map_or_else(|| s(&r.id), |k| k[i].clone());
        let Some(rev) = &r.rev else {
            rows.push(obj(vec![("key", key), ("error", s("not_found"))]));
            continue;
        };
        let mut value = vec![("rev", s(rev.to_string()))];
        if r.deleted {
            value.push(("deleted", JValue::Bool(true)));
        }
        let mut row = vec![("id", s(&r.id)), ("key", key), ("value", obj(value))];
        if include_docs {
            row.push(("doc", r.doc.map_or(JValue::Null, JValue::Object)));
        }
        rows.push(obj(row));
    }
    let (total, offset) = if listing == Listing::Local {
        (JValue::Null, JValue::Null)
    } else {
        (JValue::Int(res.total_rows as i64), JValue::Int(res.offset as i64))
    };
    let mut out = vec![("total_rows", total), ("offset", offset), ("rows", JValue::Array(rows))];
    if with_seq {
        out.push(("update_seq", s(h.db.seq()?.format())));
    }
    Ok(obj(out))
}

/// `/_reshard`, `/_reshard/state`, `/_reshard/jobs[/{id}[/state]]` (server admins only), as
/// `mem3_reshard_httpd` answers them.
fn reshard_req(couch: &Couch, rest: &[&str], req: &Req) -> ApiResult {
    access::check_server_admin(req)?;
    match (rest, &req.method) {
        ([], &Method::GET) => Ok(json(200, &couch.reshard_summary())),
        (["state"], &Method::GET) => Ok(json(200, &couch.reshard_state())),
        (["state"], &Method::PUT) => {
            couch.set_reshard_state(&req.json_body()?)?;
            Ok(json(200, &obj(vec![("ok", JValue::Bool(true))])))
        }
        (["jobs"], &Method::GET) => Ok(json(200, &couch.reshard_jobs())),
        (["jobs"], &Method::POST) => {
            let created = couch.create_reshard_jobs(&req.json_body()?)?;
            Ok(json(201, &JValue::Array(created)))
        }
        (["jobs", id], &Method::GET) => Ok(json(200, &couch.reshard_job(id)?)),
        (["jobs", id], &Method::DELETE) => {
            couch.remove_reshard_job(id)?;
            Ok(json(200, &obj(vec![("ok", JValue::Bool(true))])))
        }
        (["jobs", id, "state"], &Method::GET) => Ok(json(200, &couch.reshard_job_state(id)?)),
        (["jobs", id, "state"], &Method::PUT) => {
            couch.set_reshard_job_state(id, &req.json_body()?)?;
            Ok(json(200, &obj(vec![("ok", JValue::Bool(true))])))
        }
        ([] | ["state"], _) => Err(ApiError::method_not_allowed("GET,PUT")),
        (["jobs"], _) => Err(ApiError::method_not_allowed("GET,POST")),
        (["jobs", _], _) => Err(ApiError::method_not_allowed("GET,DELETE")),
        (["jobs", _, "state"], _) => Err(ApiError::method_not_allowed("GET,PUT")),
        _ => Err(ApiError::not_found("missing")),
    }
}
