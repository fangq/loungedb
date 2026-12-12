//! The loungedb server.
//!
//! ```text
//! loungedb [--config FILE.ini]... [--data DIR] [--bind ADDR] [--admin NAME:PASSWORD]... [--log]
//! ```
//!
//! Defaults: `--data ./data`, `--bind 127.0.0.1:5984`. Admins also come from
//! `LOUNGEDB_ADMINS` (`name:password,name:password`). Without any admin, the server runs as
//! an "admin party": every request is an admin's.
//!
//! Config files are CouchDB-style ini, read in order (later ones win, options after them
//! win over them). Understood: `[admins]`, `[chttpd] bind_address port
//! max_http_request_size require_valid_user`, `[couchdb] database_dir max_document_size
//! node_name`,
//! `[chttpd_auth] iterations public_fields`, `[log] level` (`info` or `debug` logs requests).

use std::net::SocketAddr;
use std::path::PathBuf;

use lounge_http::{router, Config, Couch};

/// mimalloc: requests allocate much (parsed bodies, rows, JSON text), and it does so
/// faster than the system allocator (loading ~110k → ~150k docs/s here).
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const USAGE: &str =
    "usage: loungedb [--config FILE.ini]... [--data DIR] [--bind ADDR] [--admin NAME:PASSWORD]... [--log]";

/// `[section]` and `key = value` lines; `;` and `#` start comments.
fn parse_ini(text: &str) -> Result<Vec<(String, String, String)>, String> {
    let mut out = Vec::new();
    let mut section = String::new();
    for (n, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with(';') || line.starts_with('#') {
            continue;
        }
        if let Some(rest) = line.strip_prefix('[') {
            section = rest
                .strip_suffix(']')
                .ok_or_else(|| format!("line {}: bad section header", n + 1))?
                .trim()
                .to_string();
            continue;
        }
        let (k, v) = line
            .split_once('=')
            .ok_or_else(|| format!("line {}: expected key = value", n + 1))?;
        out.push((section.clone(), k.trim().to_string(), v.trim().to_string()));
    }
    Ok(out)
}

/// Applies ini settings; returns the bind address parts they give.
fn apply_ini(
    config: &mut Config,
    host: &mut String,
    port: &mut u16,
    entries: &[(String, String, String)],
) -> Result<(), String> {
    let bool_of = |v: &str| matches!(v, "true" | "1" | "yes");
    for (sec, k, v) in entries {
        let num = || v.parse::<u64>().map_err(|_| format!("[{sec}] {k}: not a number: {v}"));
        match (sec.as_str(), k.as_str()) {
            ("admins", name) => {
                config.admins.retain(|(n, _)| n != name);
                config.admins.push((name.to_string(), v.clone()));
            }
            ("chttpd", "bind_address") => *host = v.clone(),
            ("chttpd", "port") => *port = num()? as u16,
            ("chttpd", "max_http_request_size") => config.max_http_request_size = num()? as usize,
            ("chttpd", "require_valid_user") => config.require_valid_user = bool_of(v),
            ("couchdb", "database_dir") => config.data_dir = Some(PathBuf::from(v)),
            ("couchdb", "node_name") => config.node_name = v.clone(),
            ("couchdb", "default_security") => config.default_security = v.clone(),
            ("couchdb", "max_document_size") => config.max_document_size = num()? as usize,
            ("chttpd_auth", "iterations") => config.iterations = num()?,
            ("chttpd_auth", "public_fields") => {
                config.public_fields = v
                    .split(',')
                    .map(|f| f.trim().to_string())
                    .filter(|f| !f.is_empty())
                    .collect()
            }
            ("log", "level") => config.log_requests = matches!(v.as_str(), "info" | "debug"),
            _ => {}
        }
    }
    Ok(())
}

fn parse_admin(s: &str) -> Result<(String, String), String> {
    match s.split_once(':') {
        Some((n, p)) if !n.is_empty() => Ok((n.to_string(), p.to_string())),
        _ => Err(format!("bad admin {s:?}: expected NAME:PASSWORD")),
    }
}

/// The settings from the command line (and `LOUNGEDB_ADMINS`).
fn parse_args(
    mut args: impl Iterator<Item = String>,
    env_admins: Option<String>,
) -> Result<(Config, SocketAddr), String> {
    let mut config = Config {
        data_dir: Some(PathBuf::from("data")),
        ..Config::default()
    };
    let mut bind: Option<SocketAddr> = None;
    let (mut host, mut port) = ("127.0.0.1".to_string(), 5984u16);
    if let Some(list) = env_admins {
        for a in list.split(',').filter(|a| !a.is_empty()) {
            config.admins.push(parse_admin(a)?);
        }
    }
    while let Some(a) = args.next() {
        let mut value = || args.next().ok_or_else(|| format!("{a} needs a value\n{USAGE}"));
        match a.as_str() {
            "--config" => {
                let f = value()?;
                let text = std::fs::read_to_string(&f).map_err(|e| format!("cannot read {f}: {e}"))?;
                let entries = parse_ini(&text).map_err(|e| format!("{f}: {e}"))?;
                apply_ini(&mut config, &mut host, &mut port, &entries)?;
                config.ini.extend(entries);
            }
            "--data" => config.data_dir = Some(PathBuf::from(value()?)),
            "--bind" => bind = Some(value()?.parse().map_err(|e| format!("bad --bind: {e}"))?),
            "--admin" => config.admins.push(parse_admin(&value()?)?),
            "--log" => config.log_requests = true,
            "-h" | "--help" => return Err(USAGE.into()),
            "-V" | "--version" => return Err(format!("loungedb {}", env!("CARGO_PKG_VERSION"))),
            _ => return Err(format!("unknown argument {a}\n{USAGE}")),
        }
    }
    let bind = match bind {
        Some(b) => b,
        None => format!("{host}:{port}")
            .parse()
            .or_else(|_| format!("[{host}]:{port}").parse())
            .map_err(|e| format!("bad bind address {host}:{port}: {e}"))?,
    };
    config.port = bind.port();
    config.bind_address = bind.ip().to_string();
    Ok((config, bind))
}

/// The stack of the runtime's threads (requests run on them): revision trees and nested
/// documents are walked recursively, and a database may raise its `_revs_limit` far above
/// CouchDB's 1000. Only the pages used are committed.
const THREAD_STACK: usize = 64 << 20;

fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(THREAD_STACK)
        .build()
        .expect("a tokio runtime");
    rt.block_on(serve());
}

async fn serve() {
    let (config, bind) = match parse_args(std::env::args().skip(1), std::env::var("LOUNGEDB_ADMINS").ok()) {
        Ok(x) => x,
        Err(msg) => {
            eprintln!("{msg}");
            std::process::exit(2);
        }
    };
    let listener = match tokio::net::TcpListener::bind(bind).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("loungedb: cannot listen on {bind}: {e}");
            std::process::exit(1);
        }
    };
    let party = config.admins.is_empty();
    let dir = config.data_dir.clone().unwrap_or_default();
    let couch = match Couch::new(config) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("loungedb: cannot use {}: {e}", dir.display());
            std::process::exit(1);
        }
    };
    // the system databases, as a CouchDB single-node setup makes them
    for sys in ["_users", "_replicator"] {
        if couch.get_db(sys).is_err() {
            if let Err(e) = couch.create_db(sys) {
                eprintln!("loungedb: cannot create {sys}: {}", e.reason);
                std::process::exit(1);
            }
        }
    }
    lounge_http::start_replications(&couch);
    lounge_http::start_cluster_sync(&couch);
    lounge_http::start_compaction(&couch);
    lounge_http::start_hooks(&couch);
    let bind = listener.local_addr().unwrap_or(bind);
    eprintln!(
        "loungedb {} listening on http://{bind} (data in {}{})",
        env!("CARGO_PKG_VERSION"),
        dir.display(),
        if party { ", admin party: no authentication" } else { "" }
    );
    let shutdown = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    // no Nagle delay: small request/response pairs (_revs_diff, _bulk_get) would wait ~40ms
    let listener = axum::serve::ListenerExt::tap_io(listener, |tcp| {
        let _ = tcp.set_nodelay(true);
    });
    // raw `"` in request targets, as mochiweb takes them
    let listener = lounge_http::LenientListener(listener);
    if let Err(e) = axum::serve(listener, router(couch))
        .with_graceful_shutdown(shutdown)
        .await
    {
        eprintln!("loungedb: {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ini() {
        let text =
            "; comment\n[admins]\nadm = -pbkdf2:sha256-k,s,10\n\n[chttpd]\nport = 6000\nbind_address = 0.0.0.0\n\
                    require_valid_user = true\n[couchdb]\nmax_document_size = 10\ndatabase_dir = /x\n\
                    [chttpd_auth]\niterations = 5\npublic_fields = name, nick\n[log]\nlevel = info\n[other]\na = b\n";
        let e = parse_ini(text).unwrap();
        let mut c = Config::default();
        let (mut h, mut p) = (String::new(), 0);
        apply_ini(&mut c, &mut h, &mut p, &e).unwrap();
        assert_eq!((h.as_str(), p), ("0.0.0.0", 6000));
        assert_eq!(c.admins, vec![("adm".to_string(), "-pbkdf2:sha256-k,s,10".to_string())]);
        assert!(c.require_valid_user && c.log_requests);
        assert_eq!((c.max_document_size, c.iterations), (10, 5));
        assert_eq!(c.public_fields, ["name", "nick"]);
        assert_eq!(c.data_dir, Some(PathBuf::from("/x")));
        assert!(parse_ini("[bad").is_err());
        assert!(parse_ini("novalue").is_err());
        let bad = parse_ini("[chttpd]\nport = x").unwrap();
        assert!(apply_ini(&mut c, &mut h, &mut p, &bad).is_err());
        assert_eq!(parse_admin("a:b").unwrap(), ("a".to_string(), "b".to_string()));
    }

    fn args(a: &[&str]) -> std::vec::IntoIter<String> {
        a.iter().map(|s| s.to_string()).collect::<Vec<_>>().into_iter()
    }

    #[test]
    fn command_line() {
        let (c, b) = parse_args(args(&[]), None).unwrap();
        assert_eq!(
            (c.data_dir, b),
            (Some(PathBuf::from("data")), "127.0.0.1:5984".parse().unwrap())
        );
        let (c, b) = parse_args(
            args(&["--data", "/d", "--bind", "0.0.0.0:1", "--admin", "a:b", "--log"]),
            Some("x:y,,z:w".into()),
        )
        .unwrap();
        assert_eq!(c.data_dir, Some(PathBuf::from("/d")));
        assert_eq!(b, "0.0.0.0:1".parse().unwrap());
        assert_eq!(c.admins.len(), 3);
        assert!(c.log_requests);
        let dir = std::env::temp_dir().join(format!("lounge-ini-{}", std::process::id()));
        std::fs::write(
            &dir,
            "[chttpd]\nbind_address = ::1\nport = 7000\nauthentication_handlers = jwt, default\n",
        )
        .unwrap();
        let (c, b) = parse_args(args(&["--config", dir.to_str().unwrap()]), None).unwrap();
        assert_eq!(b, "[::1]:7000".parse().unwrap());
        // every setting is kept for the runtime configuration
        assert!(c
            .ini
            .contains(&("chttpd".into(), "authentication_handlers".into(), "jwt, default".into())));
        std::fs::write(&dir, "[chttpd]\nbind_address = no such host\n").unwrap();
        assert!(parse_args(args(&["--config", dir.to_str().unwrap()]), None).is_err());
        std::fs::write(&dir, "[x\n").unwrap();
        assert!(parse_args(args(&["--config", dir.to_str().unwrap()]), None).is_err());
        std::fs::remove_file(&dir).unwrap();
        for bad in [
            &["--help"][..],
            &["-V"],
            &["--nope"],
            &["--data"],
            &["--bind", "x"],
            &["--admin", "noseparator"],
            &["--config", "/no/such/file.ini"],
        ] {
            assert!(parse_args(args(bad), None).is_err(), "{bad:?}");
        }
        assert!(parse_args(args(&[]), Some(":bad".into())).is_err());
        assert!(parse_admin(":b").is_err());
    }
}
