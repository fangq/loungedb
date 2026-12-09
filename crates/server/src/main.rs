//! The loungedb server.
//!
//! ```text
//! loungedb [--data DIR] [--bind ADDR] [--admin NAME:PASSWORD]... [--log]
//! ```
//!
//! Defaults: `--data ./data`, `--bind 127.0.0.1:5984`. Admins also come from
//! `LOUNGEDB_ADMINS` (`name:password,name:password`). Without any admin, the server runs as
//! an "admin party": every request is an admin's.

use std::net::SocketAddr;
use std::path::PathBuf;

use lounge_http::{router, Config, Couch};

const USAGE: &str = "usage: loungedb [--data DIR] [--bind ADDR] [--admin NAME:PASSWORD]... [--log]";

fn parse_admin(s: &str) -> Result<(String, String), String> {
    match s.split_once(':') {
        Some((n, p)) if !n.is_empty() => Ok((n.to_string(), p.to_string())),
        _ => Err(format!("bad admin {s:?}: expected NAME:PASSWORD")),
    }
}

fn parse_args() -> Result<(Config, SocketAddr), String> {
    let mut config = Config {
        data_dir: Some(PathBuf::from("data")),
        ..Config::default()
    };
    let mut bind: SocketAddr = "127.0.0.1:5984".parse().expect("valid address");
    if let Ok(list) = std::env::var("LOUNGEDB_ADMINS") {
        for a in list.split(',').filter(|a| !a.is_empty()) {
            config.admins.push(parse_admin(a)?);
        }
    }
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        let mut value = || args.next().ok_or_else(|| format!("{a} needs a value\n{USAGE}"));
        match a.as_str() {
            "--data" => config.data_dir = Some(PathBuf::from(value()?)),
            "--bind" => bind = value()?.parse().map_err(|e| format!("bad --bind: {e}"))?,
            "--admin" => config.admins.push(parse_admin(&value()?)?),
            "--log" => config.log_requests = true,
            "-h" | "--help" => return Err(USAGE.into()),
            "-V" | "--version" => return Err(format!("loungedb {}", env!("CARGO_PKG_VERSION"))),
            _ => return Err(format!("unknown argument {a}\n{USAGE}")),
        }
    }
    Ok((config, bind))
}

#[tokio::main]
async fn main() {
    let (config, bind) = match parse_args() {
        Ok(x) => x,
        Err(msg) => {
            eprintln!("{msg}");
            std::process::exit(2);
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
    let listener = match tokio::net::TcpListener::bind(bind).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("loungedb: cannot listen on {bind}: {e}");
            std::process::exit(1);
        }
    };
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
    if let Err(e) = axum::serve(listener, router(couch))
        .with_graceful_shutdown(shutdown)
        .await
    {
        eprintln!("loungedb: {e}");
        std::process::exit(1);
    }
}
