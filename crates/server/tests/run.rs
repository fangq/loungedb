//! The server binary: starts, answers, and stops cleanly on SIGINT (on Unix).

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Command, Stdio};

fn get(addr: &str, path: &str) -> String {
    let mut s = TcpStream::connect(addr).unwrap();
    write!(
        s,
        "GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nAuthorization: Basic YWRtOnB3\r\n\r\n"
    )
    .unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).unwrap();
    out
}

#[test]
fn serves_and_shuts_down() {
    let dir = std::env::temp_dir().join(format!("lounge-run-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut child = Command::new(env!("CARGO_BIN_EXE_loungedb"))
        .args([
            "--data",
            dir.to_str().unwrap(),
            "--bind",
            "127.0.0.1:0",
            "--admin",
            "adm:pw",
        ])
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut err = BufReader::new(child.stderr.take().unwrap());
    let mut line = String::new();
    err.read_line(&mut line).unwrap();
    let addr = line
        .split("http://")
        .nth(1)
        .and_then(|r| r.split_whitespace().next())
        .unwrap_or_else(|| panic!("no address in {line:?}"))
        .to_string();
    assert!(get(&addr, "/_up").contains("\"ok\""));
    // the system databases are made at startup
    let dbs = get(&addr, "/_all_dbs");
    assert!(dbs.contains("_users") && dbs.contains("_replicator"), "{dbs}");
    // a second server cannot take the same address
    let out = Command::new(env!("CARGO_BIN_EXE_loungedb"))
        .args(["--data", dir.to_str().unwrap(), "--bind", &addr])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("cannot listen"));
    // a clean stop on SIGINT where there are signals; elsewhere the process is ended
    #[cfg(unix)]
    {
        let ok = Command::new("kill")
            .args(["-INT", &child.id().to_string()])
            .status()
            .unwrap();
        assert!(ok.success());
        let status = child.wait().unwrap();
        assert!(status.success(), "{status:?}");
    }
    #[cfg(not(unix))]
    {
        child.kill().unwrap();
        child.wait().unwrap();
    }
    // a data directory that cannot be made
    let file = dir.join("afile");
    std::fs::File::create(&file).unwrap().write_all(b"x").unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_loungedb"))
        .args(["--data", file.join("sub").to_str().unwrap(), "--bind", "127.0.0.1:0"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let out = Command::new(env!("CARGO_BIN_EXE_loungedb"))
        .arg("--help")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    std::fs::remove_dir_all(&dir).unwrap();
}

fn send(addr: &str, method: &str, path: &str, body: &str) -> String {
    let mut s = TcpStream::connect(addr).unwrap();
    write!(
        s,
        "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nAuthorization: Basic YWRtOnB3\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).unwrap();
    out
}

/// Found by PouchDB's tests: a history of thousands of revisions crashed the server with a
/// stack overflow. With `_revs_limit` raised above it, the tree really is that deep: the
/// server's threads have the stack for it.
#[test]
fn deep_revision_trees() {
    let dir = std::env::temp_dir().join(format!("lounge-deep-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut child = Command::new(env!("CARGO_BIN_EXE_loungedb"))
        .args([
            "--data",
            dir.to_str().unwrap(),
            "--bind",
            "127.0.0.1:0",
            "--admin",
            "adm:pw",
        ])
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut err = BufReader::new(child.stderr.take().unwrap());
    let mut line = String::new();
    err.read_line(&mut line).unwrap();
    let addr = line
        .split("http://")
        .nth(1)
        .and_then(|r| r.split_whitespace().next())
        .unwrap()
        .to_string();
    assert!(send(&addr, "PUT", "/deep", "").contains("201"));
    assert!(send(&addr, "PUT", "/deep/_revs_limit", "6000").contains("200"));
    let ids: Vec<String> = (0..5000).map(|i| format!("\"{i:032x}\"")).collect();
    let body = format!(
        "{{\"new_edits\":false,\"docs\":[{{\"_id\":\"doc\",\"_revisions\":{{\"start\":5000,\"ids\":[{}]}}}}]}}",
        ids.join(",")
    );
    let r = send(&addr, "POST", "/deep/_bulk_docs", &body);
    assert!(r.contains("201"), "{r}");
    let r = send(&addr, "GET", "/deep/doc?revs=true&revs_info=true", "");
    assert!(
        r.contains("200 OK") && r.contains(&format!("{:032x}", 4999)),
        "{}",
        &r[..200.min(r.len())]
    );
    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}
