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
