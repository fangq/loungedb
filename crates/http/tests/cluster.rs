//! Three nodes over real HTTP (docs/clustering.md, step 2): a database of six shards spread
//! over them, written through one node and read, queried and followed through the others.

use std::path::PathBuf;

use lounge_http::{router, Config, Couch};
use serde_json::{json, Value};

struct Node {
    url: String,
    dir: PathBuf,
}

const SECRET: &str = "s3cret-of-the-cluster";

/// Three nodes in this process, each on its own port with its own data directory.
async fn cluster(tag: &str) -> Vec<Node> {
    let mut listeners = Vec::new();
    for _ in 0..3 {
        listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let urls: Vec<String> = listeners
        .iter()
        .map(|l| format!("http://{}", l.local_addr().unwrap()))
        .collect();
    let nodes_ini = urls
        .iter()
        .enumerate()
        .map(|(i, u)| format!("n{}@test={u}", i + 1))
        .collect::<Vec<_>>()
        .join(", ");
    let mut out = Vec::new();
    for (i, l) in listeners.into_iter().enumerate() {
        let dir = std::env::temp_dir().join(format!("lounge-cluster-{tag}-{}-{i}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let couch = Couch::new(Config {
            admins: vec![("adm".into(), "pass".into())],
            iterations: 5,
            data_dir: Some(dir.clone()),
            node_name: format!("n{}@test", i + 1),
            ini: vec![
                ("cluster".into(), "nodes".into(), nodes_ini.clone()),
                ("cluster".into(), "secret".into(), SECRET.into()),
            ],
            ..Default::default()
        })
        .unwrap();
        tokio::spawn(async move { axum::serve(l, router(couch)).await });
        out.push(Node {
            url: urls[i].clone(),
            dir,
        });
    }
    out
}

fn client() -> reqwest::Client {
    reqwest::Client::new()
}

async fn call(node: &Node, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
    let mut r = client()
        .request(method.parse().unwrap(), format!("{}{path}", node.url))
        .basic_auth("adm", Some("pass"));
    if let Some(b) = body {
        r = r.json(&b);
    }
    let resp = r.send().await.unwrap();
    let status = resp.status().as_u16();
    (status, resp.json().await.unwrap_or(Value::Null))
}

async fn ok(node: &Node, method: &str, path: &str, body: Option<Value>) -> Value {
    let (s, v) = call(node, method, path, body).await;
    assert!((200..300).contains(&s), "{method} {path} on {}: {s} {v}", node.url);
    v
}

/// The shard files of a database on a node, by range.
fn shard_files(node: &Node) -> Vec<String> {
    let mut out = Vec::new();
    if let Ok(rd) = std::fs::read_dir(node.dir.join("shards")) {
        for r in rd.flatten() {
            if std::fs::read_dir(r.path())
                .map(|d| d.flatten().any(|f| f.path().is_file()))
                .unwrap_or(false)
            {
                out.push(r.file_name().to_string_lossy().into_owned());
            }
        }
    }
    out.sort();
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_database_over_three_nodes() {
    let n = cluster("a").await;
    ok(&n[0], "PUT", "/c?q=6", None).await;
    // two ranges each, in turn: n1 the 1st and 4th, n2 the 2nd and 5th, n3 the others
    let names: Vec<String> = lounge_fabric::ranges(6)
        .into_iter()
        .map(lounge_fabric::range_name)
        .collect();
    for (i, node) in n.iter().enumerate() {
        assert_eq!(
            shard_files(node),
            [names[i].clone(), names[i + 3].clone()],
            "{}",
            node.url
        );
    }
    // every node knows it
    for node in &n {
        assert!(ok(node, "GET", "/_all_dbs", None)
            .await
            .as_array()
            .unwrap()
            .contains(&json!("c")));
    }
    // written through one node...
    let docs: Vec<Value> = (0..60)
        .map(|i| json!({"_id": format!("d{i:02}"), "n": i, "g": i % 3}))
        .collect();
    let r = ok(&n[0], "POST", "/c/_bulk_docs", Some(json!({"docs": docs}))).await;
    assert_eq!(r.as_array().unwrap().len(), 60);
    ok(
        &n[0],
        "PUT",
        "/c/_design/v",
        Some(
            json!({"views": {"g": {"map": "function(d){ if (d.g !== undefined) emit(d.g, d.n); }", "reduce": "_sum"}}}),
        ),
    )
    .await;
    ok(
        &n[0],
        "PUT",
        "/c/att",
        Some(json!({"_attachments": {"a.txt": {"content_type": "text/plain", "data": "aGVsbG8="}}})),
    )
    .await;
    // ...read through the others
    for node in &n[1..] {
        let info = ok(node, "GET", "/c", None).await;
        assert_eq!(info["doc_count"], 62, "{}", node.url);
        assert_eq!(ok(node, "GET", "/c/d17", None).await["n"], 17);
        let all = ok(node, "GET", "/c/_all_docs?limit=5&skip=2", None).await;
        let ids: Vec<&str> = all["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["id"].as_str().unwrap())
            .collect();
        // (_design/v and att come first)
        assert_eq!(ids, ["d00", "d01", "d02", "d03", "d04"]);
        let v = ok(node, "GET", "/c/_design/v/_view/g?group=true", None).await;
        assert_eq!(
            v["rows"],
            json!([{"key": 0, "value": 570}, {"key": 1, "value": 590}, {"key": 2, "value": 610}])
        );
        let resp = client()
            .get(format!("{}/c/att/a.txt", node.url))
            .basic_auth("adm", Some("pass"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.bytes().await.unwrap().as_ref(), b"hello");
        let found = ok(
            node,
            "POST",
            "/c/_find",
            Some(json!({"selector": {"g": 2, "n": {"$gt": 50}}})),
        )
        .await;
        assert_eq!(found["docs"].as_array().unwrap().len(), 3);
    }
    // a feed through the second node, in pages, sees every document once
    let mut since = "0".to_string();
    let mut seen = std::collections::BTreeSet::new();
    loop {
        let v = ok(&n[1], "GET", &format!("/c/_changes?limit=11&since={since}"), None).await;
        let rows = v["results"].as_array().unwrap();
        if rows.is_empty() {
            break;
        }
        for r in rows {
            assert!(seen.insert(r["id"].as_str().unwrap().to_string()));
        }
        since = v["last_seq"].as_str().unwrap().to_string();
    }
    assert_eq!(seen.len(), 62);
    // a longpoll on the third node wakes for a write through the first
    let n3 = n[2].url.clone();
    let poll = tokio::spawn(async move {
        client()
            .get(format!("{n3}/c/_changes?feed=longpoll&since=now&timeout=10000"))
            .basic_auth("adm", Some("pass"))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    ok(&n[0], "PUT", "/c/late", Some(json!({}))).await;
    let v = tokio::time::timeout(std::time::Duration::from_secs(5), poll)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(v["results"][0]["id"], "late");
    // validation functions run where the shard is
    ok(
        &n[0],
        "PUT",
        "/c/_design/vdu",
        Some(
            json!({"validate_doc_update": "function(n, o, u) { if (n.bad) throw({forbidden: 'no bad documents'}); }"}),
        ),
    )
    .await;
    let mut refused = 0;
    for i in 0..12 {
        let (s, v) = call(&n[1], "PUT", &format!("/c/bad{i}"), Some(json!({"bad": true}))).await;
        assert_eq!((s, v["reason"].as_str()), (403, Some("no bad documents")));
        refused += 1;
    }
    assert_eq!(refused, 12);
    // deleted through the third node: gone everywhere
    ok(&n[2], "DELETE", "/c", None).await;
    for node in &n {
        assert_eq!(call(node, "GET", "/c", None).await.0, 404);
        assert!(shard_files(node).is_empty(), "{}", node.url);
    }
    // a call without the cluster's signature is refused
    let resp = client()
        .post(format!("{}/_cluster/rpc/info", n[0].url))
        .body("x")
        .send()
        .await
        .unwrap();
    let body = resp.bytes().await.unwrap();
    assert!(String::from_utf8_lossy(&body).contains("unauthorized"));
    for node in &n {
        let _ = std::fs::remove_dir_all(&node.dir);
    }
}
