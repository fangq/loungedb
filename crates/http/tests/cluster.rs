//! Three nodes over real HTTP (docs/clustering.md, step 2): a database of six shards spread
//! over them, written through one node and read, queried and followed through the others.

use std::path::PathBuf;

use lounge_http::{router, Config, Couch};
use serde_json::{json, Value};

struct Node {
    url: String,
    dir: PathBuf,
    couch: std::sync::Arc<Couch>,
    /// While set, the node answers no other node (as if it were gone).
    down: std::sync::Arc<std::sync::atomic::AtomicBool>,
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
        let down = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = down.clone();
        let app = router(couch.clone()).layer(axum::middleware::from_fn(
            move |req: axum::extract::Request, next: axum::middleware::Next| {
                let flag = flag.clone();
                async move {
                    if flag.load(std::sync::atomic::Ordering::SeqCst) && req.uri().path().starts_with("/_cluster/") {
                        return axum::response::IntoResponse::into_response((
                            axum::http::StatusCode::SERVICE_UNAVAILABLE,
                            "down",
                        ));
                    }
                    next.run(req).await
                }
            },
        ));
        tokio::spawn(async move { axum::serve(l, app).await });
        out.push(Node {
            url: urls[i].clone(),
            dir,
            couch,
            down,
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
    // one copy of each shard (step 2)
    ok(&n[0], "PUT", "/c?q=6&n=1", None).await;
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

fn set_down(node: &Node, down: bool) {
    node.down.store(down, std::sync::atomic::Ordering::SeqCst);
}

/// Copies of every shard on every node: writes while a node is gone, then internal
/// replication brings its copies up to date.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copies_survive_a_node_and_catch_up() {
    let n = cluster("b").await;
    ok(&n[0], "PUT", "/r?q=2&n=3", None).await;
    // every node holds a copy of both ranges
    for node in &n {
        assert_eq!(shard_files(node).len(), 2, "{}", node.url);
    }
    let docs: Vec<Value> = (0..30).map(|i| json!({"_id": format!("d{i:02}"), "n": i})).collect();
    ok(&n[0], "POST", "/r/_bulk_docs", Some(json!({"docs": docs}))).await;
    // the third node goes away; writes go on
    set_down(&n[2], true);
    let more: Vec<Value> = (30..50).map(|i| json!({"_id": format!("d{i:02}"), "n": i})).collect();
    ok(&n[0], "POST", "/r/_bulk_docs", Some(json!({"docs": more}))).await;
    let d5 = ok(&n[0], "GET", "/r/d05", None).await;
    ok(&n[0], "PUT", "/r/d05", Some(json!({"_rev": d5["_rev"], "n": 500}))).await;
    let d6 = ok(&n[0], "GET", "/r/d06", None).await;
    ok(
        &n[0],
        "DELETE",
        &format!("/r/d06?rev={}", d6["_rev"].as_str().unwrap()),
        None,
    )
    .await;
    ok(
        &n[0],
        "PUT",
        "/r/att",
        Some(json!({"_attachments": {"a.txt": {"content_type": "text/plain", "data": "aGVsbG8="}}})),
    )
    .await;
    // reads through the second node do not need the third
    assert_eq!(ok(&n[1], "GET", "/r", None).await["doc_count"], 50);
    assert_eq!(ok(&n[1], "GET", "/r/d05", None).await["n"], 500);
    // back, and one round of internal replication on each node
    set_down(&n[2], false);
    let mut sent = 0;
    for node in &n {
        let c = node.couch.clone();
        sent += tokio::task::spawn_blocking(move || c.sync_round()).await.unwrap();
    }
    assert!(sent >= 23, "sent {sent}");
    // with the others gone, the third node has it all on its own copies
    set_down(&n[0], true);
    set_down(&n[1], true);
    let info = ok(&n[2], "GET", "/r", None).await;
    assert_eq!(info["doc_count"], 50, "{info}");
    assert_eq!(ok(&n[2], "GET", "/r/d05", None).await["n"], 500);
    assert_eq!(call(&n[2], "GET", "/r/d06", None).await.0, 404);
    let resp = client()
        .get(format!("{}/r/att/a.txt", n[2].url))
        .basic_auth("adm", Some("pass"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.bytes().await.unwrap().as_ref(), b"hello");
    let all = ok(&n[2], "GET", "/r/_all_docs", None).await;
    assert_eq!(all["rows"].as_array().unwrap().len(), 50);
    // and a write through it while the others are gone, which they get when back
    ok(&n[2], "PUT", "/r/from3", Some(json!({"v": 3}))).await;
    set_down(&n[0], false);
    set_down(&n[1], false);
    let c = n[2].couch.clone();
    tokio::task::spawn_blocking(move || c.sync_round()).await.unwrap();
    set_down(&n[2], true);
    assert_eq!(ok(&n[0], "GET", "/r/from3", None).await["v"], 3);
    assert_eq!(ok(&n[1], "GET", "/r", None).await["doc_count"], 51);
    set_down(&n[2], false);
    // nothing more to send
    let mut again = 0;
    for node in &n {
        let c = node.couch.clone();
        again += tokio::task::spawn_blocking(move || c.sync_round()).await.unwrap();
    }
    assert_eq!(again, 0);
    for node in &n {
        let _ = std::fs::remove_dir_all(&node.dir);
    }
}

/// A node that is away when a database is made and another deleted learns of both from the
/// shard map, which internal replication keeps the same everywhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_away_learns_of_databases_made_and_deleted() {
    let n = cluster("c").await;
    ok(&n[0], "PUT", "/old?q=2&n=3", None).await;
    ok(&n[0], "PUT", "/old/x", Some(json!({}))).await;
    assert_eq!(shard_files(&n[2]).len(), 2);
    set_down(&n[2], true);
    // made and filled, and the other deleted, while the third node is away
    ok(&n[0], "PUT", "/late?q=2&n=3", None).await;
    let docs: Vec<Value> = (0..20).map(|i| json!({"_id": format!("l{i:02}")})).collect();
    ok(&n[0], "POST", "/late/_bulk_docs", Some(json!({"docs": docs}))).await;
    ok(
        &n[0],
        "PUT",
        "/late/_security",
        Some(json!({"members": {"names": ["bob"]}})),
    )
    .await;
    ok(&n[1], "DELETE", "/old", None).await;
    set_down(&n[2], false);
    for _ in 0..2 {
        for node in &n {
            let c = node.couch.clone();
            tokio::task::spawn_blocking(move || c.sync_round()).await.unwrap();
        }
    }
    // the third node on its own
    set_down(&n[0], true);
    set_down(&n[1], true);
    assert_eq!(ok(&n[2], "GET", "/late", None).await["doc_count"], 20);
    assert_eq!(
        ok(&n[2], "GET", "/late/_security", None).await["members"]["names"],
        json!(["bob"])
    );
    assert_eq!(call(&n[2], "GET", "/old", None).await.0, 404);
    assert!(!ok(&n[2], "GET", "/_all_dbs", None)
        .await
        .as_array()
        .unwrap()
        .contains(&json!("old")));
    // two files: late's; old's are gone
    assert_eq!(shard_files(&n[2]).len(), 2);
    let names: Vec<String> = std::fs::read_dir(n[2].dir.join("shards"))
        .unwrap()
        .flatten()
        .flat_map(|r| {
            std::fs::read_dir(r.path())
                .unwrap()
                .flatten()
                .map(|f| f.file_name().to_string_lossy().into_owned())
        })
        .filter(|f| f.ends_with(".redb"))
        .collect();
    assert!(names.iter().all(|f| f.starts_with("late.")), "{names:?}");
    for node in &n {
        let _ = std::fs::remove_dir_all(&node.dir);
    }
}
