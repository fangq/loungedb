//! The HTTP API, called in-process. Flows follow CouchDB's test/elixir suites (basics_test,
//! bulk_docs_test, all_docs_test, local_docs_test, security_validation_test).

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use lounge_http::{router, Couch};
use serde_json::{json, Value};
use tower::ServiceExt;

struct T {
    app: axum::Router,
}

impl T {
    fn new() -> T {
        T {
            app: router(Couch::in_memory()),
        }
    }

    async fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        headers: &[(&str, &str)],
    ) -> (u16, Value, axum::http::HeaderMap) {
        let mut b = Request::builder().method(method).uri(path);
        // a JSON client says so (with no Accept, CouchDB may answer multipart)
        if !headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("accept")) {
            b = b.header("accept", "application/json");
        }
        for (k, v) in headers {
            b = b.header(*k, *v);
        }
        let req = b
            .body(body.map_or(Body::empty(), |v| Body::from(v.to_string())))
            .unwrap();
        let resp = self.app.clone().oneshot(req).await.unwrap();
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let v = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap()
        };
        (status, v, headers)
    }

    async fn get(&self, path: &str) -> (u16, Value) {
        let (s, v, _) = self.call("GET", path, None, &[]).await;
        (s, v)
    }
    async fn put(&self, path: &str, body: Value) -> (u16, Value) {
        let (s, v, _) = self.call("PUT", path, Some(body), &[]).await;
        (s, v)
    }
    async fn post(&self, path: &str, body: Value) -> (u16, Value) {
        let (s, v, _) = self.call("POST", path, Some(body), &[]).await;
        (s, v)
    }
    async fn delete(&self, path: &str) -> (u16, Value) {
        let (s, v, _) = self.call("DELETE", path, None, &[]).await;
        (s, v)
    }
}

#[tokio::test]
async fn server_endpoints() {
    let t = T::new();
    let (s, v) = t.get("/").await;
    assert_eq!((s, v["couchdb"].as_str()), (200, Some("Welcome")));
    assert_eq!(v["uuid"].as_str().unwrap().len(), 32);
    assert_eq!(t.get("/_up").await, (200, json!({"status":"ok"})));
    let (_, u) = t.get("/_uuids?count=3").await;
    let list = u["uuids"].as_array().unwrap();
    assert_eq!(list.len(), 3);
    assert_ne!(list[0], list[1]);
    assert_eq!(t.get("/_all_dbs").await, (200, json!([])));
    let (_, _, h) = t.call("POST", "/", None, &[]).await;
    assert!(h.get("content-type").is_some());
}

#[tokio::test]
async fn databases() {
    let t = T::new();
    assert_eq!(t.put("/db", json!(null)).await.0, 201);
    let (s, v) = t.put("/db", json!(null)).await;
    assert_eq!((s, v["error"].as_str()), (412, Some("file_exists")));
    let (s, v) = t.put("/Bad", json!(null)).await;
    assert_eq!((s, v["error"].as_str()), (400, Some("illegal_database_name")));
    assert_eq!(t.put("/_users", json!(null)).await.0, 201);
    assert_eq!(t.get("/_all_dbs").await.1, json!(["_users", "db"]));
    let (s, v) = t.get("/db").await;
    assert_eq!(s, 200);
    assert_eq!(v["db_name"], "db");
    assert_eq!(v["doc_count"], 0);
    assert!(v["update_seq"].as_str().unwrap().starts_with("0-"));
    let (s, _, _) = t.call("HEAD", "/db", None, &[]).await;
    assert_eq!(s, 200);
    let (s, v) = t.get("/nope").await;
    assert_eq!(
        (s, v["error"].as_str(), v["reason"].as_str()),
        (404, Some("not_found"), Some("Database does not exist."))
    );
    assert_eq!(t.delete("/db").await.0, 200);
    assert_eq!(t.get("/db").await.0, 404);
    assert_eq!(t.delete("/db").await.0, 404);
}

#[tokio::test]
async fn documents() {
    let t = T::new();
    t.put("/db", json!(null)).await;
    // basics_test: create, read, update, conflict, delete
    let (s, v, h) = t.call("PUT", "/db/0", Some(json!({"a":1,"b":1})), &[]).await;
    assert_eq!(s, 201);
    let rev1 = v["rev"].as_str().unwrap().to_string();
    assert_eq!(v, json!({"ok":true,"id":"0","rev":rev1}));
    assert_eq!(h.get("etag").unwrap(), &format!("\"{rev1}\""));
    let (s, d) = t.get("/db/0").await;
    assert_eq!((s, d), (200, json!({"_id":"0","_rev":rev1,"a":1,"b":1})));
    let (s, v) = t.put("/db/0", json!({"a":2})).await;
    assert_eq!((s, v["error"].as_str()), (409, Some("conflict")));
    assert_eq!(v["reason"], "Document update conflict.");
    let (s, v) = t.put(&format!("/db/0?rev={rev1}"), json!({"a":2})).await;
    assert_eq!(s, 201);
    let rev2 = v["rev"].as_str().unwrap().to_string();
    assert!(rev2.starts_with("2-"));
    // the old revision, and revs/revs_info
    assert_eq!(t.get(&format!("/db/0?rev={rev1}")).await.1["a"], 1);
    let (_, d) = t.get("/db/0?revs=true&revs_info=true").await;
    assert_eq!(d["_revisions"]["start"], 2);
    assert_eq!(d["_revs_info"][1]["status"], "available");
    // If-Match works like ?rev=
    let (s, _, _) = t
        .call(
            "PUT",
            "/db/0",
            Some(json!({"a":3})),
            &[("if-match", &format!("\"{rev2}\""))],
        )
        .await;
    assert_eq!(s, 201);
    // POST /db assigns an id
    let (s, v) = t.post("/db", json!({"x":1})).await;
    assert_eq!(s, 201);
    assert_eq!(v["id"].as_str().unwrap().len(), 32);
    // DELETE needs a rev
    let (_, d) = t.get("/db/0").await;
    let rev3 = d["_rev"].as_str().unwrap();
    assert_eq!(t.delete("/db/0").await.0, 409);
    let (s, v) = t.delete(&format!("/db/0?rev={rev3}")).await;
    assert_eq!((s, v["ok"].as_bool()), (200, Some(true)));
    let (s, v) = t.get("/db/0").await;
    assert_eq!((s, v), (404, json!({"error":"not_found","reason":"deleted"})));
    assert_eq!(t.get("/db/never").await.1["reason"], "missing");
    // bad input
    assert_eq!(t.put("/db/x", json!([1])).await.1["error"], "bad_request");
    assert_eq!(t.put("/db/x", json!({"_foo":1})).await.1["error"], "doc_validation");
    // other _-names are document ids to chttpd, and illegal ones
    assert_eq!(
        t.put("/db/_bad", json!({})).await,
        (
            400,
            json!({"error":"illegal_docid","reason":"Only reserved document ids may start with underscore."})
        )
    );
    assert_eq!(t.get("/db/_bad").await.0, 404);
    assert_eq!(t.get("/db/x?rev=junk").await.0, 400);
    // design documents
    let (s, v) = t.put("/db/_design/foo", json!({"views":{}})).await;
    assert_eq!((s, v["id"].as_str()), (201, Some("_design/foo")));
    assert_eq!(t.get("/db/_design/foo").await.1["_id"], "_design/foo");
    assert_eq!(
        t.get("/db/_design%2Ffoo").await.1["_id"],
        "_design/foo",
        "an encoded slash"
    );
    let (_, info) = t.get("/db").await;
    assert_eq!(
        (info["doc_count"].as_i64(), info["doc_del_count"].as_i64()),
        (Some(2), Some(1))
    );
}

#[tokio::test]
async fn bulk_docs_and_all_docs() {
    let t = T::new();
    t.put("/db", json!(null)).await;
    let docs: Vec<Value> = (0..5).map(|i| json!({"_id": i.to_string(), "n": i})).collect();
    let (s, v) = t.post("/db/_bulk_docs", json!({"docs": docs})).await;
    assert_eq!(s, 201);
    assert_eq!(v.as_array().unwrap().len(), 5);
    assert!(v.as_array().unwrap().iter().all(|r| r["ok"] == true));
    // a conflict in the batch
    let (_, v) = t
        .post("/db/_bulk_docs", json!({"docs": [{"_id":"0"}, {"_id":"new"}]}))
        .await;
    assert_eq!(
        v[0],
        json!({"id":"0","error":"conflict","reason":"Document update conflict."})
    );
    assert_eq!(v[1]["ok"], true);
    // new_edits=false: only errors are listed
    let (s, v) = t
        .post(
            "/db/_bulk_docs",
            json!({"new_edits": false, "docs": [{"_id":"r","_rev":"1-abc","x":1}]}),
        )
        .await;
    assert_eq!((s, v), (201, json!([])));
    assert_eq!(t.get("/db/r").await.1["_rev"], "1-abc");
    assert_eq!(t.post("/db/_bulk_docs", json!({"doc": []})).await.0, 400);

    let (_, v) = t.get("/db/_all_docs").await;
    assert_eq!(v["total_rows"], 7);
    assert_eq!(v["rows"][0]["id"], "0");
    assert_eq!(v["rows"][0]["key"], "0");
    assert!(v["rows"][0]["value"]["rev"].as_str().unwrap().starts_with("1-"));
    let (_, v) = t.get("/db/_all_docs?startkey=%222%22").await;
    assert_eq!(v["offset"], 2);
    let (_, v) = t
        .get("/db/_all_docs?startkey=%223%22&endkey=%221%22&descending=true")
        .await;
    assert_eq!(
        v["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["id"].clone())
            .collect::<Vec<_>>(),
        [json!("3"), json!("2"), json!("1")]
    );
    let (_, v) = t.get("/db/_all_docs?limit=2&skip=1&include_docs=true").await;
    assert_eq!(v["rows"].as_array().unwrap().len(), 2);
    assert_eq!(v["rows"][0]["doc"]["n"], 1);
    let (_, v) = t.post("/db/_all_docs", json!({"keys": ["4", "nope"]})).await;
    assert_eq!(v["rows"][1], json!({"key":"nope","error":"not_found"}));
    assert_eq!(v["rows"][0]["id"], "4");
    let (_, v) = t.get("/db/_all_docs?keys=%5B%223%22%5D").await;
    assert_eq!(v["rows"].as_array().unwrap().len(), 1);
    // all_docs_test: raw collation, so this range is empty
    let (_, v) = t
        .get("/db/_all_docs?startkey=%22org.couchdb.user:%22&endkey=%22org.couchdb.user;%22")
        .await;
    assert!(v["rows"].as_array().unwrap().is_empty());
    assert_eq!(t.get("/db/_all_docs?limit=x").await.0, 400);
    assert_eq!(t.get("/db/_all_docs?descending=maybe").await.0, 400);
    // _design_docs
    t.put("/db/_design/a", json!({})).await;
    let (_, v) = t.get("/db/_design_docs").await;
    assert_eq!(v["rows"].as_array().unwrap().len(), 1);
    assert_eq!(v["rows"][0]["id"], "_design/a");
}

#[tokio::test]
async fn local_docs_and_settings() {
    let t = T::new();
    t.put("/db", json!(null)).await;
    // local_docs_test: the URL id wins over the body's
    assert_eq!(t.put("/db/_local/foo", json!({"_id":"foo","bar":"baz"})).await.0, 201);
    assert_eq!(t.put("/db/_local/foo2", json!({"_id":"foo","bar":"baz2"})).await.0, 201);
    let (_, v) = t.get("/db/_local/foo2").await;
    assert_eq!(v, json!({"_id":"_local/foo2","_rev":"0-1","bar":"baz2"}));
    assert_eq!(t.get("/db/_local_docs").await.1["rows"].as_array().unwrap().len(), 2);
    let (_, v) = t
        .post(
            "/db/_local_docs",
            json!({"keys":["_local/foo","_local/foo2"],"limit":1}),
        )
        .await;
    assert_eq!(v["rows"].as_array().unwrap().len(), 1);
    let (_, v) = t
        .post(
            "/db/_local_docs?limit=0",
            json!({"keys":["_local/foo","_local/foo2"],"limit":2}),
        )
        .await;
    assert!(v["rows"].as_array().unwrap().is_empty(), "the query string wins");
    assert_eq!(t.get("/db/_all_docs").await.1["total_rows"], 0);
    let (s, v) = t.delete("/db/_local/foo?rev=0-1").await;
    assert_eq!((s, v["rev"].as_str()), (200, Some("0-0")));
    assert_eq!(t.get("/db/_local/foo").await.0, 404);
    // _security: admin_only by default
    assert_eq!(
        t.get("/db/_security").await.1,
        json!({"members":{"roles":["_admin"]},"admins":{"roles":["_admin"]}})
    );
    assert_eq!(t.put("/db/_security", json!({"members":{"names":["u"]}})).await.0, 200);
    assert_eq!(t.get("/db/_security").await.1, json!({"members":{"names":["u"]}}));
    assert_eq!(t.put("/db/_security", json!({"members":[]})).await.0, 400);
    // _revs_limit
    assert_eq!(t.get("/db/_revs_limit").await.1, json!(1000));
    assert_eq!(t.put("/db/_revs_limit", json!(5)).await.0, 200);
    assert_eq!(t.get("/db/_revs_limit").await.1, json!(5));
    assert_eq!(t.put("/db/_revs_limit", json!("x")).await.0, 400);
    // _ensure_full_commit, _compact
    assert_eq!(t.post("/db/_ensure_full_commit", json!({})).await.0, 201);
    assert_eq!(t.post("/db/_compact", json!({})).await.0, 202);
    assert_eq!(t.get("/db/_compact").await.0, 405);
}

#[tokio::test]
async fn purge() {
    let t = T::new();
    t.put("/db", json!(null)).await;
    let (_, v) = t.put("/db/a", json!({})).await;
    let rev = v["rev"].as_str().unwrap().to_string();
    let (s, v) = t.post("/db/_purge", json!({"a": [rev.clone()], "b": ["1-x"]})).await;
    assert_eq!(s, 201);
    assert_eq!(v["purged"], json!({"a":[rev], "b":[]}));
    assert_eq!(t.get("/db/a").await.0, 404);
    let (_, v) = t.get("/db/_purged_infos").await;
    assert_eq!(v["purged_infos"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn open_revs_json() {
    let t = T::new();
    t.put("/db", json!(null)).await;
    t.post(
        "/db/_bulk_docs",
        json!({"new_edits":false,"docs":[
        {"_id":"d","_revisions":{"start":2,"ids":["b","a"]},"v":"b"},
        {"_id":"d","_revisions":{"start":2,"ids":["c","a"]},"v":"c"}]}),
    )
    .await;
    let (s, v) = t.get("/db/d?open_revs=all&revs=true").await;
    assert_eq!(s, 200);
    assert_eq!(v.as_array().unwrap().len(), 2);
    assert!(v[0]["ok"]["_revisions"].is_object());
    let (_, v) = t.get("/db/d?open_revs=%5B%222-b%22,%229-x%22%5D").await;
    assert_eq!(v[0]["ok"]["v"], "b");
    assert_eq!(v[1], json!({"missing":"9-x"}));
    let (_, v) = t.get("/db/d?conflicts=true").await;
    assert_eq!(v["_conflicts"], json!(["2-b"]));
    assert_eq!(StatusCode::OK, 200);
}

#[tokio::test]
async fn basic_auth_with_admins() {
    let couch = Couch::new(lounge_http::Config {
        admins: vec![("adm".into(), "pass".into())],
        ..Default::default()
    })
    .unwrap();
    let t = T { app: router(couch) };
    // open endpoints
    assert_eq!(t.get("/").await.0, 200);
    assert_eq!(t.get("/_up").await.0, 200);
    let (_, v) = t.get("/_session").await;
    assert_eq!(v["userCtx"], json!({"name": null, "roles": []}));
    // everything else needs an admin
    let (s, v) = t.put("/db", json!(null)).await;
    assert_eq!((s, v["error"].as_str()), (401, Some("unauthorized")));
    let good = ("authorization", "Basic YWRtOnBhc3M="); // adm:pass
    let bad = ("authorization", "Basic YWRtOnh4eA=="); // adm:xxx
    assert_eq!(t.call("PUT", "/db", None, &[good]).await.0, 201);
    assert_eq!(t.call("GET", "/db", None, &[bad]).await.0, 401);
    let (_, v, _) = t.call("GET", "/_session", None, &[good]).await;
    assert_eq!(v["userCtx"], json!({"name": "adm", "roles": ["_admin"]}));
}

#[tokio::test]
async fn cookie_sessions() {
    let couch = Couch::new(lounge_http::Config {
        admins: vec![("adm".into(), "pass".into())],
        ..Default::default()
    })
    .unwrap();
    let t = T { app: router(couch) };
    // the replicator logs in with a form; others with JSON
    let req = Request::builder()
        .method("POST")
        .uri("/_session")
        .header("content-type", "application/x-www-form-urlencoded")
        .body(Body::from("name=adm&password=pass"))
        .unwrap();
    let resp = t.app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), 200);
    let set = resp.headers().get("set-cookie").unwrap().to_str().unwrap().to_string();
    assert!(
        set.starts_with("AuthSession=") && set.contains("Path=/") && set.contains("HttpOnly"),
        "{set}"
    );
    let cookie = set.split(';').next().unwrap().to_string();
    let (s, v, _) = t
        .call("POST", "/_session", Some(json!({"name":"adm","password":"pass"})), &[])
        .await;
    assert_eq!((s, v), (200, json!({"ok":true,"name":"adm","roles":["_admin"]})));
    assert_eq!(
        t.call("POST", "/_session", Some(json!({"name":"adm","password":"no"})), &[])
            .await
            .0,
        401
    );
    // the cookie authenticates
    assert_eq!(t.call("PUT", "/db", None, &[("cookie", &cookie)]).await.0, 201);
    let (_, v, _) = t.call("GET", "/_session", None, &[("cookie", &cookie)]).await;
    assert_eq!(v["userCtx"]["name"], "adm");
    assert_eq!(v["info"]["authenticated"], "cookie");
    // a forged one does not
    assert_eq!(
        t.call("GET", "/db", None, &[("cookie", "AuthSession=YWRtOjA6eHh4")])
            .await
            .0,
        401
    );
    let (s, _, h) = t.call("DELETE", "/_session", None, &[]).await;
    assert_eq!(s, 200);
    assert!(h.get("set-cookie").unwrap().to_str().unwrap().contains("Max-Age=0"));
}

#[tokio::test]
async fn jdata_payloads_do_not_count_against_the_size_limit() {
    let couch = Couch::new(lounge_http::Config {
        max_document_size: 10_000,
        ..Default::default()
    })
    .unwrap();
    let t = T { app: router(couch) };
    t.put("/db", json!(null)).await;
    let tile = "QUJD".repeat(5000); // 20 KB of canonical base64
    let arr = json!({"_ArrayType_":"uint8","_ArraySize_":[15000],"_ArrayZipType_":"zlib","_ArrayZipData_":[tile.clone(), tile.clone()]});
    let (s, _) = t.put("/db/vol", json!({"vol": arr})).await;
    assert_eq!(s, 201, "40 KB of array data in a document limited to 10 KB");
    let (_, v) = t.get("/db/vol").await;
    assert_eq!(v["vol"]["_ArrayZipData_"][1], json!(tile));
    // the same bytes as a plain string still count
    let (s, v) = t.put("/db/str", json!({"s": tile})).await;
    assert_eq!((s, v["error"].as_str()), (413, Some("document_too_large")));
}

#[tokio::test]
async fn copy_documents() {
    let t = T::new();
    t.put("/db", json!(null)).await;
    let (_, v) = t
        .put(
            "/db/src",
            json!({"a": 1, "_attachments": {"t.txt": {"content_type": "text/plain", "data": "aGk="}}}),
        )
        .await;
    let rev1 = v["rev"].as_str().unwrap().to_string();
    t.put(
        &format!("/db/src?rev={rev1}"),
        json!({"a": 2, "_attachments": {"t.txt": {"stub": true}}}),
    )
    .await;
    let (s, v, h) = t.call("COPY", "/db/src", None, &[("destination", "dst")]).await;
    assert_eq!(s, 201, "{v}");
    assert_eq!(v["id"], "dst");
    assert!(h.get("etag").is_some());
    let (_, d) = t.get("/db/dst?attachments=true").await;
    assert_eq!(
        (d["a"].clone(), d["_attachments"]["t.txt"]["data"].clone()),
        (json!(2), json!("aGk="))
    );
    // an older revision, over an existing target (which needs its rev)
    let (s, _, _) = t
        .call("COPY", &format!("/db/src?rev={rev1}"), None, &[("destination", "dst")])
        .await;
    assert_eq!(s, 409);
    let (_, d) = t.get("/db/dst").await;
    let dest = format!("dst?rev={}", d["_rev"].as_str().unwrap());
    let (s, _, _) = t
        .call("COPY", &format!("/db/src?rev={rev1}"), None, &[("destination", &dest)])
        .await;
    assert_eq!(s, 201);
    assert_eq!(t.get("/db/dst").await.1["a"], 1);
    // no destination, or an absolute one; a missing source
    assert_eq!(t.call("COPY", "/db/src", None, &[]).await.0, 400);
    assert_eq!(
        t.call("COPY", "/db/src", None, &[("destination", "http://x/db/y")])
            .await
            .0,
        400
    );
    assert_eq!(t.call("COPY", "/db/nope", None, &[("destination", "z")]).await.0, 404);
}

#[tokio::test]
async fn node_and_dbs_info() {
    let t = T::new();
    t.put("/a", json!(null)).await;
    t.put("/b", json!(null)).await;
    t.put("/a/x", json!({})).await;
    let (s, v) = t.post("/_dbs_info", json!({"keys": ["a", "nope"]})).await;
    assert_eq!(s, 200);
    assert_eq!(v[0]["info"]["doc_count"], 1);
    assert_eq!(v[1], json!({"key": "nope", "error": "not_found"}));
    let (_, v) = t.get("/_dbs_info?limit=1&skip=1").await;
    assert_eq!(v.as_array().unwrap().len(), 1);
    assert_eq!(v[0]["key"], "b");
    let (_, v) = t.get("/_dbs_info?descending=true").await;
    assert_eq!(v[0]["key"], "b");
    assert_eq!(t.post("/_dbs_info", json!({})).await.0, 400);
    assert_eq!(t.call("PUT", "/_dbs_info", None, &[]).await.0, 405);
    // the node
    assert_eq!(t.get("/_node/_local").await.1["name"], "loungedb@localhost");
    assert_eq!(t.get("/_node/other").await.0, 404);
    let (s, cfg) = t.get("/_node/_local/_config").await;
    assert_eq!(s, 200);
    assert_eq!(cfg["couchdb"]["max_document_size"], "8000000");
    assert_eq!(
        t.get("/_node/loungedb@localhost/_config/couchdb/max_document_size")
            .await
            .1,
        "8000000"
    );
    let (s, old) = t.put("/_node/_local/_config/x/y", json!("1")).await;
    assert_eq!((s, old), (200, json!("")));
    assert_eq!(t.get("/_node/_local/_config/x").await.1, json!({"y": "1"}));
    assert_eq!(t.put("/_node/_local/_config/x/y", json!("2")).await.1, "1");
    assert_eq!(t.delete("/_node/_local/_config/x/y").await, (200, json!("2")));
    assert_eq!(t.delete("/_node/_local/_config/x/y").await.0, 404);
    assert_eq!(t.get("/_node/_local/_config/x/y").await.0, 404);
    assert_eq!(t.put("/_node/_local/_config/x/y", json!(3)).await.0, 400);
    assert_eq!(t.post("/_node/_local/_config", json!({})).await.0, 405);
    assert_eq!(t.get("/_node/_local/_config/nosection").await.1, json!({}));
    let (_, st) = t.get("/_node/_local/_stats").await;
    assert_eq!(st["couchdb"]["open_databases"]["value"], 2);
    assert!(t.get("/_node/_local/_system").await.1["uptime"].is_number());
    assert_eq!(t.post("/_node/_local/_restart", json!({})).await.0, 501);
    assert_eq!(t.get("/_node/_local/nope").await.0, 404);
    let (_, m) = t.get("/_membership").await;
    assert_eq!(m["all_nodes"], json!(["loungedb@localhost"]));
}

/// Listings are written as JSON straight from their rows: the same text, member order
/// included, as the value `_all_docs/queries` builds for the same query.
#[tokio::test]
async fn listings_written_directly_match_their_values() {
    let t = T::new();
    t.put("/db", json!({})).await;
    for i in 0..5 {
        t.put(&format!("/db/d{i}"), json!({"n": i, "s": "quote \" and \\ and \n"}))
            .await;
    }
    let (_, r) = t.get("/db/d1").await;
    t.delete(&format!("/db/d1?rev={}", r["_rev"].as_str().unwrap())).await;
    // a conflict: the winner of a branched tree
    t.post(
        "/db/_bulk_docs",
        json!({"new_edits": false, "docs": [{"_id": "d2", "_rev": "1-ffff", "n": 9}]}),
    )
    .await;
    t.put("/db/_design/x", json!({"views": {}})).await;
    t.put("/db/_local/l", json!({"v": 1})).await;
    let cases = [
        ("_all_docs", json!({})),
        (
            "_all_docs",
            json!({"include_docs": true, "conflicts": true, "update_seq": true}),
        ),
        ("_all_docs", json!({"descending": true, "skip": 1, "limit": 2})),
        ("_all_docs", json!({"keys": ["d0", "d1", "nope", "d2"]})),
        (
            "_all_docs",
            json!({"keys": ["d3", "nope", "d1", "d2"], "include_docs": true, "conflicts": true}),
        ),
        ("_design_docs", json!({"include_docs": true})),
        ("_design_docs", json!({})),
        ("_local_docs", json!({"include_docs": true})),
    ];
    for (listing, q) in cases {
        let (s, direct) = t.post(&format!("/db/{listing}"), q.clone()).await;
        assert_eq!(s, 200, "{listing} {q}");
        let (_, built) = t
            .post(&format!("/db/{listing}/queries"), json!({"queries": [q.clone()]}))
            .await;
        assert_eq!(direct.to_string(), built["results"][0].to_string(), "{listing} {q}");
    }
}
