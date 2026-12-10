//! Behaviours found by running CouchDB's own Elixir suite (compat/run-elixir.sh) against
//! loungedb: request handling (ids, JSONP, method override, `+` in paths, Location), _uuids
//! algorithms, runtime configuration (admins, lockout, password rules, the users database,
//! default security), design document checks, view `keys` rules, built-in reduces, Mango
//! planning and `_explain`, `_index` paging, form uploads and more.

use axum::body::Body;
use axum::http::{HeaderMap, Request};
use base64::Engine;
use http_body_util::BodyExt;
use lounge_http::{router, Config, Couch};
use serde_json::{json, Value};
use tower::ServiceExt;

struct T {
    app: axum::Router,
}

fn basic(name: &str, pass: &str) -> String {
    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("{name}:{pass}"))
    )
}

const ADM: &str = "adm";

impl T {
    fn new() -> T {
        let couch = Couch::new(Config {
            admins: vec![(ADM.into(), "pass".into())],
            iterations: 5,
            ..Default::default()
        })
        .unwrap();
        T { app: router(couch) }
    }

    async fn req(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: Vec<u8>,
    ) -> (u16, HeaderMap, Vec<u8>) {
        let mut b = Request::builder().method(method).uri(path);
        let has = |n: &str| headers.iter().any(|(k, _)| k.eq_ignore_ascii_case(n));
        if !has("authorization") {
            b = b.header("authorization", basic(ADM, "pass"));
        }
        if !has("accept") {
            b = b.header("accept", "application/json");
        }
        for (k, v) in headers {
            if !v.is_empty() {
                b = b.header(*k, *v);
            }
        }
        let resp = self
            .app
            .clone()
            .oneshot(b.body(Body::from(body)).unwrap())
            .await
            .unwrap();
        let status = resp.status().as_u16();
        let h = resp.headers().clone();
        (status, h, resp.into_body().collect().await.unwrap().to_bytes().to_vec())
    }

    /// A JSON request as the admin (or with the headers given).
    async fn with(&self, method: &str, path: &str, body: Option<Value>, headers: &[(&str, &str)]) -> (u16, Value) {
        let mut hs = vec![("content-type", "application/json")];
        hs.extend_from_slice(headers);
        let (s, _, b) = self
            .req(
                method,
                path,
                &hs,
                body.map_or(Vec::new(), |v| v.to_string().into_bytes()),
            )
            .await;
        (s, serde_json::from_slice(&b).unwrap_or(Value::Null))
    }

    async fn call(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
        self.with(method, path, body, &[]).await
    }

    async fn ok(&self, method: &str, path: &str, body: Option<Value>) -> Value {
        let (s, v) = self.call(method, path, body).await;
        assert!((200..300).contains(&s), "{method} {path}: {s} {v}");
        v
    }

    async fn config(&self, section: &str, key: &str, value: &str) {
        self.ok(
            "PUT",
            &format!("/_node/_local/_config/{section}/{key}"),
            Some(json!(value)),
        )
        .await;
    }
}

#[tokio::test]
async fn request_ids_override_jsonp_and_paths() {
    let t = T::new();
    // a request id is made, or the client's is echoed
    let (_, h, _) = t.req("GET", "/", &[], Vec::new()).await;
    assert_eq!(h["x-couch-request-id"].len(), 10);
    assert_eq!(h["x-couchdb-body-time"], "0");
    let (_, h, _) = t.req("GET", "/", &[("x-couch-request-id", "abc")], Vec::new()).await;
    assert_eq!(h["x-couch-request-id"], "abc");
    // X-HTTP-Method-Override on POST only
    t.ok("PUT", "/db", None).await;
    let (s, _) = t
        .with(
            "POST",
            "/db/fnord",
            Some(json!({"bob": "connie"})),
            &[("x-http-method-override", "PUT")],
        )
        .await;
    assert_eq!(s, 201);
    let (s, _) = t
        .with("GET", "/db/nope", None, &[("x-http-method-override", "PUT")])
        .await;
    assert_eq!(s, 404);
    // JSONP, when allowed; endless feeds are not wrapped
    let (_, h, b) = t.req("GET", "/db/fnord?callback=cb", &[], Vec::new()).await;
    assert_eq!(h["content-type"], "application/json");
    assert!(b.starts_with(b"{"));
    t.config("chttpd", "allow_jsonp", "true").await;
    let (_, h, b) = t.req("GET", "/db/fnord?callback=cb", &[], Vec::new()).await;
    assert_eq!(h["content-type"], "application/javascript");
    let text = String::from_utf8(b).unwrap();
    assert!(
        text.starts_with("/* CouchDB */cb({") && text.ends_with(");\n"),
        "{text}"
    );
    assert_eq!(t.req("GET", "/db/fnord?callback=cb%22", &[], Vec::new()).await.0, 400);
    let (_, h, _) = t
        .req("GET", "/db/fnord?callback=cb&feed=continuous", &[], Vec::new())
        .await;
    assert_eq!(h["content-type"], "application/json");
    // a non-JSON response is left alone
    let (s, _, _) = t
        .req("PUT", "/db/a/x.txt", &[("content-type", "text/plain")], b"hi".to_vec())
        .await;
    assert_eq!(s, 201);
    let (_, h, _) = t.req("GET", "/db/a/x.txt?callback=cb", &[], Vec::new()).await;
    assert_ne!(h["content-type"], "application/javascript");
    // '+' is a space in paths by default, a '+' when turned off
    let (_, v) = t.call("PUT", "/db/test+doc", Some(json!({}))).await;
    assert_eq!(v["id"], "test doc");
    t.config("chttpd", "decode_plus_to_space", "false").await;
    let (_, v) = t.call("PUT", "/db/test+doc", Some(json!({}))).await;
    assert_eq!(v["id"], "test+doc");
    // Location: absolute, from Host or X-Forwarded-Host (or the header configured)
    let (_, h, _) = t
        .req(
            "PUT",
            "/db/loc",
            &[("host", "h:1"), ("content-type", "application/json")],
            b"{}".to_vec(),
        )
        .await;
    assert_eq!(h["location"], "http://h:1/db/loc");
    let (_, h, _) = t
        .req(
            "PUT",
            "/db/loc2",
            &[
                ("x-forwarded-host", "site"),
                ("x-forwarded-proto", "https"),
                ("content-type", "application/json"),
            ],
            b"{}".to_vec(),
        )
        .await;
    assert_eq!(h["location"], "https://site/db/loc2");
    t.config("chttpd", "x_forwarded_host", "X-Host").await;
    let (_, h, _) = t
        .req(
            "PUT",
            "/db/a%0Ab",
            &[("x-host", "other"), ("content-type", "application/json")],
            b"{}".to_vec(),
        )
        .await;
    assert_eq!(h["location"], "http://other/db/a%0Ab");
    // global endpoints have nothing under them
    assert_eq!(t.call("GET", "/_all_dbs/_all_docs", None).await.0, 404);
    assert_eq!(t.call("GET", "/_dbs_info/x", None).await.0, 404);
    // /_node/_local/_versions
    let v = t.ok("GET", "/_node/_local/_versions", None).await;
    assert_eq!(v["javascript_engine"]["name"], "quickjs");
}

#[tokio::test]
async fn uuid_algorithms() {
    let t = T::new();
    let ids = |v: &Value| -> Vec<String> {
        v["uuids"]
            .as_array()
            .unwrap()
            .iter()
            .map(|u| u.as_str().unwrap().to_string())
            .collect()
    };
    let (_, h, b) = t.req("GET", "/_uuids?count=3", &[], Vec::new()).await;
    assert_eq!(h["pragma"], "no-cache");
    assert!(h["cache-control"].to_str().unwrap().contains("no-cache"));
    assert!(h.contains_key("etag") && h.contains_key("expires"));
    let v7 = ids(&serde_json::from_slice(&b).unwrap());
    assert!(v7.iter().all(|u| u.len() == 32 && &u[12..13] == "7"), "{v7:?}");
    assert_eq!(t.call("GET", "/_uuids?count=x", None).await.0, 400);
    assert_eq!(t.call("GET", "/_uuids?count=1001", None).await.0, 400);
    assert_eq!(t.call("POST", "/_uuids", None).await.0, 405);
    for (alg, check) in [
        ("random", (|u: &str| u.len() == 32) as fn(&str) -> bool),
        ("uuid_v4", |u: &str| u.len() == 32 && &u[12..13] == "4"),
    ] {
        t.config("uuids", "algorithm", alg).await;
        let v = ids(&t.ok("GET", "/_uuids?count=5", None).await);
        assert!(v.iter().all(|u| check(u)), "{alg}: {v:?}");
    }
    t.config("uuids", "algorithm", "uuid_v7").await;
    t.config("uuids", "format", "base_36").await;
    assert!(ids(&t.ok("GET", "/_uuids", None).await)[0].len() == 25);
    t.config("uuids", "format", "rfc9562").await;
    assert_eq!(ids(&t.ok("GET", "/_uuids", None).await)[0].matches('-').count(), 4);
    // sequential: increasing, with a shared prefix
    t.config("uuids", "algorithm", "sequential").await;
    let s = ids(&t.ok("GET", "/_uuids?count=1000", None).await);
    assert!(s.windows(2).all(|w| w[0] < w[1]));
    // utc_random and utc_id: time first; utc_id ends with its suffix
    t.config("uuids", "algorithm", "utc_random").await;
    let u = ids(&t.ok("GET", "/_uuids?count=100", None).await);
    assert!(u.windows(2).all(|w| w[0][..14] < w[1][..14]) && u[0].len() == 32);
    t.config("uuids", "algorithm", "utc_id").await;
    t.config("uuids", "utc_id_suffix", "frog").await;
    let u = ids(&t.ok("GET", "/_uuids?count=10", None).await);
    assert!(u.iter().all(|x| x.len() == 18 && x.ends_with("frog")));
    assert!(u.windows(2).all(|w| w[0] < w[1]));
    // and documents POSTed without an id get one of them
    t.ok("PUT", "/db", None).await;
    let v = t.ok("POST", "/db", Some(json!({}))).await;
    assert!(v["id"].as_str().unwrap().ends_with("frog"));
}

#[tokio::test]
async fn databases_documents_and_ids() {
    let t = T::new();
    for db in ["a", "b", "c", "d"] {
        t.ok("PUT", &format!("/{db}"), None).await;
    }
    let names = |v: Value| -> Vec<String> {
        v.as_array()
            .unwrap()
            .iter()
            .map(|n| n.as_str().unwrap().to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        names(t.ok("GET", "/_all_dbs?limit=0", None).await),
        Vec::<String>::new()
    );
    assert_eq!(
        names(t.ok("GET", "/_all_dbs?startkey=%22b%22&endkey=%22c%22", None).await),
        ["b", "c"]
    );
    let desc = names(
        t.ok(
            "GET",
            "/_all_dbs?descending=true&start_key=%22c%22&end_key=%22b%22",
            None,
        )
        .await,
    );
    assert_eq!(desc, ["c", "b"]);
    assert_eq!(names(t.ok("GET", "/_all_dbs?skip=1&limit=1", None).await).len(), 1);
    let info = t.ok("GET", "/_dbs_info?startkey=%22c%22", None).await;
    assert!(info.as_array().unwrap().iter().any(|r| r["key"] == "c"));
    // DELETE without a rev: missing is 404, existing 409
    assert_eq!(t.call("DELETE", "/a/nope", None).await.0, 404);
    t.ok("PUT", "/a/x", Some(json!({}))).await;
    assert_eq!(t.call("DELETE", "/a/x", None).await.0, 409);
    // _local ids, other _-ids
    assert_eq!(
        t.call("PUT", "/a/_local", Some(json!({}))).await.1["error"],
        "bad_request"
    );
    assert_eq!(t.call("PUT", "/a/_local/x/att", Some(json!({}))).await.0, 400);
    assert_eq!(
        t.call("PUT", "/a/_other", Some(json!({}))).await.1["error"],
        "illegal_docid"
    );
    assert_eq!(t.call("PUT", "/a/_other/att.txt", Some(json!({}))).await.0, 400);
    // _design_docs counts design documents
    t.ok("PUT", "/a/_design/one", Some(json!({}))).await;
    t.ok("PUT", "/a/_design/two", Some(json!({}))).await;
    let v = t.ok("GET", "/a/_design_docs", None).await;
    assert_eq!(v["total_rows"], 2);
    // queries over _all_docs, _design_docs and _local_docs
    let v = t
        .ok(
            "POST",
            "/a/_all_docs/queries",
            Some(json!({"queries": [{"keys": ["x"]}, {"limit": 1}]})),
        )
        .await;
    assert_eq!(v["results"].as_array().unwrap().len(), 2);
    assert_eq!(v["results"][0]["rows"][0]["id"], "x");
    t.ok("POST", "/a/_design_docs/queries", Some(json!({"queries": [{}]})))
        .await;
    t.ok("POST", "/a/_local_docs/queries", Some(json!({"queries": [{}]})))
        .await;
    assert_eq!(t.call("POST", "/a/_all_docs/queries", Some(json!({}))).await.0, 400);
    assert_eq!(
        t.call("POST", "/a/_all_docs/queries", Some(json!({"queries": [1]})))
            .await
            .0,
        400
    );
    assert_eq!(t.call("GET", "/a/_all_docs/queries", None).await.0, 405);
    // keys: in order, reversed when descending, with skip and limit
    for id in ["k1", "k2", "k3"] {
        t.ok("PUT", &format!("/a/{id}"), Some(json!({}))).await;
    }
    let v = t
        .ok(
            "POST",
            "/a/_all_docs?descending=true&skip=1&limit=1",
            Some(json!({"keys": ["k1", "k2", "k3"]})),
        )
        .await;
    assert_eq!(v["rows"][0]["id"], "k2");
    let (s, v) = t.call("POST", "/a/_all_docs", Some(json!({"keys": 1}))).await;
    assert_eq!(
        (s, v["reason"].as_str()),
        (400, Some("`keys` body member must be an array."))
    );
    // POSTed bodies must be JSON
    let (s, _, _) = t
        .req(
            "POST",
            "/a/_all_docs",
            &[("content-type", "application/x-www-form-urlencoded")],
            b"{}".to_vec(),
        )
        .await;
    assert_eq!(s, 415);
    // a document's ETag gives 304
    let (_, h, _) = t.req("GET", "/a/x", &[], Vec::new()).await;
    let etag = h["etag"].to_str().unwrap().to_string();
    assert_eq!(
        t.req("GET", "/a/x", &[("if-none-match", &etag)], Vec::new()).await.0,
        304
    );
    assert_eq!(
        t.req("GET", "/a/x?revs=true", &[("if-none-match", &etag)], Vec::new())
            .await
            .0,
        200
    );
    let weak = format!("W/{etag}");
    assert_eq!(
        t.req("GET", "/a/x", &[("if-none-match", &weak)], Vec::new()).await.0,
        304
    );
    assert_eq!(
        t.req("GET", "/a/x", &[("if-none-match", "\"other\"")], Vec::new())
            .await
            .0,
        200
    );
    // the rev in the body against If-Match
    let rev = etag.trim_matches('"');
    let (s, v) = t
        .with("PUT", "/a/x", Some(json!({"_rev": rev})), &[("if-match", "\"1-0\"")])
        .await;
    assert_eq!(
        (s, v["reason"].as_str()),
        (400, Some("Document rev and etag have different values"))
    );
    // batch=ok answers 202 even for a conflict
    let (s, _) = t.call("PUT", "/a/x?batch=ok", Some(json!({}))).await;
    assert_eq!(s, 202);
    // _temp_view is gone
    assert_eq!(t.call("POST", "/a/_temp_view", Some(json!({}))).await.0, 410);
}

#[tokio::test]
async fn bulk_docs_rules() {
    let t = T::new();
    t.ok("PUT", "/db", None).await;
    let (s, v) = t.call("POST", "/db/_bulk_docs", Some(json!({"docs": "x"}))).await;
    assert_eq!(
        (s, v["reason"].as_str()),
        (400, Some("`docs` parameter must be an array."))
    );
    let (s, v) = t
        .call(
            "POST",
            "/db/_bulk_docs",
            Some(json!({"docs": [{"_id": "a"}], "all_or_nothing": true})),
        )
        .await;
    assert_eq!(s, 417);
    assert_eq!(
        v[0],
        json!({"id": "a", "error": "not_implemented", "reason": "all_or_nothing is not supported"})
    );
    let (s, v) = t
        .call(
            "POST",
            "/db/_bulk_docs",
            Some(json!({"docs": [{"_id": "a", "_attachments": {"_x": {"data": "aGk="}}}]})),
        )
        .await;
    assert_eq!(s, 400, "{v}");
    let (s, v) = t
        .call(
            "PUT",
            "/db/b",
            Some(json!({"_attachments": {"_y.txt": {"data": "aGk="}}})),
        )
        .await;
    assert_eq!(
        (s, v["reason"].as_str()),
        (
            400,
            Some("Attachment name '_y.txt' starts with prohibited character '_'")
        )
    );
}

#[tokio::test]
async fn design_documents_are_checked() {
    let t = T::new();
    t.ok("PUT", "/db", None).await;
    for (ddoc, reason) in [
        (json!({"filters": 3}), "`filters` field must have object type"),
        (json!({"language": 1}), "`language` field must have string type"),
        (
            json!({"views": {"v": {"map": "f", "reduce": "_top_0"}}}),
            "rank value must be between 1 and 100",
        ),
        (
            json!({"views": {"v": {"map": "f", "reduce": "_bottom_x"}}}),
            "invalid rank reducer",
        ),
        (
            json!({"validate_doc_update": 1}),
            "`validate_doc_update` field must have string or object type",
        ),
    ] {
        let (s, v) = t.call("PUT", "/db/_design/bad", Some(ddoc)).await;
        assert_eq!(
            (s, v["error"].as_str(), v["reason"].as_str()),
            (400, Some("invalid_design_doc"), Some(reason))
        );
    }
    // and in _bulk_docs one by one
    let v = t
        .ok(
            "POST",
            "/db/_bulk_docs",
            Some(json!({"docs": [{"_id": "_design/ok"}, {"_id": "_design/no", "views": 1}]})),
        )
        .await;
    assert!(v[0]["ok"] == true && v[1]["error"] == "invalid_design_doc", "{v}");
    // deleting a bad one is fine
    let r = v[0]["rev"].as_str().unwrap();
    t.ok("DELETE", &format!("/db/_design/ok?rev={r}"), None).await;
}

#[tokio::test]
async fn views_keys_reduces_and_options() {
    let t = T::new();
    t.ok("PUT", "/db", None).await;
    let docs: Vec<Value> = (1..=6)
        .map(|i| json!({"_id": format!("d{i}"), "n": i, "g": i % 2}))
        .collect();
    t.ok("POST", "/db/_bulk_docs", Some(json!({ "docs": docs }))).await;
    t.ok(
        "PUT",
        "/db/_design/v",
        Some(json!({"views": {
            "by_g": {"map": "function(d){ emit(d.g, d.n); };"},
            "top": {"map": "function(d){ emit(d.g, d.n) }", "reduce": "_top_2"},
            "bottom": {"map": "function(d){ emit(d.g, d.n) }", "reduce": "_bottom_2"},
            "first": {"map": "function(d){ emit(d.g, d.n) }", "reduce": "_first"},
            "last": {"map": "function(d){ emit(d.g, d.n) }", "reduce": "_last"},
            "sum": {"map": "function(d){ emit(d.g, d.n) }", "reduce": "_sumorama"},
            "raw": {"map": "function(d){ emit(d._id, null) }", "options": {"collation": "raw"}},
            "big": {"map": "function(d){ emit(null, d.n) }",
                    "reduce": "function(k, v){ var o = []; for (var i = 0; i < 1000; i++) o.push('wazzap'); return o; }"},
            "conf": {"map": "function(d){ if (d._conflicts) emit(d._id, d._conflicts) }"},
            "prev": {"map": "function(d){ emit(d._id, {'_rev': d.prev || d._rev}) }"}
        }})),
    )
    .await;
    let q = |v: &str, params: &str| format!("/db/_design/v/_view/{v}?{params}");
    // keys rules
    let (s, v) = t.call("POST", &q("by_g", "key=0"), Some(json!({"keys": [0, 1]}))).await;
    assert_eq!((s, v["error"].as_str()), (400, Some("query_parse_error")));
    let (s, v) = t.call("POST", &q("sum", ""), Some(json!({"keys": [0]}))).await;
    assert_eq!(
        (s, v["reason"].as_str()),
        (400, Some("Multi-key fetches for reduce views must use `group=true`"))
    );
    let (s, v) = t.call("POST", &q("by_g", ""), Some(json!({"keys": 1}))).await;
    assert_eq!((s, v["error"].as_str()), (400, Some("bad_request")));
    let (s, v) = t.call("POST", &q("by_g", ""), Some(json!([1]))).await;
    assert_eq!(
        (s, v["reason"].as_str()),
        (400, Some("Request body must be a JSON object"))
    );
    let v = t
        .ok("POST", &q("by_g", "descending=true"), Some(json!({"keys": [0, 1]})))
        .await;
    let ids: Vec<&str> = v["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["d5", "d3", "d1", "d6", "d4", "d2"]);
    let v = t
        .ok(
            "POST",
            &q("by_g", "startkey_docid=d3&endkey_docid=d5"),
            Some(json!({"keys": [1]})),
        )
        .await;
    assert_eq!(v["rows"].as_array().unwrap().len(), 2);
    // an upside-down range, grouping without a reduce
    let (s, v) = t.call("GET", &q("by_g", "startkey=1&endkey=0"), None).await;
    assert!(
        s == 400 && v["reason"].as_str().unwrap().contains("No rows can match"),
        "{v}"
    );
    assert_eq!(t.call("GET", &q("sum", "group=true&reduce=false"), None).await.0, 400);
    // built-in reduces by prefix, _top/_bottom/_first/_last
    assert_eq!(t.ok("GET", &q("sum", ""), None).await["rows"][0]["value"], 21);
    let grp = |v: Value| -> Vec<Value> {
        v["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["value"].clone())
            .collect()
    };
    assert_eq!(
        grp(t.ok("GET", &q("top", "group=true"), None).await),
        [json!([6, 4]), json!([5, 3])]
    );
    assert_eq!(
        grp(t.ok("GET", &q("bottom", "group=true"), None).await),
        [json!([2, 4]), json!([1, 3])]
    );
    assert_eq!(
        grp(t.ok("GET", &q("first", "group=true"), None).await),
        [json!(2), json!(1)]
    );
    assert_eq!(
        grp(t.ok("GET", &q("last", "group=true"), None).await),
        [json!(6), json!(5)]
    );
    assert_eq!(
        t.ok("GET", &q("top", ""), None).await["rows"][0]["value"],
        json!([6, 5])
    );
    // a JS reduce that grows: the error row
    let v = t.ok("GET", &q("big", ""), None).await;
    assert_eq!(v["rows"][0]["error"], "reduce_overflow_error");
    // raw collation per view
    let v = t.ok("GET", &q("raw", "limit=1"), None).await;
    assert_eq!(v["rows"][0]["key"], "d1");
    // map functions see _conflicts
    t.ok(
        "POST",
        "/db/_bulk_docs",
        Some(json!({"new_edits": false, "docs": [{"_id": "d1", "_rev": "1-ffff", "n": 0}]})),
    )
    .await;
    let v = t.ok("GET", &q("conf", ""), None).await;
    assert_eq!(v["rows"].as_array().unwrap().len(), 1);
    // include_docs follows an emitted {_rev}
    let d2 = t.ok("GET", "/db/d2", None).await;
    let first = d2["_rev"].as_str().unwrap().to_string();
    t.ok("PUT", "/db/d2", Some(json!({"_rev": first, "prev": first, "n": 100})))
        .await;
    let v = t.ok("GET", &q("prev", "key=%22d2%22&include_docs=true"), None).await;
    assert_eq!(v["rows"][0]["doc"]["_rev"], first.as_str());
    assert_eq!(v["rows"][0]["doc"]["n"], 2);
    // local_seq for map functions
    t.ok(
        "PUT",
        "/db/_design/s",
        Some(
            json!({"options": {"local_seq": true}, "views": {"s": {"map": "function(d){ emit(d._local_seq, null) }"}}}),
        ),
    )
    .await;
    let v = t.ok("GET", "/db/_design/s/_view/s?limit=1", None).await;
    assert!(v["rows"][0]["key"].is_number(), "{v}");
    // attachments=true with include_docs
    t.ok(
        "PUT",
        "/db/att",
        Some(json!({"_attachments": {"a.bin": {"content_type": "image/x", "data": "aGk="}}})),
    )
    .await;
    let v = t
        .ok(
            "GET",
            "/db/_design/v/_view/by_g?include_docs=true&attachments=true&limit=1&startkey=null&endkey=null",
            None,
        )
        .await;
    assert!(v["rows"].as_array().unwrap().iter().all(|r| r["doc"].is_object()));
    let v = t
        .ok("GET", "/db/_all_docs?keys=%5B%22att%22%5D&include_docs=true", None)
        .await;
    assert_eq!(v["rows"][0]["doc"]["_attachments"]["a.bin"]["stub"], true);
    // an encoded _design id
    assert_eq!(t.call("GET", "/db/_design%2Fv/_view/by_g?limit=1", None).await.0, 200);
}

#[tokio::test]
async fn config_admins_lockout_and_passwords() {
    let t = T::new();
    let v = t.ok("GET", "/_node/_local/_config/chttpd", None).await;
    assert!(v["port"].is_string() && v["bind_address"].is_string());
    // admins PUT at runtime are hashed and count at once
    let (_, old) = t
        .call("PUT", "/_node/_local/_config/admins/boss", Some(json!("s3cret")))
        .await;
    assert_eq!(old, "");
    let v = t.ok("GET", "/_node/_local/_config/admins/boss", None).await;
    assert!(v.as_str().unwrap().starts_with("-pbkdf2:sha256-"));
    let (s, _) = t
        .with("GET", "/_all_dbs", None, &[("authorization", &basic("boss", "s3cret"))])
        .await;
    assert_eq!(s, 200);
    t.ok("DELETE", "/_node/_local/_config/admins/boss", None).await;
    let (s, _) = t
        .with("GET", "/_all_dbs", None, &[("authorization", &basic("boss", "s3cret"))])
        .await;
    assert_eq!(s, 401);
    // read-only sections, reload
    let (s, _) = t
        .call("PUT", "/_node/_local/_config/query_servers/x", Some(json!("y")))
        .await;
    assert_eq!(s, 403);
    assert_eq!(
        t.call("DELETE", "/_node/_local/_config/os_daemons/x", None).await.0,
        403
    );
    t.ok("POST", "/_node/_local/_config/_reload", None).await;
    assert_eq!(t.call("GET", "/_node/_local/_config/_reload", None).await.0, 405);
    assert_eq!(t.call("PUT", "/_node/_local/_config/a/b", Some(json!(1))).await.0, 400);
    // lockout after repeated failures: 403 even for the right password
    t.config("admins", "lock", "pw").await;
    t.config("chttpd_auth_lockout", "threshold", "3").await;
    for _ in 0..3 {
        let (s, _) = t
            .with("GET", "/_all_dbs", None, &[("authorization", &basic("lock", "bad"))])
            .await;
        assert_eq!(s, 401);
    }
    let (s, v) = t
        .with("GET", "/_all_dbs", None, &[("authorization", &basic("lock", "pw"))])
        .await;
    assert_eq!(s, 403, "{v}");
    assert_eq!(
        v["reason"],
        "Account is temporarily locked due to multiple authentication failures"
    );
    t.config("chttpd_auth_lockout", "mode", "warn").await;
    let (s, _) = t
        .with("GET", "/_all_dbs", None, &[("authorization", &basic("lock", "pw"))])
        .await;
    assert_eq!(s, 200);
    t.config("chttpd_auth_lockout", "mode", "off").await;
    let (s, _) = t
        .with("GET", "/_all_dbs", None, &[("authorization", &basic("lock", "bad"))])
        .await;
    assert_eq!(s, 401);
    // password rules for new _users passwords
    t.ok("PUT", "/_users", None).await;
    t.config("couch_httpd_auth", "password_regexp", r#"[{".{6,}", "Six or more."}]"#)
        .await;
    let user =
        |pw: &str| json!({"_id": "org.couchdb.user:u", "name": "u", "type": "user", "roles": [], "password": pw});
    let (s, v) = t.call("PUT", "/_users/org.couchdb.user:u", Some(user("short"))).await;
    assert_eq!(
        (s, v["reason"].as_str()),
        (400, Some("Password does not conform to requirements. Six or more."))
    );
    t.config("couch_httpd_auth", "password_regexp", "not a list").await;
    assert_eq!(
        t.call("PUT", "/_users/org.couchdb.user:u", Some(user("longenough")))
            .await
            .0,
        403
    );
    t.config("couch_httpd_auth", "password_regexp", "[]").await;
    t.ok("PUT", "/_users/org.couchdb.user:u", Some(user("longenough")))
        .await;
    // runtime iterations apply to new hashes
    t.config("chttpd_auth", "iterations", "3").await;
    let v = t.ok("GET", "/_users/org.couchdb.user:u", None).await;
    let rev = v["_rev"].as_str().unwrap();
    let mut u = user("another");
    u["_rev"] = json!(rev);
    t.ok("PUT", "/_users/org.couchdb.user:u", Some(u)).await;
    assert_eq!(t.ok("GET", "/_users/org.couchdb.user:u", None).await["iterations"], 3);
    // the session says which database authenticates
    let v = t.ok("GET", "/_session", None).await;
    assert_eq!(v["info"]["authentication_db"], "_users");
    assert_eq!(v["info"]["authenticated"], "default");
    let (_, v) = t.with("GET", "/_session", None, &[("authorization", "")]).await;
    assert!(v["info"].get("authenticated").is_none() || v["userCtx"]["name"].is_null());
}

#[tokio::test]
async fn another_users_database() {
    let t = T::new();
    t.ok("PUT", "/people", None).await;
    t.config("chttpd_auth", "authentication_db", "people").await;
    // a user there can log in; the database gets _design/_auth when first used
    t.ok(
        "PUT",
        "/people/org.couchdb.user:ann",
        Some(json!({"name": "ann", "type": "user", "roles": ["r"], "password": "pw"})),
    )
    .await;
    let (s, v) = t
        .with("GET", "/_session", None, &[("authorization", &basic("ann", "pw"))])
        .await;
    assert_eq!((s, v["userCtx"]["name"].as_str()), (200, Some("ann")));
    assert_eq!(v["info"]["authentication_db"], "people");
    let ddoc = t.ok("GET", "/people/_design/_auth", None).await;
    assert!(ddoc["validate_doc_update"].is_string());
    // its rules apply: no type is refused now
    let (s, _) = t
        .call(
            "PUT",
            "/people/org.couchdb.user:bob",
            Some(json!({"name": "bob", "roles": []})),
        )
        .await;
    assert_eq!(s, 403);
    // listing it: 401 anonymous, 403 a user
    let (s, _) = t.with("GET", "/people/_all_docs", None, &[("authorization", "")]).await;
    assert_eq!(s, 401);
    let (s, _) = t
        .with(
            "GET",
            "/people/_all_docs",
            None,
            &[("authorization", &basic("ann", "pw"))],
        )
        .await;
    assert_eq!(s, 403);
    // another user's document: not found, also to DELETE
    t.ok(
        "PUT",
        "/people/org.couchdb.user:cy",
        Some(json!({"name": "cy", "type": "user", "roles": [], "password": "x"})),
    )
    .await;
    let (s, _) = t
        .with(
            "DELETE",
            "/people/org.couchdb.user:cy",
            None,
            &[("authorization", &basic("ann", "pw"))],
        )
        .await;
    assert_eq!(s, 404);
    // deleting a _users database makes sure the authentication one has _design/_auth
    let path = format!("/people/_design/_auth?rev={}", ddoc["_rev"].as_str().unwrap());
    t.ok("DELETE", &path, None).await;
    t.ok("PUT", "/_users", None).await;
    t.ok("DELETE", "/_users", None).await;
    t.ok("GET", "/people/_design/_auth", None).await;
}

#[tokio::test]
async fn default_security_and_mango_vdus() {
    let t = T::new();
    t.ok("PUT", "/closed", None).await;
    let v = t.ok("GET", "/closed/_security", None).await;
    assert_eq!(v["members"]["roles"], json!(["_admin"]));
    t.config("couchdb", "default_security", "everyone").await;
    t.ok("PUT", "/open", None).await;
    assert_eq!(t.ok("GET", "/open/_security", None).await, json!({}));
    // a query-language validate_doc_update
    t.ok(
        "PUT",
        "/open/_design/m",
        Some(json!({"language": "query", "validate_doc_update": {"newDoc": {"type": {"$exists": true}}}})),
    )
    .await;
    t.ok("PUT", "/open/a", Some(json!({"type": "x"}))).await;
    let (s, v) = t.call("PUT", "/open/b", Some(json!({}))).await;
    assert_eq!((s, v["reason"].as_str()), (403, Some("document is not valid")));
}

#[tokio::test]
async fn form_uploads_ranges_and_changes() {
    let t = T::new();
    t.ok("PUT", "/db", None).await;
    let v = t.ok("PUT", "/db/f", Some(json!({}))).await;
    let rev = v["rev"].as_str().unwrap();
    let body = format!(
        "--TF\r\nContent-Disposition: form-data; name=\"_rev\"\r\n\r\n{rev}\r\n--TF\r\nContent-Disposition: form-data; name=\"_attachments\"; filename=\"file.txt\"\r\nContent-Type: text/plain\r\n\r\ncontents of file.txt\r\n\r\n--TF--"
    );
    let (s, _, b) = t
        .req(
            "POST",
            "/db/f",
            &[("content-type", "multipart/form-data; boundary=TF")],
            body.into_bytes(),
        )
        .await;
    assert_eq!(s, 201, "{}", String::from_utf8_lossy(&b));
    assert_eq!(
        t.ok("GET", "/db/f", None).await["_attachments"]["file.txt"]["length"],
        22
    );
    // a _doc field instead of a _rev
    let body = "--TF\r\nContent-Disposition: form-data; name=\"_doc\"\r\n\r\n{\"a\":1}\r\n--TF--";
    let (s, _, _) = t
        .req(
            "POST",
            "/db/g",
            &[("content-type", "multipart/form-data; boundary=TF")],
            body.as_bytes().to_vec(),
        )
        .await;
    assert_eq!(s, 201);
    let (s, _, _) = t
        .req(
            "POST",
            "/db/g",
            &[("content-type", "application/x-www-form-urlencoded")],
            b"x".to_vec(),
        )
        .await;
    assert_eq!(s, 415);
    // bytes=0- is the whole attachment
    let (s, h, _) = t
        .req("GET", "/db/f/file.txt", &[("range", "bytes=0-")], Vec::new())
        .await;
    assert!(s == 200 && !h.contains_key("content-range"));
    // DELETE of an attachment with a revision that is not there
    let (s, v) = t.call("DELETE", "/db/f/file.txt?rev=4-garbage", None).await;
    assert_eq!(
        (s, v["error"].as_str(), v["reason"].as_str()),
        (409, Some("not_found"), Some("missing_rev"))
    );
    // heartbeat errors, heartbeat_seq
    let (s, v) = t.call("GET", "/db/_changes?feed=continuous&heartbeat=-1", None).await;
    assert_eq!(
        (s, v["reason"].as_str()),
        (
            400,
            Some("The heartbeat value should be a positive integer (in milliseconds).")
        )
    );
    let (s, v) = t.call("GET", "/db/_changes?feed=continuous&heartbeat=x", None).await;
    assert!(s == 400 && v["reason"].as_str().unwrap().starts_with("Invalid heartbeat value"));
    // (a heartbeat keeps a continuous feed open: a limit ends this one)
    let (s, _, b) = t
        .req(
            "GET",
            "/db/_changes?feed=continuous&heartbeat=20&heartbeat_seq=true&limit=1",
            &[],
            Vec::new(),
        )
        .await;
    let text = String::from_utf8_lossy(&b);
    assert_eq!(s, 200);
    assert!(text.contains("\"last_seq\""), "{text}");
    // a runtime request size limit
    t.config("chttpd", "max_http_request_size", "16").await;
    let (s, v) = t
        .call(
            "POST",
            "/db/_bulk_docs",
            Some(json!({"docs": [{"x": "a long enough body"}]})),
        )
        .await;
    assert_eq!((s, v["error"].as_str()), (413, Some("too_large")));
}

#[tokio::test]
async fn encoded_attachments_replicate_as_stored() {
    let t = T::new();
    t.ok("PUT", "/src", None).await;
    let text = "words that compress\n".repeat(100);
    let data = base64::engine::general_purpose::STANDARD.encode(&text);
    t.ok(
        "PUT",
        "/src/d",
        Some(json!({"_attachments": {"t.txt": {"content_type": "text/plain", "data": data}}})),
    )
    .await;
    // the target would not compress them itself
    t.config("attachments", "compression_level", "0").await;
    let v = t
        .ok(
            "POST",
            "/_replicate",
            Some(json!({"source": "src", "target": "dst", "create_target": true})),
        )
        .await;
    assert_eq!(v["history"][0]["docs_written"], 1, "{v}");
    let a = t.ok("GET", "/src/d?att_encoding_info=true", None).await["_attachments"]["t.txt"].clone();
    let b = t.ok("GET", "/dst/d?att_encoding_info=true", None).await["_attachments"]["t.txt"].clone();
    assert_eq!(b["encoding"], "gzip");
    assert_eq!(
        (a["digest"].clone(), a["encoded_length"].clone()),
        (b["digest"].clone(), b["encoded_length"].clone())
    );
    let (_, _, body) = t.req("GET", "/dst/d/t.txt", &[], Vec::new()).await;
    assert_eq!(body, text.as_bytes());
}

#[tokio::test]
async fn session_redirects() {
    let t = T::new();
    let form = |pw: &str| format!("name=adm&password={pw}").into_bytes();
    let ct = [
        ("content-type", "application/x-www-form-urlencoded"),
        ("authorization", ""),
        ("host", "h"),
    ];
    let (s, h, _) = t.req("POST", "/_session?next=/_up", &ct, form("pass")).await;
    assert_eq!((s, h["location"].to_str().unwrap()), (302, "http://h/_up"));
    assert_eq!(h["cache-control"], "no-store");
    let c = h["set-cookie"].to_str().unwrap();
    assert!(c.starts_with("AuthSession=") && !c.starts_with("AuthSession=;"), "{c}");
    let (s, h, b) = t.req("POST", "/_session?fail=/_up", &ct, form("bad")).await;
    assert_eq!((s, h["location"].to_str().unwrap()), (302, "http://h/_up"));
    assert!(String::from_utf8_lossy(&b).contains("unauthorized"));
    let (s, _, _) = t.req("POST", "/_session", &ct, form("bad")).await;
    assert_eq!(s, 401);
    let (s, _, _) = t.req("POST", "/_session?next=/_up%0D", &ct, form("pass")).await;
    assert_eq!(s, 400);
    let (s, _, _) = t
        .req("POST", "/_session?next=http://elsewhere/", &ct, form("pass"))
        .await;
    assert_eq!(s, 400);
    let (s, h, _) = t.req("DELETE", "/_session?next=/", &[("host", "h")], Vec::new()).await;
    assert_eq!((s, h["location"].to_str().unwrap()), (302, "http://h/"));
}

/// `/_db_updates` reads `_global_changes`, which the server fills in batches.
#[tokio::test]
async fn db_updates_feed() {
    let t = T::new();
    let (s, _) = t.call("GET", "/_db_updates", None).await;
    assert_eq!(s, 404, "no _global_changes yet");
    t.ok("PUT", "/_global_changes", None).await;
    t.ok("PUT", "/a", None).await;
    t.ok("PUT", "/a/d", Some(json!({}))).await;
    // events are written a moment later
    let mut rows = Vec::new();
    for _ in 0..100 {
        let v = t.ok("GET", "/_db_updates", None).await;
        rows = v["results"].as_array().unwrap().clone();
        if rows.len() >= 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let mut seen: Vec<(String, String)> = rows
        .iter()
        .map(|r| {
            (
                r["db_name"].as_str().unwrap().into(),
                r["type"].as_str().unwrap().into(),
            )
        })
        .collect();
    seen.sort();
    assert_eq!(
        seen,
        [("a".to_string(), "created".to_string()), ("a".into(), "updated".into())]
    );
    assert!(rows[0]["seq"].is_string());
    let v = t.ok("GET", "/_db_updates", None).await;
    assert!(v.get("pending").is_none());
    let last = v["last_seq"].as_str().unwrap().to_string();
    // a longpoll from there wakes on the next event
    t.ok("DELETE", "/a", None).await;
    let v = t
        .ok(
            "GET",
            &format!("/_db_updates?feed=longpoll&timeout=5000&since={last}"),
            None,
        )
        .await;
    assert_eq!(v["results"][0]["db_name"], "a");
    assert_eq!(v["results"][0]["type"], "deleted");
    // limit, continuous
    let (_, _, b) = t
        .req("GET", "/_db_updates?feed=continuous&limit=1", &[], Vec::new())
        .await;
    let lines: Vec<Value> = String::from_utf8(b)
        .unwrap()
        .lines()
        .filter(|l| !l.is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert!(lines[0]["db_name"].is_string() && lines[1]["last_seq"].is_string());
    // admins only; bad arguments
    let (s, _) = t.with("GET", "/_db_updates", None, &[("authorization", "")]).await;
    assert_eq!(s, 401);
    assert_eq!(t.call("GET", "/_db_updates?feed=nope", None).await.0, 400);
    assert_eq!(t.call("GET", "/_db_updates?limit=-1", None).await.0, 400);
    assert_eq!(t.call("POST", "/_db_updates", Some(json!({}))).await.0, 405);
}

/// `_stats` counts requests by method and status; `_prometheus` gives the same in text form.
#[tokio::test]
async fn stats_and_prometheus() {
    let t = T::new();
    t.ok("PUT", "/s", None).await;
    t.call("GET", "/s/missing", None).await;
    let v = t.ok("GET", "/_node/_local/_stats", None).await;
    let c = &v["couchdb"];
    assert!(c["httpd"]["requests"]["value"].as_u64().unwrap() >= 2);
    assert_eq!(c["httpd"]["requests"]["type"], "counter");
    assert_eq!(c["httpd_request_methods"]["PUT"]["value"], 1);
    assert_eq!(c["httpd_status_codes"]["404"]["value"], 1);
    assert_eq!(c["request_time"]["type"], "histogram");
    assert_eq!(c["request_time"]["value"]["percentile"].as_array().unwrap().len(), 6);
    // a path into them, null past the end
    let v = t
        .ok("GET", "/_node/_local/_stats/couchdb/httpd_status_codes/201", None)
        .await;
    assert_eq!(v["value"], 1);
    assert_eq!(
        t.ok("GET", "/_node/_local/_stats/couchdb/nope", None).await,
        Value::Null
    );
    let (s, h, b) = t.req("GET", "/_node/_local/_prometheus", &[], Vec::new()).await;
    assert_eq!(s, 200);
    assert_eq!(h["content-type"], "text/plain; version=2.0");
    let text = String::from_utf8(b).unwrap();
    for line in [
        "# TYPE couchdb_httpd_requests_total counter",
        "couchdb_httpd_request_methods{method=\"PUT\"} 1",
        "couchdb_httpd_status_codes{code=\"404\"} 1",
        "# TYPE couchdb_request_time_seconds summary",
        "couchdb_open_databases 1",
    ] {
        assert!(text.lines().any(|l| l == line), "{line} in\n{text}");
    }
    assert!(text.contains("couchdb_request_time_seconds{quantile=\"0.99\"} "));
    // admins only
    let (s, _) = t
        .with("GET", "/_node/_local/_prometheus", None, &[("authorization", "")])
        .await;
    assert_eq!(s, 401);
}

fn hs256(secret: &[u8], claims: Value) -> String {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use hmac::Mac;
    let msg = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(json!({"alg": "HS256", "typ": "JWT"}).to_string()),
        URL_SAFE_NO_PAD.encode(claims.to_string())
    );
    let mut m = hmac::Hmac::<sha2::Sha256>::new_from_slice(secret).unwrap();
    m.update(msg.as_bytes());
    format!("{msg}.{}", URL_SAFE_NO_PAD.encode(m.finalize().into_bytes()))
}

/// `[chttpd] authentication_handlers` with `jwt` and `proxy`, as JwtAuthTest and
/// ProxyAuthTest use them.
#[tokio::test]
async fn jwt_and_proxy_handlers() {
    let t = T::new();
    let session = |h: Vec<(&'static str, String)>| {
        let t = &t;
        async move {
            let hs: Vec<(&str, &str)> = h.iter().map(|(k, v)| (*k, v.as_str())).collect();
            t.with("GET", "/_session", None, &hs).await
        }
    };
    // off by default: a bearer token is not looked at
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let secret = b"zxczxc12zxczxc12";
    let tok = hs256(
        secret,
        json!({"sub": "couch@apache.org", "exp": now + 60, "_couchdb.roles": ["testing"]}),
    );
    let (_, v) = session(vec![("authorization", format!("Bearer {tok}"))]).await;
    assert_eq!(v["userCtx"]["name"], Value::Null);
    assert_eq!(v["info"]["authentication_handlers"], json!(["cookie", "default"]));
    t.config("chttpd", "authentication_handlers", "proxy, jwt, cookie, default")
        .await;
    t.config(
        "jwt_keys",
        "hmac:_default",
        &base64::engine::general_purpose::STANDARD.encode(secret),
    )
    .await;
    let (s, v) = session(vec![("authorization", format!("Bearer {tok}"))]).await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(v["userCtx"], json!({"name": "couch@apache.org", "roles": ["testing"]}));
    assert_eq!(v["info"]["authenticated"], "jwt");
    assert_eq!(
        v["info"]["authentication_handlers"],
        json!(["proxy", "jwt", "cookie", "default"])
    );
    // refused tokens are errors, as in CouchDB
    let old = hs256(secret, json!({"sub": "x", "exp": now - 1}));
    let (s, v) = session(vec![("authorization", format!("Bearer {old}"))]).await;
    assert_eq!((s, v["reason"].as_str()), (401, Some("exp not in future")));
    let forged = hs256(b"other", json!({"sub": "x", "exp": now + 60}));
    let (s, v) = session(vec![("authorization", format!("Bearer {forged}"))]).await;
    assert_eq!(
        (s, v["reason"].as_str()),
        (400, Some("Bad HMAC in authentication token"))
    );
    // Basic still works
    let (_, v) = session(vec![]).await;
    assert_eq!(v["info"]["authenticated"], "default");
    // proxy without a secret
    let (_, v) = session(vec![
        ("authorization", String::new()),
        ("x-auth-couchdb-username", "couch@apache.org".into()),
        ("x-auth-couchdb-roles", "test_role_1, test_role_2".into()),
    ])
    .await;
    assert_eq!(v["userCtx"]["roles"], json!(["test_role_1", "test_role_2"]));
    assert_eq!(v["info"]["authenticated"], "proxy");
    // with one: the token must be the HMAC of the name (SHA-1 or SHA-256)
    t.config("chttpd_auth", "proxy_use_secret", "true").await;
    t.config("chttpd_auth", "secret", "s3cret").await;
    let proxied = |token: String| {
        vec![
            ("authorization", String::new()),
            ("x-auth-couchdb-username", "bob".to_string()),
            ("x-auth-couchdb-token", token),
        ]
    };
    let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
    use hmac::Mac;
    let mut m = hmac::Hmac::<sha1::Sha1>::new_from_slice(b"s3cret").unwrap();
    m.update(b"bob");
    let sha1_token = hex(&m.finalize().into_bytes());
    let mut m = hmac::Hmac::<sha2::Sha256>::new_from_slice(b"s3cret").unwrap();
    m.update(b"bob");
    let sha256_token = hex(&m.finalize().into_bytes());
    for tok in [sha1_token, sha256_token] {
        let (_, v) = session(proxied(tok)).await;
        assert_eq!(v["userCtx"]["name"], "bob");
    }
    let (_, v) = session(proxied("00".repeat(20))).await;
    assert_eq!(v["userCtx"]["name"], Value::Null);
}

/// Settings from the ini files a server starts with are its runtime configuration.
#[tokio::test]
async fn ini_settings_reach_the_runtime_config() {
    let couch = Couch::new(Config {
        admins: vec![(ADM.into(), "pass".into())],
        iterations: 5,
        ini: vec![
            (
                "chttpd".into(),
                "authentication_handlers".into(),
                "proxy, default".into(),
            ),
            ("chttpd_auth".into(), "authentication_db".into(), "people".into()),
        ],
        ..Default::default()
    })
    .unwrap();
    let t = T { app: router(couch) };
    let v = t
        .ok("GET", "/_node/_local/_config/chttpd/authentication_handlers", None)
        .await;
    assert_eq!(v, "proxy, default");
    let v = t.ok("GET", "/_session", None).await;
    assert_eq!(v["info"]["authentication_handlers"], json!(["proxy", "default"]));
    assert_eq!(v["info"]["authentication_db"], "people");
}

/// Update functions, as UpdateDocumentsTest uses them.
#[tokio::test]
async fn update_functions() {
    let t = T::new();
    t.ok("PUT", "/u", None).await;
    let ddoc = json!({
        "_id": "_design/up",
        "updates": {
            "hello": "function(doc, req) { if (!doc) { if (req.id) return [{_id: req.id, reqs: [req]}, '<p>New World</p>']; return [null, '<p>Empty World</p>']; } doc.world = 'hello'; doc.edited_by = req.userCtx; return [doc, '<p>hello doc</p>']; }",
            "in-place": "function(doc, req) { doc[req.query.field] = req.query.value; return [doc, 'set ' + req.query.field + ' to ' + req.query.value]; }",
            "form": "function(doc, req) { for (var f in req.form) doc[f] = req.form[f]; return [doc, 'updated doc from form']; }",
            "bump": "function(doc, req) { doc.counter = (doc.counter || 0) + 1; return [doc, '<h1>bumped it!</h1>']; }",
            "error": "function(doc, req) { superFail.badCrash; }",
            "uuid": "function(doc, req) { return [null, req.uuid]; }",
            "code": "function(doc, req) { return [null, {code: 302}]; }",
            "code-json": "function(doc, req) { return [{_id: req.uuid}, {code: 302, json: {ok: true}}]; }",
            "binary": "function(doc, req) { return [doc, {headers: {'Content-Type': 'application/octet-stream'}, base64: 'aGVsbG8gd29ybGQh'}]; }",
            "empty": "function(doc, req) { return [{}, 'oops']; }",
            "this": "function(doc, req) { return [null, {json: {me: this._id}}]; }"
        }
    });
    t.ok("PUT", "/u/_design/up", Some(ddoc)).await;
    t.ok("PUT", "/u/d", Some(json!({"word": "plankton"}))).await;
    // an existing document
    let (s, h, b) = t.req("PUT", "/u/_design/up/_update/hello/d", &[], Vec::new()).await;
    assert_eq!((s, b.as_slice()), (201, &b"<p>hello doc</p>"[..]));
    assert_eq!(h["content-type"], "text/html; charset=utf-8");
    assert_eq!(h["x-couch-id"], "d");
    assert!(h["server"].to_str().unwrap().starts_with("CouchDB/"));
    let newrev = h["x-couch-update-newrev"].to_str().unwrap().to_string();
    let d = t.ok("GET", "/u/d", None).await;
    assert_eq!(
        (d["world"].as_str(), d["_rev"].as_str()),
        (Some("hello"), Some(newrev.as_str()))
    );
    assert_eq!(d["edited_by"]["name"], ADM);
    // no document; a new one; GET refused; a bad path
    let (s, _, b) = t.req("POST", "/u/_design/up/_update/hello", &[], Vec::new()).await;
    assert_eq!((s, b.as_slice()), (200, &b"<p>Empty World</p>"[..]));
    let (s, _, _) = t.req("PUT", "/u/_design/up/_update/hello/new", &[], Vec::new()).await;
    assert_eq!(s, 201);
    assert_eq!(t.ok("GET", "/u/new", None).await["reqs"][0]["id"], "new");
    let (s, v) = t.call("GET", "/u/_design/up/_update/hello", None).await;
    assert_eq!((s, v["error"].as_str()), (405, Some("method_not_allowed")));
    let (s, v) = t.call("POST", "/u/_design/up/_update/", None).await;
    assert_eq!((s, v["reason"].as_str()), (404, Some("Invalid path.")));
    assert_eq!(t.call("POST", "/u/_design/up/_update/nope", None).await.0, 404);
    // query, form
    let (s, _, b) = t
        .req(
            "PUT",
            "/u/_design/up/_update/in-place/d?field=title&value=test",
            &[],
            Vec::new(),
        )
        .await;
    assert_eq!((s, b.as_slice()), (201, &b"set title to test"[..]));
    let (s, _, _) = t
        .req(
            "PUT",
            "/u/_design/up/_update/form/d",
            &[("content-type", "application/x-www-form-urlencoded")],
            b"formfoo=bar&formbar=foo".to_vec(),
        )
        .await;
    assert_eq!(s, 201);
    let d = t.ok("GET", "/u/d", None).await;
    assert_eq!(
        (d["title"].as_str(), d["formfoo"].as_str()),
        (Some("test"), Some("bar"))
    );
    // ids with slashes; the response code honored; json and base64 bodies
    t.ok("PUT", "/u/with%2Fslash", Some(json!({"counter": 1}))).await;
    let (s, _, _) = t
        .req("PUT", "/u/_design/up/_update/bump/with/slash", &[], Vec::new())
        .await;
    assert_eq!(s, 201);
    assert_eq!(t.ok("GET", "/u/with%2Fslash", None).await["counter"], 2);
    assert_eq!(t.req("PUT", "/u/_design/up/_update/code", &[], Vec::new()).await.0, 302);
    let (s, h, b) = t.req("PUT", "/u/_design/up/_update/code-json", &[], Vec::new()).await;
    assert_eq!((s, h["content-type"].to_str().unwrap()), (302, "application/json"));
    assert_eq!(serde_json::from_slice::<Value>(&b).unwrap(), json!({"ok": true}));
    let (s, h, b) = t
        .req("PUT", "/u/_design/up/_update/binary/d", &[], b"rubbish".to_vec())
        .await;
    assert_eq!((s, b.as_slice()), (201, &b"hello world!"[..]));
    assert_eq!(h["content-type"], "application/octet-stream");
    let (_, _, b) = t.req("PUT", "/u/_design/up/_update/uuid/", &[], Vec::new()).await;
    assert_eq!(b.len(), 32);
    let (_, _, b) = t.req("POST", "/u/_design/up/_update/this", &[], Vec::new()).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap(),
        json!({"me": "_design/up"})
    );
    // errors
    let (s, v) = t.call("PUT", "/u/_design/up/_update/empty/foo", None).await;
    assert_eq!((s, v["reason"].as_str()), (400, Some("Document id must not be empty")));
    let (s, v) = t.call("PUT", "/u/_design/up/_update/error/d", None).await;
    assert_eq!((s, v["error"].as_str()), (500, Some("render_error")));
}

/// An endless feed (a heartbeat, no timeout) ends when its database is deleted, as in
/// CouchDB; until then it beats.
#[tokio::test]
async fn feeds_end_with_their_database() {
    let t = T::new();
    t.ok("PUT", "/gone", None).await;
    let r = Request::builder()
        .uri("/gone/_changes?feed=continuous&heartbeat=10")
        .header("authorization", basic(ADM, "pass"))
        .body(Body::empty())
        .unwrap();
    let resp = t.app.clone().oneshot(r).await.unwrap();
    let mut body = resp.into_body();
    // a heartbeat arrives, then the database goes
    let first = tokio::time::timeout(std::time::Duration::from_secs(5), body.frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first.into_data().unwrap().as_ref(), b"\n");
    t.ok("DELETE", "/gone", None).await;
    let rest = tokio::time::timeout(std::time::Duration::from_secs(5), body.collect())
        .await
        .expect("the feed ends")
        .unwrap()
        .to_bytes();
    assert!(String::from_utf8_lossy(&rest).contains("\"last_seq\""));
}

/// Each index has a file of its own: `_info` gives its sizes, `_compact/{ddoc}` shrinks it,
/// `_view_cleanup` deletes unused ones, and a database made again under the same name
/// starts without the old indexes.
#[tokio::test]
async fn index_files() {
    let dir = std::env::temp_dir().join(format!("lounge-ix-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let couch = Couch::new(Config {
        admins: vec![(ADM.into(), "pass".into())],
        iterations: 5,
        data_dir: Some(dir.clone()),
        ..Default::default()
    })
    .unwrap();
    let t = T { app: router(couch) };
    // one shard: these tests look at its index files
    t.ok("PUT", "/ix?q=1", None).await;
    let ddoc = json!({"_id": "_design/foo", "views": {"v": {"map": "function(doc) { emit(doc._id, doc.n); }"}}});
    t.ok("PUT", "/ix/_design/foo", Some(ddoc.clone())).await;
    let docs: Vec<Value> = (0..300).map(|i| json!({"_id": format!("d{i:03}"), "n": i})).collect();
    t.ok("POST", "/ix/_bulk_docs", Some(json!({"docs": docs}))).await;
    // rows rewritten a few times leave free pages behind
    for round in 0..3 {
        let all = t.ok("GET", "/ix/_all_docs", None).await;
        let docs: Vec<Value> = all["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["id"].as_str().unwrap().starts_with('d'))
            .map(|r| json!({"_id": r["id"], "_rev": r["value"]["rev"], "n": round, "pad": "x".repeat(200)}))
            .collect();
        t.ok("POST", "/ix/_bulk_docs", Some(json!({"docs": docs}))).await;
        assert_eq!(
            t.ok("GET", "/ix/_design/foo/_view/v?limit=1", None).await["total_rows"],
            300
        );
    }
    let files: Vec<_> = std::fs::read_dir(dir.join(".ix_design")).unwrap().flatten().collect();
    assert_eq!(files.len(), 1);
    let info = t.ok("GET", "/ix/_design/foo/_info", None).await;
    let (file, active) = (
        info["view_index"]["sizes"]["file"].as_u64().unwrap(),
        info["view_index"]["sizes"]["active"].as_u64().unwrap(),
    );
    assert!(active > 0 && active < file, "{info}");
    let (s, v) = t.call("POST", "/ix/_compact/foo", Some(json!({}))).await;
    assert_eq!((s, v["ok"].as_bool()), (202, Some(true)));
    for _ in 0..100 {
        let info = t.ok("GET", "/ix/_design/foo/_info", None).await;
        if info["view_index"]["compact_running"] == false && info["view_index"]["sizes"]["file"].as_u64() < Some(file) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let info = t.ok("GET", "/ix/_design/foo/_info", None).await;
    assert!(info["view_index"]["sizes"]["file"].as_u64().unwrap() < file, "{info}");
    assert_eq!(
        t.ok("GET", "/ix/_design/foo/_view/v?key=%22d007%22", None).await["rows"][0]["value"],
        2
    );
    assert_eq!(t.call("POST", "/ix/_compact/nope", Some(json!({}))).await.0, 404);
    // a changed design document leaves the old index to _view_cleanup
    let rev = t.ok("GET", "/ix/_design/foo", None).await["_rev"].clone();
    let ddoc2 =
        json!({"_id": "_design/foo", "_rev": rev, "views": {"v": {"map": "function(doc) { emit(doc.n, null); }"}}});
    t.ok("PUT", "/ix/_design/foo", Some(ddoc2)).await;
    t.ok("GET", "/ix/_design/foo/_view/v?limit=1", None).await;
    assert_eq!(std::fs::read_dir(dir.join(".ix_design")).unwrap().count(), 2);
    t.ok("POST", "/ix/_view_cleanup", Some(json!({}))).await;
    assert_eq!(std::fs::read_dir(dir.join(".ix_design")).unwrap().count(), 1);
    // gone with the database; a new one of the same name starts empty
    t.ok("DELETE", "/ix", None).await;
    assert!(!dir.join(".ix_design").exists());
    // one shard: these tests look at its index files
    t.ok("PUT", "/ix?q=1", None).await;
    t.ok("PUT", "/ix/_design/foo", Some(ddoc)).await;
    assert_eq!(t.ok("GET", "/ix/_design/foo/_view/v", None).await["total_rows"], 0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Update functions: JSON query parameters, odd response values and bad responses.
#[tokio::test]
async fn update_function_edges() {
    let t = T::new();
    t.ok("PUT", "/ue", None).await;
    let ddoc = json!({
        "_id": "_design/e",
        "updates": {
            "q": "function(doc, req) { return [null, {json: [req.query.key, req.query.startkey, req.query.descending, req.query.other, req.query.endkey]}]; }",
            "num": "function(doc, req) { return [null, {body: 5, headers: {'X-N': 7}}]; }",
            "junk": "function(doc, req) { return [null, {nope: 1}]; }",
            "badcode": "function(doc, req) { return [null, {code: 9999}]; }",
            "b64": "function(doc, req) { return [null, {base64: '***'}]; }",
            "thrown": "function(doc, req) { throw(['error', 'not_found', 'no such thing']); }",
            "obj": "function(doc, req) { throw({error: 'conflict', reason: 'busy'}); }",
            "notfn": "42",
            "arr": "function(doc, req) { return [null, [1]]; }"
        }
    });
    t.ok("PUT", "/ue/_design/e", Some(ddoc)).await;
    let (_, _, b) = t
        .req(
            "POST",
            "/ue/_design/e/_update/q?key=%5B1%5D&startkey=%22a%22&descending=true&other=x&endkey=notjson",
            &[],
            Vec::new(),
        )
        .await;
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap(),
        json!([[1], "a", true, "x", "notjson"])
    );
    let (s, h, b) = t.req("POST", "/ue/_design/e/_update/num", &[], Vec::new()).await;
    assert_eq!((s, b.as_slice(), h["x-n"].to_str().unwrap()), (200, &b"5"[..], "7"));
    for (f, status, error) in [
        ("junk", 500, "external_response_error"),
        ("badcode", 500, "external_response_error"),
        ("b64", 500, "external_response_error"),
        ("thrown", 404, "not_found"),
        ("obj", 409, "conflict"),
        ("notfn", 500, "render_error"),
        ("arr", 500, "render_error"),
    ] {
        let (s, v) = t.call("POST", &format!("/ue/_design/e/_update/{f}"), None).await;
        assert_eq!((s, v["error"].as_str()), (status, Some(error)), "{f}: {v}");
    }
    assert_eq!(t.call("POST", "/ue/_design/missing/_update/q", None).await.0, 404);
}

/// `/_db_updates`: a database's event written again moves it on; eventsource, descending,
/// heartbeat and limit=0; `[global_changes] update_db = false` stops the recording.
#[tokio::test]
async fn db_updates_edges() {
    let t = T::new();
    t.ok("PUT", "/_global_changes", None).await;
    t.ok("PUT", "/e1", None).await;
    let wait_for = |n: usize| {
        let t = &t;
        async move {
            for _ in 0..200 {
                let v = t.ok("GET", "/_db_updates", None).await;
                if v["results"].as_array().unwrap().len() >= n {
                    return v;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            panic!("no {n} events");
        }
    };
    t.ok("PUT", "/e1/a", Some(json!({}))).await;
    let v = wait_for(2).await;
    let first_seq = v["last_seq"].as_str().unwrap().to_string();
    // the same event again: the document gets a new revision, the row a later seq
    t.ok("PUT", "/e1/b", Some(json!({}))).await;
    let mut moved = false;
    for _ in 0..200 {
        let v = t.ok("GET", &format!("/_db_updates?since={first_seq}"), None).await;
        if v["results"].as_array().unwrap().iter().any(|r| r["type"] == "updated") {
            moved = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(moved);
    let doc = t.ok("GET", "/_global_changes/updated:e1", None).await;
    assert!(doc["_rev"].as_str().unwrap().starts_with("2-"), "{doc}");
    let v = t.ok("GET", "/_db_updates?descending=true&limit=1", None).await;
    assert_eq!(v["results"].as_array().unwrap().len(), 1);
    let v = t.ok("GET", "/_db_updates?limit=0", None).await;
    assert_eq!(v["results"], json!([]));
    let (s, h, b) = t
        .req("GET", "/_db_updates?feed=eventsource&limit=1", &[], Vec::new())
        .await;
    assert_eq!((s, h["content-type"].to_str().unwrap()), (200, "text/event-stream"));
    assert!(String::from_utf8_lossy(&b).starts_with("data: {\"db_name\":"));
    let (_, _, b) = t
        .req(
            "GET",
            "/_db_updates?feed=longpoll&since=now&timeout=50",
            &[],
            Vec::new(),
        )
        .await;
    assert!(String::from_utf8_lossy(&b).contains("\"last_seq\""));
    let (s, _, _) = t
        .req(
            "GET",
            "/_db_updates?feed=continuous&heartbeat=true&limit=1",
            &[],
            Vec::new(),
        )
        .await;
    assert_eq!(s, 200);
    assert_eq!(t.call("GET", "/_db_updates?heartbeat=x", None).await.0, 400);
    // recording off
    t.config("global_changes", "update_db", "false").await;
    let before = t.ok("GET", "/_global_changes", None).await["update_seq"].clone();
    t.ok("PUT", "/e2", None).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(t.ok("GET", "/_global_changes", None).await["update_seq"], before);
}

/// Index files found on disk by a server that did not open them (after a restart), and
/// other files in the index directory left alone.
#[tokio::test]
async fn index_files_after_a_restart() {
    let dir = std::env::temp_dir().join(format!("lounge-ixr-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let server = || {
        let couch = Couch::new(Config {
            admins: vec![(ADM.into(), "pass".into())],
            iterations: 5,
            data_dir: Some(dir.clone()),
            ..Default::default()
        })
        .unwrap();
        T { app: router(couch) }
    };
    let t = server();
    t.ok("PUT", "/r?q=1", None).await;
    t.ok(
        "PUT",
        "/r/_design/a",
        Some(json!({"views": {"v": {"map": "function(d) { emit(1); }"}}})),
    )
    .await;
    t.ok("PUT", "/r/x", Some(json!({}))).await;
    assert_eq!(t.ok("GET", "/r/_design/a/_view/v", None).await["total_rows"], 1);
    drop(t);
    std::fs::write(dir.join(".r_design").join("notes.txt"), "keep").unwrap();
    std::fs::write(dir.join(".r_design").join("short.redb"), "").unwrap();
    let t = server();
    let rev = t.ok("GET", "/r/_design/a", None).await["_rev"].clone();
    t.ok("DELETE", &format!("/r/_design/a?rev={}", rev.as_str().unwrap()), None)
        .await;
    t.ok("POST", "/r/_view_cleanup", Some(json!({}))).await;
    let mut left: Vec<String> = std::fs::read_dir(dir.join(".r_design"))
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    left.sort();
    assert_eq!(left, ["notes.txt", "short.redb"]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Behaviours PouchDB's integration suite relies on (compat/run-pouchdb.sh).
#[tokio::test]
async fn pouchdb_integration_behaviours() {
    let t = T::new();
    t.ok("PUT", "/p", None).await;
    for id in ["0", "1", "2"] {
        t.ok("PUT", &format!("/p/{id}"), Some(json!({}))).await;
    }
    // _all_docs: keys go alone (or with key equal to the one key)
    let (s, v) = t
        .call("POST", "/p/_all_docs?key=%221%22", Some(json!({"keys": ["1", "2"]})))
        .await;
    assert_eq!((s, v["error"].as_str()), (400, Some("query_parse_error")));
    let v = t
        .ok("POST", "/p/_all_docs?key=%221%22", Some(json!({"keys": ["1"]})))
        .await;
    assert_eq!(v["rows"].as_array().unwrap().len(), 1);
    // ... and attachments=true gives their data
    t.ok(
        "PUT",
        "/p/a",
        Some(json!({"_attachments": {"f.txt": {"content_type": "text/plain", "data": "aGk="}}})),
    )
    .await;
    for path in [
        "/p/_all_docs?include_docs=true&attachments=true&key=%22a%22",
        "/p/_all_docs?include_docs=true&attachments=true&keys=%5B%22a%22%5D",
    ] {
        let v = t.ok("GET", path, None).await;
        assert_eq!(v["rows"][0]["doc"]["_attachments"]["f.txt"]["data"], "aGk=", "{path}");
    }
    // new data with the old digest: the stored data's digest, a new revpos
    let d = t.ok("GET", "/p/a", None).await;
    let mut att = d["_attachments"]["f.txt"].clone();
    att.as_object_mut().unwrap().remove("stub");
    att["data"] = json!("aGkgYWdhaW4=");
    let r = t
        .ok(
            "PUT",
            "/p/a",
            Some(json!({"_rev": d["_rev"], "_attachments": {"f.txt": att}})),
        )
        .await;
    assert!(r["rev"].as_str().unwrap().starts_with("2-"));
    assert_eq!(t.ok("GET", "/p/a", None).await["_attachments"]["f.txt"]["revpos"], 2);
    // new_edits=false needs a revision
    let (s, v) = t
        .call(
            "POST",
            "/p/_bulk_docs",
            Some(json!({"new_edits": false, "docs": [{"_id": "x"}]})),
        )
        .await;
    assert_eq!(s, 400, "{v}");
    assert_eq!(t.call("PUT", "/p/x?new_edits=false", Some(json!({}))).await.0, 400);
    // ?rev=old&latest=true: the leaf it leads to, deleted ones too
    let r1 = t.ok("PUT", "/p/l", Some(json!({"v": 1}))).await["rev"].clone();
    t.ok("PUT", "/p/l", Some(json!({"_rev": r1, "v": 2}))).await;
    let v = t
        .ok("GET", &format!("/p/l?rev={}&latest=true", r1.as_str().unwrap()), None)
        .await;
    assert_eq!(v["v"], 2);
    assert_eq!(t.call("GET", "/p/l?rev=1-ffff&latest=true", None).await.0, 404);
    // deleting a _local document that is not there
    assert_eq!(t.call("DELETE", "/p/_local/none?rev=0-1", None).await.0, 404);
    // a bad _selector filter is a bad_request
    for sel in [json!("foo"), json!({"$and": "x"})] {
        let (s, v) = t
            .call("POST", "/p/_changes?filter=_selector", Some(json!({"selector": sel})))
            .await;
        assert_eq!((s, v["error"].as_str()), (400, Some("bad_request")), "{v}");
    }
}

/// Behaviours PouchDB's find and mapreduce suites rely on.
#[tokio::test]
async fn pouchdb_find_and_mapreduce_behaviours() {
    let t = T::new();
    t.ok("PUT", "/m", None).await;
    for id in ["a", "b"] {
        t.ok("PUT", &format!("/m/{id}"), Some(json!({"foo": "foo", "bar": "bar"})))
            .await;
    }
    // _id compares in Erlang term order: strings after everything else
    for (sel, n) in [
        (json!({"$lt": {}}), 0),
        (json!({"$lte": []}), 0),
        (json!({"$gt": {}}), 2),
        (json!({"$gte": 0}), 2),
        (json!({"$gt": null}), 2),
    ] {
        let v = t
            .ok("POST", "/m/_find", Some(json!({"selector": {"_id": sel.clone()}})))
            .await;
        assert_eq!(v["docs"].as_array().unwrap().len(), n, "{sel}");
    }
    // same fields, different names: different design documents; partial filters normalized
    let a = t
        .ok(
            "POST",
            "/m/_index",
            Some(json!({"index": {"fields": ["foo"]}, "name": "one"})),
        )
        .await;
    let b = t
        .ok(
            "POST",
            "/m/_index",
            Some(json!({"index": {"fields": ["foo"], "partial_filter_selector": {"type": "x"}}, "name": "two"})),
        )
        .await;
    assert_ne!(a["id"], b["id"]);
    let ddoc = t.ok("GET", &format!("/m/{}", b["id"].as_str().unwrap()), None).await;
    assert_eq!(
        ddoc["views"]["two"]["options"]["def"]["partial_filter_selector"],
        json!({"type": {"$eq": "x"}})
    );
    // one document's rows of one key come in value order; JS reduces get [key, id] pairs;
    // a reduce that throws gives null
    t.ok(
        "PUT",
        "/m/_design/v",
        Some(json!({"views": {
            "multi": {"map": "function(d){ emit(d.bar); emit(d.bar, 'multiple values!'); emit(d.bar, 'crayon!'); }"},
            "pairs": {"map": "function(d){ emit(d.foo); }", "reduce": "function(keys, values, re) { return (re ? [].concat.apply([], values) : keys.map(function (k) { return k[1]; })).sort(); }"},
            "throws": {"map": "function(d){ emit(d.foo); }", "reduce": "function(keys) { return keys[0].x.y; }"}
        }})),
    )
    .await;
    let v = t.ok("GET", "/m/_design/v/_view/multi?key=%22bar%22", None).await;
    let values: Vec<Value> = v["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["value"].clone())
        .collect();
    assert_eq!(
        values,
        [
            json!(null),
            json!("crayon!"),
            json!("multiple values!"),
            json!(null),
            json!("crayon!"),
            json!("multiple values!")
        ]
    );
    let v = t.ok("GET", "/m/_design/v/_view/pairs", None).await;
    assert_eq!(v["rows"][0]["value"], json!(["a", "b"]));
    let v = t.ok("GET", "/m/_design/v/_view/throws?group=true", None).await;
    assert_eq!(v["rows"][0]["value"], Value::Null);
}

/// A database of several shards on disk (docs/clustering.md, step 1).
#[tokio::test]
async fn sharded_databases() {
    let dir = std::env::temp_dir().join(format!("lounge-shards-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let server = || {
        let couch = Couch::new(Config {
            admins: vec![(ADM.into(), "pass".into())],
            iterations: 5,
            data_dir: Some(dir.clone()),
            ..Default::default()
        })
        .unwrap();
        T { app: router(couch) }
    };
    let t = server();
    assert_eq!(t.call("PUT", "/s?q=0", None).await.0, 400);
    t.ok("PUT", "/s?q=4", None).await;
    assert_eq!(t.call("PUT", "/s?q=2", None).await.0, 412);
    // four files, one per range, as CouchDB lays them out
    let mut ranges: Vec<String> = std::fs::read_dir(dir.join("shards"))
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    ranges.sort();
    assert_eq!(
        ranges,
        [
            "00000000-3fffffff",
            "40000000-7fffffff",
            "80000000-bfffffff",
            "c0000000-ffffffff"
        ]
    );
    let docs: Vec<Value> = (0..40).map(|i| json!({"_id": format!("d{i:02}"), "n": i})).collect();
    t.ok("POST", "/s/_bulk_docs", Some(json!({"docs": docs}))).await;
    t.ok(
        "PUT",
        "/s/_design/v",
        Some(json!({"views": {"n": {"map": "function(d){ if (d.n !== undefined) emit(d.n % 4, d.n); }", "reduce": "_sum"}}})),
    )
    .await;
    // the feed in pages, resumed from each page's last_seq: every document once
    let mut since = "0".to_string();
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..50 {
        let v = t.ok("GET", &format!("/s/_changes?limit=7&since={since}"), None).await;
        let rows = v["results"].as_array().unwrap();
        if rows.is_empty() {
            break;
        }
        for r in rows {
            assert!(seen.insert(r["id"].as_str().unwrap().to_string()), "twice: {r}");
            assert!(r["seq"].as_str().unwrap().contains('-'));
        }
        since = v["last_seq"].as_str().unwrap().to_string();
    }
    assert_eq!(seen.len(), 41);
    let info = t.ok("GET", "/s", None).await;
    assert_eq!(info["doc_count"], 41);
    assert!(info["update_seq"].as_str().unwrap().starts_with("41-"));
    // views merged from every shard
    let v = t.ok("GET", "/s/_design/v/_view/n?group=true", None).await;
    assert_eq!(
        v["rows"],
        json!([{"key": 0, "value": 180}, {"key": 1, "value": 190}, {"key": 2, "value": 200}, {"key": 3, "value": 210}])
    );
    let v = t
        .ok("GET", "/s/_design/v/_view/n?reduce=false&skip=5&limit=3", None)
        .await;
    assert_eq!((v["total_rows"].clone(), v["offset"].clone()), (json!(40), json!(5)));
    let keys: Vec<Value> = v["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["value"].clone())
        .collect();
    assert_eq!(keys, [json!(20), json!(24), json!(28)]);
    let info = t.ok("GET", "/s/_design/v/_info", None).await;
    assert!(info["view_index"]["sizes"]["file"].as_u64().unwrap() > 0);
    // a copy to another shard takes the attachment's bytes along
    t.ok(
        "PUT",
        "/s/src",
        Some(json!({"_attachments": {"a.txt": {"content_type": "text/plain", "data": "aGVsbG8="}}})),
    )
    .await;
    let mut copied = 0;
    for i in 0..20 {
        let target = format!("copy{i}");
        let (s, _, _) = t.req("COPY", "/s/src", &[("destination", &target)], Vec::new()).await;
        assert_eq!(s, 201);
        let (_, _, b) = t.req("GET", &format!("/s/{target}/a.txt"), &[], Vec::new()).await;
        assert_eq!(b, b"hello");
        copied += 1;
    }
    assert_eq!(copied, 20);
    // listed, and still there after a restart
    assert!(t
        .ok("GET", "/_all_dbs", None)
        .await
        .as_array()
        .unwrap()
        .contains(&json!("s")));
    drop(t);
    let t = server();
    assert_eq!(t.ok("GET", "/s", None).await["doc_count"], 62);
    assert_eq!(t.ok("GET", "/s/d07", None).await["n"], 7);
    let v = t.ok("GET", &format!("/s/_changes?since={since}"), None).await;
    assert_eq!(
        v["results"].as_array().unwrap().len(),
        21,
        "the copies after the last page"
    );
    // gone with its files; made again, empty
    t.ok("DELETE", "/s", None).await;
    assert_eq!(t.call("GET", "/s", None).await.0, 404);
    assert!(!t
        .ok("GET", "/_all_dbs", None)
        .await
        .as_array()
        .unwrap()
        .contains(&json!("s")));
    let left: usize = std::fs::read_dir(dir.join("shards"))
        .unwrap()
        .flatten()
        .map(|r| std::fs::read_dir(r.path()).unwrap().count())
        .sum();
    assert_eq!(left, 0);
    t.ok("PUT", "/s?q=2", None).await;
    assert_eq!(t.ok("GET", "/s", None).await["doc_count"], 0);
    let _ = std::fs::remove_dir_all(&dir);
}
