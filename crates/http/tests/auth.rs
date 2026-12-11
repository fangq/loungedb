//! Users, sessions and access control, following CouchDB's users_db_test,
//! cookie_auth_test and security_validation_test.

use axum::body::Body;
use axum::http::Request;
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

/// Credentials for one request: none, Basic, or a cookie.
#[derive(Clone)]
enum Who {
    Anon,
    Basic(String),
    Cookie(String),
}

fn user(name: &str, pass: &str) -> Who {
    Who::Basic(basic(name, pass))
}

impl T {
    fn new() -> T {
        let couch = Couch::new(Config {
            admins: vec![("adm".into(), "pass".into())],
            iterations: 10,
            public_fields: vec!["name".into(), "nick".into()],
            ..Default::default()
        })
        .unwrap();
        T { app: router(couch) }
    }

    async fn raw(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        who: &Who,
    ) -> (u16, Value, axum::http::HeaderMap) {
        let mut b = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json");
        match who {
            Who::Anon => {}
            Who::Basic(h) => b = b.header("authorization", h),
            Who::Cookie(c) => b = b.header("cookie", c),
        }
        let req = b
            .body(body.map_or(Body::empty(), |v| Body::from(v.to_string())))
            .unwrap();
        let resp = self.app.clone().oneshot(req).await.unwrap();
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let v = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, v, headers)
    }

    async fn call(&self, method: &str, path: &str, body: Option<Value>, who: &Who) -> (u16, Value) {
        let (s, v, _) = self.raw(method, path, body, who).await;
        (s, v)
    }
}

fn admin() -> Who {
    user("adm", "pass")
}

fn signup(name: &str, pass: &str) -> Value {
    json!({"_id": format!("org.couchdb.user:{name}"), "name": name, "password": pass,
           "type": "user", "roles": [], "nick": format!("{name}!")})
}

#[tokio::test]
async fn users_and_sessions() {
    let t = T::new();
    let anon = Who::Anon;
    assert_eq!(t.call("PUT", "/_users", None, &admin()).await.0, 201);
    // anyone may sign up; the password is stored hashed
    let (s, v) = t
        .call("PUT", "/_users/org.couchdb.user:ann", Some(signup("ann", "apw")), &anon)
        .await;
    assert_eq!(s, 201, "{v}");
    let ann = user("ann", "apw");
    let (s, doc) = t.call("GET", "/_users/org.couchdb.user:ann", None, &ann).await;
    assert_eq!(s, 200);
    assert!(doc.get("password").is_none());
    assert_eq!(doc["password_scheme"], "pbkdf2");
    assert_eq!(doc["iterations"], 10);
    assert_eq!(doc["derived_key"].as_str().unwrap().len(), 64);
    // others see the public fields only
    let (s, v) = t.call("GET", "/_users/org.couchdb.user:ann", None, &anon).await;
    assert_eq!((s, v), (200, json!({"name": "ann", "nick": "ann!"})));
    // a wrong password is refused; a right one shows in _session
    assert_eq!(t.call("GET", "/_session", None, &user("ann", "x")).await.0, 401);
    let (_, v) = t.call("GET", "/_session", None, &ann).await;
    assert_eq!(v["userCtx"], json!({"name": "ann", "roles": []}));
    // one may not sign up as an admin role, nor replicate user documents
    let mut boss = signup("boss", "b");
    boss["roles"] = json!(["_admin"]);
    let (s, v) = t.call("PUT", "/_users/org.couchdb.user:boss", Some(boss), &anon).await;
    assert_eq!(s, 403, "{v}");
    let (s, v) = t
        .call(
            "POST",
            "/_users/_bulk_docs",
            Some(
                json!({"new_edits": false, "docs": [{"_id": "org.couchdb.user:z", "_rev": "1-abc",
                         "name": "z", "type": "user", "roles": []}]}),
            ),
            &ann,
        )
        .await;
    assert_eq!((s, v[0]["error"].as_str()), (201, Some("forbidden")), "{v}");
    // nor change somebody else's document, nor list them
    t.call("PUT", "/_users/org.couchdb.user:bob", Some(signup("bob", "bpw")), &anon)
        .await;
    let (_, bob) = t.call("GET", "/_users/org.couchdb.user:bob", None, &admin()).await;
    let mut edit = bob.clone();
    edit["nick"] = json!("hacked");
    assert_eq!(
        t.call("PUT", "/_users/org.couchdb.user:bob", Some(edit), &ann).await.0,
        404
    );
    // server admins only, everyone else 401 (chttpd_auth_request:require_admin/1)
    assert_eq!(t.call("GET", "/_users/_all_docs", None, &ann).await.0, 401);
    assert_eq!(t.call("GET", "/_users/_changes", None, &ann).await.0, 401);
    assert_eq!(t.call("GET", "/_users/_all_docs", None, &admin()).await.0, 200);
    assert_eq!(
        t.call("PUT", "/_users/_security", Some(json!({})), &admin()).await.0,
        403
    );
    // a session cookie
    let (s, v, h) = t
        .raw(
            "POST",
            "/_session",
            Some(json!({"name": "ann", "password": "apw"})),
            &anon,
        )
        .await;
    assert_eq!((s, v), (200, json!({"ok": true, "name": "ann", "roles": []})));
    let cookie = h["set-cookie"].to_str().unwrap().split(';').next().unwrap().to_string();
    let by_cookie = Who::Cookie(cookie);
    let (_, v) = t.call("GET", "/_session", None, &by_cookie).await;
    assert_eq!(v["userCtx"]["name"], "ann");
    assert_eq!(v["info"]["authenticated"], "cookie");
    // a new password: the old one and the old cookie stop working
    let mut mine = doc.clone();
    mine["password"] = json!("apw2");
    let (s, v) = t.call("PUT", "/_users/org.couchdb.user:ann", Some(mine), &ann).await;
    assert_eq!(s, 201, "{v}");
    assert_eq!(t.call("GET", "/_session", None, &ann).await.0, 401);
    let (_, v) = t.call("GET", "/_session", None, &by_cookie).await;
    assert_eq!(v["userCtx"]["name"], Value::Null);
    assert_eq!(t.call("GET", "/_session", None, &user("ann", "apw2")).await.0, 200);
    // design documents of _users are for admins
    assert_eq!(
        t.call("PUT", "/_users/_design/x", Some(json!({})), &admin()).await.0,
        201
    );
    assert_eq!(
        t.call("GET", "/_users/_design/x", None, &user("ann", "apw2")).await.0,
        403
    );
    // a user's roles come with them
    let (_, mut bob) = t.call("GET", "/_users/org.couchdb.user:bob", None, &admin()).await;
    bob["roles"] = json!(["staff"]);
    assert_eq!(
        t.call("PUT", "/_users/org.couchdb.user:bob", Some(bob), &admin())
            .await
            .0,
        201
    );
    let (_, v) = t.call("GET", "/_session", None, &user("bob", "bpw")).await;
    assert_eq!(v["userCtx"], json!({"name": "bob", "roles": ["staff"]}));
}

#[tokio::test]
async fn security_and_validation() {
    let t = T::new();
    let anon = Who::Anon;
    t.call("PUT", "/_users", None, &admin()).await;
    for (n, p) in [("ann", "a"), ("bob", "b"), ("cy", "c")] {
        t.call(
            "PUT",
            &format!("/_users/org.couchdb.user:{n}"),
            Some(signup(n, p)),
            &anon,
        )
        .await;
    }
    let (ann, bob, cy) = (user("ann", "a"), user("bob", "b"), user("cy", "c"));
    // server admin only: databases, and listing them
    assert_eq!(t.call("PUT", "/db", None, &ann).await.0, 403);
    assert_eq!(t.call("PUT", "/db", None, &anon).await.0, 401);
    assert_eq!(t.call("PUT", "/db", None, &admin()).await.0, 201);
    assert_eq!(t.call("GET", "/_all_dbs", None, &ann).await.0, 403);
    // admin only by default
    assert_eq!(t.call("GET", "/db", None, &ann).await.0, 403);
    assert_eq!(t.call("GET", "/db", None, &anon).await.0, 401);
    let sec = json!({"admins": {"names": ["ann"], "roles": []}, "members": {"names": ["bob"], "roles": []}});
    assert_eq!(t.call("PUT", "/db/_security", Some(sec.clone()), &bob).await.0, 403);
    assert_eq!(t.call("PUT", "/db/_security", Some(sec), &admin()).await.0, 200);
    assert_eq!(t.call("GET", "/db", None, &bob).await.0, 200);
    assert_eq!(t.call("GET", "/db/_all_docs", None, &ann).await.0, 200);
    assert_eq!(t.call("GET", "/db", None, &cy).await.0, 403);
    assert_eq!(t.call("GET", "/db/_changes", None, &cy).await.0, 403);
    // design documents: db admins only
    let vdu = "function(newDoc, oldDoc, userCtx) {
        if (newDoc.author !== userCtx.name) throw({forbidden: 'author must be you'});
        if (oldDoc && oldDoc.author !== userCtx.name) throw({unauthorized: 'not yours'});
    }";
    let ddoc = json!({"validate_doc_update": vdu});
    assert_eq!(t.call("PUT", "/db/_design/v", Some(ddoc.clone()), &bob).await.0, 403);
    assert_eq!(t.call("PUT", "/db/_design/v", Some(ddoc), &ann).await.0, 201);
    assert_eq!(t.call("POST", "/db/_compact", None, &bob).await.0, 403);
    // every write passes the function
    let (s, v) = t.call("PUT", "/db/a", Some(json!({"author": "bob"})), &bob).await;
    assert_eq!(s, 201, "{v}");
    let (s, v) = t.call("PUT", "/db/b", Some(json!({"author": "ann"})), &bob).await;
    assert_eq!(
        (s, v),
        (403, json!({"error": "forbidden", "reason": "author must be you"}))
    );
    let (s, v) = t
        .call(
            "POST",
            "/db/_bulk_docs",
            Some(json!({"docs": [{"_id": "c", "author": "bob"}, {"_id": "d"}]})),
            &bob,
        )
        .await;
    assert_eq!(s, 201);
    assert!(v[0]["ok"] == true && v[1]["error"] == "forbidden", "{v}");
    // ann (a db admin) still runs into the function on others' documents
    let (_, a) = t.call("GET", "/db/a", None, &ann).await;
    let mut edit = a.clone();
    edit["author"] = json!("ann");
    let (s, v) = t.call("PUT", "/db/a", Some(edit), &ann).await;
    assert_eq!((s, v["error"].as_str()), (401, Some("unauthorized")));
    // the server admin too
    let mut edit = a.clone();
    edit["x"] = json!(1);
    assert_eq!(t.call("PUT", "/db/a", Some(edit), &admin()).await.0, 403);
    // deleting the function lifts it
    let (_, d) = t.call("GET", "/db/_design/v", None, &ann).await;
    let rev = d["_rev"].as_str().unwrap();
    assert_eq!(
        t.call("DELETE", &format!("/db/_design/v?rev={rev}"), None, &ann)
            .await
            .0,
        200
    );
    assert_eq!(t.call("PUT", "/db/e", Some(json!({})), &bob).await.0, 201);
    // members only for everything else
    assert_eq!(
        t.call("POST", "/db/_find", Some(json!({"selector": {}})), &cy).await.0,
        403
    );
    assert_eq!(
        t.call("POST", "/db/_find", Some(json!({"selector": {}})), &bob).await.0,
        200
    );
}

#[tokio::test]
async fn require_valid_user() {
    let couch = Couch::new(Config {
        admins: vec![("adm".into(), "pass".into())],
        require_valid_user: true,
        ..Default::default()
    })
    .unwrap();
    let t = T { app: router(couch) };
    assert_eq!(t.call("GET", "/_uuids", None, &Who::Anon).await.0, 401);
    assert_eq!(t.call("GET", "/_up", None, &Who::Anon).await.0, 200);
    assert_eq!(t.call("GET", "/_uuids", None, &admin()).await.0, 200);
}

/// LoungeDB's access levels (`/{db}/_access`): who reads and who writes, at each level.
#[tokio::test]
async fn access_levels() {
    let t = T::new();
    let anon = Who::Anon;
    t.call("PUT", "/_users", None, &admin()).await;
    for (n, p) in [("ann", "a"), ("bob", "b"), ("cy", "c")] {
        t.call(
            "PUT",
            &format!("/_users/org.couchdb.user:{n}"),
            Some(signup(n, p)),
            &anon,
        )
        .await;
    }
    let (ann, bob, cy) = (user("ann", "a"), user("bob", "b"), user("cy", "c"));
    assert_eq!(t.call("PUT", "/db", None, &admin()).await.0, 201);
    // a new database: admins only, as CouchDB's default_security
    let (st, v) = t.call("GET", "/db/_access", None, &admin()).await;
    assert_eq!((st, v["level"].as_str()), (200, Some("admin_only")));
    let n = std::cell::Cell::new(0);
    // can this request read the database, and write a document to it?
    let can = |who: Who| {
        n.set(n.get() + 1);
        let t = &t;
        let id = format!("d{}", n.get());
        async move {
            let read = t.call("GET", "/db/_all_docs", None, &who).await.0;
            let write = t.call("PUT", &format!("/db/{id}"), Some(json!({"v": 1})), &who).await.0;
            (read, write)
        }
    };
    let set = |body: Value| {
        let t = &t;
        async move { t.call("PUT", "/db/_access", Some(body), &admin()).await }
    };

    // 1. public, read-only: anyone reads, admins (and the listed) write
    let (st, v) = set(json!({"level": "public"})).await;
    assert_eq!((st, v["level"].as_str()), (200, Some("public")), "{v}");
    assert_eq!(can(anon.clone()).await, (200, 401));
    assert_eq!(can(ann.clone()).await, (200, 403));
    assert_eq!(can(admin()).await, (200, 201));
    // ... with listed writers
    set(json!({"level": "public", "write": {"names": ["bob"]}})).await;
    assert_eq!(can(anon.clone()).await, (200, 401));
    assert_eq!(can(ann.clone()).await, (200, 403));
    assert_eq!(can(bob.clone()).await, (200, 201));
    let (_, v) = t.call("GET", "/db/_access", None, &anon).await;
    assert_eq!(v["write"]["names"], json!(["bob"]));
    assert_eq!(v["read"]["public"], json!(true));
    // a reader may not write design documents nor change the level, but may write _local
    // documents (a replicator's checkpoints)
    assert_eq!(t.call("PUT", "/db/_design/x", Some(json!({})), &ann).await.0, 403);
    assert_eq!(
        t.call("PUT", "/db/_access", Some(json!({"level": "open"})), &ann)
            .await
            .0,
        403
    );
    assert_eq!(t.call("PUT", "/db/_local/ck", Some(json!({"a": 1})), &ann).await.0, 201);
    // _bulk_docs: each document refused
    let (st, v) = t
        .call("POST", "/db/_bulk_docs", Some(json!({"docs": [{"_id": "b1"}]})), &ann)
        .await;
    assert_eq!((st, v[0]["error"].as_str()), (201, Some("forbidden")), "{v}");

    // 2. listed readers, admins write
    set(json!({"level": "readers", "read": {"names": ["ann"]}})).await;
    assert_eq!(can(anon.clone()).await, (401, 401));
    assert_eq!(can(ann.clone()).await, (200, 403));
    assert_eq!(can(bob.clone()).await, (403, 403));
    assert_eq!(can(admin()).await, (200, 201));
    // ... with a writer
    set(json!({"level": "readers", "read": {"names": ["ann"]}, "write": {"names": ["cy"]}})).await;
    assert_eq!(can(ann.clone()).await, (200, 403));
    assert_eq!(can(cy.clone()).await, (200, 201));
    assert_eq!(can(bob.clone()).await, (403, 403));

    // 3. members read and write
    let (_, v) = set(json!({"level": "members", "write": {"names": ["ann", "bob"]}})).await;
    assert_eq!(v["read"], v["write"]);
    assert_eq!(can(ann.clone()).await, (200, 201));
    assert_eq!(can(bob.clone()).await, (200, 201));
    assert_eq!(can(cy.clone()).await, (403, 403));
    assert_eq!(can(anon.clone()).await, (401, 401));
    // stored as CouchDB has it
    let (_, sec) = t.call("GET", "/db/_security", None, &admin()).await;
    assert_eq!(sec["members"]["names"], json!(["ann", "bob"]));
    assert!(sec.get("readers").is_none());

    // 4. admins only; a database admin counts
    set(json!({"level": "admin_only", "admins": {"names": ["cy"]}})).await;
    assert_eq!(can(ann.clone()).await, (403, 403));
    assert_eq!(can(anon.clone()).await, (401, 401));
    assert_eq!(can(cy.clone()).await, (200, 201));
    assert_eq!(can(admin()).await, (200, 201));
    // the database admin may change the level
    let (st, v) = t.call("PUT", "/db/_access", Some(json!({"level": "open"})), &cy).await;
    assert_eq!((st, v["level"].as_str()), (200, Some("open")));
    assert_eq!(v["admins"]["names"], json!(["cy"]));
    assert_eq!(can(anon.clone()).await, (200, 201));

    // what a level needs
    for bad in [
        json!({"level": "nope"}),
        json!({}),
        json!({"level": "readers"}),
        json!({"level": "members"}),
        json!({"level": "public", "read": {"names": ["x"]}}),
        json!({"level": "open", "write": {"names": ["x"]}}),
        json!({"level": "members", "write": {"names": [1]}}),
    ] {
        assert_eq!(set(bad.clone()).await.0, 400, "{bad}");
    }
    // "public" belongs to readers only: in admins it makes no one an admin
    let sec = json!({"members": {"names": ["ann"]}, "admins": {"public": true}});
    assert_eq!(t.call("PUT", "/db/_security", Some(sec), &admin()).await.0, 200);
    assert_eq!(can(ann.clone()).await, (200, 201));
    assert_eq!(
        t.call("PUT", "/db/_access", Some(json!({"level": "open"})), &ann)
            .await
            .0,
        403
    );

    // the users database keeps its own rules
    assert_eq!(
        t.call("PUT", "/_users/_access", Some(json!({"level": "open"})), &admin())
            .await
            .0,
        403
    );
    // the list of what a user administers, and the page
    let (st, v) = t.call("GET", "/_access", None, &cy).await;
    assert_eq!(st, 200);
    assert_eq!(v["dbs"].as_array().map(Vec::len), Some(0));
    t.call(
        "PUT",
        "/db/_access",
        Some(json!({"level": "admin_only", "admins": {"names": ["cy"]}})),
        &admin(),
    )
    .await;
    let (_, v) = t.call("GET", "/_access", None, &cy).await;
    assert_eq!(v["dbs"][0]["db"], json!("db"));
    assert_eq!(v["dbs"][0]["level"], json!("admin_only"));
    let (_, v) = t.call("GET", "/_access", None, &admin()).await;
    assert_eq!(v["dbs"].as_array().map(Vec::len), Some(2));
    assert_eq!(t.call("GET", "/_access", None, &anon).await.0, 401);
    let page = Request::builder()
        .uri("/_access")
        .header("accept", "text/html,application/xhtml+xml")
        .body(Body::empty())
        .unwrap();
    let resp = t.app.clone().oneshot(page).await.unwrap();
    assert_eq!(resp.status().as_u16(), 200);
    assert!(resp.headers()["content-type"]
        .to_str()
        .unwrap()
        .starts_with("text/html"));
}
