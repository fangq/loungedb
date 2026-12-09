//! Attachments over HTTP: inline, standalone (with ranges), multipart/related uploads as the
//! replicator sends them, multipart/mixed open_revs as it reads them, and _bulk_get.

use axum::body::Body;
use axum::http::{HeaderMap, Request};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use http_body_util::BodyExt;
use lounge_http::{router, Couch};
use serde_json::{json, Value};
use tower::ServiceExt;

struct T(axum::Router);

impl T {
    async fn new() -> T {
        let t = T(router(Couch::in_memory()));
        t.req("PUT", "/db", &[], Vec::new()).await;
        t
    }

    async fn req(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: Vec<u8>,
    ) -> (u16, HeaderMap, Vec<u8>) {
        let mut b = Request::builder().method(method).uri(path);
        for (k, v) in headers {
            b = b.header(*k, *v);
        }
        let resp = self.0.clone().oneshot(b.body(Body::from(body)).unwrap()).await.unwrap();
        let status = resp.status().as_u16();
        let h = resp.headers().clone();
        (status, h, resp.into_body().collect().await.unwrap().to_bytes().to_vec())
    }

    async fn json(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
        let (s, _, b) = self
            .req(
                method,
                path,
                &[("content-type", "application/json"), ("accept", "application/json")],
                body.map_or(Vec::new(), |v| v.to_string().into_bytes()),
            )
            .await;
        (s, serde_json::from_slice(&b).unwrap_or(Value::Null))
    }
}

fn b64(s: &str) -> String {
    STANDARD.encode(s)
}

#[tokio::test]
async fn inline_and_standalone() {
    let t = T::new().await;
    // stored as they come here (gzip-encoded storage has its own test)
    t.json(
        "PUT",
        "/_node/_local/_config/attachments/compression_level",
        Some(json!("0")),
    )
    .await;
    let (s, v) = t
        .json("PUT", "/db/d", Some(json!({"_attachments":{"foo.txt":{"content_type":"text/plain","data":b64("This is a base64 encoded text")}}})))
        .await;
    assert_eq!(s, 201);
    let rev1 = v["rev"].as_str().unwrap().to_string();
    let (_, d) = t.json("GET", "/db/d", None).await;
    assert_eq!(d["_attachments"]["foo.txt"]["stub"], true);
    assert_eq!(d["_attachments"]["foo.txt"]["length"], 29);
    let (_, d) = t.json("GET", "/db/d?attachments=true", None).await;
    assert_eq!(
        d["_attachments"]["foo.txt"]["data"],
        b64("This is a base64 encoded text")
    );

    // the raw attachment
    let (s, h, body) = t.req("GET", "/db/d/foo.txt", &[], Vec::new()).await;
    assert_eq!(s, 200);
    assert_eq!(body, b"This is a base64 encoded text");
    assert_eq!(h["content-type"], "text/plain");
    assert_eq!(h["content-md5"], "aEI7pOYCRBLTRQvvqYrrJQ==");
    assert_eq!(h["etag"], "\"aEI7pOYCRBLTRQvvqYrrJQ==\"");
    assert_eq!(h["accept-ranges"], "bytes");
    let (s, _, _) = t
        .req(
            "GET",
            "/db/d/foo.txt",
            &[("if-none-match", "\"aEI7pOYCRBLTRQvvqYrrJQ==\"")],
            Vec::new(),
        )
        .await;
    assert_eq!(s, 304);
    // ranges
    let (s, h, body) = t
        .req("GET", "/db/d/foo.txt", &[("range", "bytes=5-6")], Vec::new())
        .await;
    assert_eq!((s, body.as_slice()), (206, &b"is"[..]));
    assert_eq!(h["content-range"], "bytes 5-6/29");
    assert_eq!(
        t.req("GET", "/db/d/foo.txt", &[("range", "bytes=-4")], Vec::new())
            .await
            .2,
        b"text"
    );
    assert_eq!(
        t.req("GET", "/db/d/foo.txt", &[("range", "bytes=25-")], Vec::new())
            .await
            .2,
        b"text"
    );
    assert_eq!(
        t.req("GET", "/db/d/foo.txt", &[("range", "bytes=40-50")], Vec::new())
            .await
            .0,
        416
    );
    assert_eq!(t.req("GET", "/db/d/nope.txt", &[], Vec::new()).await.0, 404);

    // PUT one more (needs the rev), with a slash in its name
    let (s, _, _) = t
        .req("PUT", "/db/d/dir/b.bin", &[("content-type", "x/y")], vec![1, 2, 3])
        .await;
    assert_eq!(s, 409, "an existing document needs a rev");
    let (s, _, body) = t
        .req(
            "PUT",
            &format!("/db/d/dir/b.bin?rev={rev1}"),
            &[("content-type", "x/y")],
            vec![1, 2, 3],
        )
        .await;
    assert_eq!(s, 201);
    let rev2 = serde_json::from_slice::<Value>(&body).unwrap()["rev"]
        .as_str()
        .unwrap()
        .to_string();
    let (_, d) = t.json("GET", "/db/d", None).await;
    assert_eq!(d["_attachments"]["dir/b.bin"]["revpos"], 2);
    assert_eq!(d["_attachments"]["foo.txt"]["revpos"], 1);
    assert_eq!(t.req("GET", "/db/d/dir/b.bin", &[], Vec::new()).await.2, vec![1, 2, 3]);
    // the old revision's attachment, by rev
    assert_eq!(
        t.req("GET", &format!("/db/d/dir/b.bin?rev={rev1}"), &[], Vec::new())
            .await
            .0,
        404
    );
    // DELETE it
    let (s, v) = t.json("DELETE", &format!("/db/d/foo.txt?rev={rev2}"), None).await;
    assert_eq!(s, 200);
    assert!(v["rev"].as_str().unwrap().starts_with("3-"));
    assert_eq!(t.req("GET", "/db/d/foo.txt", &[], Vec::new()).await.0, 404);
    // a new document from a standalone PUT, and one on a design document
    let (s, _, _) = t
        .req(
            "PUT",
            "/db/fresh/a.txt",
            &[("content-type", "text/plain")],
            b"new".to_vec(),
        )
        .await;
    assert_eq!(s, 201);
    assert_eq!(t.req("GET", "/db/fresh/a.txt", &[], Vec::new()).await.2, b"new");
    assert_eq!(
        t.req("PUT", "/db/_design/app/logo.png", &[], b"png".to_vec()).await.0,
        201
    );
    assert_eq!(
        t.req("GET", "/db/_design/app/logo.png", &[], Vec::new()).await.2,
        b"png"
    );
}

/// A body as couch_doc:doc_to_multi_part_stream writes it.
fn related(json: &Value, atts: &[(&str, &[u8])]) -> (String, Vec<u8>) {
    let mut body = format!("--bnd\r\nContent-Type: application/json\r\n\r\n{json}\r\n--bnd").into_bytes();
    for (name, data) in atts {
        body.extend_from_slice(
            format!("\r\nContent-Disposition: attachment; filename=\"{name}\"\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\n\r\n", data.len())
                .as_bytes(),
        );
        body.extend_from_slice(data);
        body.extend_from_slice(b"\r\n--bnd");
    }
    body.extend_from_slice(b"--");
    ("multipart/related; boundary=\"bnd\"".into(), body)
}

fn parts(boundary: &str, body: &[u8]) -> Vec<(String, Vec<u8>)> {
    // a small independent reader, so the server's own parser is not what checks it
    let delim = format!("\r\n--{boundary}");
    let text = body;
    let start = format!("--{boundary}").len();
    let mut out = Vec::new();
    let mut rest = &text[start..];
    while !rest.starts_with(b"--") {
        let hdr_end = rest.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let headers = String::from_utf8(rest[2..hdr_end].to_vec()).unwrap();
        let ct = headers
            .lines()
            .find_map(|l| l.strip_prefix("Content-Type: "))
            .unwrap_or_default()
            .to_string();
        let data_start = hdr_end + 4;
        let end = rest[data_start..]
            .windows(delim.len())
            .position(|w| w == delim.as_bytes())
            .unwrap()
            + data_start;
        out.push((ct, rest[data_start..end].to_vec()));
        rest = &rest[end + delim.len()..];
    }
    out
}

fn boundary_of(ct: &str) -> String {
    ct.split("boundary=").nth(1).unwrap().trim_matches('"').to_string()
}

#[tokio::test]
async fn multipart_like_the_replicator() {
    let t = T::new().await;
    // push: PUT ?new_edits=false as multipart/related, data following
    let doc = json!({"_id":"d","_revisions":{"start":2,"ids":["b","a"]},"v":1,"_attachments":{
        "one":{"content_type":"text/plain","revpos":1,"digest":"md5-AAAAAAAAAAAAAAAAAAAAAA==","length":3,"follows":true},
        "two":{"content_type":"image/png","revpos":2,"length":4,"follows":true}}});
    let (ct, body) = related(&doc, &[("two", b"\x89PNG"), ("one", b"abc")]);
    let (s, _, b) = t
        .req("PUT", "/db/d?new_edits=false", &[("content-type", &ct)], body)
        .await;
    assert_eq!(s, 201, "{}", String::from_utf8_lossy(&b));
    assert_eq!(
        t.req("GET", "/db/d/one", &[], Vec::new()).await.2,
        b"abc",
        "parts match by filename"
    );
    assert_eq!(t.req("GET", "/db/d/two", &[], Vec::new()).await.2, b"\x89PNG");
    let (_, d) = t.json("GET", "/db/d", None).await;
    assert_eq!(
        d["_attachments"]["one"]["digest"], "md5-AAAAAAAAAAAAAAAAAAAAAA==",
        "digests are kept"
    );

    // pull: open_revs as multipart/mixed, atts_since sending only the newer data
    let path = "/db/d?revs=true&open_revs=%5B%222-b%22,%229-zz%22%5D&latest=true&atts_since=%5B%221-a%22%5D";
    let (s, h, body) = t.req("GET", path, &[("accept", "multipart/mixed")], Vec::new()).await;
    assert_eq!(s, 200);
    let outer = boundary_of(h["content-type"].to_str().unwrap());
    let ps = parts(&outer, &body);
    assert_eq!(ps.len(), 2);
    assert!(ps[0].0.starts_with("multipart/related"), "{}", ps[0].0);
    let inner = parts(&boundary_of(&ps[0].0), &ps[0].1);
    let json: Value = serde_json::from_slice(&inner[0].1).unwrap();
    assert_eq!(json["_revisions"]["ids"], json!(["b", "a"]));
    assert_eq!(json["_attachments"]["one"]["stub"], true, "unchanged since 1-a");
    assert_eq!(json["_attachments"]["two"]["follows"], true);
    assert_eq!(inner.len(), 2);
    assert_eq!(inner[1].1, b"\x89PNG");
    assert_eq!(ps[1].0, "application/json; error=\"true\"");
    assert_eq!(
        serde_json::from_slice::<Value>(&ps[1].1).unwrap(),
        json!({"missing":"9-zz"})
    );

    // a revision without attachment data to send is a plain JSON part
    let (_, h, body) = t
        .req(
            "GET",
            "/db/d?open_revs=%5B%222-b%22%5D&atts_since=%5B%222-b%22%5D",
            &[("accept", "multipart/mixed")],
            Vec::new(),
        )
        .await;
    let ps = parts(&boundary_of(h["content-type"].to_str().unwrap()), &body);
    assert_eq!(ps[0].0, "application/json");

    // a single document as multipart/related
    let (_, h, body) = t
        .req(
            "GET",
            "/db/d?attachments=true",
            &[("accept", "multipart/related")],
            Vec::new(),
        )
        .await;
    let inner = parts(&boundary_of(h["content-type"].to_str().unwrap()), &body);
    assert_eq!(inner.len(), 3);

    // a part for no attachment, and a follows without data
    let (ct, body) = related(
        &json!({"_attachments":{"x":{"follows":true,"length":1}}}),
        &[("y", b"1")],
    );
    assert_eq!(t.req("PUT", "/db/e", &[("content-type", &ct)], body).await.0, 400);
    let (ct, body) = related(&json!({"_attachments":{"x":{"follows":true,"length":1}}}), &[]);
    assert_eq!(t.req("PUT", "/db/e", &[("content-type", &ct)], body).await.0, 400);
}

#[tokio::test]
async fn bulk_get_and_stubs() {
    let t = T::new().await;
    let (_, v) = t
        .json("PUT", "/db/d", Some(json!({"_attachments":{"a":{"data":b64("A")}}})))
        .await;
    let r1 = v["rev"].as_str().unwrap().to_string();
    let (_, v) = t
        .json(
            "PUT",
            "/db/d",
            Some(json!({"_rev":r1,"_attachments":{"a":{"stub":true},"b":{"data":b64("B")}}})),
        )
        .await;
    let r2 = v["rev"].as_str().unwrap().to_string();
    let (_, v) = t
        .json(
            "POST",
            "/db/_bulk_get?attachments=true",
            Some(json!({"docs":[{"id":"d","rev":r2,"atts_since":[r1]}]})),
        )
        .await;
    let d = &v["results"][0]["docs"][0]["ok"];
    assert_eq!(d["_attachments"]["a"]["stub"], true);
    assert_eq!(d["_attachments"]["b"]["data"], b64("B"));
    // a missing stub is 412
    let (s, v) = t
        .json(
            "PUT",
            "/db/d",
            Some(json!({"_rev":r2,"_attachments":{"zz":{"stub":true}}})),
        )
        .await;
    assert_eq!((s, v["error"].as_str()), (412, Some("missing_stub")));
}

#[tokio::test]
async fn gzip_encoded_attachments() {
    let t = T::new().await;
    let text = "a line of text that compresses well\n".repeat(50);
    let (s, _) = t
        .json(
            "PUT",
            "/db/d",
            Some(json!({"_attachments":{"t.txt":{"content_type":"text/plain","data":b64(&text)}}})),
        )
        .await;
    assert_eq!(s, 201);
    // stubs say nothing of the encoding unless asked
    let (_, d) = t.json("GET", "/db/d", None).await;
    assert!(d["_attachments"]["t.txt"].get("encoding").is_none());
    assert_eq!(d["_attachments"]["t.txt"]["length"], text.len());
    let (_, d) = t.json("GET", "/db/d?att_encoding_info=true", None).await;
    let enc_len = d["_attachments"]["t.txt"]["encoded_length"].as_u64().unwrap();
    assert_eq!(d["_attachments"]["t.txt"]["encoding"], "gzip");
    assert!(enc_len < text.len() as u64);
    // decoded for a client that does not take gzip, as stored for one that does
    let (s, h, body) = t.req("GET", "/db/d/t.txt", &[], Vec::new()).await;
    assert_eq!((s, body), (200, text.as_bytes().to_vec()));
    assert!(h.get("content-encoding").is_none());
    let (_, h, body) = t
        .req(
            "GET",
            "/db/d/t.txt",
            &[("accept-encoding", "deflate, gzip;q=0.8")],
            Vec::new(),
        )
        .await;
    assert_eq!(h["content-encoding"], "gzip");
    assert_eq!(body.len() as u64, enc_len);
    let mut plain = String::new();
    std::io::Read::read_to_string(&mut flate2::read::GzDecoder::new(&body[..]), &mut plain).unwrap();
    assert_eq!(plain, text);
    let (_, h, _) = t
        .req("GET", "/db/d/t.txt", &[("accept-encoding", "gzip;q=0")], Vec::new())
        .await;
    assert!(h.get("content-encoding").is_none());
    // ranges are of the decoded data
    let (s, _, body) = t
        .req(
            "GET",
            "/db/d/t.txt",
            &[("range", "bytes=2-5"), ("accept-encoding", "gzip")],
            Vec::new(),
        )
        .await;
    assert_eq!((s, body), (206, b"line".to_vec()));
    // _changes, views and _bulk_get tell the encoding with att_encoding_info
    let (_, c) = t
        .json("GET", "/db/_changes?include_docs=true&att_encoding_info=true", None)
        .await;
    assert_eq!(c["results"][0]["doc"]["_attachments"]["t.txt"]["encoding"], "gzip");
    let (_, c) = t
        .json("GET", "/db/_changes?include_docs=true&attachments=true", None)
        .await;
    assert_eq!(c["results"][0]["doc"]["_attachments"]["t.txt"]["data"], b64(&text));
    t.json(
        "PUT",
        "/db/_design/v",
        Some(json!({"views":{"all":{"map":"function(d){emit(d._id)}"}}})),
    )
    .await;
    let (_, v) = t
        .json(
            "GET",
            "/db/_design/v/_view/all?include_docs=true&att_encoding_info=true&key=%22d%22",
            None,
        )
        .await;
    assert_eq!(v["rows"][0]["doc"]["_attachments"]["t.txt"]["encoding"], "gzip");
    let (_, b) = t
        .json(
            "POST",
            "/db/_bulk_get?att_encoding_info=true",
            Some(json!({"docs":[{"id":"d"}]})),
        )
        .await;
    assert_eq!(
        b["results"][0]["docs"][0]["ok"]["_attachments"]["t.txt"]["encoding"],
        "gzip"
    );
    // a standalone PUT with Content-Encoding: gzip is stored as sent
    let mut z = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    std::io::Write::write_all(&mut z, b"zipped").unwrap();
    let z = z.finish().unwrap();
    let (s, _, _) = t
        .req(
            "PUT",
            "/db/e/z.txt",
            &[("content-type", "text/plain"), ("content-encoding", "gzip")],
            z.clone(),
        )
        .await;
    assert_eq!(s, 201);
    let (_, _, body) = t.req("GET", "/db/e/z.txt", &[], Vec::new()).await;
    assert_eq!(body, b"zipped");
    let (_, _, body) = t
        .req("GET", "/db/e/z.txt", &[("accept-encoding", "gzip")], Vec::new())
        .await;
    assert_eq!(body, z);
    // open_revs as multipart always sends it encoded, and says so (as chttpd_db does)
    let (_, h, body) = t
        .req(
            "GET",
            "/db/d?open_revs=all&attachments=true",
            &[("accept", "multipart/mixed")],
            Vec::new(),
        )
        .await;
    assert!(h["content-type"].to_str().unwrap().starts_with("multipart/mixed"));
    let out = String::from_utf8_lossy(&body);
    assert!(
        body.len() < text.len() && out.contains("\"encoding\":\"gzip\""),
        "{out}"
    );
}
