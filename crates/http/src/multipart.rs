//! MIME multipart bodies as CouchDB reads and writes them (`couch_httpd_multipart`): a
//! document and its attachments in `multipart/related`, several revisions in
//! `multipart/mixed`.

use memchr::memmem;

use crate::util::ApiError;

/// One part of a multipart body.
#[derive(Debug, Clone, PartialEq)]
pub struct Part<'a> {
    /// Header names lowercased.
    pub headers: Vec<(String, String)>,
    pub body: &'a [u8],
}

impl Part<'_> {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
    }

    /// The `name` of a `Content-Disposition: form-data` header.
    pub fn form_name(&self) -> Option<String> {
        let cd = self.header("content-disposition")?;
        cd.split(';')
            .map(str::trim)
            .find_map(|p| p.strip_prefix("name=").map(|v| v.trim_matches('"').to_string()))
    }

    /// The `filename` of a `Content-Disposition` header.
    pub fn filename(&self) -> Option<String> {
        let cd = self.header("content-disposition")?;
        let i = cd.find("filename=")?;
        let v = cd[i + 9..].trim();
        Some(match v.strip_prefix('"') {
            Some(q) => q.split('"').next().unwrap_or_default().to_string(),
            None => v.split(';').next().unwrap_or_default().trim().to_string(),
        })
    }
}

/// The value of a `boundary` parameter of a Content-Type.
pub fn boundary(content_type: &str) -> Option<String> {
    content_type.split(';').skip(1).find_map(|p| {
        let (k, v) = p.split_once('=')?;
        (k.trim().eq_ignore_ascii_case("boundary")).then(|| v.trim().trim_matches('"').to_string())
    })
}

/// Whether a Content-Type (or Accept) value names this media type.
pub fn is_type(content_type: &str, media: &str) -> bool {
    content_type.split(',').any(|t| {
        t.split(';')
            .next()
            .unwrap_or_default()
            .trim()
            .eq_ignore_ascii_case(media)
    })
}

fn bad(msg: &str) -> ApiError {
    ApiError::bad_request(format!("invalid multipart body: {msg}"))
}

/// Splits a multipart body into its parts.
pub fn parse<'a>(body: &'a [u8], boundary: &str) -> Result<Vec<Part<'a>>, ApiError> {
    let delim = format!("--{boundary}");
    let next_delim = format!("\r\n--{boundary}");
    let first = memmem::find(body, delim.as_bytes()).ok_or_else(|| bad("no boundary"))?;
    let mut at = first + delim.len();
    let finder = memmem::Finder::new(next_delim.as_bytes());
    let mut parts = Vec::new();
    loop {
        if body[at..].starts_with(b"--") {
            return Ok(parts);
        }
        // the rest of the boundary line
        let eol = memmem::find(&body[at..], b"\r\n").ok_or_else(|| bad("unterminated boundary line"))?;
        at += eol + 2;
        // headers, up to an empty line
        let mut headers = Vec::new();
        loop {
            let eol = memmem::find(&body[at..], b"\r\n").ok_or_else(|| bad("unterminated headers"))?;
            let line = &body[at..at + eol];
            at += eol + 2;
            if line.is_empty() {
                break;
            }
            let line = std::str::from_utf8(line).map_err(|_| bad("headers are not UTF-8"))?;
            let (k, v) = line.split_once(':').ok_or_else(|| bad("a header without a colon"))?;
            headers.push((k.trim().to_ascii_lowercase(), v.trim().to_string()));
        }
        let end = finder.find(&body[at..]).ok_or_else(|| bad("no closing boundary"))?;
        parts.push(Part {
            headers,
            body: &body[at..at + end],
        });
        at += end + next_delim.len();
        if at > body.len() {
            return Err(bad("truncated"));
        }
    }
}

/// An attachment to send after a document.
pub struct OutAtt<'a> {
    pub name: &'a str,
    pub content_type: &'a str,
    pub data: &'a [u8],
}

/// A document and the data of its following attachments as `multipart/related`
/// (`encode_multipart_stream/5`). Returns the Content-Type and the body; with no attachment
/// to send, just the JSON.
pub fn related(boundary: &str, json: &[u8], atts: &[OutAtt]) -> (String, Vec<u8>) {
    if atts.is_empty() {
        return ("application/json".into(), json.to_vec());
    }
    let mut out = Vec::with_capacity(json.len() + atts.iter().map(|a| a.data.len() + 200).sum::<usize>());
    out.extend_from_slice(format!("--{boundary}\r\nContent-Type: application/json\r\n\r\n").as_bytes());
    out.extend_from_slice(json);
    out.extend_from_slice(format!("\r\n--{boundary}").as_bytes());
    for a in atts {
        out.extend_from_slice(
            format!(
                "\r\nContent-Disposition: attachment; filename=\"{}\"\r\nContent-Type: {}\r\nContent-Length: {}\r\n\r\n",
                a.name,
                a.content_type,
                a.data.len()
            )
            .as_bytes(),
        );
        out.extend_from_slice(a.data);
        out.extend_from_slice(format!("\r\n--{boundary}").as_bytes());
    }
    out.extend_from_slice(b"--");
    (format!("multipart/related; boundary=\"{boundary}\""), out)
}

/// Parts (each a Content-Type and a body) as `multipart/mixed` (`send_docs_multipart/3`).
pub fn mixed(boundary: &str, parts: &[(String, Vec<u8>)]) -> Vec<u8> {
    let mut out = format!("--{boundary}").into_bytes();
    for (ct, body) in parts {
        out.extend_from_slice(format!("\r\nContent-Type: {ct}\r\n\r\n").as_bytes());
        out.extend_from_slice(body);
        out.extend_from_slice(format!("\r\n--{boundary}").as_bytes());
    }
    out.extend_from_slice(b"--");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn related_round_trip() {
        let atts = [
            OutAtt {
                name: "a.txt",
                content_type: "text/plain",
                data: b"hello\r\n--almost",
            },
            OutAtt {
                name: "b",
                content_type: "application/octet-stream",
                data: &[0, 1, 2, 255],
            },
        ];
        let (ct, body) = related("xyz", br#"{"_id":"d"}"#, &atts);
        assert_eq!(boundary(&ct).as_deref(), Some("xyz"));
        assert!(is_type(&ct, "multipart/related"));
        let parts = parse(&body, "xyz").unwrap();
        assert_eq!(parts.len(), 3);
        assert_eq!(parts[0].header("content-type"), Some("application/json"));
        assert_eq!(parts[0].body, br#"{"_id":"d"}"#);
        assert_eq!(parts[1].filename().as_deref(), Some("a.txt"));
        assert_eq!(parts[1].body, b"hello\r\n--almost");
        assert_eq!(parts[2].body, &[0, 1, 2, 255]);
        // no attachments: plain JSON
        assert_eq!(related("x", b"{}", &[]), ("application/json".into(), b"{}".to_vec()));
    }

    #[test]
    fn mixed_and_nested() {
        let (ct, inner) = related(
            "in",
            b"{}",
            &[OutAtt {
                name: "n",
                content_type: "t/p",
                data: b"data",
            }],
        );
        let body = mixed(
            "out",
            &[(ct.clone(), inner), ("application/json".into(), br#"{"x":1}"#.to_vec())],
        );
        let parts = parse(&body, "out").unwrap();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].header("content-type"), Some(ct.as_str()));
        let inner = parse(parts[0].body, &boundary(&ct).unwrap()).unwrap();
        assert_eq!(inner[1].body, b"data");
        assert_eq!(parts[1].body, br#"{"x":1}"#);
    }

    #[test]
    fn what_clients_send() {
        // a preamble, a boundary line with trailing spaces, headers in any case, no headers
        let body =
            b"preamble\r\n--b  \r\nCONTENT-TYPE: application/json\r\n\r\n{}\r\n--b\r\n\r\nraw\r\n--b--\r\nepilogue";
        let parts = parse(body, "b").unwrap();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].header("content-type"), Some("application/json"));
        assert!(parts[1].headers.is_empty());
        assert_eq!(parts[1].body, b"raw");
        assert_eq!(
            boundary("multipart/related; boundary=\"abc def\"").as_deref(),
            Some("abc def")
        );
        assert_eq!(boundary("multipart/related;boundary=abc").as_deref(), Some("abc"));
        assert!(parse(b"--b\r\n\r\nno end", "b").is_err());
        assert!(parse(b"nothing", "b").is_err());
        assert!(is_type("application/json, multipart/mixed;q=0.9", "multipart/mixed"));
    }
}
