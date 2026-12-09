//! Request targets as mochiweb takes them: `GET /db/_all_docs?key="a"` with raw `"` (and
//! `<`, `>`, `` ` ``), which CouchDB's documentation and curl users write, but which the `http`
//! crate refuses with a 400. [`LenientListener`] wraps a listener; on each connection the bytes
//! of a request line's target that `http` does not accept are percent-encoded before hyper
//! parses them (the decoded path and query are the same).
//!
//! The wrapper follows the requests of a connection by their headers: a body with a
//! `Content-Length` is passed over, and after a chunked body the rest of the connection is
//! passed through unchanged.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use axum::serve::Listener;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// A listener whose connections have lenient request lines.
pub struct LenientListener<L>(pub L);

impl<L: Listener> Listener for LenientListener<L> {
    type Io = LenientIo<L::Io>;
    type Addr = L::Addr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let (io, addr) = self.0.accept().await;
        (LenientIo::new(io), addr)
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.0.local_addr()
    }
}

/// Longest header line looked at (longer ones pass through, unread).
const MAX_LINE: usize = 16 * 1024;

#[derive(Debug, PartialEq)]
enum State {
    /// The request line: 0 the method, 1 the target, 2 the version.
    Line(u8),
    /// Header lines.
    Headers,
    /// So many body bytes left.
    Body(u64),
    /// Unchanged from here on.
    Through,
}

/// A connection whose request targets are made acceptable to hyper.
pub struct LenientIo<S> {
    inner: S,
    state: State,
    /// The header line being read.
    line: Vec<u8>,
    content_length: u64,
    chunked: bool,
    /// Rewritten bytes not handed out yet.
    out: Vec<u8>,
    out_pos: usize,
}

fn needs_encoding(b: u8) -> bool {
    matches!(b, b'"' | b'<' | b'>' | b'`')
}

impl<S> LenientIo<S> {
    pub fn new(inner: S) -> Self {
        LenientIo {
            inner,
            state: State::Line(0),
            line: Vec::new(),
            content_length: 0,
            chunked: false,
            out: Vec::new(),
            out_pos: 0,
        }
    }

    fn end_of_header_line(&mut self) {
        let line = std::mem::take(&mut self.line);
        let line = line.strip_suffix(b"\r").unwrap_or(&line);
        if line.is_empty() {
            self.state = if self.chunked {
                State::Through
            } else if self.content_length > 0 {
                State::Body(self.content_length)
            } else {
                State::Line(0)
            };
            self.content_length = 0;
            self.chunked = false;
            return;
        }
        let Some(colon) = line.iter().position(|&b| b == b':') else {
            return;
        };
        let (name, value) = (&line[..colon], &line[colon + 1..]);
        let value = String::from_utf8_lossy(value);
        let value = value.trim();
        if name.eq_ignore_ascii_case(b"content-length") {
            match value.parse() {
                Ok(n) => self.content_length = n,
                Err(_) => self.state = State::Through,
            }
        } else if name.eq_ignore_ascii_case(b"transfer-encoding") {
            self.chunked = true;
        }
    }

    /// Rewrites freshly read bytes into `out`.
    fn feed(&mut self, data: &[u8]) {
        let mut i = 0;
        while i < data.len() {
            match self.state {
                State::Through => {
                    self.out.extend_from_slice(&data[i..]);
                    return;
                }
                State::Body(n) => {
                    let take = (n.min((data.len() - i) as u64)) as usize;
                    self.out.extend_from_slice(&data[i..i + take]);
                    i += take;
                    self.state = if n - take as u64 == 0 {
                        State::Line(0)
                    } else {
                        State::Body(n - take as u64)
                    };
                }
                State::Line(phase) => {
                    let b = data[i];
                    i += 1;
                    match (phase, b) {
                        (_, b'\n') if phase < 2 => self.out.push(b), // blank lines before a request
                        (2, b'\n') => {
                            self.out.push(b);
                            self.state = State::Headers;
                        }
                        (0 | 1, b' ') => {
                            self.out.push(b);
                            self.state = State::Line(phase + 1);
                        }
                        (1, b) if needs_encoding(b) => self.out.extend_from_slice(format!("%{b:02X}").as_bytes()),
                        _ => self.out.push(b),
                    }
                }
                State::Headers => {
                    let b = data[i];
                    i += 1;
                    self.out.push(b);
                    if b == b'\n' {
                        self.end_of_header_line();
                    } else if self.line.len() < MAX_LINE {
                        self.line.push(b);
                    } else {
                        self.state = State::Through;
                    }
                }
            }
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for LenientIo<S> {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            if this.out_pos < this.out.len() {
                let n = (this.out.len() - this.out_pos).min(buf.remaining());
                buf.put_slice(&this.out[this.out_pos..this.out_pos + n]);
                this.out_pos += n;
                if this.out_pos == this.out.len() {
                    this.out.clear();
                    this.out_pos = 0;
                }
                return Poll::Ready(Ok(()));
            }
            if this.state == State::Through {
                return Pin::new(&mut this.inner).poll_read(cx, buf);
            }
            let mut tmp = [0u8; 8192];
            let mut rb = ReadBuf::new(&mut tmp);
            match Pin::new(&mut this.inner).poll_read(cx, &mut rb) {
                Poll::Ready(Ok(())) => {
                    let filled = rb.filled();
                    if filled.is_empty() {
                        return Poll::Ready(Ok(())); // end of stream
                    }
                    let data = filled.to_vec();
                    this.feed(&data);
                }
                other => return other,
            }
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for LenientIo<S> {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rewrite(chunks: &[&[u8]]) -> Vec<u8> {
        let mut io = LenientIo::new(());
        for c in chunks {
            io.feed(c);
        }
        io.out
    }

    #[test]
    fn encodes_quotes_in_targets_only() {
        let req = b"GET /db/_all_docs?key=\"a\" HTTP/1.1\r\nX-Q: \"v\"\r\n\r\n";
        assert_eq!(
            rewrite(&[req]),
            b"GET /db/_all_docs?key=%22a%22 HTTP/1.1\r\nX-Q: \"v\"\r\n\r\n".to_vec()
        );
    }

    #[test]
    fn follows_bodies_and_split_reads() {
        let a = b"PUT /d/x HTTP/1.1\r\nContent-Length: 9\r\n\r\n{\"a\":\"<\"}";
        let b = b"GET /d/_all_docs?k=\"<\" HTTP/1.1\r\n\r\n";
        let all = [a.as_slice(), b.as_slice()].concat();
        let want = [
            a.as_slice(),
            b"GET /d/_all_docs?k=%22%3C%22 HTTP/1.1\r\n\r\n".as_slice(),
        ]
        .concat();
        // one byte at a time, as a slow client sends them
        let bytes: Vec<&[u8]> = all.chunks(1).collect();
        assert_eq!(rewrite(&bytes), want);
        assert_eq!(rewrite(&[&all]), want);
    }

    #[test]
    fn chunked_bodies_end_the_rewriting() {
        let req = b"POST /d HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3\r\n\"\"\"\r\n0\r\n\r\nGET /?k=\" HTTP/1.1\r\n\r\n";
        assert_eq!(rewrite(&[req]), req.to_vec());
    }

    #[test]
    fn bad_lengths_and_long_lines_pass_through() {
        let req = b"PUT /d HTTP/1.1\r\nContent-Length: x\r\n\r\nGET /?k=\" HTTP/1.1\r\n\r\n";
        assert_eq!(rewrite(&[req]), req.to_vec());
        let mut long = b"GET / HTTP/1.1\r\nX: ".to_vec();
        long.extend(std::iter::repeat_n(b'a', MAX_LINE + 10));
        long.extend_from_slice(b"\r\n\r\nGET /?k=\" HTTP/1.1\r\n\r\n");
        assert_eq!(rewrite(&[&long]), long);
    }

    #[test]
    fn blank_lines_before_a_request() {
        assert_eq!(
            rewrite(&[b"\r\nGET /?k=\"\" HTTP/1.1\r\n\r\n"]),
            b"\r\nGET /?k=%22%22 HTTP/1.1\r\n\r\n".to_vec()
        );
    }
}
