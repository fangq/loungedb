//! The request-line rewriter (raw `"` in targets) on arbitrary bytes read in arbitrary
//! pieces: it never panics, never loses or invents bytes outside request targets, and reads
//! the same however the input is split.
#![no_main]

use std::pin::Pin;
use std::task::{Context, Poll};

use libfuzzer_sys::fuzz_target;
use lounge_http::lenient::LenientIo;
use tokio::io::{AsyncRead, ReadBuf};

/// Gives its bytes in pieces of the sizes given.
struct Pieces {
    data: Vec<u8>,
    at: usize,
    sizes: Vec<usize>,
    n: usize,
}

impl AsyncRead for Pieces {
    fn poll_read(mut self: Pin<&mut Self>, _: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let size = self.sizes.get(self.n).copied().unwrap_or(4096).max(1);
        self.n += 1;
        let end = (self.at + size).min(self.data.len()).min(self.at + buf.remaining());
        let at = self.at;
        buf.put_slice(&self.data[at..end]);
        self.at = end;
        Poll::Ready(Ok(()))
    }
}

fn read_all(data: &[u8], sizes: Vec<usize>) -> Vec<u8> {
    let mut io = LenientIo::new(Pieces { data: data.to_vec(), at: 0, sizes, n: 0 });
    let waker = std::task::Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut out = Vec::new();
    loop {
        let mut buf = [0u8; 97];
        let mut rb = ReadBuf::new(&mut buf);
        match Pin::new(&mut io).poll_read(&mut cx, &mut rb) {
            Poll::Ready(Ok(())) if rb.filled().is_empty() => return out,
            Poll::Ready(Ok(())) => out.extend_from_slice(rb.filled()),
            other => panic!("unexpected {other:?}"),
        }
    }
}

fuzz_target!(|data: &[u8]| {
    let (sizes, body) = data.split_at(data.len().min(8));
    let whole = read_all(body, Vec::new());
    let pieces = read_all(body, sizes.iter().map(|&s| s as usize % 17 + 1).collect());
    assert_eq!(whole, pieces, "the output depends on how the input is split");
    // only %XX encodings are added: removing them gives the input back
    let mut plain = Vec::with_capacity(whole.len());
    let mut i = 0;
    while i < whole.len() {
        match (&whole[i..]).get(..3) {
            Some(b"%22") => { plain.push(b'"'); i += 3 }
            Some(b"%3C") => { plain.push(b'<'); i += 3 }
            Some(b"%3E") => { plain.push(b'>'); i += 3 }
            Some(b"%60") => { plain.push(b'`'); i += 3 }
            _ => { plain.push(whole[i]); i += 1 }
        }
    }
    let mut orig = Vec::with_capacity(body.len());
    let mut i = 0;
    while i < body.len() {
        match (&body[i..]).get(..3) {
            Some(b"%22") => { orig.push(b'"'); i += 3 }
            Some(b"%3C") => { orig.push(b'<'); i += 3 }
            Some(b"%3E") => { orig.push(b'>'); i += 3 }
            Some(b"%60") => { orig.push(b'`'); i += 3 }
            _ => { orig.push(body[i]); i += 1 }
        }
    }
    assert_eq!(plain, orig, "bytes other than the encoded ones changed");
});
