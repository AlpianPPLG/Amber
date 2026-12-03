//! Async I/O traits and helpers.
//!
//! # Why not `futures-io`?
//!
//! `futures-io` is a fine crate, but its traits are the only reason a runtime
//! needs it, and pulling it in puts a second `std::io` abstraction in the
//! dependency graph. Ember defines the two traits it needs (a few dozen lines)
//! and stays dependency-free apart from `libc` and `crossbeam-deque`.
//!
//! # Why `poll_*` and not `async fn`?
//!
//! The traits use the poll-style shape (`Pin<&mut Self>`, `&mut Context`) for
//! two reasons:
//!
//! * `async fn` in traits either boxes or needs `impl Trait`-in-trait support,
//!   costing an allocation per call.
//! * The runtime's own types implement the methods directly, so a combinator can
//!   poll two I/O operations inside a single `poll` — essential for
//!   `select!`-style code.
//!
//! Blanket helpers (`read_exact`, `write_all`, `read_to_end`) live in [`ext`] as
//! free functions, keeping the traits minimal and object-safe.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Asynchronous byte-oriented reading.
pub trait AsyncRead {
    /// Attempts to read into `buf`.
    ///
    /// Returns `Poll::Ready(Ok(0))` at end of stream. Implementations must not
    /// return `Poll::Pending` without arranging for the current waker to be
    /// woken once progress is possible.
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>>;
}

/// Asynchronous byte-oriented writing.
pub trait AsyncWrite {
    /// Attempts to write `buf`, returning the number of bytes accepted.
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>>;

    /// Flushes any buffered data.
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>>;

    /// Signals end of stream to the peer.
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>>;
}

impl<T: AsyncRead + Unpin + ?Sized> AsyncRead for &mut T {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut **self).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin + ?Sized> AsyncWrite for &mut T {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut **self).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut **self).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut **self).poll_shutdown(cx)
    }
}

impl AsyncRead for Box<dyn AsyncRead + Send + Unpin> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut **self).poll_read(cx, buf)
    }
}

/// In-memory readers, useful in tests and examples.
pub mod buf {
    use super::AsyncRead;
    use std::io;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    /// A reader over a borrowed byte slice.
    #[derive(Debug)]
    pub struct Reader<'a> {
        bytes: &'a [u8],
    }

    impl<'a> Reader<'a> {
        /// Wraps `bytes`.
        pub fn new(bytes: &'a [u8]) -> Self {
            Self { bytes }
        }

        /// Bytes that have not been read yet.
        pub fn remaining(&self) -> usize {
            self.bytes.len()
        }
    }

    impl AsyncRead for Reader<'_> {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            let n = buf.len().min(self.bytes.len());
            buf[..n].copy_from_slice(&self.bytes[..n]);
            self.bytes = &self.bytes[n..];
            Poll::Ready(Ok(n))
        }
    }
}

/// Convenience combinators as free functions.
pub mod ext {
    use super::{AsyncRead, AsyncWrite};
    use std::io;
    use std::pin::Pin;
    use std::task::Context;

    /// Fills `buf` completely or returns `UnexpectedEof`.
    pub async fn read_exact<R>(reader: &mut R, buf: &mut [u8]) -> io::Result<()>
    where
        R: AsyncRead + Unpin,
    {
        let mut filled = 0;
        while filled < buf.len() {
            let n = std::future::poll_fn(|cx: &mut Context<'_>| {
                Pin::new(&mut *reader).poll_read(cx, &mut buf[filled..])
            })
            .await?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed before all bytes were read",
                ));
            }
            filled += n;
        }
        Ok(())
    }

    /// Writes all of `buf`.
    pub async fn write_all<W>(writer: &mut W, mut buf: &[u8]) -> io::Result<()>
    where
        W: AsyncWrite + Unpin,
    {
        while !buf.is_empty() {
            let n = std::future::poll_fn(|cx: &mut Context<'_>| {
                Pin::new(&mut *writer).poll_write(cx, buf)
            })
            .await?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "writer accepted zero bytes",
                ));
            }
            buf = &buf[n..];
        }
        Ok(())
    }

    /// Reads until EOF, appending into `out`. Returns the number of bytes read.
    pub async fn read_to_end<R>(reader: &mut R, out: &mut Vec<u8>) -> io::Result<usize>
    where
        R: AsyncRead + Unpin,
    {
        let mut total = 0;
        let mut chunk = [0u8; 8192];
        loop {
            let n = std::future::poll_fn(|cx: &mut Context<'_>| {
                Pin::new(&mut *reader).poll_read(cx, &mut chunk)
            })
            .await?;
            if n == 0 {
                return Ok(total);
            }
            out.extend_from_slice(&chunk[..n]);
            total += n;
        }
    }
}
