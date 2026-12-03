//! Asynchronous networking.
//!
//! Currently TCP, built directly on the [`crate::reactor`]. UDP and Unix sockets
//! follow the same pattern (nonblocking fd + oneshot registration + poll loop)
//! and are intentionally left as an exercise in the docs.
//!
//! # Example
//!
//! ```no_run
//! use ember::net::TcpListener;
//! use ember::io::ext::{read_to_end, write_all};
//!
//! # async fn run() -> std::io::Result<()> {
//! let listener = TcpListener::bind("127.0.0.1:8080".parse().unwrap())?;
//! let (mut stream, _addr) = listener.accept().await?;
//! write_all(&mut stream, b"hello\n").await?;
//! let mut buf = Vec::new();
//! read_to_end(&mut stream, &mut buf).await?;
//! # Ok(())
//! # }
//! ```

pub mod tcp;

pub use tcp::{TcpListener, TcpStream};
