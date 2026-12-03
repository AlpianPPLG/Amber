//! A TCP echo server, one task per connection.
//!
//! ```console
//! $ cargo run -p ember-examples --bin echo-server
//! $ printf 'hello\n' | nc 127.0.0.1 8080
//! ```
//!
//! The point of the example is the shape: `accept` in a loop, `spawn` per
//! connection, and the connection handler contains no thread, no callback and no
//! mutex. A blocked connection costs one task, not one thread.

use std::io;
use std::pin::Pin;
use std::task::Context;

use ember::io::AsyncRead;
use ember::io::ext::write_all;
use ember::net::{TcpListener, TcpStream};

/// Reads whatever is available, once. `TcpStream` exposes only `poll_read`, so
/// this wraps it rather than adding a `read_some` convenience to the public API.
async fn read_some(stream: &mut TcpStream, buf: &mut [u8]) -> io::Result<usize> {
    std::future::poll_fn(|cx: &mut Context<'_>| Pin::new(&mut *stream).poll_read(cx, buf)).await
}

#[ember::main]
async fn main() -> io::Result<()> {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:8080".to_owned());
    let listener = TcpListener::bind(addr.parse().expect("address"))?;
    println!("ember echo server listening on {}", listener.local_addr()?);
    println!("try: printf 'hello\\n' | nc {} {}", listener.local_addr()?.ip(), listener.local_addr()?.port());

    loop {
        let (mut stream, peer) = listener.accept().await?;
        ember::spawn(async move {
            let mut buf = vec![0u8; 4096];
            loop {
                match read_some(&mut stream, &mut buf).await {
                    // `Ok(0)` is a clean shutdown from the peer.
                    Ok(0) => break,
                    Ok(n) => {
                        if write_all(&mut stream, &buf[..n]).await.is_err() {
                            break;
                        }
                    }
                    // A reset is normal: the client vanished. Anything else is
                    // worth a log line, but must not kill the accept loop.
                    Err(err) if err.kind() == io::ErrorKind::ConnectionReset => break,
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                    Err(err) => {
                        eprintln!("{peer}: {err}");
                        break;
                    }
                }
            }
            eprintln!("connection from {peer} closed");
        });
    }
}
