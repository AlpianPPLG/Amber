//! Graceful shutdown: stop accepting, let in-flight work finish, then exit.
//!
//! ```console
//! $ cargo run -p ember-examples --bin graceful-shutdown
//! ```
//!
//! There is no signal handling here on purpose — that is a few lines of `libc`
//! and a distraction from the runtime pattern. What this shows is the
//! coordination: a shutdown channel, a pollable accept loop, and a counter that
//! tracks in-flight connections so the process can drain before exiting.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use ember::io::ext::{read_to_end, write_all};
use ember::net::{TcpListener, TcpStream};
use ember::sync::{Receiver, channel};

#[ember::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:0".parse().expect("addr")).expect("bind");
    let addr = listener.local_addr().expect("addr");
    println!("listening on {addr}");

    let (shutdown_tx, shutdown_rx) = channel::<()>(1);
    let in_flight = Arc::new(AtomicUsize::new(0));
    let accepted = Arc::new(AtomicUsize::new(0));

    // The accept loop runs as its own task so `main` stays free to coordinate.
    let accept_loop = {
        let in_flight = Arc::clone(&in_flight);
        let accepted = Arc::clone(&accepted);
        ember::spawn(async move {
            run_accept_loop(listener, shutdown_rx, accepted, in_flight).await;
        })
    };

    // Simulate three clients that send a request and wait for a reply.
    let mut clients = Vec::new();
    for id in 0..3u32 {
        clients.push(ember::spawn(async move {
            let mut stream = TcpStream::connect(addr).await.expect("connect");
            write_all(&mut stream, format!("request {id}").as_bytes())
                .await
                .expect("write");
            let mut reply = Vec::new();
            read_to_end(&mut stream, &mut reply).await.expect("read");
            println!("client {id} got: {}", String::from_utf8_lossy(&reply));
        }));
    }

    for client in clients {
        client.await.expect("client panicked");
    }

    println!("requesting shutdown");
    shutdown_tx.send(()).await.expect("accept loop already gone");
    accept_loop.await.expect("accept loop panicked");

    // Drain in-flight handlers, with a bound so a stuck connection cannot hang
    // the process forever.
    let drained = ember::time::timeout(Duration::from_secs(5), async {
        while in_flight.load(Ordering::Relaxed) > 0 {
            ember::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;

    println!(
        "accepted {}, drain {}",
        accepted.load(Ordering::Relaxed),
        if drained.is_some() { "completed" } else { "TIMED OUT" }
    );
}

/// Accepts until `shutdown` fires or an accept error occurs.
///
/// The key trick: there is no `select!`, so the shutdown check is folded into a
/// bounded `timeout` around `accept`. The listener is still doing useful work
/// while that timeout is pending; when it fires we look at the shutdown channel
/// once. That keeps the loop responsive with a single wake source.
async fn run_accept_loop(
    listener: TcpListener,
    shutdown: Receiver<()>,
    accepted: Arc<AtomicUsize>,
    in_flight: Arc<AtomicUsize>,
) {
    loop {
        match ember::time::timeout(Duration::from_millis(50), listener.accept()).await {
            // Deadline: the only place shutdown is observed.
            None => {
                if shutdown.try_recv().is_some() {
                    println!("accept loop stopping");
                    return;
                }
            }
            Some(Ok((mut stream, peer))) => {
                accepted.fetch_add(1, Ordering::Relaxed);
                in_flight.fetch_add(1, Ordering::Relaxed);
                let in_flight = Arc::clone(&in_flight);
                ember::spawn(async move {
                    // Echo one message then close, which is what makes the
                    // client's `read_to_end` terminate.
                    let mut request = Vec::new();
                    let _ = read_to_end(&mut stream, &mut request).await;
                    let _ = write_all(&mut stream, &request).await;
                    println!("{peer}: served {} bytes", request.len());
                    in_flight.fetch_sub(1, Ordering::Relaxed);
                });
            }
            Some(Err(err)) => {
                eprintln!("accept failed: {err}");
                return;
            }
        }
    }
}
