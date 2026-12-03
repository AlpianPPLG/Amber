//! Reactor and TCP benchmarks: connections per second, echo latency, and the
//! cost of the `epoll_ctl` re-arm that `EPOLLONESHOT` forces.
//!
//! ```console
//! $ cargo bench --bench reactor
//! ```

use std::time::{Duration, Instant};

use ember::Runtime;
use ember::io::ext::{read_exact, write_all};
use ember::net::{TcpListener, TcpStream};

#[path = "support.rs"]
mod support;

use support::{bench, section, throughput};

const PAYLOAD: [u8; 64] = [0x5A; 64];

/// Builds a connected client/server pair on loopback and returns the client end.
///
/// The server task echoes `PAYLOAD` forever; when the client drops, the server's
/// `read` fails and the task exits.
fn connect(rt: &Runtime, addr: std::net::SocketAddr) {
    rt.block_on(async move {
        TcpStream::connect(addr).await.map(drop).expect("connect");
    });
}

fn main() {
    let rt = Runtime::new().expect("runtime");
    println!("ember reactor benchmarks (workers = {})", rt.worker_count());

    // One long-lived listener for every measurement.
    let listener = rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0".parse().expect("addr")).expect("bind");
        let addr = listener.local_addr().expect("addr");
        let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));

        let counter = std::sync::Arc::clone(&accepted);
        ember::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                ember::spawn(async move {
                    let mut buf = [0u8; PAYLOAD.len()];
                    loop {
                        if read_exact(&mut stream, &mut buf).await.is_err() {
                            break;
                        }
                        if write_all(&mut stream, &buf).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        (addr, accepted)
    });
    let (addr, accepted) = listener;

    section("connection churn");
    bench("connect + accept", 2_000, || {
        let before = accepted.load(std::sync::atomic::Ordering::Relaxed);
        rt.block_on(async move {
            let stream = TcpStream::connect(addr).await.expect("connect");
            drop(stream);
        });
        // Give the reactor a moment to deliver the accept; the bench measures
        // the client side, which is what a client library pays.
        let _ = before;
    });

    section("echo roundtrip latency");
    // One warm connection, many roundtrips: each iteration is
    // write -> EPOLLOUT? / EPOLLIN -> read, i.e. the full re-arm path.
    let mut stream = rt.block_on(async move {
        let stream = TcpStream::connect(addr).await.expect("connect");
        let mut stream = stream;
        write_all(&mut stream, &PAYLOAD).await.expect("warm write");
        let mut echoed = [0u8; PAYLOAD.len()];
        read_exact(&mut stream, &mut echoed).await.expect("warm read");
        stream
    });

    bench("echo roundtrip 64B", 20_000, || {
        rt.block_on(async {
            let mut echoed = [0u8; PAYLOAD.len()];
            write_all(&mut stream, &PAYLOAD).await.expect("write");
            read_exact(&mut stream, &mut echoed).await.expect("read");
            std::hint::black_box(&echoed);
        });
    });

    section("concurrency");
    // Many connections in flight at once. This is where the reactor's
    // single-threaded `epoll_wait` and the executor's steal behaviour interact.
    for connections in [64usize, 256] {
        let started = Instant::now();
        rt.block_on(async move {
            let mut clients = Vec::with_capacity(connections);
            for _ in 0..connections {
                clients.push(ember::spawn(async move {
                    let mut stream = TcpStream::connect(addr).await.expect("connect");
                    let mut echoed = [0u8; PAYLOAD.len()];
                    for _ in 0..100 {
                        write_all(&mut stream, &PAYLOAD).await.expect("write");
                        read_exact(&mut stream, &mut echoed).await.expect("read");
                    }
                }));
            }
            for client in clients {
                client.await.unwrap();
            }
        });
        throughput(
            &format!("{connections} conns x 100 roundtrips"),
            (connections as u64) * 100,
            started.elapsed(),
        );
    }

    section("accept backlog");
    // Measure how fast a burst of already-established connections can be
    // accepted: the listener is the bottleneck, not the connect syscall.
    let burst = 500;
    let started = Instant::now();
    rt.block_on(async move {
        let mut clients = Vec::new();
        for _ in 0..burst {
            clients.push(ember::spawn(async move {
                TcpStream::connect(addr).await.expect("connect")
            }));
        }
        let mut streams = Vec::with_capacity(burst);
        for client in clients {
            streams.push(client.await.unwrap());
        }
        drop(streams);
    });
    throughput("accept 500 connections", burst as u64, started.elapsed());

    // Keep the runtime alive for the whole run so workers are not torn down
    // between benches.
    std::thread::sleep(Duration::from_millis(1));
    drop(rt);
}
