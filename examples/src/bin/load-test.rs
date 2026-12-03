//! A load test: echo roundtrips across many concurrent connections.
//!
//! ```console
//! $ cargo run --release --example load-test -- 64 2000
//! #                                  connections messages/conn
//! ```

use std::time::Instant;

use ember::Runtime;
use ember::io::ext::{read_exact, write_all};
use ember::net::{TcpListener, TcpStream};

const PAYLOAD: [u8; 64] = [0x5A; 64];

fn main() {
    let mut args = std::env::args().skip(1);
    let connections: usize = args.next().and_then(|v| v.parse().ok()).unwrap_or(64);
    let per_connection: usize = args.next().and_then(|v| v.parse().ok()).unwrap_or(1_000);

    let rt = Runtime::new().expect("runtime");
    let total_messages = connections * per_connection;

    rt.block_on(async move {
        let listener = TcpListener::bind("127.0.0.1:0".parse().expect("addr")).expect("bind");
        let addr = listener.local_addr().expect("addr");

        let server = ember::spawn(async move {
            let mut handlers = Vec::with_capacity(connections);
            for _ in 0..connections {
                let (mut stream, _) = listener.accept().await.expect("accept");
                handlers.push(ember::spawn(async move {
                    let mut buf = [0u8; PAYLOAD.len()];
                    loop {
                        if read_exact(&mut stream, &mut buf).await.is_err() {
                            break;
                        }
                        if write_all(&mut stream, &buf).await.is_err() {
                            break;
                        }
                    }
                }));
            }
            for handler in handlers {
                let _ = handler.await;
            }
        });

        let started = Instant::now();
        let mut clients = Vec::with_capacity(connections);
        for _ in 0..connections {
            clients.push(ember::spawn(async move {
                let mut stream = TcpStream::connect(addr).await.expect("connect");
                let mut echoed = [0u8; PAYLOAD.len()];
                for _ in 0..per_connection {
                    write_all(&mut stream, &PAYLOAD).await.expect("write");
                    read_exact(&mut stream, &mut echoed).await.expect("read");
                    assert_eq!(echoed, PAYLOAD);
                }
            }));
        }
        for (i, client) in clients.into_iter().enumerate() {
            match ember::time::timeout(std::time::Duration::from_secs(5), client).await {
                None => {
                    println!("client {i} STUCK after {:?}", started.elapsed());
                    continue;
                }
                Some(Err(err)) => {
                    println!("client {i} failed: {err:?}");
                    continue;
                }
                Some(Ok(())) => {}
            }
        }
        let elapsed = started.elapsed();

        println!(
            "{total_messages} roundtrips over {connections} connections in {elapsed:?} \
             ({:.0} msg/s)",
            total_messages as f64 / elapsed.as_secs_f64()
        );
        drop(server);
    });
}
