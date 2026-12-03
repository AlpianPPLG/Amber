//! End-to-end networking: a real TCP echo server over loopback.

use std::net::SocketAddr;
use std::time::Duration;

use ember::io::ext::{read_exact, write_all};
use ember::net::{TcpListener, TcpStream};
use ember::Runtime;

#[test]
fn tcp_echo_server_roundtrip() {
    let rt = Runtime::new().expect("runtime");
    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0".parse().expect("addr")).expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let payload = b"ember says hi!\n";
        let len = payload.len();

        // Server task: accept one connection, echo exactly `len` bytes.
        let server = ember::spawn(async move {
            let (mut stream, peer) = listener.accept().await.expect("accept");
            assert!(peer.ip().is_loopback());
            let mut buf = vec![0u8; len];
            read_exact(&mut stream, &mut buf).await.expect("read");
            write_all(&mut stream, &buf).await.expect("write");
        });

        // Client: connect, send, read the echo.
        let client = ember::spawn(async move {
            let mut stream = TcpStream::connect(addr).await.expect("connect");
            write_all(&mut stream, payload).await.expect("client write");
            let mut echoed = vec![0u8; len];
            read_exact(&mut stream, &mut echoed).await.expect("client read");
            assert_eq!(echoed, payload);
        });

        server.await.unwrap();
        client.await.unwrap();
    });
}

#[test]
fn many_concurrent_connections() {
    let rt = Runtime::new().expect("runtime");
    const CLIENTS: usize = 32;

    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0".parse().expect("addr")).expect("bind");
        let addr = listener.local_addr().expect("local_addr");

        let acceptor = ember::spawn(async move {
            let mut handles = Vec::with_capacity(CLIENTS);
            for _ in 0..CLIENTS {
                let (mut stream, _) = listener.accept().await.expect("accept");
                handles.push(ember::spawn(async move {
                    let mut buf = [0u8; 8];
                    read_exact(&mut stream, &mut buf).await.expect("read");
                    write_all(&mut stream, &buf).await.expect("write");
                }));
            }
            for handle in handles {
                handle.await.unwrap();
            }
        });

        let mut clients = Vec::with_capacity(CLIENTS);
        for i in 0..CLIENTS {
            clients.push(ember::spawn(async move {
                let mut stream = TcpStream::connect(addr).await.expect("connect");
                let payload = [i as u8; 8];
                write_all(&mut stream, &payload).await.expect("write");
                let mut echoed = [0u8; 8];
                read_exact(&mut stream, &mut echoed).await.expect("read");
                assert_eq!(echoed, payload, "echo mismatch for client {i}");
            }));
        }

        acceptor.await.unwrap();
        for client in clients {
            client.await.unwrap();
        }
    });
}

#[test]
fn accept_times_out_when_nobody_connects() {
    let rt = Runtime::new().expect("runtime");
    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0".parse().expect("addr")).expect("bind");
        let result =
            ember::time::timeout(Duration::from_millis(50), listener.accept()).await;
        assert!(result.is_none(), "accept should not have completed");
    });
}

#[test]
fn connect_to_a_closed_port_fails() {
    let rt = Runtime::new().expect("runtime");
    rt.block_on(async {
        // Bind then drop to obtain a port that is almost certainly free.
        let addr: SocketAddr = {
            let listener = TcpListener::bind("127.0.0.1:0".parse().expect("addr")).expect("bind");
            listener.local_addr().expect("addr")
        };
        let result = TcpStream::connect(addr).await;
        assert!(result.is_err(), "connecting to a closed port must fail");
    });
}
