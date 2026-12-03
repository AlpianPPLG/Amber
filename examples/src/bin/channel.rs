//! A bounded MPSC channel: producer/consumer across worker threads.
//!
//! ```console
//! $ cargo run -p ember-examples --bin channel
//! ```
//!
//! Two producers, one consumer, capacity 4. Because the channel is bounded, a
//! fast producer applies backpressure instead of growing memory without bound —
//! which is the whole reason to prefer it over an unbounded queue in a server.

use std::time::Duration;

use ember::sync::{TrySendError, channel};

#[ember::main]
async fn main() {
    let (tx, rx) = channel::<u32>(4);

    // Two producers, each sending 10 values. `Sender` is `Clone`.
    let mut producers = Vec::new();
    for id in 0..2u32 {
        let tx = tx.clone();
        producers.push(ember::spawn(async move {
            for i in 0..10u32 {
                // `send` awaits when the channel is full: this is the
                // backpressure point.
                tx.send(id * 100 + i).await.expect("receiver dropped");
            }
        }));
    }
    // The original sender must be dropped or `recv` would never observe
    // "all senders gone" and would block forever after the queue drains.
    drop(tx);

    let consumer = ember::spawn(async move {
        let mut received = Vec::new();
        while let Some(value) = rx.recv().await {
            received.push(value);
        }
        received
    });

    for producer in producers {
        producer.await.expect("producer panicked");
    }
    let mut received = consumer.await.expect("consumer panicked");
    received.sort_unstable();
    println!("received {} values: {received:?}", received.len());
    assert_eq!(received.len(), 20, "every sent value must arrive exactly once");

    // Non-blocking send: how to shed load instead of queueing it.
    let (tx, rx) = channel::<u8>(1);
    tx.try_send(1).expect("first send fits");
    match tx.try_send(2) {
        Err(TrySendError::Full(value)) => println!("channel full, dropped {value} (load shedding)"),
        other => panic!("expected Full, got {other:?}"),
    }
    assert_eq!(rx.try_recv(), Some(1));
    drop(rx);
    // After the receiver is dropped, sending reports `Closed`.
    match tx.try_send(3) {
        Err(TrySendError::Closed(_)) => println!("receiver gone, send reports Closed"),
        other => panic!("expected Closed, got {other:?}"),
    }

    // A `timeout` around `recv` is the usual way to bound a wait.
    let (_tx, rx) = channel::<u8>(1);
    let nothing = ember::time::timeout(Duration::from_millis(20), rx.recv()).await;
    println!("recv with nothing to receive timed out (expected true): {}", nothing.is_none());
}
