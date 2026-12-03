//! Timers: sleeps in deadline order, timeouts that fire, and a burst of timers
//! sharing one deadline.
//!
//! ```console
//! $ cargo run -p ember-examples --bin timers
//! ```
//!
//! Run this to sanity-check the wheel after changing it. The three sleeps must
//! finish in 40/80/120 ms order, not all at once.

use std::time::{Duration, Instant};

#[ember::main]
async fn main() {
    let start = Instant::now();

    // Deadline order, not spawn order: 40 ms finishes before 120 ms even though
    // it was spawned second.
    let mut handles = Vec::new();
    for delay in [120u64, 40, 80] {
        handles.push(ember::spawn(async move {
            ember::time::sleep(Duration::from_millis(delay)).await;
            println!("[{:>4} ms] sleeper {delay} ms done", start.elapsed().as_millis());
        }));
    }
    for handle in handles {
        handle.await.expect("sleeper panicked");
    }

    // A timeout that fires: `None` means the deadline won.
    let fired = ember::time::timeout(
        Duration::from_millis(50),
        ember::time::sleep(Duration::from_secs(10)),
    )
    .await;
    println!("timeout fired (expected true): {}", fired.is_none());

    // A timeout that does not fire: the work finishes first.
    let value = ember::time::timeout(Duration::from_secs(10), async { "fast" }).await;
    println!("fast future returned (expected Some(\"fast\")): {value:?}");

    // 10 000 timers sharing a deadline are batched into one wheel bucket, so
    // this costs one bucket walk rather than 10 000 independent expiries.
    let burst = Instant::now();
    let mut handles = Vec::with_capacity(10_000);
    for _ in 0..10_000 {
        handles.push(ember::spawn(async {
            ember::time::sleep(Duration::from_millis(30)).await;
        }));
    }
    for handle in handles {
        handle.await.expect("timer task panicked");
    }
    println!("10 000 timers at one deadline fired in {:?}", burst.elapsed());
}
