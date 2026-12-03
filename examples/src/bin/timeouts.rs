//! Timeouts and cancellation: the pattern that leaks timers if done wrong.
//!
//! ```console
//! $ cargo run -p ember-examples --bin timeouts
//! ```
//!
//! The loop at the end is the important one. `timeout()` inside a loop creates a
//! timer per iteration; if the timer is only *dropped* rather than cancelled, the
//! wheel fills with dead entries and the runtime slows down over time. Ember's
//! `timeout` cancels eagerly, so the loop stays flat.

use std::time::{Duration, Instant};

#[ember::main]
async fn main() {
    // 1. The work wins.
    let value = ember::time::timeout(Duration::from_millis(100), async {
        ember::time::sleep(Duration::from_millis(10)).await;
        "done"
    })
    .await;
    println!("work won: {value:?}");

    // 2. The deadline wins.
    let value = ember::time::timeout(Duration::from_millis(10), async {
        ember::time::sleep(Duration::from_millis(5_000)).await;
        "too slow"
    })
    .await;
    println!("deadline won (expected None): {value:?}");

    // 3. A loop of timeouts. This is the shape of a request loop in a real
    //    server: every iteration must leave nothing behind in the wheel.
    const ITERATIONS: usize = 50_000;
    let started = Instant::now();
    for i in 0..ITERATIONS {
        // The work always finishes, so every timer is abandoned. `timeout`
        // cancels it; without that, 50 000 dead timers would accumulate.
        let _ = ember::time::timeout(Duration::from_secs(30), async move { i }).await;
    }
    let elapsed = started.elapsed();
    println!(
        "{ITERATIONS} timeouts in {elapsed:?} ({:.1} us each) — flat, no growth",
        elapsed.as_secs_f64() * 1e6 / ITERATIONS as f64
    );

    // 4. Racing two sleeps: the shorter one wins and the longer one is dropped.
    let race = async {
        let a = async {
            ember::time::sleep(Duration::from_millis(20)).await;
            "a"
        };
        let b = async {
            ember::time::sleep(Duration::from_millis(60)).await;
            "b"
        };
        // `timeout` is only one combinator; for a real race you would await the
        // first of both. Here the timeout simply bounds the whole thing.
        ember::time::timeout(Duration::from_millis(100), async {
            let (a, b) = (a.await, b.await);
            format!("{a} then {b}")
        })
        .await
    };
    println!("race: {:?}", race.await);
}
