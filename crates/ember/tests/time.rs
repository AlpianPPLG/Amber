//! Integration tests for time: sleep accuracy, timeouts, and the wheel under load.

use std::time::{Duration, Instant};

use ember::Runtime;

#[test]
fn sleep_waits_at_least_the_requested_time() {
    let rt = Runtime::new().expect("runtime");
    rt.block_on(async {
        for delay in [1u64, 5, 20, 75] {
            let start = Instant::now();
            ember::time::sleep(Duration::from_millis(delay)).await;
            let elapsed = start.elapsed();
            assert!(
                elapsed >= Duration::from_millis(delay),
                "slept {elapsed:?} for a {delay} ms request (fired early)"
            );
            // Generous upper bound: CI machines are noisy, but a 2 s overshoot
            // would mean the reactor is not waking at all.
            assert!(elapsed < Duration::from_millis(delay) + Duration::from_secs(2));
        }
    });
}

#[test]
fn concurrent_sleeps_finish_in_deadline_order() {
    let rt = Runtime::new().expect("runtime");
    rt.block_on(async {
        let order = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut handles = Vec::new();
        for (i, delay) in [60u64, 10, 30, 50].into_iter().enumerate() {
            let order = std::sync::Arc::clone(&order);
            handles.push(ember::spawn(async move {
                ember::time::sleep(Duration::from_millis(delay)).await;
                order.lock().unwrap().push(i);
            }));
        }
        for handle in handles {
            handle.await.unwrap();
        }
        let order = order.lock().unwrap();
        // Indices sorted by delay: 10 ms (1), 30 ms (2), 50 ms (3), 60 ms (0).
        assert_eq!(*order, vec![1, 2, 3, 0], "sleeps woke out of order");
    });
}

#[test]
fn timeout_fires_for_a_slow_future() {
    let rt = Runtime::new().expect("runtime");
    rt.block_on(async {
        let result = ember::time::timeout(
            Duration::from_millis(20),
            ember::time::sleep(Duration::from_secs(5)),
        )
        .await;
        assert!(result.is_none(), "timeout should have fired");
    });
}

#[test]
fn timeout_returns_the_result_when_fast() {
    let rt = Runtime::new().expect("runtime");
    rt.block_on(async {
        let result = ember::time::timeout(Duration::from_secs(5), async { 99 }).await;
        assert_eq!(result, Some(99));
    });
}

#[test]
fn many_timers_with_the_same_deadline() {
    let rt = Runtime::new().expect("runtime");
    rt.block_on(async {
        let start = Instant::now();
        let mut handles = Vec::new();
        for _ in 0..500 {
            handles.push(ember::spawn(async {
                ember::time::sleep(Duration::from_millis(25)).await;
            }));
        }
        for handle in handles {
            handle.await.unwrap();
        }
        let elapsed = start.elapsed();
        assert!(elapsed >= Duration::from_millis(25));
        assert!(elapsed < Duration::from_secs(3), "took {elapsed:?}");
    });
}

#[test]
fn zero_duration_sleep_returns_promptly() {
    let rt = Runtime::new().expect("runtime");
    rt.block_on(async {
        let start = Instant::now();
        ember::time::sleep(Duration::ZERO).await;
        assert!(start.elapsed() < Duration::from_millis(500));
    });
}
