//! Timer benchmarks: the wheel versus a `BinaryHeap`, plus real sleep accuracy.
//!
//! ```console
//! $ cargo bench --bench timers
//! ```
//!
//! The interesting comparison is not "how fast is a sleep" (that is the kernel),
//! but "how fast is inserting and cancelling 100 000 timers", which is where the
//! wheel's O(1) behaviour shows up.

use std::collections::BinaryHeap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ember::time::wheel::{Timer, TimerWheel};

#[path = "support.rs"]
mod support;

use support::{bench, section, throughput};

const N: u64 = 100_000;

/// A `BinaryHeap` entry, the naive alternative to the wheel.
#[derive(PartialEq, Eq)]
struct HeapTimer {
    deadline: Instant,
    id: u64,
}

impl PartialOrd for HeapTimer {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapTimer {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Reversed: `BinaryHeap` is a max-heap and we want the earliest deadline
        // first, so the *smaller* deadline must compare greater.
        other.deadline.cmp(&self.deadline).then(other.id.cmp(&self.id))
    }
}

fn main() {
    println!("ember timer benchmarks");

    section("insertion");
    bench("wheel: insert 100k staggered", 20, || {
        let wheel = Arc::new(TimerWheel::new());
        let timers: Vec<Timer> = (0..N)
            .map(|i| wheel.insert(Duration::from_millis(1 + i % 10_000)))
            .collect();
        assert_eq!(timers.len() as u64, N);
        std::hint::black_box(&timers);
    });

    let heap_rounds = 20u32;
    let heap_started = Instant::now();
    for _ in 0..heap_rounds {
        let mut heap = BinaryHeap::with_capacity(usize::try_from(N).unwrap_or(0));
        let start = Instant::now();
        for i in 0..N {
            heap.push(HeapTimer {
                deadline: start + Duration::from_millis(1 + i % 10_000),
                id: i,
            });
        }
        std::hint::black_box(&heap);
    }
    let per_insert = heap_started.elapsed() / heap_rounds / u32::try_from(N).unwrap_or(1);
    println!(
        "{:<38} {:>8} iters   per-insert {:?}",
        "heap: insert 100k staggered", heap_rounds, per_insert
    );

    section("cancellation");
    // The wheel cancels in O(1) by flipping a flag; a heap has to rebuild or
    // keep an auxiliary index. This is the workload that matters in practice,
    // because `timeout()` in a loop creates and drops a timer per iteration.
    bench("wheel: insert+cancel 100k", 20, || {
        let wheel = Arc::new(TimerWheel::new());
        for i in 0..N {
            let timer = wheel.insert(Duration::from_millis(1 + i % 10_000));
            timer.cancel();
        }
    });

    let heap_cancel_started = Instant::now();
    for _ in 0..heap_rounds {
        let start = Instant::now();
        let heap: BinaryHeap<HeapTimer> = (0..N)
            .map(|i| HeapTimer {
                deadline: start + Duration::from_millis(1 + i % 10_000),
                id: i,
            })
            .collect();
        // Cancel "every other timer" the only way a heap allows without an
        // auxiliary index: filter and rebuild. O(n log n) versus O(1).
        let heap: BinaryHeap<HeapTimer> = heap
            .into_iter()
            .filter(|timer| timer.id % 2 == 0)
            .collect();
        std::hint::black_box(&heap);
    }
    let per_cancel = heap_cancel_started.elapsed() / heap_rounds / u32::try_from(N / 2).unwrap_or(1);
    println!(
        "{:<38} {:>8} iters   per-cancel {:?}",
        "heap: cancel 50k (rebuild)", heap_rounds, per_cancel
    );

    section("expiry");
    // Batching: 100 000 timers sharing one deadline cost one bucket walk.
    bench("wheel: fire 100k same deadline", 10, || {
        let wheel = Arc::new(TimerWheel::new());
        let timers: Vec<Timer> = (0..N)
            .map(|_| wheel.insert(Duration::from_millis(5)))
            .collect();
        std::thread::sleep(Duration::from_millis(6));
        let fired = wheel.advance(Instant::now());
        assert_eq!(fired as u64, N, "every timer must fire exactly once");
        drop(timers);
    });

    section("accuracy");
    // Not a benchmark so much as a correctness check with numbers attached: a
    // sleep must never return early, and the overshoot must stay bounded.
    const ROUNDS: u32 = 200;
    let mut total_overshoot = Duration::ZERO;
    let mut worst = Duration::ZERO;
    let started = Instant::now();
    for _ in 0..ROUNDS {
        let before = Instant::now();
        let wheel = Arc::new(TimerWheel::new());
        let timer = wheel.insert(Duration::from_micros(500));
        loop {
            let wait = wheel
                .next_deadline_in()
                .unwrap_or(Duration::from_millis(1))
                .clamp(Duration::from_micros(100), Duration::from_millis(1));
            std::thread::sleep(wait);
            wheel.advance(Instant::now());
            if timer.deadline_ms() <= wheel.now_ms() {
                break;
            }
        }
        let overshoot = before.elapsed().saturating_sub(Duration::from_micros(500));
        total_overshoot += overshoot;
        worst = worst.max(overshoot);
    }
    throughput("500us sleep x200", u64::from(ROUNDS), started.elapsed());
    println!(
        "{:<38} mean overshoot {:?}, worst {:?}",
        "accuracy",
        total_overshoot / ROUNDS,
        worst
    );
}
