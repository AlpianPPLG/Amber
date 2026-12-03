//! Executor benchmarks: spawn cost, wake latency, steal throughput.
//!
//! ```console
//! $ cargo bench --bench executor
//! ```
//!
//! Run with `EMBER_WORKERS=1` and `EMBER_WORKERS=N` to see how much of the cost
//! is contention between workers rather than work.

use std::time::{Duration, Instant};

use ember::Runtime;

#[path = "support.rs"]
mod support;

use support::{bench, bench_with, section, throughput};

fn main() {
    // The worker pool is process-global and started lazily, so the first bench
    // pays for thread creation. Every subsequent bench reuses the pool.
    let rt = Runtime::new().expect("runtime");
    println!(
        "ember executor benchmarks (workers = {}, cpus = {})",
        rt.worker_count(),
        std::thread::available_parallelism().map_or(0, std::num::NonZeroUsize::get),
    );

    section("spawn + await a trivial future");
    bench("spawn+await", 20_000, || {
        rt.block_on(async {
            ember::spawn(async { 1u64 }).await.unwrap();
        });
    });

    section("spawn + await, batched (one block_on)");
    // Batching amortises `block_on`'s park/unpark cost across many tasks, which
    // is the number that matters for a server: one driver, many tasks.
    bench("spawn 100 + await", 200, || {
        rt.block_on(async {
            let mut handles = Vec::with_capacity(100);
            for _ in 0..100 {
                handles.push(ember::spawn(async { 1u64 }));
            }
            for handle in handles {
                handle.await.unwrap();
            }
        });
    });

    section("yield_now round trips");
    bench("yield_now x100 in one task", 200, || {
        rt.block_on(async {
            for _ in 0..100 {
                ember::yield_now().await;
            }
        });
    });

    section("wake latency");
    // A task that parks on a channel and is woken by a sleeping task measures
    // the whole wake path: waker -> injector -> worker -> poll.
    bench("channel wake roundtrip", 2_000, || {
        rt.block_on(async {
            let (tx, rx) = ember::sync::channel::<u64>(1);
            let producer = ember::spawn(async move {
                ember::yield_now().await;
                tx.send(7).await.unwrap();
            });
            assert_eq!(rx.recv().await, Some(7));
            producer.await.unwrap();
        });
    });

    section("throughput");
    for tasks in [10_000u64, 100_000] {
        let started = Instant::now();
        rt.block_on(async move {
            let mut handles = Vec::with_capacity(usize::try_from(tasks).unwrap_or(0));
            for _ in 0..tasks {
                handles.push(ember::spawn(async {}));
            }
            for handle in handles {
                handle.await.unwrap();
            }
        });
        throughput(
            &format!("spawn+join {tasks} empty tasks"),
            tasks,
            started.elapsed(),
        );
    }

    section("steal pressure");
    // One task per core, each doing a fixed amount of work: the work-stealing
    // window between "enqueued" and "executed elsewhere" is what this measures.
    let workers = rt.worker_count();
    bench_with("steal-balanced 1k tasks", 50, 5, |round| {
        rt.block_on(async move {
            let mut handles = Vec::with_capacity(1_000);
            for i in 0..1_000u64 {
                handles.push(ember::spawn(async move {
                    // A tiny amount of work makes the task non-trivial without
                    // making the bench dominate its own measurement.
                    let mut acc = i;
                    for _ in 0..8 {
                        acc = acc.wrapping_mul(6364136223846793005).wrapping_add(1);
                    }
                    std::hint::black_box(acc);
                }));
            }
            for handle in handles {
                handle.await.unwrap();
            }
            std::hint::black_box(round);
        });
    });
    println!("(workers = {workers}; compare EMBER_WORKERS=1 for the single-thread number)");

    section("block_on overhead");
    let empty = Instant::now();
    for _ in 0..10_000 {
        rt.block_on(async { std::hint::black_box(0u64) });
    }
    throughput("block_on(ready) x10k", 10_000, empty.elapsed());

    // Keep the runtime alive until the end so the worker pool is not dropped
    // while a bench is still measuring it.
    std::thread::sleep(Duration::from_millis(1));
    drop(rt);
}
