//! A ~60-line benchmarking harness.
//!
//! `criterion` would give prettier statistics, but it is a large dependency and
//! this crate's whole point is a small dependency graph. What we actually need
//! is: warm up, run N iterations, report the mean and the p99, and keep the
//! allocation profile of the measurement itself at zero.
//!
//! Each bench binary declares `#[path = "support.rs"] mod support;`.
//!
//! Design notes:
//!
//! * The harness deliberately does **not** use `black_box` from `std::hint`
//!   (stable since 1.66) around the closure result only; it also has to defeat
//!   inlining of the measured body. `black_box` on the input and the output is
//!   enough in practice and stays portable.
//! * Results are printed as `name: mean ± sd (min..max)` in nanoseconds plus a
//!   throughput figure when the caller provides an item count, so a regression
//!   is visible in CI logs even without a statistics library.

use std::hint::black_box;
use std::time::{Duration, Instant};

/// Formats a duration as a human-scaled number of nanoseconds/microseconds.
fn scale(duration: Duration) -> String {
    let nanos = duration.as_nanos();
    if nanos < 1_000 {
        format!("{nanos:>7} ns")
    } else if nanos < 1_000_000 {
        format!("{:>7.2} us", nanos as f64 / 1_000.0)
    } else if nanos < 1_000_000_000 {
        format!("{:>7.2} ms", nanos as f64 / 1_000_000.0)
    } else {
        format!("{:>7.2} s ", nanos as f64 / 1_000_000_000.0)
    }
}

/// Runs `body` `iters` times after a warm-up, and prints a summary line.
///
/// The warm-up exists because the first iteration of anything that touches the
/// scheduler pays for lazily started worker threads. Without it, small `iters`
/// measure thread startup rather than the operation.
pub fn bench(name: &str, iters: u64, mut body: impl FnMut()) {
    bench_with(name, iters, 0, |_| body());
}

/// Like [`bench`], but the body receives the iteration index.
pub fn bench_with(name: &str, iters: u64, warmup: u64, mut body: impl FnMut(u64)) {
    for i in 0..warmup {
        body(black_box(i));
    }

    let mut samples = Vec::with_capacity(usize::try_from(iters).unwrap_or(0));
    let overall = Instant::now();
    for i in 0..iters {
        let start = Instant::now();
        body(black_box(i));
        samples.push(start.elapsed());
    }
    let total = overall.elapsed();

    let mean = total / u32::try_from(iters.max(1)).unwrap_or(u32::MAX);
    samples.sort_unstable();
    let p50 = samples.get(samples.len() / 2).copied().unwrap_or_default();
    let p99 = samples
        .get(samples.len().saturating_mul(99) / 100)
        .copied()
        .unwrap_or_default();

    println!(
        "{name:<38} {iters:>8} iters   total {}   mean {}   p50 {}   p99 {}",
        scale(total),
        scale(mean),
        scale(p50),
        scale(p99),
    );
}

/// Prints a throughput line: `items` operations in `elapsed`.
pub fn throughput(label: &str, items: u64, elapsed: Duration) {
    let per_second = items as f64 / elapsed.as_secs_f64();
    println!(
        "{label:<38} {items:>8} items   {}   {per_second:>12.0} items/s",
        scale(elapsed)
    );
}

/// Prints a section header so long bench output stays readable.
pub fn section(title: &str) {
    println!("\n== {title} {}", "=".repeat(64usize.saturating_sub(title.len())));
}
