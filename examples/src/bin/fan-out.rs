//! Fan-out / fan-in: one job, N workers, results merged.
//!
//! ```console
//! $ cargo run -p ember-examples --bin fan-out
//! ```
//!
//! This is the shape of a batch job: split the work, run it on every worker in
//! the pool, collect the results through a channel. Note that the work is
//! CPU-bound on purpose: it shows that `spawn` is not magic — a CPU-bound task
//! occupies its worker until it finishes or yields, which is exactly why
//! `yield_now` exists.

use std::time::Instant;

use ember::sync::channel;

/// A deliberately slow pure function, standing in for real work.
fn collatz_steps(mut n: u64) -> u64 {
    let mut steps = 0;
    while n != 1 {
        n = if n % 2 == 0 { n / 2 } else { 3 * n + 1 };
        steps += 1;
    }
    steps
}

#[ember::main]
async fn main() {
    let workers = ember::Runtime::new().expect("runtime").worker_count();
    let chunks: u64 = u64::try_from(workers.max(1) * 2).unwrap_or(2);
    let per_chunk: u64 = 20_000;

    println!("{workers} workers, {chunks} chunks of {per_chunk} numbers");

    let (tx, rx) = channel::<(u64, u64, u64, u128)>(usize::try_from(chunks).unwrap_or(1));
    let started = Instant::now();

    for chunk in 0..chunks {
        let tx = tx.clone();
        ember::spawn(async move {
            let lo = chunk * per_chunk + 1;
            let hi = lo + per_chunk;
            let mut best_steps = 0;
            let mut best_n = 0;
            let mut sum = 0u128;

            for n in lo..hi {
                let steps = collatz_steps(n);
                sum += u128::from(steps);
                if steps > best_steps {
                    best_steps = steps;
                    best_n = n;
                }
                // Cooperative yield: without it a chunk on a 1-worker pool would
                // delay every other task. With it, the scheduler interleaves.
                if n % 512 == 0 {
                    ember::yield_now().await;
                }
            }

            tx.send((chunk, best_n, best_steps, sum))
                .await
                .expect("collector gone");
        });
    }
    drop(tx);

    // Fan in.
    let mut best = (0u64, 0u64);
    let mut total_steps = 0u128;
    let mut seen = 0u64;
    while let Some((chunk, n, steps, sum)) = rx.recv().await {
        seen += 1;
        total_steps += sum;
        if steps > best.1 {
            best = (n, steps);
        }
        println!("chunk {chunk}: best n={n} with {steps} steps, sum={sum}");
    }

    let elapsed = started.elapsed();
    println!(
        "{} chunks, longest Collatz chain starts at {} ({} steps)",
        seen, best.0, best.1
    );
    println!(
        "{} numbers in {elapsed:?} ({:.0} numbers/s), mean chain {:.1} steps",
        chunks * per_chunk,
        (chunks * per_chunk) as f64 / elapsed.as_secs_f64(),
        total_steps as f64 / (chunks * per_chunk) as f64
    );
}
