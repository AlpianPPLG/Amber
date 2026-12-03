//! The smallest possible ember program.
//!
//! ```console
//! $ cargo run -p ember-examples --bin hello
//! ```
//!
//! `#[ember::main]` expands to a synchronous `fn main` that builds a runtime and
//! `block_on`s the async body, so `?` and `Termination` work as usual.

use std::time::Duration;

#[ember::main]
async fn main() {
    println!("hello from a {} worker pool", ember::Runtime::new().unwrap().worker_count());

    // `spawn` returns a handle; awaiting it yields the task's output. A panic in
    // the task surfaces as an `Err` here instead of killing the process.
    let answer = ember::spawn(async {
        ember::time::sleep(Duration::from_millis(10)).await;
        6 * 7
    });

    println!("the answer is {}", answer.await.expect("task panicked"));
}
