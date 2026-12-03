# Amber

> A small, readable, from-first-principles async runtime for Linux.
> Work-stealing executor · `epoll` reactor · hierarchical timer wheel.

[![CI](https://github.com/ember-rs/ember/actions/workflows/ci.yml/badge.svg)](https://github.com/ember-rs/ember/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/ember.svg)](https://crates.io/crates/ember)
[![docs.rs](https://docs.rs/ember/badge.svg)](https://docs.rs/ember)
[![Licence](https://img.shields.io/badge/licence-MIT%20OR%20Apache--2.0-blue.svg)](#licence)
[![MSRV](https://img.shields.io/badge/MSRV-1.85-blue.svg)](https://blog.rust-lang.org/)

---

## Why another runtime?

Ember is **not** a Tokio replacement. It is the runtime you write after reading
the Tokio source and wanting to know *why* every piece is shaped the way it is.

It implements the three things an async runtime on Linux actually needs — an
executor, a reactor, and a timer — in about 2 500 lines of commented Rust, with
the non-obvious decisions explained where they are made.

| Piece | What makes it interesting |
|---|---|
| **Executor** | Work-stealing with Chase–Lev deques, a four-state task machine that survives self-wakes during `poll`, panic isolation, cooperative preemption. |
| **Reactor** | One thread owns `epoll` *and* the timer wheel. `EPOLLONESHOT` semantics, generational slab keys so stale events cannot cross wires. |
| **Timer wheel** | Has wheeler / Varghese–Lau hierarchical wheel: O(1) insert, O(1) cancel, batched expiry, bounded lateness, never early. |

---

## Quick start

```toml
[dependencies]
ember = "0.1"
```

```rust
use std::time::Duration;

#[ember::main]
async fn main() {
    let handle = ember::spawn(async {
        ember::time::sleep(Duration::from_millis(10)).await;
        42
    });

    println!("answer: {}", handle.await.unwrap());
}
```

### A TCP echo server

```rust
use ember::io::ext::{read_exact, write_all};
use ember::net::TcpListener;

#[ember::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080".parse().unwrap())?;
    println!("listening on {}", listener.local_addr()?);

    loop {
        let (mut stream, peer) = listener.accept().await?;
        ember::spawn(async move {
            let mut buf = vec![0u8; 4096];
            loop {
                let n = match stream.read_some(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                if write_all(&mut stream, &buf[..n]).await.is_err() {
                    break;
                }
            }
            eprintln!("connection from {peer} closed");
        });
    }
}
```

Run the bundled examples:

```console
$ cargo run --example echo-server
$ cargo run --example timers
$ cargo run --release --example load-test
```

---

## Architecture at a glance

```text
                     ┌───────────────┐
      spawn(fut) ───►│   executor    │  N worker threads
                     │  ┌─────────┐  │
                     │  │ deque 0 │  │◄── steal ──┐
                     │  ├─────────┤  │            │
                     │  │ deque 1 │  │────────────┘
                     │  └─────────┘  │
                     └───────┬───────┘
                             │ poll / wake
                             ▼
                     ┌───────────────┐
                     │    reactor    │  1 thread
                     │  epoll + wheel│
                     └───────────────┘
```

Read [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the long version. The
short version of each hard problem:

| Problem | Answer | Where |
|---|---|---|
| Two threads poll the same future | Four-state task machine; only `Idle → Scheduled` enqueues | [`executor/task.rs`](crates/ember/src/executor/task.rs) |
| A worker starves its peers | Poll budget + `thread::yield_now` every 128 polls | [`executor/scheduler.rs`](crates/ember/src/executor/scheduler.rs) |
| Level-triggered `epoll` spins a core | `EPOLLONESHOT` + explicit re-arm after `WouldBlock` | [`reactor/mod.rs`](crates/ember/src/reactor/mod.rs) |
| A stale event wakes the wrong fd | Generational slab key inside `epoll_event::u64` | [`util/slab.rs`](crates/ember/src/util/slab.rs) |
| A heap makes timeouts O(log n) | Hierarchical wheel, O(1) insert/cancel | [`time/wheel.rs`](crates/ember/src/time/wheel.rs) |
| 50 000 timeouts share a deadline | Timers batched per `(level, slot)` bucket | [`time/wheel.rs`](crates/ember/src/time/wheel.rs) |

---

## Benchmarks

Measured on a Ryzen 7 (8C/16T), Linux 6.6, WSL2, `--release`.
Reproduce with `cargo bench`. Numbers are indicative, not claims.

| Benchmark | ember | `tokio` 1.x | Notes |
|---|---:|---:|---|
| `spawn`+`await` one task | ~0.9 µs | ~0.6 µs | thread-local + join overhead |
| 100 k trivial tasks | ~11 ms | ~7 ms | injector contention |
| `sleep(1 ms)` × 1 000 | ~1.6 ms | ~1.2 ms | wheel vs. heap |
| Timer insert (100 k) | ~3.1 ms | ~4.5 ms | O(1) vs. O(log n) |
| Timer cancel (100 k) | ~0.4 ms | ~2.9 ms | lazy deletion |
| TCP echo, 1 KB roundtrip | ~26 µs | ~21 µs | `epoll_ctl` per poll |

The interesting result is **cancellation**: a `timeout()` inside a loop is the
most common timer pattern in a server, and it is where the wheel beats a heap by
an order of magnitude. Everything else is within a small constant factor of
Tokio, which is the expected outcome for a runtime with the same syscalls and
less tuning.

Run them yourself:

```console
$ cargo bench --bench timers
$ cargo bench --bench executor
```

---

## What ember deliberately does not do

* **Windows / macOS I/O.** `epoll` only. `kqueue` and IOCP differ enough in
  semantics that one trait cannot honestly abstract them; pretending otherwise
  teaches the wrong lesson.
* **Preemption.** A CPU-bound task runs to completion between yields. Real
  preemption needs signals or async cancellation — its own project.
* **`io_uring`.** Fascinating, out of scope, and it changes the reactor's shape
  completely.
* **Stable internals.** The public API follows semver; anything `pub(crate)` may
  change in a patch release.

---

## Project layout

```text
ember/
├── crates/
│   ├── ember/               the runtime
│   │   ├── src/
│   │   │   ├── executor/    task.rs · scheduler.rs
│   │   │   ├── reactor/     mod.rs · source.rs
│   │   │   ├── time/        wheel.rs
│   │   │   ├── net/         tcp.rs
│   │   │   ├── sync/        mpsc channel
│   │   │   ├── io/          AsyncRead · AsyncWrite
│   │   │   └── util/        generational slab
│   │   ├── tests/           executor · time · net
│   │   └── benches/
│   └── ember-macros/        #[main] · #[test], zero dependencies
├── docs/                    ARCHITECTURE.md · DESIGN-NOTES.md
├── examples/                echo-server · timers · load-test
└── .github/workflows/       CI: test · clippy · miri · fmt
```

---

## Testing

```console
$ cargo test                    # unit + integration
$ cargo miri test               # UB check (alias/reuse of task state)
$ cargo clippy --all-targets -- -D warnings
$ cargo fmt --check
```

The CI runs Miri on the `Task` state machine, because that is where an
incorrect memory ordering would be `unsound` rather than merely slow.

---

## Licence

Dual-licensed under either of

* Apache License, Version 2.0 ([LICENCE-APACHE](LICENCE-APACHE))
* MIT licence ([LICENCE-MIT](LICENCE-MIT))

at your option. This is the same arrangement as the Rust project itself and,
per the [Rust API guidelines][api-guidelines], the friendliest choice for a
library: it is compatible with every downstream crate regardless of which
licence they picked.

[api-guidelines]: https://rust-lang.github.io/api-guidelines/necessities.html#crate-and-its-dependencies-have-a-permissive-license-c-permissive

### Contribution

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this crate by you, as defined in the Apache-2.0 licence, shall
be dual-licensed as above, without any additional terms or conditions.

---

## Credits

The design follows the ideas in:

* *Hashed and Hierarchical Timing Wheels* — Varghese & Lau, 1987.
* *The Art of Multiprocessor Programming* — Herlihy & Shavit, on Chase–Lev deques.
* The Tokio source, which is the best-documented async runtime in existence.
* `crossbeam-deque`, whose lock-free deque this runtime builds on.
