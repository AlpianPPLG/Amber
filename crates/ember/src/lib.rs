//! # ember
//!
//! A small, readable, from-first-principles async runtime for Linux.
//!
//! Ember is not a Tokio replacement. It is the runtime you would write after
//! reading the Tokio source and wanting to understand *why* every piece is
//! there. Every design decision is documented where it is made, and the code is
//! written to be read top to bottom.
//!
//! ## The three pieces
//!
//! ```text
//!   ┌─────────────┐   spawn    ┌──────────────────┐
//!   │ block_on()  │───────────►│ work-stealing    │
//!   │  (driver)   │            │ executor (N      │
//!   └─────────────┘            │ threads)         │
//!          │                   └────────┬─────────┘
//!          │ poll                       │ poll
//!          ▼                            ▼
//!   ┌─────────────┐   epoll    ┌──────────────────┐
//!   │   futures   │◄───────────│ reactor thread   │
//!   │             │   + timer  │ (epoll + wheel)  │
//!   └─────────────┘            └──────────────────┘
//! ```
//!
//! 1. **[`executor`]** — a work-stealing scheduler with one deque per worker
//!    thread, an injector queue for external `spawn`s, and cooperative
//!    preemption by poll budget.
//! 2. **[`reactor`]** — one thread owns an `epoll` instance *and* a hierarchical
//!    timer wheel, so I/O readiness and timeouts are serviced by one wait.
//! 3. **[`time`]** — `sleep`, `timeout`, and the O(1) timer wheel itself.
//!
//! ## Quick start
//!
//! ```no_run
//! use ember::Runtime;
//! use std::time::Duration;
//!
//! let rt = Runtime::new()?;
//! rt.block_on(async {
//!     let handle = ember::spawn(async {
//!         ember::time::sleep(Duration::from_millis(10)).await;
//!         42
//!     });
//!     assert_eq!(handle.await.unwrap(), 42);
//! });
//! # Ok::<(), std::io::Error>(())
//! ```
//!
//! ## What is intentionally missing
//!
//! * **Windows/macOS I/O.** The reactor is `epoll`-only. `kqueue` and IOCP are
//!   different enough in semantics that pretending to abstract them behind one
//!   trait teaches the wrong lesson.
//! * **Preemption.** A CPU-bound task will not be interrupted; cooperative
//!   yielding (`yield_now`) is the escape hatch. Real preemption needs signals
//!   or async cancellation, both of which deserve their own project.
//! * **Zero-copy I/O (`io_uring`).** A fascinating exercise, out of scope.
//! * **Stable ABI.** This is a teaching runtime; semver applies but the internals
//!   churn.
//!
//! ## Thread safety model
//!
//! * A `spawn`ed future must be `Send` because it may migrate between workers.
//! * `Runtime::block_on` also drives the future on the *calling* thread, so it
//!   does not require `Send`.
//! * The reactor is single-threaded; all cross-thread interaction is via
//!   `epoll_ctl`, an `eventfd`, and mutex-protected registration state.
//!
//! ## Feature flags
//!
//! * `macros` (default) — `#[ember::main]` and `#[ember::test]` attribute
//!   macros, implemented without `syn`/`quote` to keep the dependency graph at
//!   two crates.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![deny(missing_docs)]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(clippy::all, clippy::pedantic)]
#![allow(
    clippy::module_name_repetitions,
    clippy::missing_errors_doc,
    clippy::missing_panics_doc,
    clippy::must_use_candidate,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap,
    clippy::new_without_default
)]
#![cfg(target_os = "linux")]

use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

pub mod executor;
pub mod io;
pub mod net;
pub mod reactor;
pub mod sync;
pub mod time;
mod util;

/// Attribute macros: `#[ember::main]` and `#[ember::test]`.
///
/// Re-exported from the `ember-macros` crate so users only depend on `ember`.
#[cfg(feature = "macros")]
#[cfg_attr(docsrs, doc(cfg(feature = "macros")))]
pub use ember_macros::{main, test};

pub use executor::task::{JoinError, JoinHandle};
pub use reactor::ReactorHandle;

/// A handle to a running runtime.
///
/// Cheap to clone; all clones refer to the same worker pool and reactor.
#[derive(Clone)]
pub struct Runtime {
    inner: Arc<RuntimeInner>,
}

struct RuntimeInner {
    reactor: ReactorHandle,
    /// Guards against double shutdown when the last handle drops.
    shutdown: AtomicBool,
}

impl fmt::Debug for Runtime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Runtime")
            .field("workers", &executor::scheduler::workers())
            .finish_non_exhaustive()
    }
}

impl Runtime {
    /// Creates a runtime: starts the worker pool (once per process) and the
    /// reactor thread.
    ///
    /// The worker pool is process-global, so calling this twice is cheap and
    /// returns handles to the same threads. That mirrors Tokio's multi-threaded
    /// runtime and is the reason `ember::spawn` needs no arguments.
    pub fn new() -> std::io::Result<Self> {
        // Touch the scheduler so its workers are running before `block_on`.
        let _ = executor::scheduler::workers();
        let reactor = reactor::handle();
        Ok(Self {
            inner: Arc::new(RuntimeInner {
                reactor,
                shutdown: AtomicBool::new(false),
            }),
        })
    }

    /// Number of worker threads in the pool.
    pub fn worker_count(&self) -> usize {
        executor::scheduler::workers()
    }

    /// Drives `future` to completion on the current thread.
    ///
    /// The future does not need to be `Send`: it is polled here, not on a
    /// worker. Tasks it `spawn`s *do* need to be `Send`.
    ///
    /// # Blocking
    ///
    /// This parks the calling thread between polls. Do not call it from inside a
    /// worker task: it would deadlock a worker slot. Use `spawn` there.
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        let waker = Waker::from(Arc::new(ThreadWaker {
            thread: std::thread::current(),
            notified: AtomicBool::new(false),
        }));
        let mut cx = Context::from_waker(&waker);

        loop {
            if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
                return output;
            }
            // Nothing to run and nothing to wait for: a future that returns
            // `Pending` without arming a waker would hang. Rather than spin, we
            // use a short timeout so that a buggy future becomes a slow test
            // instead of a hung one.
            std::thread::park_timeout(Duration::from_millis(10));
        }
    }

    /// Stops the reactor and the worker pool. Subsequent `spawn`s are dropped.
    pub fn shutdown(&self) {
        if !self.inner.shutdown.swap(true, Ordering::AcqRel) {
            self.inner.reactor.shutdown();
        }
    }
}

impl Drop for RuntimeInner {
    fn drop(&mut self) {
        // The reactor handle's own `Drop` joins the thread; nothing extra here
        // beyond documenting the ordering. Note that the worker pool is
        // intentionally left running until process exit: tearing it down while
        // other runtimes exist would be a use-after-free waiting to happen.
        let _ = &self.reactor;
    }
}

struct ThreadWaker {
    thread: std::thread::Thread,
    notified: AtomicBool,
}

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.notified.store(true, Ordering::Release);
        self.thread.unpark();
    }
}

/// Spawns a future onto the global worker pool.
///
/// The future runs on whichever worker is free; the returned [`JoinHandle`]
/// resolves once it finishes.
///
/// # Panics
///
/// Panics if called before [`Runtime::new`] has ever been called.
pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (task, handle) = executor::task::Task::new(future);
    // `schedule` performs the `Idle → Scheduled` transition *and* the enqueue,
    // so the worker that later pops this task observes a consistent state.
    task.schedule();
    handle
}

/// Yields execution back to the scheduler once.
///
/// Useful to keep a long loop from monopolising a worker.
pub async fn yield_now() {
    struct YieldNow(bool);
    impl Future for YieldNow {
        type Output = ();
        fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            if self.0 {
                return Poll::Ready(());
            }
            self.0 = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
    YieldNow(false).await
}
