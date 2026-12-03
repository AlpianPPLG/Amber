//! The work-stealing scheduler.
//!
//! # Topology
//!
//! ```text
//!                 spawn() from any thread
//!                           │
//!                           ▼
//!                 ┌───────────────────┐
//!                 │  injector (FIFO)  │  lock-free global queue
//!                 └─────────┬─────────┘
//!            steal_batch_and_pop
//!          ┌────────────────┼────────────────┐
//!          ▼                ▼                ▼
//!    ┌──────────┐     ┌──────────┐     ┌──────────┐
//!    │ worker 0 │     │ worker 1 │     │ worker N │
//!    │  deque   │◄────│  deque   │────►│  deque   │  snoop/steal
//!    └──────────┘     └──────────┘     └──────────┘
//! ```
//!
//! * Every worker owns a `crossbeam_deque::Worker`: a lock-free Chase–Lev
//!   deque. The owner pushes/pops at the **back** (LIFO, cache-hot); thieves
//!   steal from the **front** (oldest first).
//! * Non-worker callers push into the shared [`Injector`].
//! * An idle worker drains its deque, steals a batch from a peer (which lands in
//!   its own deque), then pulls a batch from the injector.
//! * Idle workers park with a *timed* wait. `unpark` is our only wake-up
//!   mechanism, so the hot path never touches a mutex.
//!
//! ## Why a timed park?
//!
//! `unpark` is idempotent and can be lost across the "check for work → park"
//! window only if we forget to re-check. We do re-check (`has_work`), but a
//! timeout is a cheap belt-and-braces guard: a lost wake-up costs at most one
//! tick of latency instead of a deadlock.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread::{self, Thread};
use std::time::Duration;

use crossbeam_deque::{Injector, Steal, Stealer, Worker as Queue};

use super::task::Task;

/// Polls a worker runs before voluntarily yielding the OS thread.
///
/// Without this, a task that loops on `yield_now().await` would sit at the back
/// of its own LIFO deque forever and its peers would never get a look in.
const COOP_BUDGET: u32 = 128;

/// How long an idle worker sleeps before re-checking for work.
const PARK_TIMEOUT: Duration = Duration::from_millis(50);

pub(crate) struct Scheduler {
    injector: Injector<Arc<Task>>,
    stealers: Box<[Stealer<Arc<Task>>]>,
    n: usize,
    /// Filled once, right after the worker threads are spawned.
    threads: OnceLock<Box<[Thread]>>,
    shutdown: AtomicBool,
    parked: AtomicUsize,
}

impl Scheduler {
    /// Spawns `n` workers and returns the shared scheduler.
    fn start(n: usize) -> Arc<Self> {
        let n = n.max(1);

        // `Queue` is `!Sync`, so each one is created here and moved into its
        // thread. Only the `Stealer` halves are shared.
        let mut queues = Vec::with_capacity(n);
        let mut stealers = Vec::with_capacity(n);
        for _ in 0..n {
            let queue = Queue::new_lifo();
            stealers.push(queue.stealer());
            queues.push(queue);
        }

        let this = Arc::new(Self {
            injector: Injector::new(),
            stealers: stealers.into_boxed_slice(),
            n,
            threads: OnceLock::new(),
            shutdown: AtomicBool::new(false),
            parked: AtomicUsize::new(0),
        });

        let mut handles = Vec::with_capacity(n);
        for (id, queue) in queues.into_iter().enumerate() {
            let scheduler = Arc::clone(&this);
            let handle = thread::Builder::new()
                .name(format!("ember-{id}"))
                .spawn(move || scheduler.worker_loop(id, queue))
                .expect("failed to spawn ember worker thread");
            handles.push(handle);
        }
        let threads: Box<[Thread]> = handles.iter().map(|h| h.thread().clone()).collect();
        // Cannot fail: we are the only writer.
        let _ = this.threads.set(threads);
        this
    }

    /// Number of worker threads.
    pub(crate) fn worker_count(&self) -> usize {
        self.n
    }

    /// The body of a worker thread.
    ///
    /// `id` is that worker's own index into `stealers`. It is needed so that
    /// [`Scheduler::steal`] never picks this worker's *own* deque as a victim:
    /// the owner and a thief must not touch the same deque concurrently, and
    /// the Chase–Lev algorithm explicitly requires the owner to be the only one
    /// performing `pop`/`push` at the back.
    fn worker_loop(&self, id: usize, local: Queue<Arc<Task>>) {
        let mut budget = COOP_BUDGET;
        loop {
            if self.shutdown.load(Ordering::Acquire) {
                // Drain whatever is left so `block_on` does not hang during
                // shutdown; then exit.
                while let Some(task) = local.pop() {
                    task.run();
                }
                return;
            }

            if let Some(task) = local.pop() {
                task.run();
                budget -= 1;
                if budget == 0 {
                    budget = COOP_BUDGET;
                    thread::yield_now();
                }
                continue;
            }

            if let Some(task) = self.steal(id, &local) {
                task.run();
                continue;
            }

            match self.injector.steal_batch_and_pop(&local) {
                Steal::Success(task) => {
                    task.run();
                    continue;
                }
                Steal::Retry => continue,
                Steal::Empty => {}
            }

            self.park();
        }
    }

    /// Tries to take one task from the front of a peer's deque. On success the
    /// rest of the batch is pushed onto *our* deque and we run the first one.
    ///
    /// `id` is our own worker index, skipped so that we never steal from (and
    /// thus concurrently mutate) our own deque.
    fn steal(&self, id: usize, local: &Queue<Arc<Task>>) -> Option<Arc<Task>> {
        if self.n < 2 {
            return None;
        }
        for offset in 1..self.n {
            let victim_index = (id + offset) % self.n;
            let victim = &self.stealers[victim_index];
            if victim.is_empty() {
                continue;
            }
            loop {
                match victim.steal_batch_and_pop(local) {
                    Steal::Success(task) => return Some(task),
                    // A concurrent thief beat us to it; try another victim
                    // rather than spinning on the same one.
                    Steal::Retry => break,
                    Steal::Empty => break,
                }
            }
        }
        None
    }

    fn park(&self) {
        self.parked.fetch_add(1, Ordering::AcqRel);
        // Close the lost-wakeup window: if work arrived while we were
        // deciding to park, go back to work immediately.
        if self.has_work() {
            self.parked.fetch_sub(1, Ordering::AcqRel);
            return;
        }
        thread::park_timeout(PARK_TIMEOUT);
        self.parked.fetch_sub(1, Ordering::AcqRel);
    }

    fn has_work(&self) -> bool {
        !self.injector.is_empty() || self.stealers.iter().any(|s| !s.is_empty())
    }

    /// Enqueues a task; called from any thread.
    pub(crate) fn enqueue(&self, task: Arc<Task>) {
        self.injector.push(task);
        self.notify();
    }

    /// Wakes one parked worker, if any.
    ///
    /// We deliberately wake only *one*: waking all of them on every `spawn`
    /// turns a cheap operation into a thundering herd. The woken worker steals
    /// a batch from the injector, which keeps the remaining work visible.
    fn notify(&self) {
        if self.parked.load(Ordering::Acquire) == 0 {
            return;
        }
        if let Some(threads) = self.threads.get() {
            // Spread wake-ups; `parked > 0` guarantees at least one sleeper.
            let idx = self.injector.len() % threads.len();
            threads[idx].unpark();
        }
    }

    /// Asks every worker to stop after its current task.
    pub(crate) fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(threads) = self.threads.get() {
            for thread in threads.iter() {
                thread.unpark();
            }
        }
    }
}

static SCHEDULER: OnceLock<Arc<Scheduler>> = OnceLock::new();

/// Returns the global scheduler, starting it on first use.
fn global() -> &'static Arc<Scheduler> {
    SCHEDULER.get_or_init(|| Scheduler::start(configured_workers()))
}

/// Worker count: `EMBER_WORKERS`, else the number of available CPUs.
fn configured_workers() -> usize {
    std::env::var("EMBER_WORKERS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|n| *n > 0)
        .unwrap_or_else(|| {
            thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
        })
}

/// Enqueues `task` on the global scheduler.
///
/// This performs the *unconditional* push; callers are responsible for the
/// state transition that makes the task eligible. Use [`Task::schedule`] unless
/// you have already won the `Idle → Scheduled` CAS.
pub(crate) fn push(task: Arc<Task>) {
    global().enqueue(task);
}

/// Number of worker threads backing the global scheduler.
pub(crate) fn workers() -> usize {
    global().worker_count()
}

/// Stops the global scheduler (used by tests and by `Runtime::shutdown`).
pub(crate) fn shutdown() {
    if let Some(scheduler) = SCHEDULER.get() {
        scheduler.shutdown();
    }
}
