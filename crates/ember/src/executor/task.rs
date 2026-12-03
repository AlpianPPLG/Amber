//! The task machinery: a type-erased future, its join handle, and the wake
//! protocol.
//!
//! # Why a separate [`Task`] type?
//!
//! A spawned future is polled by *someone else* than the thread that created it,
//! and can be woken from a third thread (the reactor, a timer, another worker).
//! So the future has to live on the heap, be reference counted, and be safe to
//! wake concurrently.
//!
//! # The state machine
//!
//! The single most important invariant of an executor is: **a future is polled
//! by at most one thread at a time**. Getting this wrong is not a performance
//! bug, it is undefined behaviour — two `&mut` to the same future.
//!
//! A naive design uses a `queued: bool` that is set before enqueueing and
//! cleared before polling:
//!
//! ```text
//!   run():  queued = false; poll(); ...
//!   wake(): if !queued { queued = true; enqueue() }
//! ```
//!
//! That is subtly broken. If the future self-wakes *during* `poll` (which
//! `yield_now` does), `queued` becomes `true` and the task is enqueued while the
//! current worker is still inside `poll`. A thief can pick it up immediately and
//! poll the same future concurrently. Every tutorial that stops at the boolean
//! has this bug.
//!
//! Ember uses a four-state machine instead, transitioned only by `compare_exchange`:
//!
//! ```text
//!            schedule()                    popped by a worker
//!   ┌──────┐  CAS   ┌───────────┐   CAS    ┌─────────┐
//!   │ IDLE │───────►│ SCHEDULED │─────────►│ RUNNING │
//!   └──────┘        └───────────┘          └────┬────┘
//!      ▲                                        │
//!      │  poll → Pending, no wake               │ wake() during poll
//!      └────────────────────────────────────────┤ CAS
//!                                               ▼
//!                                          ┌──────────┐
//!                                          │ NOTIFIED │
//!                                          └────┬─────┘
//!                                               │ run() finishes:
//!                                               │ CAS NOTIFIED→SCHEDULED,
//!                                               │ re-enqueue
//!                                               ▼
//!   (loop)                                  [queued again]
//! ```
//!
//! * `schedule()` only enqueues on the `IDLE → SCHEDULED` transition, or records
//!   a pending wake on `RUNNING → NOTIFIED`. It never enqueues a running task.
//! * After `poll` returns `Pending`, `run()` tries `NOTIFIED → SCHEDULED`. If a
//!   wake arrived meanwhile, the task goes back on a queue; if not, it becomes
//!   `IDLE` and waits.
//! * A wake that arrives after the task became `IDLE` wins the `IDLE →
//!   SCHEDULED` CAS and enqueues exactly once. No wake-up is ever lost, and no
//!   task is ever in two queues.

use std::any::Any;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use super::scheduler;

/// The boxed, type-erased future stored inside a [`Task`].
pub(crate) type BoxFuture = std::pin::Pin<Box<dyn Future<Output = Box<dyn Any + Send>> + Send>>;

/// Task lifecycle state. See the module docs for the transition diagram.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
enum State {
    /// Not queued, not running. Waiting for a wake.
    Idle = 0,
    /// Sitting in exactly one run queue.
    Scheduled = 1,
    /// Currently being polled by a worker.
    Running = 2,
    /// A wake arrived while `Running`. Must be re-queued when `run` finishes.
    Notified = 3,
}

impl State {
    const fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::Idle,
            1 => Self::Scheduled,
            2 => Self::Running,
            _ => Self::Notified,
        }
    }
}

/// A spawned task.
pub(crate) struct Task {
    /// `None` only while the future is being polled (it is moved out so that
    /// user code can `spawn`/`drop` without the mutex held).
    future: Mutex<Option<BoxFuture>>,
    /// Where the output (or the panic) is delivered.
    join: Arc<JoinState>,
    /// The lifecycle state, see [`State`].
    state: AtomicU8,
}

impl Task {
    /// Creates a task and the handle used to await its output.
    pub(crate) fn new<F>(future: F) -> (Arc<Self>, JoinHandle<F::Output>)
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let join = Arc::new(JoinState {
            slot: Mutex::new(None),
            waker: Mutex::new(None),
        });
        let boxed: BoxFuture = Box::pin(async move {
            let output = future.await;
            Box::new(output) as Box<dyn Any + Send>
        });
        let task = Arc::new(Self {
            future: Mutex::new(Some(boxed)),
            join: Arc::clone(&join),
            state: AtomicU8::new(State::Idle as u8),
        });
        (task, JoinHandle {
            state: join,
            _output: std::marker::PhantomData,
        })
    }

    /// Wakes the task: enqueues it, or records a pending wake if it is running.
    pub(crate) fn schedule(self: &Arc<Self>) {
        let mut current = self.state.load(Ordering::Acquire);
        loop {
            let next = match State::from_u8(current) {
                // The only transition that pushes onto a queue.
                State::Idle => State::Scheduled,
                // Already queued: nothing to do. This is what keeps a task from
                // appearing in two queues.
                State::Scheduled => return,
                // Running: remember the wake; `run` will re-enqueue on exit.
                State::Running => State::Notified,
                // A wake is already pending; it would be redundant.
                State::Notified => return,
            };

            match self.state.compare_exchange_weak(
                current,
                next as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    if next == State::Scheduled {
                        scheduler::push(Arc::clone(self));
                    }
                    return;
                }
                Err(observed) => current = observed,
            }
        }
    }

    /// Polls the future once. Called only by a worker thread, and only after the
    /// task was taken from a queue, so the `Scheduled → Running` transition is
    /// guaranteed to succeed.
    pub(crate) fn run(self: &Arc<Self>) {
        let previous = self.state.swap(State::Running as u8, Ordering::AcqRel);
        debug_assert_eq!(
            State::from_u8(previous),
            State::Scheduled,
            "a task was polled without being scheduled"
        );

        let mut slot = match self.future.lock() {
            Ok(slot) => slot,
            Err(poisoned) => poisoned.into_inner(),
        };
        let Some(mut future) = slot.take() else {
            // A cancelled task: the future was dropped. Nothing to poll.
            drop(slot);
            self.state.store(State::Idle as u8, Ordering::Release);
            return;
        };
        drop(slot);

        let waker = Waker::from(Arc::clone(self));
        let mut cx = Context::from_waker(&waker);

        // Panic isolation: a panicking task must not take down the worker and
        // the panic must be reported through the join handle.
        let poll = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            future.as_mut().poll(&mut cx)
        }));

        match poll {
            Ok(Poll::Ready(output)) => {
                drop(future);
                self.state.store(State::Idle as u8, Ordering::Release);
                self.join.complete(Ok(output));
            }
            Ok(Poll::Pending) => {
                if let Ok(mut slot) = self.future.lock() {
                    *slot = Some(future);
                }
                // If a wake arrived during the poll, `state` is `Notified` and
                // we must re-enqueue; otherwise go idle.
                match self.state.compare_exchange(
                    State::Notified as u8,
                    State::Scheduled as u8,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => scheduler::push(Arc::clone(self)),
                    Err(_) => {
                        // No wake arrived: go idle. A wake racing with this
                        // store either sees `Running` (and becomes `Notified`,
                        // which we then miss) — so we must use a CAS here too.
                        match self.state.compare_exchange(
                            State::Running as u8,
                            State::Idle as u8,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        ) {
                            Ok(_) => {}
                            Err(_) => {
                                // The wake won the race: it set `Notified` and
                                // expects us to re-enqueue.
                                self.state
                                    .store(State::Scheduled as u8, Ordering::Release);
                                scheduler::push(Arc::clone(self));
                            }
                        }
                    }
                }
            }
            Err(payload) => {
                drop(future);
                self.state.store(State::Idle as u8, Ordering::Release);
                self.join.complete(Err(JoinError::panicked(payload)));
            }
        }
    }
}

impl Wake for Task {
    fn wake(self: Arc<Self>) {
        self.schedule();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.schedule();
    }
}

/// Shared cell between a [`Task`] and its [`JoinHandle`].
struct JoinState {
    slot: Mutex<Option<Result<Box<dyn Any + Send>, JoinError>>>,
    waker: Mutex<Option<Waker>>,
}

impl JoinState {
    fn complete(&self, result: Result<Box<dyn Any + Send>, JoinError>) {
        let mut slot = match self.slot.lock() {
            Ok(slot) => slot,
            Err(poisoned) => poisoned.into_inner(),
        };
        *slot = Some(result);
        drop(slot);

        let waker = self.waker.lock().ok().and_then(|mut w| w.take());
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn poll(&self, cx: &mut Context<'_>) -> Poll<Result<Box<dyn Any + Send>, JoinError>> {
        let mut slot = match self.slot.lock() {
            Ok(slot) => slot,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(result) = slot.take() {
            return Poll::Ready(result);
        }
        drop(slot);

        let mut waker = match self.waker.lock() {
            Ok(waker) => waker,
            Err(poisoned) => poisoned.into_inner(),
        };
        // Store the waker, then re-check: the task may have finished in
        // between, and its completion would have found no waker to notify.
        *waker = Some(cx.waker().clone());
        drop(waker);

        let mut slot = match self.slot.lock() {
            Ok(slot) => slot,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(result) = slot.take() {
            Poll::Ready(result)
        } else {
            Poll::Pending
        }
    }
}

/// An owned handle to a spawned task.
///
/// Awaiting the handle yields `Ok(output)` once the task finishes, or
/// [`JoinError`] if the task panicked.
pub struct JoinHandle<T> {
    state: Arc<JoinState>,
    _output: std::marker::PhantomData<fn() -> T>,
}

impl<T> JoinHandle<T> {
    /// Returns `true` if the task has completed and its output is ready.
    pub fn is_finished(&self) -> bool {
        self.state
            .slot
            .lock()
            .map(|slot| slot.is_some())
            .unwrap_or(false)
    }
}

impl<T> fmt::Debug for JoinHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinHandle")
            .field("finished", &self.is_finished())
            .finish()
    }
}

impl<T: 'static> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.state.poll(cx) {
            Poll::Ready(Ok(output)) => match output.downcast::<T>() {
                Ok(value) => Poll::Ready(Ok(*value)),
                Err(_) => unreachable!("JoinHandle output type mismatch (runtime bug)"),
            },
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Error returned when awaiting a [`JoinHandle`] whose task panicked.
#[derive(Clone, PartialEq, Eq)]
pub struct JoinError {
    message: Option<Box<str>>,
}

impl JoinError {
    fn panicked(payload: Box<dyn Any + Send>) -> Self {
        let message = if let Some(s) = payload.downcast_ref::<&'static str>() {
            Some((*s).into())
        } else if let Some(s) = payload.downcast_ref::<String>() {
            Some(s.as_str().into())
        } else {
            None
        };
        Self { message }
    }

    /// Always `true`; kept for forward compatibility with cancellation.
    #[must_use]
    pub fn is_panic(&self) -> bool {
        true
    }

    /// The panic message, when the payload was a string.
    #[must_use]
    pub fn message(&self) -> Option<&str> {
        self.message.as_deref()
    }
}

impl fmt::Debug for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinError")
            .field("message", &self.message)
            .finish()
    }
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.message {
            Some(msg) => write!(f, "task panicked: {msg}"),
            None => f.write_str("task panicked"),
        }
    }
}

impl std::error::Error for JoinError {}
