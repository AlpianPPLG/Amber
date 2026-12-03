//! Synchronisation primitives.
//!
//! These exist so that examples and tests do not need to reach for a third-party
//! crate, and — more importantly — because writing them is the best way to
//! understand the waker protocol:
//!
//! * [`channel`] is a bounded MPSC queue. The send side is `Clone`; the receive
//!   side stores exactly one waker and is therefore `!Sync` in spirit, guarded
//!   by a mutex so it can be shared.

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// Creates a bounded MPSC channel holding at most `capacity` messages.
pub fn channel<T>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    let inner = Arc::new(Inner {
        queue: Mutex::new(VecDeque::with_capacity(capacity)),
        capacity,
        receiver_waker: Mutex::new(None),
        sender_waker: Mutex::new(None),
        senders: Mutex::new(1),
        closed: Mutex::new(false),
    });
    (
        Sender {
            inner: Arc::clone(&inner),
        },
        Receiver { inner },
    )
}

struct Inner<T> {
    queue: Mutex<VecDeque<T>>,
    capacity: usize,
    /// Waker of the receiving task.
    receiver_waker: Mutex<Option<Waker>>,
    /// Waker of *one* blocked sender. A bounded channel only needs one because
    /// `send` is not fair anyway; use a fair queue if that matters.
    sender_waker: Mutex<Option<Waker>>,
    /// Number of live `Sender` handles.
    senders: Mutex<usize>,
    closed: Mutex<bool>,
}

/// Sending half of a channel.
pub struct Sender<T> {
    inner: Arc<Inner<T>>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        *lock(&self.inner.senders) += 1;
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender").finish_non_exhaustive()
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let mut senders = lock(&self.inner.senders);
        *senders -= 1;
        let last = *senders == 0;
        drop(senders);
        if last {
            *lock(&self.inner.closed) = true;
            // Wake the receiver so it observes the closure.
            if let Some(waker) = lock(&self.inner.receiver_waker).take() {
                waker.wake();
            }
        }
    }
}

/// Error returned by [`Sender::try_send`] when the channel is full.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Full;

impl fmt::Display for Full {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("channel is full")
    }
}

impl std::error::Error for Full {}

/// Error returned when sending on a closed channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Closed;

impl fmt::Display for Closed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("channel is closed")
    }
}

impl std::error::Error for Closed {}

impl<T> Sender<T> {
    /// Sends without blocking.
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        if *lock(&self.inner.closed) {
            return Err(TrySendError::Closed(Closed));
        }
        let mut queue = lock(&self.inner.queue);
        if queue.len() >= self.inner.capacity {
            return Err(TrySendError::Full(value));
        }
        queue.push_back(value);
        drop(queue);

        if let Some(waker) = lock(&self.inner.receiver_waker).take() {
            waker.wake();
        }
        Ok(())
    }

    /// Sends, waiting for a free slot.
    pub async fn send(&self, value: T) -> Result<(), Closed> {
        let mut value = Some(value);
        std::future::poll_fn(|cx| {
            match self.try_send(value.take().expect("polled after completion")) {
                Ok(()) => Poll::Ready(Ok(())),
                Err(TrySendError::Full(returned)) => {
                    value = Some(returned);
                    *lock(&self.inner.sender_waker) = Some(cx.waker().clone());
                    // Re-check: the receiver may have drained the queue between
                    // the failed `try_send` and the waker registration.
                    if lock(&self.inner.queue).len() < self.inner.capacity {
                        cx.waker().wake_by_ref();
                    }
                    Poll::Pending
                }
                Err(TrySendError::Closed(err)) => Poll::Ready(Err(err)),
            }
        })
        .await
    }
}

/// Failure of [`Sender::try_send`], returning the value so it is not lost.
#[derive(Debug, PartialEq, Eq)]
pub enum TrySendError<T> {
    /// The channel is at capacity.
    Full(T),
    /// The receiver was dropped.
    Closed(Closed),
}

impl<T> TrySendError<T> {
    /// Recovers the unsent value.
    pub fn into_inner(self) -> Option<T> {
        match self {
            Self::Full(value) => Some(value),
            Self::Closed(_) => None,
        }
    }
}

/// Receiving half of a channel.
pub struct Receiver<T> {
    inner: Arc<Inner<T>>,
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receiver")
            .field("len", &lock(&self.inner.queue).len())
            .finish_non_exhaustive()
    }
}

impl<T> Receiver<T> {
    /// Receives without blocking.
    pub fn try_recv(&self) -> Option<T> {
        let mut queue = lock(&self.inner.queue);
        let value = queue.pop_front();
        drop(queue);
        if value.is_some()
            && let Some(waker) = lock(&self.inner.sender_waker).take()
        {
            waker.wake();
        }
        value
    }

    /// Receives the next message, or `None` once every sender is dropped and
    /// the queue is drained.
    pub async fn recv(&self) -> Option<T> {
        std::future::poll_fn(|cx: &mut Context<'_>| {
            if let Some(value) = self.try_recv() {
                return Poll::Ready(Some(value));
            }
            if *lock(&self.inner.closed) && lock(&self.inner.queue).is_empty() {
                return Poll::Ready(None);
            }
            *lock(&self.inner.receiver_waker) = Some(cx.waker().clone());
            // Closing race: a sender may have dropped just before the waker was
            // stored.
            if *lock(&self.inner.closed) && lock(&self.inner.queue).is_empty() {
                return Poll::Ready(None);
            }
            Poll::Pending
        })
        .await
    }
}
