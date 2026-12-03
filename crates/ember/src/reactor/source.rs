//! Readiness registrations.
//!
//! A [`Registration`] is a *handle*: a small struct naming an entry in the
//! reactor's generational slab. The mutable state (waker, last readiness) lives
//! in [`RegistrationState`], which the reactor shares behind an `Arc`.
//!
//! Splitting the two is what lets a future hold a `Registration` by value — no
//! lifetime parameter, no `Arc` in the public API — while the reactor keeps its
//! own reference to the state.
//!
//! The slab key is a *generational* token: see [`crate::util::slab`] for why a
//! plain index is not enough when the kernel can deliver events for a slot that
//! has since been reused.

use std::os::fd::RawFd;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::Waker;

use crate::util::slab::Key;

/// What a task is waiting for.
///
/// Encoded as bits so the registration can store it in an atomic and narrow the
/// scope of a re-arm to exactly what the current operation needs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Interest {
    pub(crate) readable: bool,
    pub(crate) writable: bool,
}

impl Interest {
    pub(crate) const READ: Self = Self {
        readable: true,
        writable: false,
    };
    pub(crate) const WRITE: Self = Self {
        readable: false,
        writable: true,
    };
    pub(crate) const BOTH: Self = Self {
        readable: true,
        writable: true,
    };

    pub(crate) const fn bits(self) -> u8 {
        (self.readable as u8) | ((self.writable as u8) << 1)
    }

    pub(crate) const fn from_bits(bits: u8) -> Self {
        Self {
            readable: bits & 1 != 0,
            writable: bits & 2 != 0,
        }
    }
}

/// Events reported by the kernel for one file descriptor.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Readiness {
    /// The descriptor is readable, or a listener has a pending connection.
    pub readable: bool,
    /// The descriptor is writable.
    pub writable: bool,
    /// The peer performed an orderly shutdown.
    pub closed: bool,
    /// The kernel reported `EPOLLERR`.
    pub error: bool,
}

impl Readiness {
    /// Decodes the raw `epoll` event mask.
    pub(crate) fn from_epoll(events: u32) -> Self {
        const HANGUP: u32 = (libc::EPOLLHUP | libc::EPOLLRDHUP) as u32;
        Self {
            readable: events & libc::EPOLLIN as u32 != 0,
            writable: events & libc::EPOLLOUT as u32 != 0,
            closed: events & HANGUP != 0,
            error: events & libc::EPOLLERR as u32 != 0,
        }
    }

    /// True when any condition is set.
    pub fn any(self) -> bool {
        self.readable || self.writable || self.closed || self.error
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// Shared half of a registration, owned by the reactor's table.
pub(crate) struct RegistrationState {
    /// Generational slab key; also the `epoll` token.
    pub(crate) key: Key,
    pub(crate) fd: RawFd,
    /// The interest of the operation that caused the *current* arming.
    ///
    /// This changes per operation: a socket registered when readiness was
    /// `BOTH` may be re-armed for `READ` only when the task is blocked in
    /// `read`. Arming `EPOLLIN|EPOLLOUT` while waiting for readability is a
    /// correctness bug with `EPOLLONESHOT`: the (almost always) writable socket
    /// fires an `EPOLLOUT` event immediately, consumes the one-shot, and the
    /// task is left waiting for an `EPOLLIN` that will never be re-armed.
    interest: Mutex<Interest>,
    waker: Mutex<Option<Waker>>,
    ready: Mutex<Readiness>,
    /// Bits of the interest the kernel is currently armed for; `0` means the
    /// registration is not armed at all.
    ///
    /// Keeping this separate from the `armed` boolean is essential. The fd may
    /// be armed for `READ` when the task then blocks in `write`: the kernel
    /// would wait for an `EPOLLIN` that never comes while the task needs
    /// `EPOLLOUT`. Comparing the armed bits with the wanted bits is what forces
    /// a re-arm in that case.
    armed: AtomicU8,
}

impl RegistrationState {
    pub(crate) fn new(key: Key, fd: RawFd, interest: Interest) -> Self {
        Self {
            key,
            fd,
            interest: Mutex::new(interest),
            waker: Mutex::new(None),
            ready: Mutex::new(Readiness::default()),
            armed: AtomicU8::new(0),
        }
    }

    /// The interest of the currently pending operation.
    pub(crate) fn interest(&self) -> Interest {
        *lock(&self.interest)
    }

    /// Sets the interest for the next arming.
    pub(crate) fn set_interest(&self, interest: Interest) {
        *lock(&self.interest) = interest;
    }

    /// Records that the kernel armed this registration for the `interest` that
    /// was submitted with the `epoll_ctl` call.
    pub(crate) fn mark_armed(&self, interest: Interest) {
        self.armed.store(interest.bits(), Ordering::Release);
    }

    /// Records a readiness event and returns the waker to notify, if any.
    ///
    /// Consuming the waker here is essential: with `EPOLLONESHOT` the kernel
    /// will not deliver another event until we re-arm, so a task that missed
    /// this wake-up would hang forever.
    pub(crate) fn set_ready(&self, readiness: Readiness) -> Option<Waker> {
        *lock(&self.ready) = readiness;
        // The one-shot is spent regardless of which event arrived.
        self.armed.store(0, Ordering::Release);
        lock(&self.waker).take()
    }

    /// Stores the current task's waker, avoiding a clone when unchanged.
    pub(crate) fn set_waker(&self, waker: &Waker) {
        let mut slot = lock(&self.waker);
        match &*slot {
            Some(existing) if existing.will_wake(waker) => {}
            _ => *slot = Some(waker.clone()),
        }
    }

    /// Takes the pending readiness, if any.
    pub(crate) fn take_ready(&self) -> Option<Readiness> {
        let mut ready = lock(&self.ready);
        if ready.any() {
            let taken = *ready;
            *ready = Readiness::default();
            Some(taken)
        } else {
            None
        }
    }

    /// Observes the pending readiness without consuming it.
    pub(crate) fn peek_ready(&self) -> Readiness {
        *lock(&self.ready)
    }

    /// Returns unused flags to the pending set, so a later operation can use
    /// them. Without this, a registration armed for both directions would lose
    /// a `writable` event consumed while waiting for a `readable` one.
    pub(crate) fn put_back(&self, readiness: Readiness) {
        let mut ready = lock(&self.ready);
        ready.readable |= readiness.readable;
        ready.writable |= readiness.writable;
        ready.closed |= readiness.closed;
        ready.error |= readiness.error;
    }

    /// Whether the kernel is armed for exactly `needed`.
    ///
    /// A stale arming for a *different* interest must count as "not armed": the
    /// kernel is waiting for an event the caller does not care about. See the
    /// `armed` field docs.
    pub(crate) fn is_armed_for(&self, needed: Interest) -> bool {
        self.armed.load(Ordering::Acquire) & needed.bits() == needed.bits()
    }

    /// The raw armed-interest bits, for diagnostics.
    pub(crate) fn armed_bits(&self) -> u8 {
        self.armed.load(Ordering::Relaxed)
    }
}

impl std::fmt::Debug for RegistrationState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegistrationState")
            .field("key", &self.key)
            .field("fd", &self.fd)
            .field("interest", &self.interest())
            .field("armed", &self.armed.load(Ordering::Relaxed))
            .finish()
    }
}

/// A handle to a registered descriptor.
///
/// Dropping the handle deregisters the fd. The handle is `Send + Sync` and may
/// be stored inside a future.
#[derive(Debug)]
pub(crate) struct Registration {
    state: Arc<RegistrationState>,
}

impl Registration {
    pub(crate) fn new(state: Arc<RegistrationState>) -> Self {
        Self { state }
    }

    pub(crate) fn state(&self) -> &Arc<RegistrationState> {
        &self.state
    }
}
