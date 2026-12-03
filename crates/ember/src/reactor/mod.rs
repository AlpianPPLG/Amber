//! The reactor: `epoll` + timer wheel, driven by one background thread.
//!
//! # Two event sources, one loop
//!
//! ```text
//!                    ┌──────────────────────────────┐
//!   timeout = min(   │  epoll_wait(timeout)         │
//!     next timer,    │        │                     │
//!     500 ms)   ─────┼────────┤                     │
//!                    │        ├─► readiness ─► wake task
//!                    │        └─► timeout   ─► wake task
//!                    └──────────────────────────────┘
//! ```
//!
//! One thread owns the `epoll` instance and the [`TimerWheel`]. It blocks in
//! `epoll_wait` with a timeout derived from the earliest timer, so I/O
//! readiness and timeouts are multiplexed by a single wait.
//!
//! # `EPOLLONESHOT`: why and how
//!
//! Each descriptor is registered with `EPOLLONESHOT`, so the kernel delivers
//! **at most one** event per arming. On delivery the reactor marks the
//! registration un-armed, stores the readiness and wakes the task. When the
//! task polls again and still cannot make progress, it re-arms with
//! `EPOLL_CTL_MOD`.
//!
//! Why not level-triggered? A level-triggered fd that stays readable (a socket
//! with more buffered data than the task consumed) makes `epoll_wait` return
//! immediately, every time: a busy loop that pegs a core. Oneshot converts that
//! into an explicit re-arm, which the task only performs after it observed
//! `WouldBlock` or otherwise decided it must wait again.
//!
//! Why not edge-triggered with a persistent registration? It saves one
//! `epoll_ctl` per poll but requires *every* read loop to drain until
//! `WouldBlock`. A generic `AsyncRead` future cannot promise that, so oneshot is
//! the safe default. (Tokio made the same call.)
//!
//! # Stale events and the generational slab
//!
//! `epoll_event::u64` carries a [`Key`]: a slot index *plus* a generation
//! counter. If an fd is closed and its slot reused, an event already queued in
//! the kernel for the old fd carries the old generation and is discarded on
//! lookup instead of waking the new occupant. See [`crate::util::slab`].
//!
//! # Waking the loop
//!
//! Registrations and timers may be created from any worker thread. An
//! `eventfd` is registered on the same `epoll` instance; writing 8 bytes makes
//! `epoll_wait` return, at which point the loop recomputes its timeout.

pub(crate) mod source;

use std::fmt;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use source::{Interest, Readiness, Registration, RegistrationState};

use crate::time::wheel::TimerWheel;
use crate::util::slab::{Key, Slab};

/// Events fetched per `epoll_wait`. 1024 drains most bursts in one syscall and
/// keeps the buffer (16 KiB) comfortably inside L2.
const EVENT_BUFFER: usize = 1024;

/// Upper bound on a single `epoll_wait` sleep, so shutdown and reconfiguration
/// cannot be starved by a very long timer.
const MAX_BLOCK: Duration = Duration::from_millis(500);

/// Token that identifies the wake-up `eventfd`. Generation 0, index
/// `u32::MAX`, which a slab key can never produce in practice (the slab would
/// need four billion slots). Still, `Shared::arm` masks the key so there is no
/// ambiguity: see [`Shared::arm`].
const WAKE_TOKEN: u64 = u64::MAX;

/// Marks a key as "not a registration" in the kernel token. The top bit of the
/// 64-bit token is reserved for this purpose; slab keys are packed as
/// `(generation << 32) | index`, so generation values of `0x8000_0000` and
/// above would collide. The reactor never issues that many generations.
const WAKE_BIT: u64 = 1 << 63;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// State shared between the reactor thread and all handles.
struct Shared {
    /// The `epoll` instance. Kept here so `register`/`rearm` can call
    /// `epoll_ctl` from a worker thread without a round-trip.
    epoll: OwnedFd,
    /// The `eventfd` write end.
    wake_write: OwnedFd,
    /// Live registrations, keyed by generational slab key.
    registrations: Mutex<Slab<Arc<RegistrationState>>>,
    /// The timer wheel.
    timers: Arc<TimerWheel>,
    /// Set by [`ReactorHandle::shutdown`].
    shutdown: AtomicBool,
}

impl Shared {
    /// Pokes the reactor loop. Safe from any thread; cheap and idempotent.
    fn poke(&self) {
        let value: u64 = 1;
        // SAFETY: `wake_write` is a live eventfd for as long as `self` lives,
        // and `value` is exactly the 8 bytes an eventfd write expects.
        #[allow(unsafe_code)]
        let _ = unsafe {
            libc::write(
                self.wake_write.as_raw_fd(),
                std::ptr::from_ref(&value).cast(),
                std::mem::size_of::<u64>(),
            )
        };
    }

    /// Arms (or re-arms) `fd` in `epoll` for `interest`, tagged with `key`.
    ///
    /// `fresh` selects `EPOLL_CTL_ADD` versus `EPOLL_CTL_MOD`. It must be passed
    /// explicitly: inferring it from "is the key in our table?" is wrong, because
    /// a freshly registered entry is already in the table before the fd has ever
    /// been added to `epoll`. Getting this backwards yields `ENOENT` from
    /// `epoll_ctl`.
    fn arm(
        &self,
        key: Key,
        fd: RawFd,
        interest: Interest,
        fresh: bool,
    ) -> io::Result<()> {
        let mut flags = libc::EPOLLONESHOT as u32;
        if interest.readable {
            flags |= libc::EPOLLIN as u32;
        }
        if interest.writable {
            flags |= libc::EPOLLOUT as u32;
        }
        // Hang-up and error reporting are free and make EOF observable.
        flags |= (libc::EPOLLRDHUP | libc::EPOLLERR | libc::EPOLLHUP) as u32;

        let mut event = libc::epoll_event {
            events: flags,
            u64: key.raw(),
        };

        let op = if fresh {
            libc::EPOLL_CTL_ADD
        } else {
            libc::EPOLL_CTL_MOD
        };

        // SAFETY: `self.epoll` and `fd` are live descriptors owned by others;
        // `event` outlives the call.
        #[allow(unsafe_code)]
        let rc = unsafe { libc::epoll_ctl(self.epoll.as_raw_fd(), op, fd, &mut event) };

        if rc == -1 {
            let err = io::Error::last_os_error();
            // `EEXIST` means a stale registration for this fd is still in the
            // kernel (the user re-registered the same fd). Retry as MOD.
            if fresh && err.raw_os_error() == Some(libc::EEXIST) {
                #[allow(unsafe_code)]
                let rc = unsafe {
                    libc::epoll_ctl(self.epoll.as_raw_fd(), libc::EPOLL_CTL_MOD, fd, &mut event)
                };
                if rc == -1 {
                    return Err(io::Error::last_os_error());
                }
                return Ok(());
            }
            return Err(err);
        }
        Ok(())
    }
}

/// A cheap, cloneable handle to the reactor.
#[derive(Clone)]
pub struct ReactorHandle {
    shared: Arc<Shared>,
    thread: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl fmt::Debug for ReactorHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReactorHandle")
            .field("timers", &self.shared.timers.len())
            .field("registrations", &lock(&self.shared.registrations).len())
            .finish_non_exhaustive()
    }
}

impl ReactorHandle {
    /// Creates the reactor and starts its thread.
    pub(crate) fn start() -> io::Result<Self> {
        let epoll = create_epoll()?;
        let (wake_read, wake_write) = create_eventfd()?;

        // Edge-triggered: one write makes the eventfd readable; the loop drains
        // it in a single `read`.
        let mut event = libc::epoll_event {
            events: (libc::EPOLLIN as u32) | (libc::EPOLLET as u32),
            u64: WAKE_TOKEN,
        };
        // SAFETY: both fds are live; `event` outlives the call.
        #[allow(unsafe_code)]
        let rc = unsafe {
            libc::epoll_ctl(
                epoll.as_raw_fd(),
                libc::EPOLL_CTL_ADD,
                wake_read.as_raw_fd(),
                &mut event,
            )
        };
        if rc == -1 {
            return Err(io::Error::last_os_error());
        }

        let shared = Arc::new(Shared {
            epoll,
            wake_write,
            registrations: Mutex::new(Slab::new()),
            timers: Arc::new(TimerWheel::new()),
            shutdown: AtomicBool::new(false),
        });

        let worker = Arc::clone(&shared);
        let thread = thread::Builder::new()
            .name("ember-reactor".into())
            .spawn(move || reactor_loop(worker, wake_read))
            .map_err(io::Error::other)?;

        Ok(Self {
            shared,
            thread: Arc::new(Mutex::new(Some(thread))),
        })
    }

    /// Registers `fd` for `interest`.
    pub(crate) fn register(&self, fd: RawFd, interest: Interest) -> io::Result<Registration> {
        // `insert_with` hands us the key before the value exists, so the state
        // can carry its own `epoll` token.
        let state = {
            let mut registrations = lock(&self.shared.registrations);
            let key = registrations.insert_with(|key| {
                Arc::new(RegistrationState::new(key, fd, interest))
            });
            // Clone the `Arc` we just stored so the handle shares the state.
            registrations.get(key).cloned().expect("just inserted")
        };

        self.shared.arm(state.key, fd, interest, true)?;
        state.mark_armed(interest);
        self.shared.poke();
        Ok(Registration::new(state))
    }

    /// Re-arms a registration for the interest of its current operation.
    ///
    /// The caller is responsible for having set the interest via
    /// [`RegistrationState::set_interest`] first; see
    /// [`crate::reactor::source::RegistrationState`] for why per-operation
    /// interest is required with `EPOLLONESHOT`.
    pub(crate) fn rearm(&self, registration: &Registration) -> io::Result<()> {
        let state = registration.state();
        let interest = state.interest();
        self.shared.arm(state.key, state.fd, interest, false)?;
        state.mark_armed(interest);
        Ok(())
    }

    /// Removes a registration. Safe to call twice.
    pub(crate) fn deregister(&self, registration: &Registration) {
        let state = registration.state();
        lock(&self.shared.registrations).remove(state.key);
        // SAFETY: the fd is owned by the caller; a stale fd simply yields
        // `ENOENT`, which we ignore.
        #[allow(unsafe_code)]
        let _ = unsafe {
            libc::epoll_ctl(
                self.shared.epoll.as_raw_fd(),
                libc::EPOLL_CTL_DEL,
                state.fd,
                std::ptr::null_mut(),
            )
        };
    }

    /// Schedules a timer.
    pub(crate) fn timer(&self, duration: Duration) -> crate::time::wheel::Timer {
        let timer = self.shared.timers.insert(duration);
        self.shared.poke();
        timer
    }

    /// Pokes the loop so it recomputes its wait timeout.
    pub(crate) fn poke(&self) {
        self.shared.poke();
    }

    /// Stops the reactor thread.
    pub(crate) fn shutdown(&self) {
        self.shared.shutdown.store(true, Ordering::Release);
        self.shared.poke();
    }

    /// Number of pending timers, for diagnostics.
    pub fn timer_count(&self) -> u64 {
        self.shared.timers.len()
    }

    /// Number of live registrations, for diagnostics.
    pub fn registration_count(&self) -> usize {
        lock(&self.shared.registrations).len()
    }

    /// Dumps every live registration. Diagnostics only; allocates and locks.
    pub fn debug_dump(&self) -> Vec<String> {
        let registrations = lock(&self.shared.registrations);
        registrations
            .iter()
            .map(|(key, state)| {
                format!(
                    "{key:?} fd={} interest={:?} armed={:#04b} ready={:?}",
                    state.fd,
                    state.interest(),
                    state.armed_bits(),
                    state.peek_ready()
                )
            })
            .collect()
    }
}

impl Drop for ReactorHandle {
    fn drop(&mut self) {
        if Arc::strong_count(&self.shared) > 1 {
            return;
        }
        self.shared.shutdown.store(true, Ordering::Release);
        self.shared.poke();
        if let Ok(mut slot) = self.thread.lock()
            && let Some(handle) = slot.take()
        {
            let _ = handle.join();
        }
    }
}

/// The reactor loop proper.
fn reactor_loop(shared: Arc<Shared>, wake_read: OwnedFd) {
    let mut events = vec![libc::epoll_event { events: 0, u64: 0 }; EVENT_BUFFER];

    while !shared.shutdown.load(Ordering::Acquire) {
        // 1. Fire due timers before blocking: one that elapsed while we were
        //    busy must not be delayed by the next wait.
        shared.timers.advance(Instant::now());

        // 2. Sleep until the earliest timer, capped.
        let timeout = shared
            .timers
            .next_deadline_in()
            .map_or(MAX_BLOCK, |d| d.min(MAX_BLOCK));
        let timeout_ms = i32::try_from(timeout.as_millis()).unwrap_or(i32::MAX).max(0);

        // SAFETY: `events` has `EVENT_BUFFER` slots and we pass that length.
        #[allow(unsafe_code)]
        let n = unsafe {
            libc::epoll_wait(
                shared.epoll.as_raw_fd(),
                events.as_mut_ptr(),
                EVENT_BUFFER as i32,
                timeout_ms,
            )
        };

        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }

        // 3. Collect wakers under the lock, wake outside it: a waker may
        //    immediately register another fd, which needs the lock.
        let mut wakers = Vec::new();
        for event in &events[..n as usize] {
            if event.u64 & WAKE_BIT != 0 {
                drain_eventfd(&wake_read);
                continue;
            }
            let key = Key::from_raw(event.u64);
            let state = match lock(&shared.registrations).get(key).cloned() {
                // `None` means a stale token: the slot was reused or removed.
                Some(state) => state,
                None => continue,
            };
            let readiness = Readiness::from_epoll(event.events);
            if let Some(waker) = state.set_ready(readiness) {
                wakers.push(waker);
            }
        }
        for waker in wakers {
            waker.wake();
        }
    }
}

fn drain_eventfd(fd: &OwnedFd) {
    let mut buf = [0u8; 8];
    // SAFETY: `buf` is the 8 bytes an eventfd read expects.
    #[allow(unsafe_code)]
    let _ = unsafe { libc::read(fd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
}

fn create_epoll() -> io::Result<OwnedFd> {
    // SAFETY: returns a fresh fd or -1.
    #[allow(unsafe_code)]
    let fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
    if fd == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: we created `fd` and own it.
    #[allow(unsafe_code)]
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn create_eventfd() -> io::Result<(OwnedFd, OwnedFd)> {
    // SAFETY: returns a fresh fd or -1.
    #[allow(unsafe_code)]
    let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
    if fd == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: we created `fd` and own it.
    #[allow(unsafe_code)]
    let read = unsafe { OwnedFd::from_raw_fd(fd) };
    let write = read.try_clone()?;
    Ok((read, write))
}

/// Process-global reactor, created on first use.
static REACTOR: OnceLock<ReactorHandle> = OnceLock::new();

/// Returns a handle to the process-global reactor.
///
/// This is public because diagnostics and tooling need it; application code
/// should not need to touch the reactor directly.
///
/// # Panics
///
/// Panics if the reactor cannot be created (e.g. `epoll` unavailable). On Linux
/// that is fatal anyway: there is no sensible fallback.
pub fn handle() -> ReactorHandle {
    REACTOR
        .get_or_init(|| ReactorHandle::start().expect("failed to start ember reactor"))
        .clone()
}

/// Stops the global reactor, if it was ever started.
pub(crate) fn shutdown() {
    if let Some(handle) = REACTOR.get() {
        handle.shutdown();
    }
}
